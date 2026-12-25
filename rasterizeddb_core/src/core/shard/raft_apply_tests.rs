//! What an entry of another leader does to the transactions prepared here
//! while this node led, and which entries are taken for applied already. No
//! group runs: the machine is handed the entries, as a follower's is. Over
//! three real members: `tools/certified/cluster_test.py --only
//! leader-prepared`.

use super::*;
use crate::core::mvcc::TxOutcome;

const DATABASE: &str = "postgres";

/// `(id, n)` of `t` as an entry carries it.
fn row(db: &Arc<Database>, id: i32, n: i32) -> Image {
    let relation = db.relation("t").unwrap();
    let cell = |name: &str| if name == "id" { id } else { n };
    let fields = relation.schema().fields.iter().filter(|f| ["id", "n"].contains(&f.name.as_str()));
    fields.map(|f| (f.write_order as u32, f.db_type.to_byte(), cell(&f.name).to_le_bytes().to_vec())).collect()
}

/// Node 2's transaction `origin_tx`, as this node's log has it.
fn entry(origin_tx: u64, op: Op) -> Vec<u8> {
    entry_of(2, origin_tx, op)
}

fn entry_of(origin_node: u64, origin_tx: u64, op: Op) -> Vec<u8> {
    capture::encode(&Command { origin_node, origin_tx, database: DATABASE.to_string(), ops: vec![op], cert: None, clock: 0 })
}

async fn value(db: &Arc<Database>, id: i32) -> Option<i32> {
    let out = exec(db, &format!("SELECT n FROM t WHERE id = {id}"), None).await.unwrap();
    let rows = crate::core::row::row::vec_into_rows(&out[1..]).unwrap();
    rows.first().map(|r| i32::from_le_bytes(r.columns[0].data.into_slice().try_into().unwrap()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_prepared_here_gives_way_to_another_leaders_entry() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL)", None).await.unwrap();
    exec(&db, "INSERT INTO t (id, n) VALUES (1, 0), (2, 0), (4, 0)", None).await.unwrap();
    let mut machine = ShardMachine::new(catalog.clone(), 1, 0).unwrap();

    let prepare = async |gid: &str, sql: &str| {
        let tx = db.transactions.begin();
        exec(&db, sql, Some(tx)).await.unwrap();
        db.prepare_transaction(tx, gid, || Ok(())).unwrap();
        tx
    };
    // A row it wrote, a row it only locked, a key it is writing; and one no
    // entry meets.
    let wrote = prepare("wrote", "UPDATE t SET n = 10 WHERE id = 1").await;
    let locked = prepare("locked", "SELECT id FROM t WHERE id = 2 FOR UPDATE").await;
    assert!(db.row_locks.txn_holds_rows(locked));
    let key = prepare("key", "INSERT INTO t (id, n) VALUES (3, 10)").await;
    let apart = prepare("apart", "UPDATE t SET n = 10 WHERE id = 4").await;

    let table = || "t".to_string();
    machine.apply(1, &entry(900, Op::Update { table: table(), old: row(&db, 1, 0), new: row(&db, 1, 20) })).unwrap();
    machine.apply(2, &entry(901, Op::Update { table: table(), old: row(&db, 2, 0), new: row(&db, 2, 20) })).unwrap();
    machine.apply(3, &entry(902, Op::Insert { table: table(), row: row(&db, 3, 20) })).unwrap();
    for (tx, gid) in [(wrote, "wrote"), (locked, "locked"), (key, "key")] {
        assert_eq!(db.transactions.outcome(tx), TxOutcome::Aborted, "{gid}");
        assert!(!db.row_locks.txn_holds_rows(tx) && !db.row_locks.owner_holds_tables(tx), "{gid}");
        let e = db.finish_prepared(gid, true, None, || {}).unwrap_err();
        assert!(e.starts_with("40001"), "{gid}: {e}");
        db.finish_prepared(gid, false, None, || {}).unwrap();
    }
    assert_eq!(db.transactions.outcome(apart), TxOutcome::InProgress, "nothing met it");
    db.finish_prepared("apart", true, None, || {}).unwrap();
    for (id, n) in [(1, 20), (2, 20), (3, 20), (4, 10)] {
        assert_eq!(value(&db, id).await, Some(n), "row {id}");
    }
}

/// The entry that makes the table of the declared partitions, as the first
/// `PARTITION BY` of a group does, is applied: its own write of the applied
/// index looked for the partitions in that table, which the entry holds
/// exclusively until its commit, and every follower stood still for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_entry_that_makes_the_partitions_table_does_not_wait_for_itself() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let mut machine = ShardMachine::new(catalog.clone(), 1, 0).unwrap();
    let ddl = Op::Ddl { sql: crate::core::rql::declared_partitions::PART_TABLE_DDL.to_string() };
    // On a thread of its own, which the test can leave behind.
    let (done, answer) = std::sync::mpsc::channel();
    let runtime = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        let _in = runtime.enter();
        let _ = done.send(machine.apply(1, &entry(900, ddl)));
    });
    let applied = tokio::task::block_in_place(|| answer.recv_timeout(std::time::Duration::from_secs(30)));
    assert_eq!(applied, Ok(Ok(())), "the apply waits for its own lock");
}

/// A row of `table` as an entry carries it: the columns `cells` names, by the
/// bytes they are stored as.
fn image(db: &Arc<Database>, table: &str, cells: &[(&str, Vec<u8>)]) -> Image {
    let relation = db.relation(table).unwrap();
    let of = |name: &str| cells.iter().find(|(n, _)| *n == name).map(|(_, bytes)| bytes.clone());
    relation.schema().fields.iter().filter_map(|f| Some((f.write_order as u32, f.db_type.to_byte(), of(&f.name)?))).collect()
}

/// This member led and took values of a sequence; then others lead, take
/// more, and alter, make and drop sequences, and their entries are applied
/// here. When it hands out the next value it goes on after theirs. It read the
/// rows once per process, and went on from its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sequence_goes_on_after_what_other_leaders_took() {
    use crate::core::rql::sequence::{explicit, next_checked, restart_explicit};
    use crate::core::rql::sequence_catalog::{SEQUENCE_TABLE, SequenceDef, ensure_loaded, store};
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    let mut machine = ShardMachine::new(catalog.clone(), 1, 0).unwrap();
    let def = |name: &str, last_value: i64, is_called: bool, increment: i64| SequenceDef {
        name: name.to_string(),
        data_type: "bigint".to_string(),
        increment,
        min: 1,
        max: i64::MAX,
        start: 1,
        cache: 1,
        cycle: false,
        last_value,
        is_called,
        owned_by: String::new(),
    };
    let row = |d: &SequenceDef| {
        let int = |v: i64| v.to_le_bytes().to_vec();
        let text = |v: &str| v.as_bytes().to_vec();
        image(
            &db,
            SEQUENCE_TABLE,
            &[
                ("name", text(&d.name)),
                ("data_type", text(&d.data_type)),
                ("increment", int(d.increment)),
                ("minvalue", int(d.min)),
                ("maxvalue", int(d.max)),
                ("start_value", int(d.start)),
                ("cache_size", int(d.cache)),
                ("cycle", vec![u8::from(d.cycle)]),
                ("last_value", int(d.last_value)),
                ("is_called", vec![u8::from(d.is_called)]),
                ("owned_by", text(&d.owned_by)),
            ],
        )
    };
    let table = || SEQUENCE_TABLE.to_string();
    for name in ["s", "altered", "dropped"] {
        store(&db, &def(name, 32, true, 1), None, None).await.unwrap();
    }
    ensure_loaded(&db).await.unwrap();
    for name in ["s", "altered", "dropped"] {
        assert_eq!(next_checked(db.id, name), Ok(33));
    }

    let update = |old: SequenceDef, new: SequenceDef| Op::Update { table: table(), old: row(&old), new: row(&new) };
    machine.apply(1, &entry(900, update(def("s", 32, true, 1), def("s", 128, true, 1)))).unwrap();
    machine.apply(2, &entry(901, update(def("altered", 32, true, 1), def("altered", 1000, false, 10)))).unwrap();
    machine.apply(3, &entry(902, Op::Insert { table: table(), row: row(&def("made", 500, false, 1)) })).unwrap();
    machine.apply(4, &entry(903, Op::Delete { table: table(), old: row(&def("dropped", 32, true, 1)) })).unwrap();
    ensure_loaded(&db).await.unwrap();
    assert_eq!(next_checked(db.id, "s"), Ok(129));
    assert_eq!((next_checked(db.id, "altered"), next_checked(db.id, "altered")), (Ok(1000), Ok(1010)));
    assert_eq!(next_checked(db.id, "made"), Ok(500));
    assert!(explicit(db.id, "dropped").is_none());

    // Started again by the leader between, and taken as far as this node's
    // own reservation: its row reads as it did, and 6 to 32 were given twice.
    // And one whose `ALTER` here was rolled back, and found so only now: its
    // counter from before was put back over what was read.
    for name in ["again", "undone"] {
        store(&db, &def(name, 32, true, 1), None, None).await.unwrap();
        crate::core::rql::sequence_catalog::register(&db, &def(name, 32, true, 1));
        crate::core::rql::sequence::set_value(db.id, name, 5, true).unwrap();
    }
    let tx = db.transactions.begin();
    restart_explicit(db.id, "undone", tx, tx);
    db.abort_transaction(tx);
    machine.apply(5, &entry(904, update(def("again", 32, true, 1), def("again", 1, false, 1)))).unwrap();
    machine.apply(6, &entry(905, update(def("again", 1, false, 1), def("again", 32, true, 1)))).unwrap();
    machine.apply(7, &entry(906, update(def("undone", 32, true, 1), def("undone", 128, true, 1)))).unwrap();
    ensure_loaded(&db).await.unwrap();
    crate::core::rql::executor::settle_restarts(&db);
    assert_eq!((next_checked(db.id, "again"), next_checked(db.id, "undone")), (Ok(33), Ok(129)));
    // One no entry wrote goes on without a gap.
    assert_eq!(next_checked(db.id, "s"), Ok(130));

    // An entry that wrote no sequence changes nothing.
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL)", None).await.unwrap();
    machine.apply(8, &entry(907, Op::Insert { table: "t".to_string(), row: self::row(&db, 1, 0) })).unwrap();
    assert!(!crate::core::rql::sequence_catalog::is_behind(&db));
    ensure_loaded(&db).await.unwrap();
    assert_eq!(next_checked(db.id, "s"), Ok(131));
}

/// The same for the counter behind a `SERIAL` column, which has no row: the
/// rows other leaders wrote say how far they counted, a deleted one too, on a
/// member that has led (`led`) and on one that has only followed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_serial_goes_on_after_the_ids_other_leaders_gave() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    let mut machine = ShardMachine::new(catalog.clone(), 1, 0).unwrap();
    let mut index = 0;
    for led in [true, false] {
        let table = if led { "had_led" } else { "followed" };
        exec(&db, &format!("CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, n INT NOT NULL)"), None).await.unwrap();
        let row = |id: i64| image(&db, table, &[("id", id.to_le_bytes().to_vec()), ("n", 0i32.to_le_bytes().to_vec())]);
        let mut ids = 1..=9i64;
        if led {
            for id in ids.by_ref().take(2) {
                exec(&db, &format!("INSERT INTO {table} (n) VALUES ({id})"), None).await.unwrap();
            }
        }
        for id in ids {
            index += 1;
            machine.apply(index, &entry(900 + index, Op::Insert { table: table.to_string(), row: row(id) })).unwrap();
        }
        index += 1;
        machine.apply(index, &entry(900 + index, Op::Delete { table: table.to_string(), old: row(9) })).unwrap();
        exec(&db, &format!("INSERT INTO {table} (n) VALUES (77)"), None).await.unwrap();
        let out = exec(&db, &format!("SELECT id FROM {table} WHERE n = 77"), None).await.unwrap();
        let rows = crate::core::row::row::vec_into_rows(&out[1..]).unwrap();
        assert_eq!(rows[0].columns[0].data.into_slice(), 10i64.to_le_bytes(), "{table}");
    }
}

/// The next id of `table`, as an insert here takes it.
async fn next_id(db: &Arc<Database>, table: &str, columns: &str, values: &str) -> i64 {
    exec(db, &format!("INSERT INTO {table} ({columns}, n) VALUES ({values}, 77)"), None).await.unwrap();
    let out = exec(db, &format!("SELECT max(id) FROM {table} WHERE n = 77"), None).await.unwrap();
    let rows = crate::core::row::row::vec_into_rows(&out[1..]).unwrap();
    i64::from_le_bytes(rows[0].columns[0].data.into_slice().try_into().unwrap())
}

/// What a leader took or set of the counter behind a `SERIAL` column with no
/// row to say so is in its record (`rql::serial_records`), which is followed
/// here: ahead for a `nextval`, and to the value itself for a `setval`, but
/// not below an id that came after that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_serial_follows_the_records_of_other_leaders() {
    use crate::core::rql::serial_records::{RECORD_TABLE, RECORD_TABLE_DDL};
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    let mut machine = ShardMachine::new(catalog.clone(), 1, 0).unwrap();
    machine.apply(1, &entry(900, Op::Ddl { sql: RECORD_TABLE_DDL.to_string() })).unwrap();
    let record = |table: &str, last: i64, was_set: bool, since: u64| {
        let name = crate::core::rql::sequence::sequence_name(table, "id");
        let row = image(
            &db,
            RECORD_TABLE,
            &[
                ("name", name.into_bytes()),
                ("last_value", last.to_le_bytes().to_vec()),
                ("was_set", vec![u8::from(was_set)]),
                ("since", since.to_le_bytes().to_vec()),
            ],
        );
        Op::Insert { table: RECORD_TABLE.to_string(), row }
    };
    let mut index = 1;
    // (`raced`: a row takes the value after the one set, and comes first.)
    for (table, last, was_set, raced, next) in
        [("taken", 41, false, false, 42), ("set_on", 500, true, false, 501), ("set_back", 3, true, false, 4), ("set_raced", 3, true, true, 5)]
    {
        exec(&db, &format!("CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, k INT NOT NULL, n INT NOT NULL)"), None).await.unwrap();
        let row = |id: i64| {
            image(&db, table, &[("id", id.to_le_bytes().to_vec()), ("k", 0i32.to_le_bytes().to_vec()), ("n", 0i32.to_le_bytes().to_vec())])
        };
        let mut apply = |op: Op| {
            index += 1;
            machine.apply(index, &entry(900 + index, op)).unwrap();
            index
        };
        for id in 1..=9 {
            apply(Op::Insert { table: table.to_string(), row: row(id) });
        }
        let mut since = 0;
        for id in 1..=9 {
            since = apply(Op::Delete { table: table.to_string(), old: row(id) });
        }
        if raced {
            apply(Op::Insert { table: table.to_string(), row: row(4) });
        }
        apply(record(table, last, was_set, since));
        assert_eq!(next_id(&db, table, "k", "0").await, next, "{table}");
    }
    // Started again in a block, which then took one: what the block recorded
    // is of the new count. Mutation: `entry_applied` that does not settle the
    // restart first, and takes the record out again with it.
    exec(&db, "CREATE TABLE fresh (id BIGSERIAL PRIMARY KEY, k INT NOT NULL, n INT NOT NULL)", None).await.unwrap();
    assert_eq!(next_id(&db, "fresh", "k", "0").await, 1);
    let ops = vec![Op::Ddl { sql: "TRUNCATE fresh RESTART IDENTITY".to_string() }, record("fresh", 5, false, 0)];
    let both = Command { origin_node: 2, origin_tx: 990, database: DATABASE.to_string(), ops, cert: None, clock: 0 };
    machine.apply(index + 1, &capture::encode(&both)).unwrap();
    assert_eq!(next_id(&db, "fresh", "k", "0").await, 6);
}

/// Rows of a table attached as a partition, whose own column reads no
/// sequence, have their ids from the parent's: they raise its counter here,
/// those of the entry that attached it too. And after a start, when only the
/// rows there say so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attached_partitions_ids_raise_its_parents_counter() {
    use crate::core::rql::declared_partitions::{PART_TABLE, PART_TABLE_DDL};
    use crate::core::rql::executor::ready_sequence;
    use crate::core::rql::sequence::{forget, next_checked};
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    for sql in [
        PART_TABLE_DDL,
        "CREATE TABLE numbering (id BIGSERIAL, n INT NOT NULL)",
        "CREATE TABLE attached (id BIGINT NOT NULL, n INT NOT NULL)",
    ] {
        exec(&db, sql, None).await.unwrap();
    }
    let counter = "numbering_id_seq";
    ready_sequence(&db, counter, None).await.unwrap();
    assert_eq!((next_checked(db.id, counter), next_checked(db.id, counter)), (Ok(1), Ok(2)));
    let text = |v: &str| v.as_bytes().to_vec();
    let listed = image(
        &db,
        PART_TABLE,
        &[
            ("name", text("attached")),
            ("parent", text("numbering")),
            ("strategy", text("range")),
            ("key_column", text("n")),
            ("bound", text("")),
            ("recipe", text("")),
        ],
    );
    let held = image(&db, "attached", &[("id", 7i64.to_le_bytes().to_vec()), ("n", 0i32.to_le_bytes().to_vec())]);
    let ops = vec![
        Op::Insert { table: PART_TABLE.to_string(), row: listed },
        Op::Insert { table: "attached".to_string(), row: held },
    ];
    let both = Command { origin_node: 2, origin_tx: 900, database: DATABASE.to_string(), ops, cert: None, clock: 0 };
    let mut machine = ShardMachine::new(catalog.clone(), 1, 0).unwrap();
    machine.apply(1, &capture::encode(&both)).unwrap();
    assert_eq!(next_checked(db.id, counter), Ok(8));
    forget(db.id, &[counter.to_string()]);
    ready_sequence(&db, counter, None).await.unwrap();
    assert_eq!(next_checked(db.id, counter), Ok(8), "the partition's rows were not read");
}

/// A hash-partitioned table on a member that has only followed: the ids that
/// came are reserved on disk, though it took none itself, and a member that
/// starts again goes on after one whose row was deleted before that.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_ids_a_follower_saw_of_a_hashed_table_are_kept() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    let make = "CREATE TABLE hashed (k BIGINT NOT NULL, id BIGSERIAL, n INT NOT NULL, PRIMARY KEY (k, id)) PARTITION BY HASH (k) PARTITIONS 4";
    exec(&db, make, None).await.unwrap();
    let mut machine = ShardMachine::new(catalog.clone(), 1, 0).unwrap();
    let row = |id: i64| {
        image(&db, "hashed", &[("k", id.to_le_bytes().to_vec()), ("id", id.to_le_bytes().to_vec()), ("n", 0i32.to_le_bytes().to_vec())])
    };
    for id in 1..=9i64 {
        machine.apply(id as u64, &entry(900 + id as u64, Op::Insert { table: "hashed".to_string(), row: row(id) })).unwrap();
    }
    machine.apply(10, &entry(910, Op::Delete { table: "hashed".to_string(), old: row(9) })).unwrap();
    let pt = db.partitioned_table("hashed").unwrap();
    let reserved = pt.serial_reserved("hashed_id_seq").expect("nothing is reserved");
    assert!(reserved >= 9, "{reserved}");
    // All a start leaves of the counter is what is on disk.
    crate::core::rql::sequence::forget(db.id, &["hashed_id_seq".to_string()]);
    let next = next_id(&db, "hashed", "k", "1").await;
    assert_eq!((next, pt.serial_max_scans()), (reserved + 1, 1), "the partitions are still read once");
}

/// The same for a session's open block, which has nobody else to end it. One
/// whose own entry is on its way to the group is left alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_block_here_gives_way_to_another_leaders_entry() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL)", None).await.unwrap();
    exec(&db, "INSERT INTO t (id, n) VALUES (1, 0), (2, 0), (4, 0), (5, 0)", None).await.unwrap();
    let mut machine = ShardMachine::new(catalog.clone(), 5, 0).unwrap();

    let block = async |sql: &str| {
        let tx = db.transactions.begin();
        exec(&db, sql, Some(tx)).await.unwrap();
        tx
    };
    let wrote = block("UPDATE t SET n = 10 WHERE id = 1").await;
    let locked = block("SELECT id FROM t WHERE id = 2 FOR UPDATE").await;
    let key = block("INSERT INTO t (id, n) VALUES (3, 10)").await;
    // Behind a savepoint, as a row it wrote after one.
    let outer = db.transactions.begin();
    let inner = db.transactions.begin_savepoint(outer);
    exec(&db, "UPDATE t SET n = 10 WHERE id = 5", Some(inner)).await.unwrap();
    let apart = block("UPDATE t SET n = 10 WHERE id = 4").await;

    let table = || "t".to_string();
    let update = |id| Op::Update { table: table(), old: row(&db, id, 0), new: row(&db, id, 20) };
    machine.apply(1, &entry(900, update(1))).unwrap();
    machine.apply(2, &entry(901, update(2))).unwrap();
    machine.apply(3, &entry(902, Op::Insert { table: table(), row: row(&db, 3, 20) })).unwrap();
    machine.apply(4, &entry(903, update(5))).unwrap();
    for tx in [wrote, locked, key, outer] {
        assert_eq!(db.transactions.outcome(tx), TxOutcome::Aborted);
        assert!(!db.row_locks.txn_holds_rows(tx));
        assert!(block_ended(&db, tx).unwrap().starts_with("40001"), "its next statement");
        assert!(db.transactions.wrote_family(tx), "its COMMIT is not a read's");
    }
    assert!(block_ended(&db, apart).is_none());
    assert_eq!(db.transactions.outcome(apart), TxOutcome::InProgress, "nothing met it");
    register_origin(5, DATABASE, apart);
    block_gives_way(&db, 5, apart);
    unregister_origin(5, DATABASE, apart);
    assert_eq!(db.transactions.outcome(apart), TxOutcome::InProgress, "its own entry decides");
    assert!(!db.certified_doomed(apart));
    db.commit_written_transaction(apart).unwrap();
    for (id, n) in [(1, 20), (2, 20), (3, 20), (4, 10), (5, 20)] {
        assert_eq!(value(&db, id).await, Some(n), "row {id}");
    }
    // A COMMIT long after: vacuum has let the outcomes be forgotten, and a
    // forgotten one reads as committed.
    db.transactions.forget_all_so_far();
    for tx in [wrote, locked, key, outer] {
        assert_eq!(db.transactions.outcome(tx), TxOutcome::Committed, "not forgotten, so nothing is shown");
        assert!(db.certified_doomed(tx));
    }
}

/// A member may have derived a row of the privileges that the others have
/// not: an entry that deletes one that is not here, or writes one that is,
/// applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_of_privileges_applies_whatever_a_member_derived() {
    use crate::core::rql::privileges::{self, ACL_TABLE, AclRow};
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    let row = |relation: &str, grantee: &str, privilege: &str| AclRow {
        relation: relation.to_string(),
        grantee: grantee.to_string(),
        privilege: privilege.to_string(),
        grantor: "boss".to_string(),
        grantable: false,
    };
    privileges::put(&db, &row("s", "boss", "OWNER"), None).await.unwrap();
    privileges::put(&db, &row("s", "app", "USAGE"), None).await.unwrap();
    // As the leader's storage captures it.
    let image = |r: &AclRow| -> Image {
        let id = format!("{}\u{1}{}\u{1}{}", r.relation, r.grantee, r.privilege);
        let relation = db.relation(ACL_TABLE).unwrap();
        let cell = |name: &str| match name {
            "id" => Some(id.clone().into_bytes()),
            "relation" => Some(r.relation.clone().into_bytes()),
            "grantee" => Some(r.grantee.clone().into_bytes()),
            "privilege" => Some(r.privilege.clone().into_bytes()),
            "grantor" => Some(r.grantor.clone().into_bytes()),
            "grantable" => Some(vec![0u8]),
            _ => None,
        };
        let fields = relation.schema().fields.iter();
        fields.filter_map(|f| cell(&f.name).map(|bytes| (f.write_order as u32, f.db_type.to_byte(), bytes))).collect()
    };
    let acl = || ACL_TABLE.to_string();
    let mut machine = ShardMachine::new(catalog.clone(), 7, 0).unwrap();
    let gone = row("gone", "boss", "OWNER");
    machine.apply(1, &entry_of(2, 900, Op::Delete { table: acl(), old: image(&gone) })).unwrap();
    machine.apply(2, &entry_of(2, 901, Op::Insert { table: acl(), row: image(&row("s", "alice", "OWNER")) })).unwrap();
    machine.apply(3, &entry_of(2, 902, Op::Insert { table: acl(), row: image(&row("s", "app", "USAGE")) })).unwrap();
    let held = async || {
        let rows = privileges::load(&db, None).await.unwrap();
        let mut held: Vec<String> =
            rows.into_iter().filter(|r| r.relation == "s").map(|r| format!("{} {}", r.grantee, r.privilege)).collect();
        held.sort();
        held
    };
    assert_eq!(held().await, ["alice OWNER", "app USAGE"]);

    // What this node sends: a derived row's deletion as a statement.
    let ops = vec![
        Op::Delete { table: acl(), old: image(&row("s", "alice", "OWNER")) },
        Op::Insert { table: acl(), row: image(&row("z", "alice", "OWNER")) },
        Op::Delete { table: acl(), old: image(&row("s", "app", "USAGE")) },
    ];
    let (sent, stated) = super::super::certified::as_every_member_applies(&db, ops.clone());
    assert!(stated);
    let gone = |relation: &str| Op::Ddl {
        sql: format!("DELETE FROM __rdb_acl WHERE relation = '{relation}' AND privilege = 'OWNER'"),
    };
    // (And an owner's row, which a member may have derived, after one.)
    assert_eq!(sent, [gone("s"), gone("z"), ops[1].clone(), ops[2].clone()]);
    // An owner replaced: one statement for both rows. No member derives a
    // role's grant, or a function's owner.
    let replaced = vec![
        Op::Delete { table: acl(), old: image(&row("s", "alice", "OWNER")) },
        Op::Insert { table: acl(), row: image(&row("s", "bob", "OWNER")) },
        Op::Insert { table: acl(), row: image(&row("s", "app", "SELECT")) },
        Op::Insert { table: acl(), row: image(&row("@function:f", "bob", "OWNER")) },
    ];
    let (sent_too, _) = super::super::certified::as_every_member_applies(&db, replaced.clone());
    assert_eq!(sent_too, [&[gone("s")][..], &replaced[1..]].concat());
    let (as_is, none) = super::super::certified::as_every_member_applies(&db, replaced[2..].to_vec());
    assert!(!none);
    assert_eq!(as_is, replaced[2..]);
    let granted = vec![Op::Insert { table: acl(), row: image(&row("s", "public", "SELECT")) }];
    let (sent_too, stated) = super::super::certified::as_every_member_applies(&db, granted);
    assert!(stated);
    let Op::Ddl { sql } = &sent_too[0] else { panic!("{:?}", sent_too[0]) };
    assert_eq!(sql, "DELETE FROM __rdb_acl WHERE relation = 's' AND privilege = 'SELECT' AND grantee = 'public'");
    machine.apply(4, &entry_of(2, 903, sent[0].clone())).unwrap();
    machine.apply(5, &entry_of(2, 904, sent[0].clone())).unwrap();
    assert_eq!(held().await, ["app USAGE"]);
}

/// The entry of a transaction prepared here, whose COMMIT PREPARED had no
/// answer: it has the rows, and commits with the entry. One that has given
/// way to another entry is rolled back, and says so.
#[cfg(feature = "sharding_2pc")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_transaction_ends_as_the_group_has_it() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL)", None).await.unwrap();
    exec(&db, "INSERT INTO t (id, n) VALUES (1, 0), (2, 0)", None).await.unwrap();
    let mut machine = ShardMachine::new(catalog.clone(), 6, 0).unwrap();
    let prepare = async |gid: &str, id: i32| {
        let tx = db.transactions.begin();
        exec(&db, &format!("UPDATE t SET n = 10 WHERE id = {id}"), Some(tx)).await.unwrap();
        db.prepare_transaction(tx, gid, "u", || Ok(())).unwrap();
        tx
    };
    let (own, other) = (prepare("own", 1).await, prepare("other", 2).await);
    let update = |id, n| Op::Update { table: "t".to_string(), old: row(&db, id, 0), new: row(&db, id, n) };
    machine.apply(1, &entry_of(6, own, update(1, 10))).unwrap();
    machine.apply(2, &entry_of(2, 900, update(2, 20))).unwrap();
    assert_eq!((value(&db, 1).await, value(&db, 2).await), (Some(10), Some(20)));
    assert_eq!(db.transactions.outcome(other), TxOutcome::Aborted);
    assert!(db.finish_prepared("own", None, false, || {}).err().unwrap().starts_with("55000"));
    assert!(db.finish_prepared("other", None, true, || {}).err().unwrap().starts_with("40001"));
    db.finish_prepared("own", None, true, || {}).unwrap();
    db.finish_prepared("other", None, false, || {}).unwrap();
    // Again, as after a restart: nothing is written twice.
    machine.apply(3, &entry_of(6, own, update(1, 10))).unwrap();
    assert_eq!((value(&db, 1).await, value(&db, 2).await), (Some(10), Some(20)));
}

/// One prepared before a restart that did not keep its savepoints (1.2.9 kept
/// nothing of them) has not all the entry's rows: the entry is written, and
/// its COMMIT PREPARED says that it was committed.
///
/// Mutation: `prepared_is_whole` always true.
#[cfg(feature = "sharding_2pc")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_transaction_that_lacks_rows_gives_way_to_its_entry() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    for damaged in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_string_lossy().into_owned();
        let catalog = DatabaseCatalog::open(Some(&root), DATABASE).await.unwrap();
        let guard = catalog.connect(DATABASE).unwrap();
        let db = guard.database().clone();
        exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL)", None).await.unwrap();
        exec(&db, "INSERT INTO t (id, n) VALUES (1, 0), (2, 0)", None).await.unwrap();
        let tx = db.transactions.begin();
        exec(&db, "INSERT INTO t (id, n) VALUES (3, 10)", Some(tx)).await.unwrap();
        // As an UPDATE of several rows runs in a block.
        let savepoint = db.transactions.begin_savepoint(tx);
        exec(&db, "UPDATE t SET n = 10", Some(savepoint)).await.unwrap();
        db.transactions.release_savepoint(savepoint);
        db.prepare_transaction(tx, "g", "u", || Ok(())).unwrap();
        let mut ops: Vec<Op> =
            [1, 2].map(|id| Op::Update { table: "t".to_string(), old: row(&db, id, 0), new: row(&db, id, 10) }).into();
        ops.push(Op::Insert { table: "t".to_string(), row: row(&db, 3, 10) });
        let entry = capture::encode(&Command { origin_node: 7, origin_tx: tx, database: DATABASE.to_string(), ops, cert: None });
        let location = db.location.clone().unwrap();
        let kept = std::path::Path::new(&location).join(format!("rdb_prepared_kept.{tx}"));
        if damaged {
            std::fs::write(&kept, b"not whole").unwrap();
        } else {
            std::fs::remove_file(&kept).unwrap();
        }
        db.sync_durable().unwrap();
        drop((db, guard, catalog));
        crate::core::wal::remove_for(&location);

        let catalog = DatabaseCatalog::open(Some(&root), DATABASE).await.unwrap();
        let guard = catalog.connect(DATABASE).unwrap();
        let db = guard.database().clone();
        assert_eq!(db.transactions.outcome(tx), TxOutcome::InProgress);
        // Twice, as after another restart: nothing is written again.
        for _ in 0..2 {
            let mut machine = ShardMachine::new(catalog.clone(), 7, 0).unwrap();
            machine.apply(1, &entry).unwrap();
            for id in [1, 2, 3] {
                assert_eq!(value(&db, id).await, Some(10), "damaged {damaged}: row {id}");
            }
            let out = exec(&db, "SELECT id FROM t", None).await.unwrap();
            assert_eq!(crate::core::row::row::vec_into_rows(&out[1..]).unwrap().len(), 3, "damaged {damaged}");
        }
        assert!(db.finish_prepared("g", None, false, || {}).err().unwrap().starts_with("55000"));
        db.finish_prepared("g", None, true, || {}).unwrap();
        assert!(!kept.exists());
        assert!(db.finish_prepared("g", None, true, || {}).err().unwrap().starts_with("42704"));
        assert_eq!(value(&db, 3).await, Some(10));
        drop((db, guard, catalog));
        crate::core::wal::remove_for(&location);
    }
}

/// An entry whose transaction did not commit here is applied however long it
/// took to come: vacuum has let the outcome be forgotten, and a forgotten one
/// reads as committed. One whose transaction did commit is not applied twice.
/// Both for this node's own (a crash inside its commit, then no quorum) and
/// for those of the member a snapshot came from, which still uses ids below
/// the snapshot's horizon.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_is_not_taken_for_applied_because_its_outcome_is_forgotten() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    for origin in [1, 2] {
        let dir = tempfile::tempdir().unwrap();
        let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
        let guard = catalog.connect(DATABASE).unwrap();
        let db = guard.database().clone();
        exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL)", None).await.unwrap();
        // The rows of the first are not here; the second's are.
        let lost = db.transactions.begin();
        db.transactions.abort(lost);
        let here = db.transactions.begin();
        exec(&db, "INSERT INTO t (id, n) VALUES (2, 2)", Some(here)).await.unwrap();
        db.commit_written_transaction(here).unwrap();
        let mut machine = ShardMachine::new(catalog.clone(), 1, 0).unwrap();
        if origin == 2 {
            machine.installed = Some(super::super::raft_snapshot::Installed {
                source: 2,
                index: 0,
                horizons: [(DATABASE.to_string(), here + 1)].into(),
                ..Default::default()
            });
        }
        db.transactions.forget_all_so_far();
        assert_eq!(db.transactions.outcome(lost), TxOutcome::Committed, "not forgotten, so nothing is shown");

        let insert = |id| Op::Insert { table: "t".to_string(), row: row(&db, id, id) };
        machine.apply(1, &entry_of(origin, lost, insert(1))).unwrap();
        machine.apply(2, &entry_of(origin, here, insert(2))).unwrap();
        for id in [1, 2] {
            assert_eq!(value(&db, id).await, Some(id), "origin {origin}: row {id}");
        }
        // Again, as after a restart: nothing is written twice.
        let mut machine = ShardMachine::new(catalog.clone(), 1, 0).unwrap();
        machine.apply(1, &entry_of(origin, lost, insert(1))).unwrap();
        let out = exec(&db, "SELECT id FROM t", None).await.unwrap();
        assert_eq!(crate::core::row::row::vec_into_rows(&out[1..]).unwrap().len(), 2, "origin {origin}");
    }
}

/// Another leader's entry waits for this node's own before it, whose commit
/// has begun: its index, durable first, would have the own one skipped after
/// a crash.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_waits_for_this_nodes_commit_before_it() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL)", None).await.unwrap();
    let mut machine = ShardMachine::new(catalog.clone(), 3, 0).unwrap();
    let own = db.transactions.begin();
    register_origin(3, DATABASE, own);
    // A node and indexes no other test uses: both lists are the process's.
    let (first, second) = (1_000_000, 1_000_001);
    machine.apply(first, &entry_of(3, own, Op::Insert { table: "t".to_string(), row: row(&db, 1, 1) })).unwrap();
    let other = entry(900, Op::Insert { table: "t".to_string(), row: row(&db, 2, 2) });
    let applied = tokio::spawn(async move { machine.apply(second, &other) });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let waited = !applied.is_finished() && value(&db, 2).await.is_none();
    unregister_origin(3, DATABASE, own);
    db.transactions.abort(own);
    own_settled(first);
    applied.await.unwrap().unwrap();
    assert!(waited, "it did not wait");
    assert_eq!(value(&db, 2).await, Some(2));
}

/// This node's own entry whose commit failed after the group had accepted it
/// is not waited for: the next entry of another leader is refused, which
/// halts the replica and says why. Waited for, it kept the machine locked
/// for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_after_this_nodes_failed_commit_is_refused() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL)", None).await.unwrap();
    let mut machine = ShardMachine::new(catalog.clone(), 4, 0).unwrap();
    let own = db.transactions.begin();
    register_origin(4, DATABASE, own);
    // Past every index another test uses: none meets the failed one.
    let (first, second) = (2_000_000, 2_000_001);
    let mine = entry_of(4, own, Op::Insert { table: "t".to_string(), row: row(&db, 1, 1) });
    machine.apply(first, &mine).unwrap();
    let commit = OwnCommit::of(first);
    let other = entry(901, Op::Insert { table: "t".to_string(), row: row(&db, 2, 2) });
    let applied = tokio::spawn(async move { machine.apply(second, &other) });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let waited = !applied.is_finished();
    // As when the change stream's file cannot be written: the caller aborts.
    drop(commit);
    db.transactions.abort(own);
    unregister_origin(4, DATABASE, own);
    let refused = tokio::time::timeout(std::time::Duration::from_secs(30), applied).await;
    // Both lists are the process's.
    OwnCommit::of(first).landed();
    let refused = refused.expect("it still waits").unwrap().unwrap_err();
    assert!(waited, "it did not wait for a commit under way");
    assert!(refused.contains("entry 2000000") && refused.contains("restart"), "{refused}");
    assert_eq!(value(&db, 2).await, None);
    // The restart: both, in the log's order.
    let mut machine = ShardMachine::new(catalog.clone(), 4, 0).unwrap();
    machine.apply(first, &mine).unwrap();
    machine.apply(second, &entry(901, Op::Insert { table: "t".to_string(), row: row(&db, 2, 2) })).unwrap();
    assert_eq!((value(&db, 1).await, value(&db, 2).await), (Some(1), Some(2)));
}

/// An entry of the source of the snapshot installed here, from before that
/// node installed one itself: the copy has another node's outcome under its
/// id, and the entry is applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sources_older_entry_is_not_decided_by_its_copy() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL)", None).await.unwrap();
    let third = db.transactions.begin();
    exec(&db, "INSERT INTO t (id, n) VALUES (1, 1)", Some(third)).await.unwrap();
    db.commit_written_transaction(third).unwrap();
    let mut machine = ShardMachine::new(catalog.clone(), 1, 0).unwrap();
    let at = |id| [(DATABASE.to_string(), id)].into();
    machine.installed =
        Some(super::super::raft_snapshot::Installed { source: 2, index: 0, horizons: at(third + 2), floors: at(third + 1) });
    machine.apply(1, &entry_of(2, third, Op::Insert { table: "t".to_string(), row: row(&db, 2, 2) })).unwrap();
    assert_eq!(value(&db, 2).await, Some(2));
}

/// A commit the group has accepted waits for a log that takes nothing for a
/// while; it is given up when the log is lost or the wait is over, and the
/// client is not told of a plain failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_accepted_commit_waits_for_room_in_the_log() {
    let full = || Err(std::io::Error::from(std::io::ErrorKind::StorageFull));
    // Past every index another test uses.
    let (waits, lost, never) = (3_000_000, 3_000_001, 3_000_002);
    let tries = std::cell::Cell::new(0);
    let write = || {
        tries.set(tries.get() + 1);
        if tries.get() < 3 { full() } else { Ok(()) }
    };
    OwnCommit::of(waits).log(write, || false).unwrap();
    assert_eq!((tries.get(), own_failed(waits).filter(|i| *i == waits)), (3, None));

    let started = std::time::Instant::now();
    for (index, log_is_lost) in [(lost, true), (never, false)] {
        let e = OwnCommit::of(index).log(full, || log_is_lost).unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::StorageFull);
        let said = format!("could not commit: the rows written could not be made durable ({e})");
        assert_eq!(crate::pgwire::sqlstate_for(&said), "08007", "{said}");
        assert!(said.contains("do not run it again") && FAILED.lock().unwrap().contains(&index), "{said}");
        assert_eq!(started.elapsed() >= LOG_WAIT, index == never);
        // The list is the process's.
        OwnCommit::of(index).landed();
    }
}

#[test]
fn a_halted_replica_still_ends_blocks_and_touches_no_table() {
    for sql in ["COMMIT", "rollback;", "END", "SHOW shard_map", "SET x = 1", "ROLLBACK TO SAVEPOINT s", ""] {
        assert!(harmless(sql), "{sql}");
    }
    for sql in ["SELECT 1", "/* c */ SELECT 1", "WITH a AS (SELECT 1) SELECT * FROM a", "UPDATE t SET a = 1", "COMMIT PREPARED 'g'", "rollback  prepared 'g'"] {
        assert!(!harmless(sql), "{sql}");
    }
}

const CHILD_ENV: &str = "RDB_OWN_COMMIT_CHILD";

#[test]
fn a_commit_the_group_has_is_not_undone() {
    in_a_process_of_its_own("own_commit_child");
}

#[test]
fn a_backup_mark_does_not_wait_for_a_commit_prepared_that_waits_for_the_group() {
    in_a_process_of_its_own("mark_beside_a_waiting_commit_child");
}

/// Runs the test `child` alone: a group installed is the whole process's.
fn in_a_process_of_its_own(child: &str) {
    if std::env::var(CHILD_ENV).is_ok() {
        return;
    }
    let module = module_path!().split_once("::").unwrap().1;
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &format!("{module}::{child}"), "--nocapture", "--test-threads=1"])
        .env(CHILD_ENV, "1")
        .output()
        .unwrap();
    let said = format!("{}\n{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    assert!(out.status.success() && said.contains("1 passed"), "{:?}\n{said}", out.status);
}

/// The machine of a group, which applies nothing while `held`.
struct Held {
    machine: ShardMachine,
    held: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// An entry has come and waits.
    waits: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl StateMachine for Held {
    fn apply(&mut self, index: Index, command: &[u8]) -> Result<(), String> {
        use std::sync::atomic::Ordering;
        // Not for ever: a test that failed ends too.
        for _ in 0..6_000 {
            if !self.held.load(Ordering::SeqCst) {
                break;
            }
            self.waits.store(true, Ordering::SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        self.machine.apply(index, command)
    }
    fn point(&mut self) -> (Index, Vec<u8>) {
        self.machine.point()
    }
    fn checkpoint(&mut self, at_most: Index) -> Option<(Index, Vec<u8>)> {
        self.machine.checkpoint(at_most)
    }
    fn restore(&mut self, meta: &SnapshotMeta, data: &[u8]) -> Result<(), String> {
        self.machine.restore(meta, data)
    }
    fn resume(&mut self, meta: &SnapshotMeta, data: &[u8]) -> Result<(), String> {
        self.machine.resume(meta, data)
    }
}

/// Breaks when a COMMIT PREPARED keeps a backup mark out while it waits for
/// its group: the sessions behind the mark then park the workers the group
/// needs, and the server stands still.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mark_beside_a_waiting_commit_child() {
    use super::super::raft_group::{Group, Options, Transport};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    struct Nobody;
    impl Transport for Nobody {
        fn send(&self, _: u64, _: rasterizeddb_raft::Message) {}
    }
    if std::env::var(CHILD_ENV).is_err() {
        return;
    }
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    let (store, restored) = super::super::raft_store::RaftStore::open(&dir.path().join("raft")).unwrap();
    let (held, waits) = (std::sync::Arc::new(AtomicBool::new(false)), std::sync::Arc::new(AtomicBool::new(false)));
    let machine =
        Box::new(Held { machine: ShardMachine::new(catalog.clone(), 1, 0).unwrap(), held: held.clone(), waits: waits.clone() });
    let alone = rasterizeddb_raft::Config::new([1]);
    let group = Group::start(1, store, restored, alone, Default::default(), machine, std::sync::Arc::new(Nobody), Options::default());
    install(group.clone(), 1, catalog.clone());
    while !(group.reads().serves() && group.reads().caught_up()) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let prepare = |gid: &str| {
        let tx = db.transactions.begin();
        capture::record(db.id, tx, Op::Insert { table: "t".to_string(), row: vec![(0, 0, vec![1])] });
        db.transactions.mark_wrote(tx);
        db.prepare_transaction(tx, gid, || Ok(())).unwrap();
        tx
    };
    let first = prepare("first");
    held.store(true, Ordering::SeqCst);
    let commit = tokio::spawn({
        let db = db.clone();
        async move { db.finish_prepared("first", true, None, || {}) }
    });
    tokio::time::timeout(Duration::from_secs(20), async {
        while !waits.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the commit was not proposed");

    // What a mark holds, from a thread the test can leave behind.
    let (done, marked) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        drop(crate::core::database::prepared_gate().write());
        let _ = done.send(());
    });
    let marked = tokio::task::block_in_place(|| marked.recv_timeout(Duration::from_secs(10)));
    let waiting = !commit.is_finished();
    if marked.is_err() {
        held.store(false, Ordering::SeqCst);
    }
    assert!(marked.is_ok(), "the mark waits for the group");
    assert!(waiting && db.transactions.outcome(first) == TxOutcome::InProgress, "the group has not answered");
    // Nor do the sessions that come after the mark.
    prepare("second");
    prepare("third");
    held.store(false, Ordering::SeqCst);
    let ended = tokio::time::timeout(Duration::from_secs(30), commit).await.expect("the commit still waits").unwrap();
    assert_eq!(ended, Ok(first));
    assert_eq!(db.transactions.outcome(first), TxOutcome::Committed);
    assert_eq!(db.prepared().unwrap().into_keys().collect::<Vec<_>>(), ["second", "third"]);
}

/// The child half of `a_commit_the_group_has_is_not_undone`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn own_commit_child() {
    use super::super::raft_group::{Group, Options, Transport};
    struct Nobody;
    impl Transport for Nobody {
        fn send(&self, _: u64, _: rasterizeddb_raft::Message) {}
    }
    if std::env::var(CHILD_ENV).is_err() {
        return;
    }
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    let dir = tempfile::tempdir().unwrap();
    let catalog = DatabaseCatalog::open(Some(&dir.path().to_string_lossy()), DATABASE).await.unwrap();
    let guard = catalog.connect(DATABASE).unwrap();
    let db = guard.database().clone();
    let (store, restored) = super::super::raft_store::RaftStore::open(&dir.path().join("raft")).unwrap();
    let machine = Box::new(ShardMachine::new(catalog.clone(), 1, 0).unwrap());
    let alone = rasterizeddb_raft::Config::new([1]);
    let group = Group::start(1, store, restored, alone, Default::default(), machine, std::sync::Arc::new(Nobody), Options::default());
    install(group.clone(), 1, catalog.clone());
    while !group.reads().caught_up() {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    // One the group accepts. This node has its rows, so what they are does
    // not matter here.
    let accepted = || {
        let tx = db.transactions.begin();
        capture::record(db.id, tx, Op::Insert { table: "t".to_string(), row: vec![(0, 0, vec![1])] });
        db.transactions.mark_wrote(tx);
        db.commit_written_transaction(tx).map(|_| tx)
    };

    // Its outcome is logged. Another transaction's is not, for a moment, and
    // the first one's caller, who writes them all again, undoes its own.
    let first = accepted().unwrap();
    db.transactions.commit(db.transactions.begin());
    crate::core::wal::test_hooks::SHORT_WAL_WRITE.with(|h| h.set(Some(2)));
    db.transactions.flush_deferred().unwrap_err();
    crate::core::wal::test_hooks::SHORT_WAL_WRITE.with(|h| h.set(Some(2)));
    db.abort_transaction(first);
    assert_eq!(db.transactions.outcome(first), TxOutcome::Committed);
    assert_eq!(group.reads().halted(), None);
    // Asked for its own alone, it is there already.
    let tx = db.transactions.begin();
    capture::record(db.id, tx, Op::Insert { table: "t".to_string(), row: vec![(0, 0, vec![1])] });
    db.transactions.mark_wrote(tx);
    let family = db.commit_written_transaction(tx).unwrap();
    db.transactions.commit(db.transactions.begin());
    crate::core::wal::test_hooks::SHORT_WAL_WRITE.with(|h| h.set(Some(2)));
    db.log_committed(tx, &family).unwrap();
    // One that was prepared asks the same (`Database::finish_prepared`).
    db.log_ended(family.logged()).unwrap();
    crate::core::wal::test_hooks::SHORT_WAL_WRITE.with(|h| h.set(None));

    // One that is no entry (temporary tables only) has nobody else to keep
    // it: its failure is told, and then it is undone.
    let alone = db.transactions.begin();
    db.transactions.mark_wrote(alone);
    let family = db.commit_written_transaction(alone).unwrap();
    crate::core::wal::test_hooks::SHORT_WAL_WRITE.with(|h| h.set(Some(2)));
    db.log_committed(alone, &family).unwrap_err();
    db.abort_transaction(alone);
    drop(family);
    assert_eq!((db.transactions.outcome(alone), group.reads().halted()), (TxOutcome::Aborted, None));
    accepted().expect("the group goes on");

    // One prepared by 1.2.9, which kept no changes of it: this group has no
    // other member that would lack them.
    #[cfg(feature = "sharding_2pc")]
    {
        let old = db.transactions.begin();
        db.transactions.mark_wrote(old);
        db.prepare_transaction(old, "old", || Ok(())).unwrap();
        std::fs::remove_file(std::path::Path::new(db.location.as_deref().unwrap()).join(format!("rdb_prepared.{old}"))).unwrap();
        assert!(!others_hold_data());
        db.finish_prepared("old", true, None, || {}).unwrap();
        assert_eq!(db.transactions.outcome(old), TxOutcome::Committed);
    }

    // A block an entry of another leader's has ended is not proposed.
    let ended = db.transactions.begin();
    capture::record(db.id, ended, Op::Insert { table: "t".to_string(), row: vec![(0, 0, vec![1])] });
    db.transactions.mark_wrote(ended);
    let before = group.status().last_index;
    block_gives_way(&db, 1, ended);
    let refused = db.commit_written_transaction(ended).unwrap_err().to_string();
    assert!(refused.starts_with("40001"), "{refused}");
    assert_eq!(group.status().last_index, before);

    // One that did not commit is undone as ever.
    let open = db.transactions.begin();
    db.abort_transaction(open);
    assert_eq!((db.transactions.outcome(open), group.reads().halted()), (TxOutcome::Aborted, None));

    // Given up, it stays: a later commit may stand on its rows. Not a block
    // whose tables have gone back already.
    let (given_up, ddl) = (accepted().unwrap(), accepted().unwrap());
    note_ddl_block(db.id, ddl);
    group.halt("the log takes nothing".to_string());
    db.abort_transaction(given_up);
    db.abort_transaction(ddl);
    assert_eq!(db.transactions.outcome(given_up), TxOutcome::Committed);
    assert_eq!(db.transactions.outcome(ddl), TxOutcome::Aborted);
    assert!(accepted().unwrap_err().to_string().contains("57P03"));
}

/// One prepared before a restart that did not keep its savepoints (1.2.9 kept
/// nothing of them) has not all the entry's rows: the entry is written, and
/// its COMMIT PREPARED says that it was committed.
#[cfg(feature = "sharding_2pc")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_transaction_that_lacks_rows_gives_way_to_its_entry() {
    let _ = crate::MAX_PERMITS_THREADS.set(4);
    let _ = crate::BATCH_SIZE.set(512);
    for damaged in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_string_lossy().into_owned();
        let catalog = DatabaseCatalog::open(Some(&root), DATABASE).await.unwrap();
        let guard = catalog.connect(DATABASE).unwrap();
        let db = guard.database().clone();
        exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL)", None).await.unwrap();
        exec(&db, "INSERT INTO t (id, n) VALUES (1, 0), (2, 0)", None).await.unwrap();
        let tx = db.transactions.begin();
        exec(&db, "INSERT INTO t (id, n) VALUES (3, 10)", Some(tx)).await.unwrap();
        // As an UPDATE of several rows runs in a block.
        let savepoint = db.transactions.begin_savepoint(tx);
        exec(&db, "UPDATE t SET n = 10", Some(savepoint)).await.unwrap();
        db.transactions.release_savepoint(savepoint);
        db.prepare_transaction(tx, "g", || Ok(())).unwrap();
        let mut ops: Vec<Op> =
            [1, 2].map(|id| Op::Update { table: "t".to_string(), old: row(&db, id, 0), new: row(&db, id, 10) }).into();
        ops.push(Op::Insert { table: "t".to_string(), row: row(&db, 3, 10) });
        let entry = capture::encode(&Command { origin_node: 7, origin_tx: tx, database: DATABASE.to_string(), ops, cert: None, clock: 0 });
        let location = db.location.clone().unwrap();
        let kept = std::path::Path::new(&location).join(format!("rdb_prepared.{tx}"));
        if damaged {
            std::fs::write(&kept, b"not whole").unwrap();
        } else {
            std::fs::remove_file(&kept).unwrap();
            std::fs::write(kept.with_file_name("rdb_prepared"), format!("g {tx}\n")).unwrap();
        }
        db.sync_durable().unwrap();
        drop((db, guard, catalog));
        crate::core::wal::remove_for(&location);

        let catalog = DatabaseCatalog::open(Some(&root), DATABASE).await.unwrap();
        let guard = catalog.connect(DATABASE).unwrap();
        let db = guard.database().clone();
        assert_eq!(db.transactions.outcome(tx), TxOutcome::InProgress);
        // Twice, as after another restart: nothing is written again.
        for _ in 0..2 {
            let mut machine = ShardMachine::new(catalog.clone(), 7, 0).unwrap();
            machine.apply(1, &entry).unwrap();
            for id in [1, 2, 3] {
                assert_eq!(value(&db, id).await, Some(10), "damaged {damaged}: row {id}");
            }
            let out = exec(&db, "SELECT id FROM t", None).await.unwrap();
            assert_eq!(crate::core::row::row::vec_into_rows(&out[1..]).unwrap().len(), 3, "damaged {damaged}");
        }
        assert!(db.finish_prepared("g", false, None, || {}).err().unwrap().starts_with("55000"));
        db.finish_prepared("g", true, None, || {}).unwrap();
        assert!(!kept.exists());
        assert!(db.finish_prepared("g", true, None, || {}).err().unwrap().starts_with("42704"));
        assert_eq!(value(&db, 3).await, Some(10));
        drop((db, guard, catalog));
        crate::core::wal::remove_for(&location);
    }
}

/// A new leader's commit waits for its backlog for as long as the apply moves,
/// and is refused only when that stands still.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_waits_for_a_backlog_that_is_being_applied() {
    use super::super::raft_group::{Group, Options, Transport};
    struct Nobody;
    impl Transport for Nobody {
        fn send(&self, _: u64, _: rasterizeddb_raft::Message) {}
    }
    /// Takes as many milliseconds for an entry as it says.
    struct Slow;
    impl StateMachine for Slow {
        fn apply(&mut self, _: Index, command: &[u8]) -> Result<(), String> {
            std::thread::sleep(std::time::Duration::from_millis(u64::from_le_bytes(command.try_into().unwrap())));
            Ok(())
        }
        fn point(&mut self) -> (Index, Vec<u8>) {
            (0, Vec::new())
        }
        fn checkpoint(&mut self, _: Index) -> Option<(Index, Vec<u8>)> {
            None
        }
        fn restore(&mut self, _: &SnapshotMeta, _: &[u8]) -> Result<(), String> {
            Ok(())
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let (store, restored) = super::super::raft_store::RaftStore::open(&dir.path().join("raft")).unwrap();
    let alone = rasterizeddb_raft::Config::new([1]);
    let group =
        Group::start(1, store, restored, alone, Default::default(), Box::new(Slow), std::sync::Arc::new(Nobody), Options::default());
    while group.read_index().await.is_err() {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let backlog = async |each: std::time::Duration, entries: u64| {
        let committed = group.status().committed + entries;
        for _ in 0..entries {
            let group = group.clone();
            let command = (each.as_millis() as u64).to_le_bytes().to_vec();
            tokio::spawn(async move { group.propose(command).await });
        }
        while group.status().committed < committed {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let started = std::time::Instant::now();
        let waited = while_applying(|| group.status().applied, || group.status().applied >= committed).await;
        (waited, started.elapsed())
    };
    let (waited, took) = backlog(APPLY_STALL / 2, 3).await;
    waited.unwrap();
    assert!(took > APPLY_STALL, "nothing was shown: {took:?}");
    let refused = backlog(APPLY_STALL * 2, 1).await.0.unwrap_err();
    assert!(refused.starts_with("57P03") && refused.contains("nothing was committed"), "{refused}");
}

//! Column-only tables of a Raft group: a member's rows are the leader's,
//! wherever each keeps them. The members are databases of this process, each
//! with a server and a runtime of its own; what the leader records is put
//! into a log and applied by each through the machine the group runs
//! (`ShardMachine`), in an order a seed decides.
//!
//! A test binary of its own: recording is switched on for the whole process.
#![cfg(all(feature = "columnar", feature = "sharding_raft"))]

mod partition_wire;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use partition_wire::Client;
use rasterizeddb_core::auth::AuthMethod;
use rasterizeddb_core::core::columnar::store::named;
use rasterizeddb_core::core::database::{Database, catalog::DatabaseCatalog};
use rasterizeddb_core::core::mvcc::TxOutcome;
use rasterizeddb_core::core::shard::capture::{self, Command, Op};
use rasterizeddb_core::core::shard::raft_apply::ShardMachine;
use rasterizeddb_core::core::shard::raft_group::StateMachine;
use rasterizeddb_core::pgwire::{AuthConfig, ConnectionLimits, TlsConfig, TlsMode, start_pgwire_on_listener};
use rclite::Arc;

const DB: &str = "postgres";

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// One member. Its runtime goes with it, and every task of its server.
struct Node {
    id: u64,
    dir: PathBuf,
    runtime: Option<tokio::runtime::Runtime>,
    catalog: Option<Arc<DatabaseCatalog>>,
    machine: Option<ShardMachine>,
    port: u16,
}

impl Node {
    fn open(id: u64, dir: &Path) -> Node {
        partition_wire::init_globals();
        std::fs::create_dir_all(dir).unwrap();
        // As a server's start does with a snapshot that waits.
        rasterizeddb_core::core::shard::raft_snapshot::finish_install(dir, false).unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_stack_size(32 * 1024 * 1024)
            .enable_all()
            .build()
            .unwrap();
        let root = dir.to_path_buf();
        let opened = runtime.spawn(async move {
            let catalog = DatabaseCatalog::open(Some(root.to_str().unwrap()), DB).await.expect("the catalogue opens");
            rasterizeddb_core::core::shard::raft_snapshot::record_horizons(&root, &catalog).unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let tls = TlsConfig { mode: TlsMode::Disable, cert_path: None, key_path: None };
            let auth =
                AuthConfig { method: AuthMethod::Trust, bootstrap_user: "rasterized".to_string(), bootstrap_password: None };
            let served = catalog.clone();
            tokio::spawn(async move {
                let _ = start_pgwire_on_listener(served, listener, tls, auth, ConnectionLimits::default()).await;
            });
            (catalog, port)
        });
        let (catalog, port) = runtime.block_on(opened).unwrap();
        let machine = ShardMachine::new(catalog.clone(), id, 1000).unwrap();
        // The server's start writes its catalogues; a session after it.
        let mut node = Node { id, dir: dir.to_path_buf(), runtime: Some(runtime), catalog: Some(catalog), machine: Some(machine), port };
        node.client().ok("SELECT 1");
        node
    }

    fn client(&mut self) -> Client {
        Client::connect(self.port, DB)
    }

    fn db(&self) -> Arc<Database> {
        self.catalog.as_ref().unwrap().get(DB).unwrap()
    }

    fn wait<T: Send + 'static>(&self, work: impl std::future::Future<Output = T> + Send + 'static) -> T {
        let runtime = self.runtime.as_ref().unwrap();
        runtime.block_on(runtime.spawn(work)).unwrap()
    }

    fn apply(&mut self, index: u64, entry: &[u8]) -> Result<(), String> {
        let (mut machine, entry) = (self.machine.take().unwrap(), entry.to_vec());
        let (machine, done) = self.wait(async move {
            let done = machine.apply(index, &entry);
            (machine, done)
        });
        self.machine = Some(machine);
        done
    }

    /// Stopped with nothing said to it, and opened again.
    fn restart(self) -> Node {
        let (id, dir) = (self.id, self.dir.clone());
        drop(self);
        Node::open(id, &dir)
    }

    fn end(&mut self) {
        self.machine = None;
        self.catalog = None;
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_timeout(Duration::from_secs(10));
        }
        rasterizeddb_core::core::wal::remove_for(self.dir.to_str().unwrap());
    }

    fn move_rows(&self, table: &str) {
        let (db, table) = (self.db(), table.to_string());
        // (One that meets a writer leaves the rows for another time.)
        let _ = self.wait(async move { named::move_now(&db, &table).await });
    }

    fn merge(&self, table: &str) {
        let of = self.db().table_for_tests(table).unwrap();
        self.wait(async move { named::merge_now(&of).await }).unwrap();
    }

    /// The table's rows, by their digests.
    fn rows(&self, table: &str) -> Vec<[u8; 16]> {
        let db = self.db();
        let of = db.table_for_tests(table).unwrap_or_else(|| panic!("node {} has no {table}", self.id));
        self.wait(async move {
            let tx = db.transactions.begin();
            let all = named::digests(&of, tx).await.unwrap();
            db.transactions.commit(tx);
            all
        })
    }

    /// The table's rows as a client reads them, in no order.
    fn read(&mut self, table: &str) -> Vec<Vec<Option<String>>> {
        let mut rows = self.client().ok(&format!("SELECT * FROM {table}")).rows;
        rows.sort();
        rows
    }

    /// What this member's own sessions have for a log since the last time.
    fn recorded(&self) -> Option<Vec<u8>> {
        let db = self.db();
        let open = capture::open_transactions(db.id);
        let first = open.iter().map(|(tx, _, _)| *tx).min()?;
        let members: Vec<_> = open.iter().map(|(tx, _, _)| (*tx, db.transactions.outcome(*tx) != TxOutcome::Aborted)).collect();
        let ops = capture::take_family(db.id, &members);
        (!ops.is_empty()).then(|| self.entry(db.transactions.top_level(first), ops))
    }

    fn entry(&self, origin_tx: u64, ops: Vec<Op>) -> Vec<u8> {
        capture::encode(&Command { origin_node: self.id, origin_tx, database: DB.to_string(), ops, cert: None, clock: 0 })
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.end();
    }
}

/// A leader, its followers and their log.
struct Group {
    nodes: Vec<Node>,
    log: Vec<Vec<u8>>,
    _dir: tempfile::TempDir,
}

impl Group {
    fn of(members: u64) -> Group {
        let dir = tempfile::tempdir().unwrap();
        let nodes: Vec<Node> = (1..=members).map(|id| Node::open(id, &dir.path().join(format!("n{id}")))).collect();
        capture::activate();
        for node in &nodes {
            // (Of its start.)
            node.recorded();
        }
        Group { nodes, log: Vec::new(), _dir: dir }
    }

    /// `sql` on the leader, whose entry goes to every follower.
    fn run(&mut self, sql: &str) {
        self.nodes[0].client().ok(sql);
        self.pass_on(sql);
    }

    fn pass_on(&mut self, what: &str) {
        let Some(entry) = self.nodes[0].recorded() else { return };
        self.log.push(entry);
        self.catch_up(what);
    }

    fn catch_up(&mut self, what: &str) {
        let index = self.log.len() as u64;
        for node in &mut self.nodes[1..] {
            node.apply(index, &self.log[index as usize - 1]).unwrap_or_else(|e| panic!("node {}: {what}: {e}", node.id));
        }
    }

    fn agree(&mut self, table: &str, when: &str) {
        let digests = self.nodes[0].rows(table);
        let rows = self.nodes[0].read(table);
        assert_eq!(digests.len(), rows.len(), "{when}: the leader's own");
        for node in &mut self.nodes[1..] {
            let id = node.id;
            assert!(node.read(table) == rows, "{when}: node {id} reads other rows of {table}");
            assert!(node.rows(table) == digests, "{when}: node {id} digests the rows of {table} otherwise");
        }
    }
}

/// Whether `op` is of a user's table.
fn of_a_table(entry: &(u64, Vec<String>, Vec<Op>)) -> bool {
    entry.1.iter().any(|t| !t.starts_with("__"))
}

/// Statements of every kind, some in blocks and undone to a savepoint, on a
/// table with many equal rows; each member moves its rows and merges its row
/// groups when it likes, also while it applies; a follower takes an entry
/// twice, or is stopped after one and opened again.
#[test]
fn members_have_the_same_rows_wherever_each_keeps_them() {
    for seed in [3, 11] {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ seed);
        let mut group = Group::of(3);
        group.run("CREATE TABLE k (a INT NOT NULL, b TEXT, c NUMERIC(10,2), d DOUBLE PRECISION) USING column_only");
        let mut wide = false;
        for step in 0..70 {
            let (n, m) = (rng.below(12), 2 + rng.below(9));
            let insert = format!(
                "INSERT INTO k (a, b, c, d) SELECT i % 40, CASE WHEN i % 5 = 0 THEN NULL ELSE 'b' || i % 3 END, i % 7, i % 2 \
                 FROM generate_series(1, {}) i",
                50 + rng.below(400)
            );
            let update = format!("UPDATE k SET b = b || 'x', c = c + 1 WHERE a % {m} = 1 AND a < {}", 10 + n);
            let delete = format!("DELETE FROM k WHERE a % {m} = 0 AND a > {n}");
            let sql = match rng.below(12) {
                0..=3 => insert,
                4..=5 => update,
                6..=7 => delete,
                // Rows written and gone in one entry, and some undone.
                8 => format!("BEGIN; {insert}; {update}; SAVEPOINT s; {delete}; {insert}; ROLLBACK TO SAVEPOINT s; {delete}; COMMIT"),
                9 => format!("BEGIN; {delete}; {insert}; ROLLBACK"),
                10 => format!("BEGIN; SELECT * FROM k WHERE a = {n} FOR UPDATE; {update}; COMMIT"),
                _ if !wide && step > 20 => {
                    wide = true;
                    format!("BEGIN; {insert}; {update}; ALTER TABLE k ADD COLUMN e INT; UPDATE k SET e = a WHERE a < {n}; COMMIT")
                }
                _ if rng.below(4) == 0 => "TRUNCATE k".to_string(),
                _ => insert,
            };
            // A member's own moves, beside the entry it applies.
            let stop = std::sync::Arc::new(AtomicBool::new(false));
            let beside: Vec<_> = [1, 2]
                .into_iter()
                .filter(|_| rng.below(3) == 0)
                .map(|i| {
                    let (db, stop) = (group.nodes[i].db(), stop.clone());
                    group.nodes[i].runtime.as_ref().unwrap().spawn(async move {
                        while !stop.load(Ordering::Acquire) {
                            let _ = named::move_now(&db, "k").await;
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                    })
                })
                .collect();
            group.run(&sql);
            stop.store(true, Ordering::Release);
            for moves in beside {
                group.nodes[0].runtime.as_ref().unwrap().block_on(moves).unwrap();
            }
            for i in 0..3 {
                match rng.below(5) {
                    0 | 1 => group.nodes[i].move_rows("k"),
                    2 => group.nodes[i].merge("k"),
                    _ => {}
                }
            }
            let index = group.log.len() as u64;
            match rng.below(8) {
                0 => {
                    let last = group.log[index as usize - 1].clone();
                    group.nodes[1].apply(index, &last).unwrap();
                }
                1 => {
                    let node = group.nodes.remove(2).restart();
                    group.nodes.push(node);
                    // It is told again what it has.
                    for index in index.saturating_sub(3).max(1)..=index {
                        let entry = group.log[index as usize - 1].clone();
                        group.nodes[2].apply(index, &entry).unwrap();
                    }
                }
                _ => {}
            }
            if step % 5 == 4 {
                group.agree("k", &format!("seed {seed}, step {step}, {sql}"));
            }
        }
        group.agree("k", &format!("seed {seed}, the end"));
        for node in &group.nodes {
            let sent: Vec<_> = capture::open_transactions(node.db().id).into_iter().filter(of_a_table).collect();
            assert!(sent.is_empty(), "node {} would send its own moves: {sent:?}", node.id);
        }
    }
}

/// A row of every type is named alike from the row files and from a row
/// group, and found on a member that keeps it in the other.
#[test]
fn a_row_of_every_type_is_found_where_a_member_keeps_it() {
    let mut group = Group::of(3);
    for (i, (ty, values)) in [
        ("SMALLINT", "1), (-2"),
        ("INT", "1), (-2147483648"),
        ("BIGINT", "1), (-9223372036854775808"),
        ("REAL", "1.5), ('-0'), ('0'), ('NaN'"),
        ("DOUBLE PRECISION", "1.5), ('-0'), ('0'), ('Infinity'"),
        ("NUMERIC", "1.5), (1.50), (100"),
        ("NUMERIC(12,2)", "1.5), (-3"),
        ("BOOLEAN", "true), (false"),
        ("TEXT", "'a'), (''), ('a '), (E'a\\n'"),
        ("VARCHAR(5)", "'a'), ('a '"),
        ("CHAR(5)", "'a'), ('b'), (E'a\\n'"),
        ("DATE", "'2026-01-01'), ('infinity'"),
        ("TIME", "'10:00'), ('10:00:00.5'"),
        ("TIMETZ", "'10:00+02'), ('10:00+01'"),
        ("TIMESTAMP", "'2026-01-01 1:2:3.456789'), ('-infinity'"),
        ("TIMESTAMPTZ", "'2026-01-01 1:2:3+02'), ('2026-01-01 1:2:3+01'"),
        ("INTERVAL", "'1 mon 2 days'), ('30 days'), ('1 mon'"),
        ("UUID", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'), ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12'"),
        ("BYTEA", "'\\x00ff'), (''"),
        ("JSON", "'{\"a\": 1}'), ('{\"a\":1}'"),
        ("JSONB", "'{\"a\": 1}'), ('[]'"),
        ("INT[]", "'{1,2}'), ('{}'), ('{1,NULL}'"),
        ("TEXT[]", "'{a,NULL}'), ('{}'"),
        ("INET", "'10.0.0.1'), ('10.0.0.2'"),
        ("CIDR", "'10.0.0.0/8'), ('10.0.0.0/16'"),
        ("POINT", "'(1,2)'), ('(2,1)'"),
        ("INT4RANGE", "'[1,3)'), ('empty'"),
        ("BIT(3)", "'101'), ('100'"),
        ("OID", "1), (2"),
    ]
    .into_iter()
    .enumerate()
    {
        let t = format!("ty{i}");
        group.run(&format!("CREATE TABLE {t} (id INT, v {ty}) USING column_only"));
        let kinds = values.matches("), (").count() + 2;
        // Each value six times, under two ids.
        let fill = |ids: [u8; 3]| {
            let rows = ids.map(|id| format!("({id}, {}), ({id}, NULL)", values.replace("), (", &format!("), ({id}, "))));
            format!("INSERT INTO {t} VALUES {}", rows.join(", "))
        };
        group.run(&fill([1, 0, 1]));
        // The leader in row groups, the second half in the row files; one
        // follower in one group, one in none.
        group.nodes[0].move_rows(&t);
        group.run(&fill([0, 1, 0]));
        group.nodes[1].move_rows(&t);
        group.agree(&t, ty);
        let before = group.nodes[0].rows(&t).len();
        assert_eq!(before, 6 * kinds, "{ty}");
        // Half of them, and one of the two halves of the rest changed.
        group.run(&format!("DELETE FROM {t} WHERE id = 1"));
        group.agree(&t, &format!("{ty} after a DELETE"));
        group.run(&format!("UPDATE {t} SET id = 7 WHERE v IS NOT NULL"));
        group.nodes[2].move_rows(&t);
        group.nodes[1].merge(&t);
        group.agree(&t, &format!("{ty} after an UPDATE"));
        assert_eq!(group.nodes[1].rows(&t).len(), before / 2, "{ty}");
        // Equal rows: as many go everywhere, and one member has them in
        // another place than the next.
        group.run(&format!("UPDATE {t} SET v = NULL"));
        group.run(&format!("DELETE FROM {t} WHERE id = 7"));
        group.agree(&t, &format!("{ty}, all NULL"));
    }
}

/// The leader stops in the middle of an UPDATE: one that was not proposed is
/// nowhere, and one whose entry the group kept is on every member, the old
/// leader too, whose own transaction is gone. Another member leads on.
#[test]
fn a_leader_that_goes_in_the_middle_of_an_update() {
    let mut group = Group::of(3);
    group.run("CREATE TABLE g (a INT, b INT) USING column_only");
    group.run("INSERT INTO g SELECT i % 50, 0 FROM generate_series(1, 5000) i");
    group.nodes[0].move_rows("g");
    // Not proposed: undone when the leader is opened again.
    let mut session = group.nodes[0].client();
    session.ok("BEGIN");
    session.ok("UPDATE g SET b = 1 WHERE a < 10");
    drop(session);
    let old = group.nodes.remove(0).restart();
    old.recorded();
    group.nodes.insert(0, old);
    group.agree("g", "an UPDATE that was not proposed");
    // Proposed, and its session told that nobody knows: rolled back there.
    let mut session = group.nodes[0].client();
    session.ok("BEGIN");
    session.ok("UPDATE g SET b = 2 WHERE a < 10");
    let db = group.nodes[0].db();
    let open = capture::open_transactions(db.id);
    let members: Vec<_> = open.iter().map(|(tx, _, _)| (*tx, true)).collect();
    let entry = group.nodes[0].entry(db.transactions.top_level(open[0].0), capture::ops_of(db.id, &members));
    session.ok("ROLLBACK");
    drop(session);
    group.log.push(entry.clone());
    let index = group.log.len() as u64;
    group.nodes[0].apply(index, &entry).unwrap();
    group.catch_up("an UPDATE whose leader is gone");
    group.agree("g", "an UPDATE whose leader is gone");
    assert_eq!(group.nodes[0].client().ok("SELECT count(*) FROM g WHERE b = 2").rows, [[Some("1000".to_string())]]);
    // The next leader keeps its rows where the old one does not.
    group.nodes[1].client().ok("DELETE FROM g WHERE b = 2 OR a = 49");
    let entry = group.nodes[1].recorded().unwrap();
    let index = index + 1;
    group.nodes[0].apply(index, &entry).unwrap();
    group.nodes[2].apply(index, &entry).unwrap();
    group.agree("g", "under the next leader");
    assert_eq!(group.nodes[2].rows("g").len(), 3900);
}

/// A row that an entry deletes and a member does not have ends that member's
/// part in the group, and the entry leaves nothing behind there.
#[test]
fn a_row_that_is_not_there_is_said() {
    let mut group = Group::of(2);
    group.run("CREATE TABLE n (a INT, b TEXT) USING column_only");
    group.run("INSERT INTO n SELECT i, 'x' FROM generate_series(1, 100) i");
    let had = group.nodes[1].rows("n");
    let row = |digest| Op::DeleteRows { table: "n".to_string(), rows: vec![digest], bounds: Vec::new() };
    let entry = group.nodes[0].entry(u64::MAX - 1, vec![row(had[0]), row([7; 16])]);
    let index = group.log.len() as u64 + 1;
    let e = group.nodes[1].apply(index, &entry).unwrap_err();
    assert!(e.contains("the replica diverged"), "{e}");
    assert!(group.nodes[1].rows("n") == had, "half an entry is here");
    // The same index, with a row it has twice over as often as it has it.
    let entry = group.nodes[0].entry(u64::MAX - 1, vec![row(had[0]), row(had[0])]);
    assert!(group.nodes[1].apply(index, &entry).is_err(), "one row went for two");
    let entry = group.nodes[0].entry(u64::MAX - 1, vec![row(had[0])]);
    group.nodes[1].apply(index, &entry).unwrap();
    assert_eq!(group.nodes[1].rows("n").len(), 99);
}

/// A schema change that gives the rows there are a value, one noted for all
/// or one computed for each, is made by every member for itself, and rows are
/// named alike after it. An entry that fails behind one leaves the table as
/// it was, and so can be applied again.
#[test]
fn rows_given_a_value_by_a_schema_change_are_named_alike() {
    let mut group = Group::of(3);
    group.run("CREATE TABLE v (a INT, b INT) USING column_only");
    group.run("INSERT INTO v SELECT i, i % 7 FROM generate_series(1, 3000) i");
    group.nodes[0].move_rows("v");
    group.nodes[1].move_rows("v");
    for (sql, gone) in [
        ("ALTER TABLE v ADD COLUMN c INT DEFAULT 5", "DELETE FROM v WHERE a <= 100"),
        ("ALTER TABLE v ADD COLUMN d INT GENERATED ALWAYS AS (a * 2) STORED", "DELETE FROM v WHERE d BETWEEN 300 AND 400"),
        ("ALTER TABLE v ALTER COLUMN b TYPE BIGINT USING b + 1", "UPDATE v SET c = 6 WHERE b = 1"),
        ("ALTER TABLE v ADD COLUMN e TEXT NOT NULL DEFAULT 'x'", "UPDATE v SET e = 'y' WHERE a % 100 = 0"),
    ] {
        group.run(sql);
        group.agree("v", sql);
        group.run("INSERT INTO v (a, b) SELECT i, 1 FROM generate_series(5001, 5050) i");
        group.run(gone);
        group.agree("v", gone);
        group.nodes[2].move_rows("v");
    }

    let before = group.nodes[1].read("v");
    let alter = || Op::Ddl { sql: "ALTER TABLE v ADD COLUMN f INT DEFAULT 9".to_string() };
    let missing = Op::DeleteRows { table: "v".to_string(), rows: vec![[7; 16]], bounds: Vec::new() };
    let entry = group.nodes[0].entry(u64::MAX - 1, vec![alter(), missing]);
    let index = group.log.len() as u64 + 1;
    let e = group.nodes[1].apply(index, &entry).unwrap_err();
    assert!(e.contains("the replica diverged"), "{e}");
    assert!(group.nodes[1].read("v") == before, "the schema change of an entry that failed is here");
    let node = group.nodes.remove(1).restart();
    group.nodes.insert(1, node);
    assert!(group.nodes[1].read("v") == before, "it came back at a restart");
    group.run("ALTER TABLE v ADD COLUMN f INT DEFAULT 9");
    group.run("DELETE FROM v WHERE f = 9 AND a > 2900");
    group.agree("v", "the same change again");

    // Into row files and on: its rows are named by every column then.
    group.run("ALTER TABLE v SET ACCESS METHOD heap");
    group.agree("v", "a row table");
}

/// A member copied from the leader while the leader moves its rows and
/// changes them has each row once, and goes on from there.
#[cfg(feature = "db_branching")]
#[test]
fn a_member_joins_by_snapshot_while_rows_are_moved() {
    use rasterizeddb_core::core::shard::raft_snapshot;
    let mut group = Group::of(2);
    group.run("CREATE TABLE s (a INT, b INT) USING column_only");
    group.run("INSERT INTO s SELECT i % 100, 0 FROM generate_series(1, 20000) i");
    let stop = std::sync::Arc::new(AtomicBool::new(false));
    let moves = {
        let (db, stop) = (group.nodes[0].db(), stop.clone());
        group.nodes[0].runtime.as_ref().unwrap().spawn(async move {
            while !stop.load(Ordering::Acquire) {
                let _ = named::move_now(&db, "s").await;
                if let Some(table) = db.table_for_tests("s") {
                    let _ = named::merge_now(&table).await;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
    };
    // The copy says that it is as of `at`, and has some of what came after.
    let at = group.log.len() as u64;
    let catalog = group.nodes[0].catalog.clone().unwrap();
    let copying = group.nodes[0].runtime.as_ref().unwrap().spawn(async move { raft_snapshot::build(&catalog, 1, at, Vec::new()).await });
    for i in 0..12 {
        group.run(&format!("UPDATE s SET b = b + 1 WHERE a % 12 = {i}"));
        group.run(&format!("DELETE FROM s WHERE a = {}", 99 - i));
        group.run(&format!("INSERT INTO s SELECT {i}, -1 FROM generate_series(1, 200)"));
    }
    let data = group.nodes[0].runtime.as_ref().unwrap().block_on(copying).unwrap().unwrap();
    stop.store(true, Ordering::Release);
    group.nodes[0].runtime.as_ref().unwrap().block_on(moves).unwrap();
    let root = group.nodes[0].dir.with_file_name("n3");
    std::fs::create_dir_all(&root).unwrap();
    let ask: raft_snapshot::ChunkFetcher =
        std::sync::Arc::new(|_, request| Box::pin(async move { Ok(raft_snapshot::serve_chunk(&request)) }));
    group.nodes[0].runtime.as_ref().unwrap().block_on(raft_snapshot::fetch(&root, 1, &data, ask)).unwrap();
    raft_snapshot::record_install(&root, at, &data).unwrap();
    let mut joined = Node::open(3, &root);
    for (i, entry) in group.log.iter().enumerate().skip(at as usize) {
        joined.apply(i as u64 + 1, entry).unwrap_or_else(|e| panic!("entry {}: {e}", i + 1));
    }
    group.nodes.push(joined);
    group.agree("s", "after the snapshot");
    group.run("DELETE FROM s WHERE b = 1");
    group.agree("s", "going on");
}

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

/// One entry gives a key up and takes it again, more than once, and rows
/// exchange their keys: a member has the leader's rows after it. The values
/// are PostgreSQL's.
#[test]
fn a_key_is_given_up_and_taken_again_in_one_entry() {
    let mut group = Group::of(3);
    group.run("CREATE TABLE u (a INT PRIMARY KEY, b TEXT UNIQUE, c NUMERIC) USING column_only");
    group.run("INSERT INTO u SELECT i, 'b' || i, i % 7 FROM generate_series(1, 3000) i");
    group.nodes[0].move_rows("u");
    group.nodes[1].move_rows("u");
    for (step, sql) in [
        "BEGIN; INSERT INTO u VALUES (9001, 'n', 1); DELETE FROM u WHERE a = 9001; INSERT INTO u VALUES (9001, 'n', 2); COMMIT",
        "BEGIN; DELETE FROM u WHERE a = 5; INSERT INTO u VALUES (5, 'x', 1); DELETE FROM u WHERE a = 5; INSERT INTO u VALUES (5, 'b5', 1.50); \
         COMMIT",
        "BEGIN; UPDATE u SET a = -1 WHERE a = 7; UPDATE u SET a = 7 WHERE a = 8; UPDATE u SET a = 8 WHERE a = -1; COMMIT",
        "BEGIN; UPDATE u SET b = 'tmp' WHERE a = 11; UPDATE u SET b = 'b11' WHERE a = 12; UPDATE u SET b = 'b12' WHERE a = 11; COMMIT",
        "BEGIN; SELECT * FROM u WHERE a < 50 FOR UPDATE; UPDATE u SET a = a WHERE a < 40; COMMIT",
        "UPDATE u SET a = a + 10000 WHERE a <= 1000",
        "BEGIN; DELETE FROM u WHERE a = 2000; SAVEPOINT s; INSERT INTO u VALUES (2000, 'gone', 0); ROLLBACK TO SAVEPOINT s; \
         INSERT INTO u VALUES (2000, 'kept', 0); COMMIT",
        "BEGIN; DELETE FROM u WHERE a = 2020; INSERT INTO u VALUES (2020, 'p', 0); ALTER TABLE u ADD COLUMN d INT; \
         DELETE FROM u WHERE a = 2020; INSERT INTO u VALUES (2020, 'q', 0, 4); COMMIT",
        "INSERT INTO u VALUES (2020, 'z', 0, 1), (3500, 'z2', 0, 1) ON CONFLICT (a) DO UPDATE SET b = excluded.b, d = 9",
    ]
    .into_iter()
    .enumerate()
    {
        group.run(sql);
        group.agree("u", sql);
        // A member that stops behind the entry is told it again.
        let node = group.nodes.remove(2).restart();
        group.nodes.push(node);
        let index = group.log.len() as u64;
        let last = group.log[index as usize - 1].clone();
        group.nodes[2].apply(index, &last).unwrap();
        group.nodes[step % 3].move_rows("u");
        group.agree("u", &format!("{sql}, again"));
    }
    for node in &mut group.nodes {
        let mut client = node.client();
        let text = |rows: Vec<Vec<Option<String>>>| -> Vec<String> {
            rows.into_iter().map(|r| r.into_iter().map(|v| v.unwrap_or_default()).collect::<Vec<_>>().join("|")).collect()
        };
        assert_eq!(text(client.ok("SELECT count(*), sum(a), sum(c), count(DISTINCT b) FROM u").rows), ["3002|14514001|8987.50|3002"]);
        let some = "SELECT * FROM u WHERE a IN (9001, 10005, 10007, 10008, 10011, 10012, 2000, 2020, 3500) ORDER BY a";
        assert_eq!(
            text(client.ok(some).rows),
            [
                "2000|kept|0|", "2020|z|0|9", "3500|z2|0|1", "9001|n|2|", "10005|b5|1.50|", "10007|b8|1|", "10008|b7|0|", "10011|b12|4|",
                "10012|b11|5|",
            ]
        );
        // Each member knows the keys it has: the next leader refuses them.
        for twice in ["INSERT INTO u VALUES (2020, 'other', 0, 1)", "UPDATE u SET b = 'q2', a = 2021 WHERE a = 2020"] {
            assert_eq!(client.simple(twice).unwrap_err().code, "23505", "{twice}");
        }
    }
}

/// Entries that take keys from their own rows, on members that move their
/// rows meanwhile, are stopped after an entry, or are told one twice.
#[test]
fn members_with_keys_agree_wherever_each_keeps_its_rows() {
    for seed in [5, 17] {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ seed);
        let mut group = Group::of(3);
        // (`b` is `a` or `-a - 1` in every row.)
        group.run("CREATE TABLE k (a INT PRIMARY KEY, b INT, c TEXT, UNIQUE (b)) USING column_only");
        for step in 0..60 {
            let (from, m, x, y) = (rng.below(400), 2 + rng.below(9), rng.below(400), 400 + rng.below(400));
            let insert = |tag: &str| {
                format!(
                    "INSERT INTO k SELECT i, i, '{tag}{step}' FROM generate_series({from}, {}) i ON CONFLICT DO NOTHING",
                    from + 300
                )
            };
            let delete = format!("DELETE FROM k WHERE a % {m} = 0");
            let turn = format!("UPDATE k SET b = -b - 1 WHERE a % {m} = 1");
            let sql = match rng.below(8) {
                0 | 1 => insert("i"),
                2 => delete,
                3 => turn,
                4 => format!("BEGIN; {delete}; {}; {turn}; {delete}; {}; COMMIT", insert("p"), insert("q")),
                5 => format!(
                    "BEGIN; UPDATE k SET a = -1, b = 2000000000 WHERE a = {x}; UPDATE k SET a = {x}, b = {x} WHERE a = {y}; \
                     UPDATE k SET a = {y}, b = {y} WHERE a = -1; COMMIT"
                ),
                6 => format!("BEGIN; {turn}; SAVEPOINT s; {delete}; {}; ROLLBACK TO SAVEPOINT s; {turn}; COMMIT", insert("s")),
                _ => format!("BEGIN; SELECT * FROM k WHERE a > {x} FOR UPDATE; {delete}; {}; COMMIT", insert("l")),
            };
            let stop = std::sync::Arc::new(AtomicBool::new(false));
            let beside: Vec<_> = [1, 2]
                .into_iter()
                .filter(|_| rng.below(2) == 0)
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
            if rng.below(6) == 0 {
                let node = group.nodes.remove(2).restart();
                group.nodes.push(node);
                let index = group.log.len() as u64;
                let last = group.log[index as usize - 1].clone();
                group.nodes[2].apply(index, &last).unwrap();
            }
            if step % 5 == 4 {
                group.agree("k", &format!("seed {seed}, step {step}, {sql}"));
                let counted = "SELECT count(*) - count(DISTINCT a), count(*) - count(DISTINCT b) FROM k";
                let zero = Some("0".to_string());
                assert_eq!(group.nodes[1].client().ok(counted).rows, [[zero.clone(), zero]], "seed {seed}, step {step}");
            }
        }
        group.agree("k", &format!("seed {seed}, the end"));
    }
}

/// A row of every type that can be a key is changed twice in one entry, and
/// changed back: what the entry wrote and what it deleted are told to be one
/// row.
#[test]
fn a_row_an_entry_writes_and_deletes_is_told_by_every_type() {
    let mut group = Group::of(2);
    for (i, (ty, one, two)) in [
        ("SMALLINT", "1", "-2"),
        ("INT", "1", "2"),
        ("BIGINT", "1", "-9223372036854775808"),
        ("REAL", "1.5", "'-0'"),
        ("DOUBLE PRECISION", "1.5", "'Infinity'"),
        ("NUMERIC", "1.50", "100"),
        ("NUMERIC(12,2)", "1.5", "-3"),
        ("NUMERIC", "12345678901234567890123456789012345678901234567890.5", "1e60"),
        ("BOOLEAN", "true", "false"),
        ("TEXT", "''", "'a '"),
        ("VARCHAR(5)", "'a '", "'b'"),
        ("CHAR(5)", "'a'", "'b'"),
        ("DATE", "'2026-01-01'", "'infinity'"),
        ("TIME", "'10:00'", "'10:00:00.5'"),
        ("TIMETZ", "'10:00+02'", "'10:00+01'"),
        ("TIMESTAMP", "'2026-01-01 1:2:3.456789'", "'-infinity'"),
        ("TIMESTAMPTZ", "'2026-01-01 1:2:3+02'", "'2026-01-01 1:2:3+01'"),
        ("INTERVAL", "'1 mon 2 days'", "'1 mon'"),
        ("UUID", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12'"),
        ("BYTEA", "'\\x00ff'", "''"),
        ("JSONB", "'{\"a\": 1.0}'", "'[]'"),
        ("INT[]", "'{1,2}'", "'{1,NULL}'"),
        ("INET", "'10.0.0.1'", "'10.0.0.2'"),
        ("INT4RANGE", "'[1,3)'", "'empty'"),
        ("BIT(3)", "'101'", "'100'"),
    ]
    .into_iter()
    .enumerate()
    {
        let t = format!("w{i}");
        group.run(&format!("CREATE TABLE {t} (v {ty}, n INT, UNIQUE (v)) USING column_only"));
        group.run(&format!("INSERT INTO {t} VALUES ({one}, 1), (NULL, 2)"));
        group.nodes[i % 2].move_rows(&t);
        let other = format!("UPDATE {t} SET v = {two} WHERE n = 1");
        let back = format!("UPDATE {t} SET v = {one} WHERE n = 1");
        group.run(&format!("BEGIN; {other}; {back}; {other}; {back}; DELETE FROM {t} WHERE n = 2; INSERT INTO {t} VALUES ({two}, 3); COMMIT"));
        group.agree(&t, ty);
        assert_eq!(group.nodes[1].rows(&t).len(), 2, "{ty}");
        group.run(&format!("BEGIN; DELETE FROM {t}; INSERT INTO {t} VALUES ({two}, 4), ({one}, 5); COMMIT"));
        group.agree(&t, &format!("{ty}, exchanged"));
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
        ("ALTER TABLE v ALTER COLUMN d SET EXPRESSION AS (a * 3)", "DELETE FROM v WHERE d BETWEEN 900 AND 1000"),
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

/// A schema change in one transaction with changes of the rows: a member,
/// whose rows may wait where the leader's do not, makes it as the entry's own
/// transaction and goes on.
#[test]
fn a_schema_change_behind_changes_of_waiting_rows() {
    let mut group = Group::of(3);
    for (n, alter) in [
        "ALTER TABLE w ADD COLUMN c INT",
        "ALTER TABLE w ALTER COLUMN b DROP NOT NULL",
        "ALTER TABLE w ADD COLUMN c INT DEFAULT 5",
        "ALTER TABLE w ALTER COLUMN b TYPE BIGINT USING b * 2",
        "ALTER TABLE w ALTER COLUMN b TYPE TEXT",
    ]
    .into_iter()
    .enumerate()
    {
        let table = format!("w{n}");
        let alter = alter.replace(" w ", &format!(" {table} "));
        group.run(&format!("CREATE TABLE {table} (a INT, b INT NOT NULL) USING column_only"));
        group.run(&format!("INSERT INTO {table} SELECT i, i FROM generate_series(1, 200) i"));
        // Each keeps them elsewhere.
        group.nodes[2].move_rows(&table);
        let mut client = group.nodes[0].client();
        for sql in [
            "BEGIN",
            &format!("DELETE FROM {table} WHERE a <= 10"),
            &format!("UPDATE {table} SET b = 0 WHERE a = 20"),
            &format!("INSERT INTO {table} (a, b) VALUES (1000, 1)"),
            &alter,
            &format!("INSERT INTO {table} (a, b) VALUES (1001, 2)"),
            &format!("DELETE FROM {table} WHERE a = 30"),
            "COMMIT",
        ] {
            client.ok(sql);
        }
        group.pass_on(&alter);
        group.agree(&table, &alter);
        assert_eq!(group.nodes[1].rows(&table).len(), 191, "{alter}");
        group.run(&format!("DELETE FROM {table} WHERE a BETWEEN 40 AND 60"));
        group.agree(&table, &alter);
    }
}

/// How many dead rows a member's row files keep is its own affair: a change
/// the leader takes on an emptied table is taken by every member.
#[test]
fn a_schema_change_of_an_emptied_table_does_not_ask_for_dead_rows() {
    let mut group = Group::of(2);
    for (n, (alter, column)) in [
        ("ALTER TABLE x ADD COLUMN u UUID DEFAULT gen_random_uuid()", "u"),
        ("ALTER TABLE x ALTER COLUMN b TYPE BIGINT", "b"),
    ]
    .into_iter()
    .enumerate()
    {
        for full in [true, false] {
            let table = format!("x{n}{full}");
            let alter = alter.replace(" x ", &format!(" {table} "));
            group.run(&format!("CREATE TABLE {table} (a INT, b INT) USING column_only"));
            group.run(&format!("INSERT INTO {table} SELECT i, i FROM generate_series(1, 10) i"));
            group.run(&format!("DELETE FROM {table}"));
            if full {
                group.run(&format!("VACUUM FULL {table}"));
            }
            group.run(&alter);
            group.run(&format!("INSERT INTO {table} (a, {column}) VALUES (1, NULL)"));
            group.agree(&table, &alter);
        }
    }
}

/// What the clock or a random call gives the rows there are is the leader's
/// on every member, of a row table too, or the change is refused.
#[test]
fn a_default_of_the_clock_is_one_instant_on_every_member() {
    let mut group = Group::of(2);
    for (n, kind) in ["", " USING column_only"].into_iter().enumerate() {
        let table = format!("c{n}");
        group.run(&format!("CREATE TABLE {table} (a INT){kind}"));
        group.run(&format!("INSERT INTO {table} SELECT i FROM generate_series(1, 5) i"));
        std::thread::sleep(Duration::from_millis(20));
        for alter in [
            "ADD COLUMN t TIMESTAMPTZ DEFAULT now()",
            "ADD COLUMN u TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP",
            "ALTER COLUMN u TYPE TEXT USING now()::text",
        ] {
            group.run(&format!("ALTER TABLE {table} {alter}"));
            let rows = group.nodes[0].read(&table);
            assert!(rows.iter().all(|row| row.last().unwrap().is_some()), "{alter}{kind}: {rows:?}");
            assert!(group.nodes[1].read(&table) == rows, "{alter}{kind}");
        }
        for alter in ["ADD COLUMN r FLOAT8 DEFAULT random()", "ALTER COLUMN a TYPE FLOAT8 USING random()"] {
            let e = group.nodes[0].client().simple(&format!("ALTER TABLE {table} {alter}")).unwrap_err();
            assert_eq!(e.code, "0A000", "{alter}{kind}: {e}");
        }
        group.run(&format!("INSERT INTO {table} (a) VALUES (6)"));
        assert!(group.nodes[1].read(&table) == group.nodes[0].read(&table));
    }
}

/// A row table's schema change goes by the rows there are, on every member:
/// not by the deleted ones a member's files still have, whichever has them.
#[test]
fn rows_that_are_gone_decide_nothing_about_a_row_table() {
    let mut group = Group::of(2);
    for (n, part) in ["", " PARTITION BY HASH (a) PARTITIONS 4"].into_iter().enumerate() {
        for tidy in [0, 1] {
            let table = format!("e{n}{tidy}");
            group.run(&format!("CREATE TABLE {table} (a INT NOT NULL, b INT NOT NULL, d INT NOT NULL, s TEXT){part}"));
            group.run(&format!("INSERT INTO {table} SELECT i, i, i, 'x' FROM generate_series(1, 10) i"));
            group.run(&format!("DELETE FROM {table}"));
            group.nodes[tidy].client().ok(&format!("VACUUM FULL {table}"));
            for alter in [
                "ADD COLUMN c INT NOT NULL",
                "DROP COLUMN d",
                "ALTER COLUMN b DROP NOT NULL",
                "ADD COLUMN e INT",
                "ALTER COLUMN s TYPE INT USING s::int",
                "ALTER COLUMN s SET NOT NULL",
            ] {
                group.run(&format!("ALTER TABLE {table} {alter}"));
            }
            group.run(&format!("INSERT INTO {table} (a, b, c, e, s) VALUES (1, NULL, 3, 4, 5), (2, 3, 4, NULL, 6)"));
            group.run(&format!("UPDATE {table} SET e = 7 WHERE a = 2"));
            let rows = group.nodes[0].read(&table);
            assert_eq!(rows.len(), 2, "{table}: {rows:?}");
            let one = group.nodes[1].client().ok(&format!("SELECT a, b, c, e, s FROM {table} ORDER BY a")).rows;
            let text = |s: &str| Some(s.to_string());
            assert_eq!(one[0], vec![text("1"), None, text("3"), text("4"), text("5")], "{table}");
            assert_eq!(one[1], vec![text("2"), text("3"), text("4"), text("7"), text("6")], "{table}");
            assert!(group.nodes[1].read(&table) == rows, "{table}");
        }
    }
}

/// Columns added to an empty table behind a dropped one are numbered as the
/// leader numbered them: anew for an entry of this release, and after the
/// largest number for one that does not say how it was decided.
#[test]
fn an_added_column_has_the_number_the_leader_gave_it() {
    let mut group = Group::of(2);
    let number = |node: &Node, table: &str| {
        let of = node.db().table_for_tests(table).unwrap();
        of.schema.fields.iter().find(|f| !f.is_deleted && f.name == "c").unwrap().write_order
    };
    for (table, marked) in [("g0", true), ("g1", false)] {
        group.run(&format!("CREATE TABLE {table} (a INT NOT NULL, d INT NOT NULL)"));
        group.run(&format!("ALTER TABLE {table} DROP COLUMN d"));
        let alter = format!("ALTER TABLE {table} ADD COLUMN c INT NOT NULL");
        if marked {
            group.run(&alter);
            assert_eq!(number(&group.nodes[0], table), 1);
            assert_eq!(number(&group.nodes[1], table), 1);
            continue;
        }
        let entry = group.nodes[0].entry(1 << 40, vec![Op::Ddl { sql: alter.clone() }]);
        group.log.push(entry);
        group.catch_up(&alter);
        assert_eq!(number(&group.nodes[1], table), 2);
    }
}

/// What a schema change declares is the same text on every member, whenever
/// each applies it: `'now'` and a time without an offset are read by the
/// leader's session.
#[test]
fn a_declared_constant_is_the_leaders_on_every_member() {
    let mut group = Group::of(2);
    let mut client = group.nodes[0].client();
    client.ok("SET TIME ZONE 'Asia/Tokyo'");
    for sql in [
        "CREATE TABLE q (a INT, m TIMESTAMPTZ DEFAULT 'now', z TIMESTAMPTZ DEFAULT '2026-01-01 09:00', CHECK (z > '2020-01-01 09:00'))",
        "INSERT INTO q (a) VALUES (1)",
        "ALTER TABLE q ADD COLUMN n TIMESTAMPTZ DEFAULT 'now'",
        "ALTER TABLE q ADD COLUMN y TIMESTAMPTZ DEFAULT '2026-01-01 09:00'",
        "ALTER TABLE q ALTER COLUMN z SET DEFAULT 'now'",
        "ALTER TABLE q ADD CONSTRAINT later CHECK (y > '2021-01-01 09:00')",
        "CREATE INDEX q_a ON q (a) WHERE y > '2022-01-01 09:00'",
    ] {
        client.ok(sql);
        std::thread::sleep(Duration::from_millis(20));
        group.pass_on(sql);
    }
    for asked in [
        "SELECT column_name, column_default FROM information_schema.columns WHERE table_name = 'q' ORDER BY 1",
        "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'q'::regclass ORDER BY 1",
        "SELECT indexdef FROM pg_indexes WHERE tablename = 'q' ORDER BY 1",
        "SELECT * FROM q",
    ] {
        let said = group.nodes[0].client().ok(asked).rows;
        assert!(!said.is_empty(), "{asked}");
        assert_eq!(group.nodes[1].client().ok(asked).rows, said, "{asked}");
    }
    let y = group.nodes[1].client().ok("SELECT y = '2026-01-01 00:00+00' FROM q").rows;
    assert_eq!(y, vec![vec![Some("t".to_string())]]);
}

/// A DEFAULT that gives each row a value of its own is refused while there
/// are rows, whatever makes it so, and runs when there are none; one value of
/// a function that reads the clock is the leader's.
#[test]
fn a_default_for_each_row_waits_for_an_empty_table() {
    let mut group = Group::of(2);
    group.run("CREATE SEQUENCE numbers");
    group.run("CREATE FUNCTION drawn() RETURNS FLOAT8 LANGUAGE SQL VOLATILE AS 'SELECT random()'");
    group.run("CREATE FUNCTION began() RETURNS TIMESTAMPTZ LANGUAGE SQL STABLE AS 'SELECT now()'");
    for (n, kind) in ["", " USING column_only"].into_iter().enumerate() {
        let table = format!("v{n}");
        group.run(&format!("CREATE TABLE {table} (a INT){kind}"));
        group.run(&format!("INSERT INTO {table} SELECT i FROM generate_series(1, 5) i"));

        let sql = format!("ALTER TABLE {table} ADD COLUMN t TIMESTAMPTZ DEFAULT began()");
        group.nodes[0].client().ok(&sql);
        std::thread::sleep(Duration::from_millis(20));
        group.pass_on(&sql);
        let rows = group.nodes[0].read(&table);
        assert!(rows.iter().all(|row| row[1].is_some() && row[1] == rows[0][1]), "{kind}: {rows:?}");
        assert!(group.nodes[1].read(&table) == rows, "{kind}");

        let each = ["FLOAT8 DEFAULT random()", "FLOAT8 DEFAULT random_normal()", "FLOAT8 DEFAULT drawn()", "BIGINT DEFAULT nextval('numbers')"];
        for column in each {
            let e = group.nodes[0].client().simple(&format!("ALTER TABLE {table} ADD COLUMN r {column}")).unwrap_err();
            assert_eq!(e.code, "0A000", "{column}{kind}: {e}");
        }
        assert!(group.nodes[0].read(&table) == rows, "{kind}: a refused change left something");
        // (The deleted ones are still in the files.)
        group.run(&format!("DELETE FROM {table}"));
        for (i, column) in each.into_iter().enumerate() {
            group.run(&format!("ALTER TABLE {table} ADD COLUMN r{i} {column}"));
        }
        group.run(&format!("INSERT INTO {table} (a) VALUES (6), (7)"));
        let rows = group.nodes[0].read(&table);
        assert!(rows.len() == 2 && rows.iter().flatten().all(|v| v.is_some()), "{kind}: {rows:?}");
        assert!(group.nodes[1].read(&table) == rows, "{kind}");
    }
}

/// A change of a column's type is of every row there is, one committed after
/// the snapshot of its REPEATABLE READ block among them: the leader refuses
/// it for such a row, or changes that row, as every member does.
#[test]
fn a_block_with_a_snapshot_changes_the_rows_it_does_not_see() {
    let mut group = Group::of(2);
    for (n, part) in ["", " PARTITION BY HASH (a) PARTITIONS 4"].into_iter().enumerate() {
        let table = format!("s{n}");
        group.run(&format!("CREATE TABLE {table} (a INT NOT NULL PRIMARY KEY, t TEXT, i BIGINT CHECK (i > 0)){part}"));
        group.run(&format!("INSERT INTO {table} VALUES (1, 'ab', 1)"));
        let mut client = group.nodes[0].client();
        let mut change = |group: &mut Group, row: &str, alter: &str| {
            client.ok("BEGIN ISOLATION LEVEL REPEATABLE READ");
            client.ok(&format!("SELECT * FROM {table}"));
            group.run(&format!("INSERT INTO {table} VALUES {row}"));
            let sql = format!("ALTER TABLE {table} ALTER COLUMN {alter}");
            let refused = client.simple(&sql).err().map(|e| e.code);
            client.ok(if refused.is_some() { "ROLLBACK" } else { "COMMIT" });
            group.pass_on(&sql);
            refused
        };
        assert_eq!(change(&mut group, "(2, 'abcdef', 2)", "t TYPE VARCHAR(3)").as_deref(), Some("22001"), "{table}");
        assert_eq!(change(&mut group, "(3, 'c   ', 3)", "t TYPE CHAR(8)"), None, "{table}");
        assert_eq!(change(&mut group, "(4, 'd', 4)", "i TYPE NUMERIC(6,2)"), None, "{table}");
        let asked = format!("SELECT a, t, length(t), i FROM {table} ORDER BY a");
        let rows = group.nodes[0].client().ok(&asked).rows;
        assert!(rows.len() == 4 && rows[2][2].as_deref() == Some("1"), "{table}: {rows:?}");
        assert_eq!(group.nodes[1].client().ok(&asked).rows, rows, "{table}");
    }
}

/// The rows a block has deleted are none for its ALTER TABLE, on any member,
/// and are there again after a ROLLBACK.
#[test]
fn rows_a_block_deleted_do_not_fail_its_schema_change() {
    let mut group = Group::of(2);
    group.run("CREATE TABLE most (n INT)");
    group.run("INSERT INTO most VALUES (7)");
    group.run("CREATE FUNCTION over_most(x INT) RETURNS INT LANGUAGE SQL STABLE AS 'SELECT max(n) + x FROM most'");
    for (n, part) in ["", " PARTITION BY HASH (a) PARTITIONS 4"].into_iter().enumerate() {
        let table = format!("o{n}");
        group.run(&format!("CREATE TABLE {table} (a INT NOT NULL PRIMARY KEY, s TEXT){part}"));
        group.run(&format!("INSERT INTO {table} VALUES (1, '1'), (2, 'x')"));
        for (delete, alter) in [
            ("WHERE s = 'x'", "ALTER COLUMN s TYPE INT USING s::int"),
            ("", "ADD COLUMN c INT NOT NULL DEFAULT over_most(2)"),
        ] {
            let block = format!("BEGIN; DELETE FROM {table} {delete}; ALTER TABLE {table} {alter}");
            let before = group.nodes[0].read(&table);
            group.run(&format!("{block}; ROLLBACK"));
            assert_eq!(group.nodes[0].read(&table), before, "{table}: {alter}, rolled back");
            group.run(&format!("{block}; COMMIT"));
            let rows = group.nodes[0].read(&table);
            assert_eq!(rows.len(), usize::from(!delete.is_empty()), "{table}: {alter}");
            assert_eq!(group.nodes[1].read(&table), rows, "{table}: {alter}");
        }
        group.run(&format!("INSERT INTO {table} (a, s) VALUES (5, 6)"));
        let rows = group.nodes[1].read(&table);
        assert_eq!(rows, vec![vec![Some("5".to_string()), Some("6".to_string()), Some("9".to_string())]], "{table}");
    }
}

/// An ALTER TABLE of several changes that fails at a later one leaves none:
/// nobody else is told of the statement.
#[test]
fn a_change_that_fails_after_another_leaves_nothing() {
    let mut group = Group::of(2);
    group.run("CREATE TABLE m (a INT NOT NULL PRIMARY KEY, s TEXT)");
    group.run("INSERT INTO m VALUES (1, 'x')");
    for later in ["ALTER COLUMN s TYPE INT USING s::int", "ADD COLUMN r FLOAT8 DEFAULT random()"] {
        let sql = format!("ALTER TABLE m ADD COLUMN b INT, {later}");
        assert!(group.nodes[0].client().simple(&sql).is_err(), "{later}");
        group.pass_on(&sql);
        assert_eq!(group.nodes[0].read("m")[0].len(), 2, "{later}");
    }
    group.run("ALTER TABLE m ADD COLUMN b INT, ALTER COLUMN s SET DEFAULT 'y'");
    group.run("INSERT INTO m (a, b) VALUES (2, 3)");
    let rows = group.nodes[0].read("m");
    assert_eq!(rows[1], ["2", "y", "3"].map(|v| Some(v.to_string())).to_vec());
    assert_eq!(group.nodes[1].read("m"), rows);
}

/// A function is VOLATILE where nothing is said: what it does decides, not
/// that.
#[test]
fn a_function_that_gives_one_value_may_be_a_default() {
    let mut group = Group::of(2);
    group.run("CREATE FUNCTION twice(x INT) RETURNS INT LANGUAGE SQL AS 'SELECT x * 2'");
    group.run("CREATE TABLE f (a INT NOT NULL PRIMARY KEY)");
    group.run("INSERT INTO f VALUES (1), (2)");
    group.run("ALTER TABLE f ADD COLUMN b INT DEFAULT twice(4)");
    group.run("ALTER TABLE f ALTER COLUMN b TYPE BIGINT USING twice(b)");
    let rows = group.nodes[0].read("f");
    assert!(rows.iter().all(|row| row[1].as_deref() == Some("16")), "{rows:?}");
    assert_eq!(group.nodes[1].read("f"), rows);
}

/// What an entry makes, a member knows by name from then on, also where it has
/// read its lists of names before; and an entry that makes a catalogue is not
/// waited for by its own look at it.
#[test]
fn a_member_knows_the_types_the_log_brings() {
    let mut group = Group::of(2);
    group.run("BEGIN; CREATE TYPE mood AS ENUM ('sad', 'glad'); CREATE DOMAIN small AS INT CHECK (VALUE < 10);
        CREATE FUNCTION same(x mood) RETURNS mood LANGUAGE SQL IMMUTABLE AS 'SELECT x'; COMMIT");
    let one = |node: &mut Node, sql: &str| node.client().ok(sql).rows[0][0].clone();
    for node in &mut group.nodes {
        assert_eq!(one(node, "SELECT same('glad'::mood)::text").as_deref(), Some("glad"), "node {}", node.id);
        assert_eq!(one(node, "SELECT 5::small").as_deref(), Some("5"), "node {}", node.id);
    }
    // (Their lists are read now.)
    group.run("CREATE TYPE size AS ENUM ('s', 'm')");
    group.run("CREATE DOMAIN tiny AS INT CHECK (VALUE < 3)");
    for node in &mut group.nodes {
        assert_eq!(one(node, "SELECT 'm'::size::text").as_deref(), Some("m"), "node {}", node.id);
        assert!(node.client().simple("SELECT 'x'::size").is_err(), "node {}", node.id);
        assert!(node.client().simple("SELECT 4::tiny").is_err(), "node {}", node.id);
    }
}

/// A temporary table is the session's alone: its values are nobody else's to
/// compute, and nothing of it is sent.
#[test]
fn a_temporary_table_is_changed_as_its_session_likes() {
    let mut group = Group::of(2);
    let mut client = group.nodes[0].client();
    client.ok("CREATE TEMP TABLE mine (a INT)");
    client.ok("INSERT INTO mine SELECT i FROM generate_series(1, 5) i");
    client.ok("ALTER TABLE mine ADD COLUMN r FLOAT8 DEFAULT random()");
    client.ok("ALTER TABLE mine ALTER COLUMN a TYPE FLOAT8 USING random()");
    let rows = client.ok("SELECT count(DISTINCT r), count(DISTINCT a) FROM mine").rows;
    assert_eq!(rows, vec![vec![Some("5".to_string()), Some("5".to_string())]]);
    assert!(group.nodes[0].recorded().is_none());
    group.run("CREATE TABLE after_it (a INT)");
}

/// The words of a statement are not looked for in the texts it holds.
#[test]
fn a_default_that_says_partition_is_a_text() {
    let mut group = Group::of(2);
    group.run("CREATE TABLE w (a INT) USING column_only");
    group.run("INSERT INTO w SELECT i FROM generate_series(1, 5) i");
    group.run("ALTER TABLE w ADD COLUMN t TEXT DEFAULT 'a PARTITION b RENAME TO c'");
    group.run("ALTER TABLE w ALTER COLUMN a TYPE TEXT USING a::text || ' PARTITION '");
    group.agree("w", "texts");
}

/// A time without an offset is another instant in another zone: a member
/// reads it in the zone of the session that changed the column's type.
#[test]
fn a_type_change_is_made_in_the_zone_of_its_session() {
    let mut group = Group::of(2);
    for kind in ["", " USING column_only"] {
        for (n, (from, to, wanted)) in [
            ("TIMESTAMP", "TIMESTAMPTZ", "2026-01-01 00:00:00+00"),
            ("TIMESTAMPTZ", "TIMESTAMP", "2026-01-01 18:00:00"),
            ("TIMESTAMPTZ", "TEXT USING t::text", "2026-01-01 18:00:00+09"),
        ]
        .into_iter()
        .enumerate()
        {
            let table = format!("z{n}{}", kind.len());
            group.run(&format!("CREATE TABLE {table} (a INT, t {from}){kind}"));
            group.run(&format!("INSERT INTO {table} VALUES (1, '2026-01-01 09:00')"));
            let mut client = group.nodes[0].client();
            client.ok("SET TIME ZONE 'Asia/Tokyo'");
            let alter = format!("ALTER TABLE {table} ALTER COLUMN t TYPE {to}");
            client.ok(&alter);
            group.pass_on(&alter);
            for node in &mut group.nodes {
                let id = node.id;
                assert_eq!(node.read(&table), vec![vec![Some("1".to_string()), Some(wanted.to_string())]], "node {id}: {alter}{kind}");
            }
            group.run(&format!("UPDATE {table} SET a = 2"));
            assert_eq!(group.nodes[1].read(&table)[0][0].as_deref(), Some("2"));
        }
    }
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
    raft_snapshot::record_install(&root, at, &data, &Default::default()).unwrap();
    let mut joined = Node::open(3, &root);
    for (i, entry) in group.log.iter().enumerate().skip(at as usize) {
        joined.apply(i as u64 + 1, entry).unwrap_or_else(|e| panic!("entry {}: {e}", i + 1));
    }
    group.nodes.push(joined);
    group.agree("s", "after the snapshot");
    group.run("DELETE FROM s WHERE b = 1");
    group.agree("s", "going on");
}

/// Of two rows of a table without a key, a member changes the one the leader
/// changed: a NULL is not the 0 or the '' it is kept as, 1.0 is not 1.00, and
/// a row is found whatever the types of its columns are.
#[test]
fn a_row_without_a_key_is_the_one_that_is_changed() {
    let mut group = Group::of(3);
    group.run("CREATE TABLE r (a INT, s TEXT, n NUMERIC, f DOUBLE PRECISION, b BYTEA, l INT[], v INT NOT NULL)");
    group.run(
        "INSERT INTO r VALUES (0, '', 1.0, 0, '', '{}', 1), (NULL, '', 1.0, 0, '', '{}', 1), (0, NULL, 1.0, 0, '', '{}', 1), \
         (0, '', 1.00, 0, '', '{}', 1), (0, '', NULL, 0, '', '{}', 1), (0, '', 1.0, NULL, '', '{}', 1), \
         (0, '', 1.0, 0, NULL, '{}', 1), (0, '', 1.0, 0, '', NULL, 1), (0, '', 1.0, 0, '', '{1,2}', 1), \
         (NULL, NULL, NULL, NULL, NULL, NULL, 1), (NULL, NULL, NULL, NULL, NULL, NULL, 1)",
    );
    let changes = [
        "UPDATE r SET v = 2 WHERE a IS NULL AND s = ''",
        "UPDATE r SET v = 3 WHERE s IS NULL AND a = 0",
        "UPDATE r SET v = 4 WHERE n::text = '1.00'",
        "UPDATE r SET v = 5 WHERE n IS NULL AND a = 0",
        "UPDATE r SET v = 6 WHERE f IS NULL AND a = 0",
        "DELETE FROM r WHERE b IS NULL AND a = 0",
        "UPDATE r SET v = 7 WHERE l IS NULL AND a = 0",
        "DELETE FROM r WHERE l = '{1,2}'",
        // Two equal rows, both changed.
        "UPDATE r SET v = 8 WHERE a IS NULL AND s IS NULL",
        "DELETE FROM r WHERE v = 1",
    ];
    for sql in changes {
        group.run(sql);
        let rows = group.nodes[0].read("r");
        for node in &mut group.nodes[1..] {
            assert_eq!(node.read("r"), rows, "node {}: {sql}", node.id);
        }
    }
    // (As PostgreSQL 18 has them.)
    let mut v: Vec<_> = group.nodes[2].read("r").into_iter().map(|row| row[6].clone().unwrap()).collect();
    v.sort();
    assert_eq!(v, ["2", "3", "4", "5", "6", "7", "8", "8"]);
}

/// A row whose only key holds a NULL, in a plain and in a partitioned table.
#[test]
fn a_row_with_no_value_in_its_key_is_the_one_that_is_changed() {
    let mut group = Group::of(2);
    group.run("CREATE TABLE u (id INT UNIQUE, v INT)");
    group.run("INSERT INTO u VALUES (NULL, 1), (0, 1), (NULL, 2)");
    group.run("CREATE TABLE p (k INT NOT NULL, a INT, v INT) PARTITION BY HASH (k)");
    group.run("INSERT INTO p VALUES (1, 0, 1), (1, NULL, 1), (2, NULL, 1), (2, 0, 1)");
    for (table, sql) in [
        // (A NULL is kept as 0, and the first row has one.)
        ("u", "UPDATE u SET v = 4 WHERE id = 0"),
        ("u", "UPDATE u SET v = 3 WHERE id IS NULL AND v = 1"),
        ("u", "DELETE FROM u WHERE v = 2"),
        ("p", "UPDATE p SET v = 3 WHERE a IS NULL AND k = 1"),
        ("p", "DELETE FROM p WHERE a IS NULL AND k = 2"),
    ] {
        group.run(sql);
        let rows = group.nodes[0].read(table);
        assert_eq!(group.nodes[1].read(table), rows, "{sql}");
    }
    assert_eq!(group.nodes[1].read("u").len(), 2);
    assert_eq!(group.nodes[1].read("p").len(), 3);
}

/// The rows of a large UPDATE of tables without a key are found together: of
/// rows alike as many go as the leader changed, one the entry wrote itself is
/// one of them, and a row under a key goes before another takes its value.
/// Breaks when a member's rows are not the leader's, or when it looks through
/// the table for each (30,000 times 30,000 rows).
#[test]
fn many_rows_without_a_key_are_changed_in_one_look() {
    let mut group = Group::of(2);
    group.run("CREATE TABLE h (a INT, f DOUBLE PRECISION, s TEXT)");
    group.run("INSERT INTO h SELECT g % 10000, g % 7, NULLIF('s' || g % 5, 's0') FROM generate_series(1, 30000) g");
    group.run("CREATE TABLE q (id INT UNIQUE, b INT UNIQUE, v INT)");
    group.run("INSERT INTO q SELECT CASE WHEN g % 3 <> 0 THEN g END, CASE WHEN g % 2 = 0 THEN g END, 0 FROM generate_series(1, 600) g");
    group.run("CREATE TABLE w (k INT NOT NULL, v INT) PARTITION BY HASH (k)");
    group.run("INSERT INTO w SELECT g % 40, g % 3 FROM generate_series(1, 4000) g");
    for (table, sql) in [
        ("h", "UPDATE h SET f = f + 1"),
        ("h", "DELETE FROM h WHERE f = 3 AND a < 5000"),
        // A row changed twice in one entry, and rows it wrote deleted.
        ("h", "BEGIN; UPDATE h SET a = 1; UPDATE h SET f = 0 WHERE s IS NULL; INSERT INTO h VALUES (1, 0, NULL); DELETE FROM h WHERE f = 0; COMMIT"),
        ("h", "BEGIN; UPDATE h SET a = 2; ALTER TABLE h ADD COLUMN n INT; UPDATE h SET n = 3; COMMIT"),
        ("q", "UPDATE q SET v = v + 1"),
        // A value passes from a row that goes to one that comes.
        ("q", "BEGIN; DELETE FROM q WHERE b < 100; INSERT INTO q SELECT NULL, g, 9 FROM generate_series(1, 99) g; COMMIT"),
        ("q", "BEGIN; UPDATE q SET id = NULL; UPDATE q SET b = NULL; UPDATE q SET v = 5; COMMIT"),
        ("w", "UPDATE w SET v = v + 1"),
        ("w", "DELETE FROM w WHERE v = 2"),
    ] {
        group.run(sql);
        let rows = group.nodes[0].read(table);
        assert!(group.nodes[1].read(table) == rows, "{sql}");
    }
    let mut member = group.nodes[1].client();
    // (As PostgreSQL 18 has them.)
    assert_eq!(member.ok("SELECT count(*), count(id), count(b), min(v), max(v) FROM q").rows, [
        ["650", "0", "0", "5", "5"].map(|v| Some(v.to_string())),
    ]);
}

/// Every kind of object that is a row of a catalogue, the first of its kind in
/// its database: the entry that makes the catalogue is applied to its end, and
/// a member uses the object at once.
#[test]
fn a_member_has_every_kind_of_object_the_log_brings() {
    let mut group = Group::of(2);
    group.run("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    for sql in [
        "CREATE FUNCTION twice(a INT) RETURNS INT LANGUAGE sql IMMUTABLE AS 'SELECT a * 2'",
        "CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := 9; RETURN NEW; END $$",
        "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION note()",
        "CREATE VIEW w AS SELECT id, twice(v) AS d FROM t",
        "CREATE DOMAIN positive AS INT CHECK (VALUE > 0)",
        "CREATE TYPE mood AS ENUM ('sad', 'happy')",
        "CREATE TABLE m (id positive, how mood)",
        "ALTER TABLE t ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY own ON t USING (id > 0)",
        "COMMENT ON TABLE t IS 'things'",
        "CREATE INDEX t_v ON t (v)",
        "CREATE TABLE d (k INT, v INT) PARTITION BY RANGE (k)",
        "CREATE TABLE d1 PARTITION OF d FOR VALUES FROM (0) TO (10)",
        "INSERT INTO t VALUES (1, 1)",
        "INSERT INTO d VALUES (3, 4)",
        // Made and called in one entry.
        "BEGIN; CREATE FUNCTION three() RETURNS INT LANGUAGE sql IMMUTABLE AS 'SELECT 3'; ALTER TABLE d ADD COLUMN x INT DEFAULT three(); COMMIT",
    ] {
        group.run(sql);
    }
    let mut member = group.nodes[1].client();
    for (sql, wanted) in [
        ("SELECT d FROM w", "18"),
        ("SELECT 5::positive", "5"),
        ("SELECT 'sad'::mood < 'happy'::mood", "t"),
        ("SELECT obj_description('t'::regclass)", "things"),
        ("SELECT count(*) FROM pg_policies WHERE tablename = 't'", "1"),
        ("SELECT k + v + x FROM d1", "10"),
    ] {
        assert_eq!(member.ok(sql).rows, [[Some(wanted.to_string())]], "{sql}");
    }
}

/// An entry that fails after its schema change leaves the table as it was, and
/// is applied when it is sent again as it should be.
#[test]
fn a_schema_change_of_an_entry_that_fails_is_taken_back() {
    let mut group = Group::of(2);
    group.run("CREATE TABLE a (id INT PRIMARY KEY, v INT)");
    group.run("INSERT INTO a VALUES (1, 1)");
    group.nodes[0].client().ok("BEGIN; ALTER TABLE a ADD COLUMN w INT DEFAULT 5; UPDATE a SET v = 2 WHERE id = 1; COMMIT");
    let entry = group.nodes[0].recorded().unwrap();
    let command = capture::decode(&entry).unwrap();
    let mut ops = command.ops.clone();
    // A row that is not there.
    let Some(Op::Update { old, .. }) = ops.iter_mut().find(|op| matches!(op, Op::Update { table, .. } if table == "a")) else {
        panic!("no update in {ops:?}")
    };
    old.iter_mut().find(|(wo, _, _)| *wo == 0).unwrap().2 = 77i32.to_le_bytes().to_vec();
    let wrong = group.nodes[0].entry(command.origin_tx, ops);
    let index = group.log.len() as u64 + 1;
    assert!(group.nodes[1].apply(index, &wrong).is_err());
    assert_eq!(group.nodes[1].read("a"), [[Some("1".to_string()), Some("1".to_string())]]);
    group.log.push(entry);
    group.catch_up("the entry as it was");
    assert_eq!(group.nodes[1].read("a"), group.nodes[0].read("a"));
}

/// A leader of 1.2.9 takes any `DEFAULT`, passes over what it does not know of
/// an `ALTER COLUMN`, and drops a column that a generated one reads. A member
/// of this release does what that one did. Breaks when it refuses the entry,
/// at which it would halt, or does more than its leader.
#[test]
fn what_an_older_leader_let_through_is_applied() {
    let mut group = Group::of(2);
    group.run("CREATE TABLE o (a INT NOT NULL, b INT, c INT GENERATED ALWAYS AS (b * 2) STORED)");
    group.run("INSERT INTO o (a, b) VALUES (1, 4)");
    for clause in [
        "ALTER COLUMN a SET DEFAULT 'abc'",
        "ALTER COLUMN a SET INCREMENT BY 5",
        "ALTER COLUMN c SET EXPRESSION AS (b * 3)",
        "ALTER COLUMN c DROP EXPRESSION",
    ] {
        let entry = group.nodes[0].entry(1 << 40, vec![Op::Ddl { sql: format!("ALTER TABLE o {clause}") }]);
        group.log.push(entry);
        group.catch_up(clause);
    }
    let of = group.nodes[1].db().table_for_tests("o").unwrap();
    assert_eq!(of.schema.defaults.iter().find(|d| d.column == "a").map(|d| d.expression.as_str()), Some("'abc'"));
    let computed: Vec<_> = of.schema.generated.iter().filter(|g| !g.is_deleted).map(|g| (g.column.as_str(), g.expression.as_str())).collect();
    assert_eq!(computed.len(), 1, "{computed:?}");
    assert!(computed[0].0 == "c" && computed[0].1.contains('2'), "{computed:?}");
    drop(of);
    assert_eq!(group.nodes[1].read("o"), [["1", "4", "8"].map(|v| Some(v.to_string()))]);
    let drop_column = "ALTER TABLE o DROP COLUMN b";
    let entry = group.nodes[0].entry(1 << 40, vec![Op::Ddl { sql: drop_column.to_string() }]);
    group.log.push(entry);
    group.catch_up(drop_column);
    let of = group.nodes[1].db().table_for_tests("o").unwrap();
    let there = |name: &str| of.schema.fields.iter().any(|f| !f.is_deleted && f.name == name);
    assert!(!there("b") && there("c"));
}

/// [`a_change_that_fails_after_another_leaves_nothing`], over the native
/// protocol, which has no block around its statement; and what each member
/// would compute for itself is refused there too, of a column-only table as
/// well. Breaks when the first change stays on the leader, or its rows have
/// another `now()` than the members'.
#[test]
fn a_native_alter_of_several_changes_is_one_change() {
    let mut group = Group::of(2);
    let native = |group: &mut Group, sql: &str| {
        let (db, text) = (group.nodes[0].db(), sql.to_string());
        let answer = group.nodes[0].wait(async move {
            let purpose = rasterizeddb_core::core::rql::lexer_s1::recognize_query_purpose(&text).unwrap();
            let owner = rasterizeddb_core::core::mvcc::owner::OwnerKind::Native;
            // (The clock the protocol gives a statement.)
            let clock = rasterizeddb_core::core::statement_clock::StatementClock::starting(None);
            let run = Box::pin(rasterizeddb_core::core::rql::executor::execute_as(owner, purpose, db));
            rasterizeddb_core::core::statement_clock::scope(clock, run).await
        });
        group.pass_on(sql);
        match answer.first() {
            Some(3) => Err(String::from_utf8_lossy(&answer[1..]).into_owned()),
            _ => Ok(()),
        }
    };
    for (table, using) in [("m", ""), ("n", " USING column_only")] {
        group.run(&format!("CREATE TABLE {table} (a INT NOT NULL, s TEXT){using}"));
        group.run(&format!("INSERT INTO {table} VALUES (1, 'x')"));
        for later in ["ALTER COLUMN s TYPE INT USING s::int", "ADD COLUMN r FLOAT8 DEFAULT random()"] {
            assert!(native(&mut group, &format!("ALTER TABLE {table} ADD COLUMN b INT, {later}")).is_err(), "{table}: {later}");
            assert_eq!(group.nodes[0].read(table)[0].len(), 2, "{table}: {later}");
        }
        native(&mut group, &format!("ALTER TABLE {table} ADD COLUMN b INT, ADD COLUMN t TIMESTAMPTZ DEFAULT now()")).unwrap();
        let rows = group.nodes[0].read(table);
        assert!(rows[0].len() == 4 && rows[0][3].is_some(), "{table}: {rows:?}");
        assert_eq!(group.nodes[1].read(table), rows, "{table}");
    }
}

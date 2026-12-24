//! The tables that hold the temporary tables of the MySQL and SQL Server
//! front ends (`sqlcompat::TEMP_PREFIX`): real tables, which are to go with
//! their connection however it ends.
//!
//! A connection notes each in [`MadeTables`] before it is made. Its end drops
//! them ([`end_session`]), waiting a moment for one that another session
//! holds; the rest are tried again from a task until they are gone. What a
//! server that did not stop in order left is dropped when it starts
//! ([`sweep`]): where the tables may be another server's, those that this
//! server wrote down (`left_runs`), and on a front-end node when their user
//! logs in again ([`claim`]).

use rclite::Arc;

use super::ConnectionLimits;
use super::left_runs;
use super::proxied::{BridgeOptions, ENDING, OpenRefused, PgBridge, ProxiedLogin, upstream};
use crate::core::cancel::{STATEMENT_CANCEL, StatementCancel};
use crate::core::database::Database;
use crate::core::database::catalog::DatabaseCatalog;
use crate::sqlcompat::{fit_name, ident_sql, run_of};

/// How long one try waits for the table's lock, in milliseconds.
const LOCK_WAIT_MS: u64 = 1000;

/// The pauses between two tries, from the first to the longest.
const PAUSES: (std::time::Duration, std::time::Duration) =
    (std::time::Duration::from_secs(1), std::time::Duration::from_secs(60));

/// The tables made for a connection, each with the database it is in.
#[derive(Default, Debug)]
pub(crate) struct MadeTables(Vec<(String, String)>);

impl MadeTables {
    /// `table` is about to be made in the database `bridge` is on. `false`
    /// when it is noted already, or there: then it is not this statement's.
    pub(crate) fn will_make(&mut self, bridge: &PgBridge, table: &str) -> bool {
        self.prune(bridge);
        if bridge.database.has_table(&fit_name(table.to_lowercase())) {
            return false;
        }
        let noted = self.note(&bridge.database_name, table);
        if noted && bridge.is_remote() && run_of(table).is_some() {
            on_record(|tables| tables.made(&bridge.database_name, table, &bridge.login.user));
        }
        noted
    }

    fn note(&mut self, database: &str, table: &str) -> bool {
        if self.0.iter().any(|(d, t)| d == database && t == table) {
            return false;
        }
        self.0.push((database.to_string(), table.to_string()));
        true
    }

    /// `table` was not made on `bridge`'s database, or was dropped there. In
    /// a transaction that may be put back, so it stays noted.
    pub(crate) fn forget(&mut self, bridge: &PgBridge, table: &str) {
        if !bridge.in_block() {
            self.0.retain(|(d, t)| !(*d == bridge.database_name && t == table));
            if bridge.is_remote() {
                on_record(|tables| tables.gone(&bridge.database_name, table));
            }
        }
    }

    /// Forgets those that are there no more: dropped, or made in a
    /// transaction that was rolled back. (Not on a front-end node, whose copy
    /// of the schema has none of them.)
    pub(crate) fn prune(&mut self, bridge: &PgBridge) {
        if self.0.is_empty() || bridge.in_block() || bridge.is_remote() {
            return;
        }
        self.0.retain(|(d, t)| *d != bridge.database_name || bridge.database.has_table(&fit_name(t.to_lowercase())));
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Those in `database`.
    pub(crate) fn of(&self, database: &str) -> Vec<String> {
        self.0.iter().filter(|(d, _)| d == database).map(|(_, t)| t.clone()).collect()
    }

    /// Drops those in the database `bridge` is on. The first that cannot be
    /// dropped ends it: that one and the rest stay noted. An open transaction
    /// goes on whatever fails here.
    pub(crate) async fn drop_on(&mut self, bridge: &mut PgBridge) {
        let here = self.of(&bridge.database_name);
        let guard = bridge.in_block();
        if here.is_empty() || bridge.quietly(&format!("SET lock_timeout = {LOCK_WAIT_MS}")).await.is_err() {
            return;
        }
        for table in here {
            if guard {
                let _ = bridge.quietly("SAVEPOINT rdb_left_table").await;
            }
            let dropped = bridge.quietly(&format!("DROP TABLE IF EXISTS {}", ident_sql(&table))).await;
            if guard {
                if dropped.is_err() {
                    let _ = bridge.quietly("ROLLBACK TO SAVEPOINT rdb_left_table").await;
                }
                let _ = bridge.quietly("RELEASE SAVEPOINT rdb_left_table").await;
            }
            if let Err(e) = dropped {
                log::debug!("temporary table {table} of {} is not dropped yet: {}", bridge.database_name, e.message);
                break;
            }
            self.forget(bridge, &table);
        }
        let _ = bridge.quietly("RESET lock_timeout").await;
    }
}

/// What tables are dropped with once their connection cannot do it.
pub(crate) struct Later {
    pub(crate) catalog: Arc<DatabaseCatalog>,
    /// Who the connection was: on a front-end node they are dropped over
    /// sessions of its own.
    pub(crate) login: ProxiedLogin,
    pub(crate) limits: ConnectionLimits,
    pub(crate) port: Option<&'static str>,
    /// The front end's `Shared::stopping`: past 0 nothing is tried again.
    pub(crate) stopping: tokio::sync::watch::Receiver<u8>,
}

impl Later {
    /// Drops `made` from a task of its own, trying until they are gone.
    pub(crate) fn drop_all(self, made: MadeTables) -> tokio::task::JoinHandle<()> {
        let work: std::pin::Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(self.until_gone(made, PAUSES));
        tokio::spawn(work)
    }

    async fn until_gone(mut self, mut made: MadeTables, pauses: (std::time::Duration, std::time::Duration)) {
        let mut pause = pauses.0;
        let mut told = false;
        loop {
            made = self.once(made).await;
            let Some((database, table)) = made.0.first() else { return };
            if !told {
                log::warn!(
                    "{} temporary table(s) of an ended connection cannot be dropped yet ({table} of {database}): \
                     tried again until they can",
                    made.0.len()
                );
                told = true;
            }
            tokio::select! {
                // The next start drops them.
                _ = async { let _ = self.stopping.wait_for(|s| *s > 0).await; } => return,
                _ = tokio::time::sleep(pause) => {}
            }
            pause = (pause * 2).min(pauses.1);
        }
    }

    /// One try at each; the ones left.
    async fn once(&self, mut made: MadeTables) -> MadeTables {
        if upstream().is_none() {
            return drop_directly(&self.catalog, made).await;
        }
        let mut databases: Vec<String> = made.0.iter().map(|(d, _)| d.clone()).collect();
        databases.sort();
        databases.dedup();
        for database in databases {
            let options = BridgeOptions {
                login: self.login.clone(),
                limits: self.limits,
                watch: None,
                parameters: Default::default(),
                lenient_booleans: false,
                implicit_assignment: false,
                room_given: false,
                port: self.port,
                end: None,
            };
            match PgBridge::open(self.catalog.clone(), &database, options).await {
                Ok(mut bridge) => {
                    made.drop_on(&mut bridge).await;
                    bridge.terminate().await;
                }
                Err(OpenRefused::NoDatabase) => {
                    for table in made.of(&database) {
                        on_record(|tables| tables.gone(&database, &table));
                    }
                    made.0.retain(|(d, _)| *d != database);
                }
                Err(e) => log::debug!("no session of {database} to drop temporary tables over: {e:?}"),
            }
        }
        made
    }
}

/// One try at each of `made` straight on its database, whose sessions may be
/// gone or closed to the login by now; the ones left. The database is kept
/// from being dropped for each try alone, and one that is gone took them with
/// it.
async fn drop_directly(catalog: &Arc<DatabaseCatalog>, made: MadeTables) -> MadeTables {
    let mut left = MadeTables::default();
    for (name, table) in made.0 {
        let Some(guard) = catalog.connect(&name) else { continue };
        if let Err(e) = drop_one(guard.database(), &table).await {
            log::debug!("temporary table {table} of {name}: {e}");
            // One that is gone although its peers did not answer in time is
            // not dropped again.
            if guard.database().has_table(&fit_name(table.to_lowercase())) {
                left.0.push((name, table));
            }
        }
    }
    left
}

/// Drops `table` as a statement of its own, as a client's autocommit one: it
/// takes the table's lock, waiting [`LOCK_WAIT_MS`] at most, and goes to the
/// database's peers when it commits.
async fn drop_one(database: &Arc<Database>, table: &str) -> Result<(), String> {
    let sql = format!("DROP TABLE IF EXISTS {}", ident_sql(table));
    let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(&sql).ok_or_else(|| format!("could not read {sql}"))?;
    let cancel = std::sync::Arc::new(StatementCancel::new(None).with_lock_timeout(LOCK_WAIT_MS));
    let run = Box::pin(crate::core::rql::executor::execute(purpose, database.clone()));
    let response = STATEMENT_CANCEL.scope(cancel, run).await;
    match response.first() {
        Some(3) => Err(String::from_utf8_lossy(&response[1..]).to_string()),
        _ => Ok(()),
    }
}

/// Ends a connection's session, and drops the tables `made` for it wherever
/// they are. `clean`: it stopped between two statements, every answer read.
/// Waits a few seconds at most.
pub(crate) async fn end_session(bridge: Option<PgBridge>, mut made: MadeTables, clean: bool, later: Option<Later>) {
    if let Some(mut bridge) = bridge {
        if !made.is_empty() {
            if clean && !bridge.is_ended() {
                if bridge.in_block() {
                    let _ = bridge.quietly("ROLLBACK").await;
                }
                made.drop_on(&mut bridge).await;
            } else {
                // Its open transaction is put back before they are dropped.
                bridge.leave().await;
            }
        }
        bridge.terminate().await;
    }
    if let Some(later) = later
        && !made.is_empty()
    {
        let _ = tokio::time::timeout(ENDING, later.drop_all(made)).await;
    }
}

/// What a front-end node writes down of its connections' tables, once
/// [`sweep`] has opened it.
static RECORD: std::sync::Mutex<Option<left_runs::Tables>> = std::sync::Mutex::new(None);

fn on_record<R>(f: impl FnOnce(&mut left_runs::Tables) -> R) -> Option<R> {
    RECORD.lock().unwrap_or_else(|e| e.into_inner()).as_mut().map(f)
}

/// `user` has logged in. On a front-end node, drops the tables that an
/// earlier run of this node made for them, over a session of theirs: the node
/// has no login of its own.
pub(crate) fn claim(user: &str, later: impl FnOnce() -> Later) {
    let left = on_record(|tables| tables.take_left(user)).unwrap_or_default();
    if !left.is_empty() {
        log::info!("dropping {} temporary table(s) an earlier run left of {user}'s", left.len());
        drop(later().drop_all(MadeTables(left)));
    }
}

/// Whether tables here may have been made by another server that is alive,
/// or for its clients: a peer, a shard or a front-end node of the cluster.
fn is_shared(catalog: &DatabaseCatalog) -> bool {
    #[cfg(feature = "sharding")]
    if crate::core::shard::ownership::current().is_some() || crate::core::shard::map_state::current().is_some() {
        return true;
    }
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::raft_apply::group().is_some() {
        return true;
    }
    catalog.replicating()
}

/// Which node of its cluster this server is now.
fn node(catalog: &DatabaseCatalog) -> String {
    let peer = catalog.get(catalog.default_name()).map_or(0, |d| d.replication.node_id());
    #[cfg(feature = "sharding_raft")]
    let member = crate::core::shard::raft_apply::group().map_or(0, |(_, id)| id);
    #[cfg(not(feature = "sharding_raft"))]
    let member = 0;
    format!("{peer}.{member}")
}

/// Before a front end takes its first connection: drops the tables that
/// `left` says an earlier run of this server made. Where they may be another
/// server's that is alive, only those of a run this server wrote down; there
/// a `##table`, whose name says no run, stays.
pub(crate) async fn sweep(
    catalog: &Arc<DatabaseCatalog>,
    stopping: tokio::sync::watch::Receiver<u8>,
    left: impl Fn(&str) -> bool,
) {
    let root = catalog.root_path();
    if upstream().is_some() {
        let mut record = RECORD.lock().unwrap_or_else(|e| e.into_inner());
        if record.is_none()
            && let Some(root) = &root
        {
            match left_runs::Tables::open(root) {
                Ok(tables) => *record = Some(tables),
                Err(e) => log::warn!("temporary tables a killed run leaves on the cluster will not be known: {e}"),
            }
        }
        return;
    }
    let own = root.map(|root| left_runs::earlier(&root, &crate::sqlcompat::this_run(), &node(catalog))).unwrap_or_default();
    let shared = is_shared(catalog);
    let mut made = MadeTables::default();
    for name in catalog.names() {
        let Some(database) = catalog.get(&name) else { continue };
        let shared = shared || database.replication.is_active() || database.has_replication_files();
        for table in database.table_names() {
            if left(&table) && (!shared || run_of(&table).is_some_and(|run| own.contains(run))) {
                made.note(&name, &table);
            }
        }
    }
    if made.is_empty() {
        return;
    }
    log::info!("dropping {} temporary table(s) an earlier run left", made.0.len());
    let made = drop_where_it_can(catalog, made).await;
    if !made.is_empty() {
        tokio::spawn(try_again(catalog.clone(), made, stopping, PAUSES));
    }
}

/// [`drop_directly`] for the tables of the databases whose peers would be
/// told of it now; the ones left. A replicated database that is not
/// connected to its peers yet, or a replica that does not lead its group,
/// would drop them here alone.
async fn drop_where_it_can(catalog: &Arc<DatabaseCatalog>, made: MadeTables) -> MadeTables {
    #[cfg(feature = "sharding_raft")]
    if crate::core::shard::raft_apply::serving().is_err() {
        return made;
    }
    let (now, wait): (Vec<_>, Vec<_>) = made.0.into_iter().partition(|(name, _)| {
        catalog.get(name).is_none_or(|d| d.replication.is_active() || !d.has_replication_files())
    });
    let mut left = drop_directly(catalog, MadeTables(now)).await;
    left.0.extend(wait);
    left
}

/// Tries [`sweep`]'s again until they are gone.
async fn try_again(
    catalog: Arc<DatabaseCatalog>,
    mut made: MadeTables,
    mut stopping: tokio::sync::watch::Receiver<u8>,
    pauses: (std::time::Duration, std::time::Duration),
) {
    let mut pause = pauses.0;
    while let Some((database, table)) = made.0.first() {
        log::debug!("{} left temporary table(s) wait to be dropped ({table} of {database})", made.0.len());
        tokio::select! {
            _ = async { let _ = stopping.wait_for(|s| *s > 0).await; } => return,
            _ = tokio::time::sleep(pause) => {}
        }
        pause = (pause * 2).min(pauses.1);
        made = drop_where_it_can(&catalog, made).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    const TABLE: &str = "__rdb_tmp_my_0000abcd_1_t";

    fn login() -> ProxiedLogin {
        ProxiedLogin {
            user: "root".into(),
            superuser: true,
            authenticated: false,
            database: "app".into(),
            verifier: None,
            bootstrap_user: None,
            upstream_password: None,
        }
    }

    async fn open(catalog: &Arc<DatabaseCatalog>, database: &str) -> PgBridge {
        let options = BridgeOptions {
            login: login(),
            limits: ConnectionLimits::default(),
            watch: None,
            parameters: Default::default(),
            lenient_booleans: true,
            implicit_assignment: true,
            room_given: false,
            port: Some("mysql"),
            end: None,
        };
        PgBridge::open(catalog.clone(), database, options).await.unwrap()
    }

    fn later(catalog: &Arc<DatabaseCatalog>, stopping: &tokio::sync::watch::Sender<u8>) -> Option<Later> {
        Some(Later {
            catalog: catalog.clone(),
            login: login(),
            limits: ConnectionLimits::default(),
            port: Some("mysql"),
            stopping: stopping.subscribe(),
        })
    }

    async fn gone(catalog: &Arc<DatabaseCatalog>, database: &str) {
        let since = Instant::now();
        while catalog.get(database).unwrap().has_table(TABLE) {
            assert!(since.elapsed() < Duration::from_secs(20), "the table was left in {database}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn make(bridge: &mut PgBridge, made: &mut MadeTables) {
        assert!(made.will_make(bridge, TABLE));
        bridge.quietly(&format!("CREATE TABLE {TABLE} (id INT)")).await.unwrap();
        assert!(!made.will_make(bridge, TABLE), "there already");
    }

    /// The end of a connection waited for as long as another session held one
    /// of its temporary tables.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_held_table_does_not_hold_the_connections_end() {
        let catalog = DatabaseCatalog::open(None, "app").await.unwrap();
        let (stopping, _) = tokio::sync::watch::channel(0u8);
        for clean in [true, false] {
            let mut bridge = open(&catalog, "app").await;
            let mut made = MadeTables::default();
            make(&mut bridge, &mut made).await;
            let mut other = open(&catalog, "app").await;
            other.quietly("BEGIN").await.unwrap();
            other.quietly(&format!("LOCK TABLE {TABLE} IN ACCESS EXCLUSIVE MODE")).await.unwrap();
            let since = Instant::now();
            end_session(Some(bridge), made, clean, later(&catalog, &stopping)).await;
            assert!(since.elapsed() < Duration::from_secs(8), "{:?}", since.elapsed());
            assert!(catalog.get("app").unwrap().has_table(TABLE), "held");
            other.quietly("COMMIT").await.unwrap();
            gone(&catalog, "app").await;
            other.terminate().await;
        }
    }

    /// The drop for a connection that was cut off is a transaction of its
    /// own: the database's peers are sent it, and nothing stays captured.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cut_off_connections_drop_is_replicated() {
        let catalog = DatabaseCatalog::open(None, "app").await.unwrap();
        let database = catalog.get("app").unwrap();
        let config = crate::replication::config::ReplicationConfig { node_id: 1, ..Default::default() };
        database.replication.set_config(config).unwrap();
        database.replication.open_storage(None).unwrap();
        database.replication.set_active(true);
        let (stopping, _) = tokio::sync::watch::channel(0u8);
        let mut bridge = open(&catalog, "app").await;
        let mut made = MadeTables::default();
        make(&mut bridge, &mut made).await;
        let before = database.replication.local_seq();
        end_session(Some(bridge), made, false, later(&catalog, &stopping)).await;
        assert!(!database.has_table(TABLE));
        let (records, _) = database.replication.log().unwrap().read_after(1, before, 10, 1 << 20).unwrap();
        let sent: Vec<&String> = records.iter().flat_map(|r| r.statements.iter()).collect();
        assert!(sent.iter().any(|s| s.contains("DROP TABLE") && s.contains(TABLE)), "{sent:?}");
        assert_eq!(database.replication.open_captures(), 0);
    }

    /// A connection cut off while it visits another database leaves none in
    /// its own, nor one that a transaction it had open made.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn each_is_dropped_in_its_own_database() {
        let catalog = DatabaseCatalog::open(None, "app").await.unwrap();
        catalog.create("shop").await.unwrap();
        let (stopping, _) = tokio::sync::watch::channel(0u8);
        for clean in [true, false] {
            let (mut here, visited) = (open(&catalog, "app").await, open(&catalog, "shop").await);
            let mut made = MadeTables::default();
            here.quietly("BEGIN").await.unwrap();
            make(&mut here, &mut made).await;
            if clean {
                here.quietly("COMMIT").await.unwrap();
            }
            drop(here);
            end_session(Some(visited), made, clean, later(&catalog, &stopping)).await;
            gone(&catalog, "app").await;
        }
    }

    /// A drop that a transaction may put back is not taken for one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_drop_counts_once_it_is_committed() {
        let catalog = DatabaseCatalog::open(None, "app").await.unwrap();
        let mut bridge = open(&catalog, "app").await;
        let mut made = MadeTables::default();
        make(&mut bridge, &mut made).await;
        bridge.quietly("BEGIN").await.unwrap();
        made.drop_on(&mut bridge).await;
        assert!(!made.is_empty());
        bridge.quietly("ROLLBACK").await.unwrap();
        made.prune(&bridge);
        assert_eq!(made.of("app"), [TABLE]);
        made.drop_on(&mut bridge).await;
        assert!(made.is_empty());
        gone(&catalog, "app").await;
        bridge.terminate().await;
    }

    /// What a server that was killed left is dropped when the next starts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_earlier_runs_tables_are_swept() {
        let catalog = DatabaseCatalog::open(None, "app").await.unwrap();
        let mut bridge = open(&catalog, "app").await;
        let own = format!("{}t", crate::sqlcompat::temp_table_prefix("my", 1));
        for table in [TABLE, own.as_str(), "orders"] {
            bridge.quietly(&format!("CREATE TABLE {table} (id INT)")).await.unwrap();
        }
        let (stopping, _) = tokio::sync::watch::channel(0u8);
        sweep(&catalog, stopping.subscribe(), |t| crate::sqlcompat::of_another_run("my", t)).await;
        let database = catalog.get("app").unwrap();
        assert!(!database.has_table(TABLE));
        assert!(database.has_table(&own) && database.has_table("orders"));
        bridge.terminate().await;
    }

    /// On a node with peers, a killed server's tables are dropped at its next
    /// start, and the peers are told; a table of a server that is alive, its
    /// name being all that is known of it, stays.
    ///
    /// Mutation: [`sweep`] returning at a replicated database leaves the
    /// first table; one that asks nothing of `own` drops the second.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_with_peers_sweeps_its_own_runs_alone() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = DatabaseCatalog::open(Some(dir.path().to_str().unwrap()), "app").await.unwrap();
        let database = catalog.get("app").unwrap();
        let config = crate::replication::config::ReplicationConfig { node_id: 1, ..Default::default() };
        database.replication.set_config(config).unwrap();
        database.replication.open_storage(None).unwrap();
        database.replication.set_active(true);
        let mut bridge = open(&catalog, "app").await;
        let peers = "__rdb_tmp_my_0000beef_1_t";
        for table in [TABLE, peers] {
            bridge.quietly(&format!("CREATE TABLE {table} (id INT)")).await.unwrap();
        }
        bridge.terminate().await;
        // The run that made `TABLE`.
        let earlier = left_runs::note_run_for_tests(dir.path(), "0000abcd", &node(&catalog));
        assert!(earlier.is_empty());
        let before = database.replication.local_seq();
        let (stopping, _) = tokio::sync::watch::channel(0u8);
        sweep(&catalog, stopping.subscribe(), |t| crate::sqlcompat::of_another_run("my", t)).await;
        gone(&catalog, "app").await;
        assert!(database.has_table(peers), "a peer's table was dropped");
        let (records, _) = database.replication.log().unwrap().read_after(1, before, 10, 1 << 20).unwrap();
        assert!(records.iter().flat_map(|r| r.statements.iter()).any(|s| s.contains("DROP TABLE") && s.contains(TABLE)));
    }

    /// A replicated database that has not begun to replicate yet keeps them
    /// until it has: its peers would not hear of the drop.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_left_table_waits_for_its_databases_replication() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = DatabaseCatalog::open(Some(dir.path().to_str().unwrap()), "app").await.unwrap();
        let database = catalog.get("app").unwrap();
        let mut bridge = open(&catalog, "app").await;
        bridge.quietly(&format!("CREATE TABLE {TABLE} (id INT)")).await.unwrap();
        bridge.terminate().await;
        std::fs::write(dir.path().join("db_replication.test"), b"").unwrap();
        let mut made = MadeTables::default();
        made.note("app", TABLE);
        let made = drop_where_it_can(&catalog, made).await;
        assert!(!made.is_empty() && database.has_table(TABLE));
        let (stopping, _) = tokio::sync::watch::channel(0u8);
        let pauses = (Duration::from_millis(20), Duration::from_millis(20));
        let again = tokio::spawn(try_again(catalog.clone(), made, stopping.subscribe(), pauses));
        std::fs::remove_file(dir.path().join("db_replication.test")).unwrap();
        gone(&catalog, "app").await;
        again.await.unwrap();
    }

    #[test]
    fn a_table_of_another_run_is_told_by_its_name() {
        use crate::sqlcompat::{of_another_run, temp_table_prefix};
        assert!(of_another_run("my", TABLE));
        assert!(!of_another_run("tds", TABLE));
        assert!(!of_another_run("my", &format!("{}t", temp_table_prefix("my", 7))));
        assert_eq!(crate::sqlcompat::run_of(TABLE), Some("0000abcd"));
        for other in ["__rdb_tmp_my_t", "__rdb_tmp_tds_global_t", "__rdb_views", "t"] {
            assert!(!of_another_run("my", other) && !of_another_run("tds", other), "{other}");
        }
    }
}

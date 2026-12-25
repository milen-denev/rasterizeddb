//! The statements that keep a catalogue run on tasks of their own. What they
//! send to another node says whose session they were run for.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::database::catalog::DatabaseCatalog;
use crate::core::session_zone::unmarked;
use crate::core::statement_clock::session;

use super::{declared_partitions, functions, privileges, sequence_catalog, triggers, user_types, views};

type Runner = fn(
    &Arc<Database>,
    &str,
    Option<crate::core::mvcc::transaction::TxId>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>>;

/// Mutation: `tokio::spawn` of the statement without `as_the_session` in any
/// of the runners fails it for that one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_catalogue_statement_says_whose_session_it_was_run_for() {
    let catalog = DatabaseCatalog::open(None, "app").await.unwrap();
    let database = catalog.get("app").unwrap();
    let config = crate::replication::config::ReplicationConfig { node_id: 1, ..Default::default() };
    database.replication.set_config(config).unwrap();
    database.replication.open_storage(None).unwrap();
    database.replication.set_active(true);
    let runners: [(&str, Runner); 7] = [
        ("partitions", declared_partitions::run),
        ("sequences", sequence_catalog::run),
        ("types", user_types::run),
        ("functions", functions::run),
        ("privileges", privileges::run),
        ("triggers", triggers::run),
        ("views", views::run),
    ];
    for (name, run) in runners {
        for front_end in [true, false] {
            let table = format!("mark_{name}_{front_end}");
            let before = database.replication.local_seq();
            session(front_end, run(&database, &format!("CREATE TABLE {table} (id INT)"), None)).await.unwrap();
            let (records, _) = database.replication.log().unwrap().read_after(1, before, 10, 1 << 20).unwrap();
            let sent: Vec<&String> = records.iter().flat_map(|r| r.statements.iter()).collect();
            let made = sent.iter().find(|s| s.contains(&table)).unwrap_or_else(|| panic!("{table}: {sent:?}"));
            assert_eq!(unmarked(made).2, front_end, "{made}");
        }
    }
}

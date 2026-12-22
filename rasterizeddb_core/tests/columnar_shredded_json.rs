//! A columnar table's JSON column under `json_shadow_tables`: the table holds
//! the id its document is found by, and the columnar engine, which cannot
//! find it, leaves a statement that reads the column to the row executor.
#![cfg(all(feature = "columnar", not(feature = "enable_long_row")))]

use rasterizeddb_core::{
    BATCH_SIZE, MAX_PERMITS_THREADS,
    core::{
        columnar::exec,
        database::Database,
        mvcc::transaction::FROZEN_TX,
        rql::{executor::execute, lexer_s1::recognize_query_purpose},
    },
};
use rclite::Arc;

/// A big stack, as `json_round_trip.rs` explains.
fn on_a_big_stack<F: std::future::Future<Output = ()> + Send + 'static>(body: F) {
    std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(32 * 1024 * 1024)
                .enable_all()
                .build()
                .expect("a tokio runtime")
                .block_on(body);
        })
        .expect("a test thread")
        .join()
        .expect("the test thread panicked");
}

async fn run(db: &Arc<Database>, q: &str) -> String {
    let out = execute(recognize_query_purpose(q).expect("recognized"), db.clone()).await;
    assert_ne!(out.first(), Some(&3), "{q}: {}", String::from_utf8_lossy(&out));
    String::from_utf8_lossy(&out).replace(' ', "")
}

async fn answers(db: &Arc<Database>, q: &str) -> bool {
    let answered = Box::pin(exec::try_run(db, q, FROZEN_TX, None)).await.is_some();
    let described = Box::pin(exec::describe(db, q)).await.is_some();
    assert_eq!(answered, described, "{q}: run and described by one executor");
    answered
}

#[test]
fn a_shredded_document_is_shown_and_not_its_id() {
    on_a_big_stack(async {
        MAX_PERMITS_THREADS.get_or_init(|| 4);
        BATCH_SIZE.get_or_init(|| 1_000);
        // Process-wide; this file is its own process.
        let _ = rasterizeddb_core::JSON_SHADOW_TABLES.set(true);
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::new_with_backend(&dir.path().to_string_lossy(), false).await);
        run(&db, "CREATE TABLE c1 (id INT, j JSONB) USING columnar").await;
        run(&db, r#"INSERT INTO c1 (id, j) VALUES (1, '{"a":1}')"#).await;
        run(&db, "INSERT INTO c1 (id, j) VALUES (2, NULL)").await;
        for q in ["SELECT * FROM c1", "SELECT j FROM c1 WHERE id = 1"] {
            assert!(!answers(&db, q).await, "{q}: the engine has no document to show");
            let got = run(&db, q).await;
            assert!(got.contains(r#""a":1"#), "{q}: {got}");
        }
        assert!(!answers(&db, "SELECT x.id, y.j FROM c1 x JOIN c1 y ON x.id = y.id").await);
        // What does not name the column is the engine's still.
        assert!(answers(&db, "SELECT count(*), max(id) FROM c1").await);
        assert!(run(&db, "SELECT id FROM c1 WHERE id = 1").await.len() > 1);
    });
}

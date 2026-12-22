//! The text search configurations beside `english` and `simple`: PostgreSQL's
//! 27 other languages, and the refusal of a name that is none. Every other
//! name used to be read as `english`, without a word.

use rasterizeddb_compat::TestServer;
use rasterizeddb_core::core::index::GIN_LOOKUPS;
use std::sync::atomic::Ordering;
use tokio_postgres::{Client, NoTls};

async fn connect(url: &str) -> Client {
    let (c, conn) = tokio_postgres::connect(url, NoTls).await.expect("connect");
    tokio::spawn(conn);
    c
}

async fn ids(c: &Client, sql: &str) -> Vec<i32> {
    c.query(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e:?}")).iter().map(|r| r.get(0)).collect()
}

async fn text(c: &Client, sql: &str) -> String {
    c.query_one(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e:?}")).get(0)
}

async fn code(c: &Client, sql: &str) -> (String, String) {
    let e = c.simple_query(sql).await.expect_err(sql);
    let db = e.as_db_error().unwrap_or_else(|| panic!("{sql}: {e:?}"));
    (db.code().code().to_string(), db.message().to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn every_language_is_listed_and_an_unknown_one_is_refused() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    let names: Vec<String> = c
        .query("SELECT cfgname::text FROM pg_ts_config ORDER BY cfgname", &[])
        .await
        .expect("pg_ts_config")
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(names.len(), 29, "{names:?}");
    for name in ["german", "greek", "yiddish", "english", "simple"] {
        assert!(names.iter().any(|n| n == name), "{name}");
    }
    for name in &names {
        text(&c, &format!("SELECT to_tsvector('{name}', 'word')::text")).await;
    }
    c.batch_execute("CREATE TABLE d (id INT PRIMARY KEY, body TEXT, lang TEXT)").await.unwrap();
    c.batch_execute("INSERT INTO d VALUES (1, 'Die Häuser', 'german'), (2, 'the houses', 'english'), (3, 'x', 'klingon')").await.unwrap();
    for sql in [
        "SELECT to_tsvector('klingon', 'x')",
        "SELECT to_tsquery('klingon', 'x')",
        "SELECT plainto_tsquery('klingon', 'x')",
        "SELECT phraseto_tsquery('klingon', 'x')",
        "SELECT websearch_to_tsquery('klingon', 'x')",
        "SELECT to_tsvector('klingon'::regconfig, 'x')",
        "SELECT 'klingon'::regconfig",
        "SELECT ts_headline('klingon', 'x', to_tsquery('english', 'x'), 'MaxWords=10, MinWords=5')",
        "SELECT id FROM d WHERE to_tsvector('klingon', body) @@ to_tsquery('klingon', 'x')",
        "SELECT to_tsvector(lang, body) FROM d",
        "CREATE INDEX d_k ON d USING gin (to_tsvector('klingon', body))",
    ] {
        assert_eq!(
            code(&c, sql).await,
            ("42704".to_string(), "text search configuration \"klingon\" does not exist".to_string()),
            "{sql}"
        );
    }
    // A configuration read from a column, and one with its schema.
    assert_eq!(ids(&c, "SELECT id FROM d WHERE id < 3 AND to_tsvector(lang, body) @@ to_tsquery(lang, CASE id WHEN 1 THEN 'Haus' ELSE 'house' END) ORDER BY id").await, [1, 2]);
    assert_eq!(text(&c, "SELECT to_tsvector('pg_catalog.german', 'Die Häuser')::text").await, "'haus':2");
    // A NULL document is NULL under any configuration there is.
    assert_eq!(ids(&c, "SELECT 1 WHERE to_tsvector('german', NULL) IS NULL").await, [1]);
    assert_eq!(
        text(&c, "SELECT ts_headline('german', 'Die alten Häuser am Meer', to_tsquery('german', 'Haus'))").await,
        "Die alten <b>Häuser</b> am Meer"
    );
}

/// An index over a language answers its queries, and only its: the same rows
/// as a table without one, before and after a restart.
#[tokio::test(flavor = "multi_thread")]
async fn an_index_over_a_language_answers_like_a_scan() {
    let dir = std::env::temp_dir().join(format!("rdb_text_languages_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a directory");
    let root = dir.to_str().unwrap().to_string();
    const QUERIES: [&str; 7] = [
        "to_tsvector('german', body) @@ to_tsquery('german', 'Haus')",
        "to_tsvector('german', body) @@ to_tsquery('german', 'Haus & !Baum')",
        "to_tsvector('german', body) @@ plainto_tsquery('german', 'verkaufte Bäume')",
        "to_tsvector('german'::regconfig, body) @@ phraseto_tsquery('german'::regconfig, 'alte Häuser')",
        "to_tsvector('english', body) @@ to_tsquery('english', 'houses')",
        "to_tsvector('simple', body) @@ to_tsquery('simple', 'Haus')",
        "to_tsvector('greek', body) @@ to_tsquery('greek', 'βιβλία')",
    ];
    async fn check(c: &Client, stage: &str) {
        for q in QUERIES {
            let plain = ids(c, &format!("SELECT id FROM plain WHERE {q} ORDER BY id")).await;
            assert!(!plain.is_empty(), "{stage}: {q} finds nothing");
            assert_eq!(ids(c, &format!("SELECT id FROM keyed WHERE {q} ORDER BY id")).await, plain, "{stage}: {q}");
        }
        let lookups = |sql: String| async move {
            let before = GIN_LOOKUPS.load(Ordering::Relaxed);
            ids(c, &sql).await;
            GIN_LOOKUPS.load(Ordering::Relaxed) - before
        };
        assert!(lookups(format!("SELECT id FROM keyed WHERE {}", QUERIES[0])).await > 0, "{stage}: the german index is used");
        assert_eq!(lookups(format!("SELECT id FROM keyed WHERE {}", QUERIES[4])).await, 0, "{stage}: no index is english");
        let def = text(c, "SELECT indexdef FROM pg_indexes WHERE indexname = 'keyed_de'").await;
        assert!(def.contains("to_tsvector('german'::regconfig"), "{stage}: {def}");
    }
    {
        let server = TestServer::start_file_backed(&root).await.expect("server");
        let c = connect(&server.url()).await;
        for t in ["plain", "keyed"] {
            c.batch_execute(&format!(
                "CREATE TABLE {t} (id INT PRIMARY KEY, body TEXT, v TSVECTOR GENERATED ALWAYS AS (to_tsvector('german', body)) STORED)"
            ))
            .await
            .expect("table");
            let body = |i: i32| match i % 6 {
                0 => "Das Haus und der Baum",
                1 => "Die alten Häuser am Meer",
                2 => "houses and trees",
                3 => "Verkaufter Baum, verkaufte Bäume",
                4 => "Τα ΒΙΒΛΙΑ στους δρόμους",
                _ => "haus",
            };
            for i in 0..60 {
                c.execute(&format!("INSERT INTO {t} (id, body) VALUES ($1, $2)"), &[&i, &body(i)]).await.expect("insert");
            }
        }
        c.batch_execute("CREATE INDEX keyed_de ON keyed USING gin (to_tsvector('german', body))").await.expect("german");
        c.batch_execute("CREATE INDEX keyed_el ON keyed USING gin (to_tsvector('greek', coalesce(body, '')))").await.expect("greek");
        for t in ["plain", "keyed"] {
            c.batch_execute(&format!("UPDATE {t} SET body = 'Ein neues Haus' WHERE id = 4; DELETE FROM {t} WHERE id = 1; INSERT INTO {t} (id, body) VALUES (99, 'Häusern')"))
                .await
                .expect("writes");
        }
        check(&c, "built").await;
        assert_eq!(ids(&c, "SELECT count(*)::int FROM plain WHERE v @@ to_tsquery('german', 'Häuser')").await, ids(&c, "SELECT count(*)::int FROM plain WHERE to_tsvector('german', body) @@ to_tsquery('german', 'Häuser')").await);
    }
    let server = TestServer::start_file_backed(&root).await.expect("restart");
    let c = connect(&server.url()).await;
    check(&c, "after a restart").await;
    drop(c);
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

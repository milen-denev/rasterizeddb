//! Six statement shapes an application's PostgreSQL migrations and portal
//! queries used that this engine refused. Every expectation is PostgreSQL's.
//!
//! 1. `timezone('UTC', now())`, the function spelling of `AT TIME ZONE`
//!    (mostly as a column default) — "unknown function".
//! 2. `(VALUES …) AS m(o, n)` as the third or a later join item — "missing
//!    FROM-clause entry for table m": the scan for computed items stopped at
//!    the first join's `ON`.
//! 3. A unique index over an expression, `(org, lower(name))` — refused, so
//!    names differing only in case were accepted where the schema forbids them.
//! 4. `WITH m(o, n) AS (VALUES …)` — the bare `VALUES` body was run as a query.
//! 5. A subquery reading two outer join items through something other than
//!    plain equalities.
//! 6. `current_timestamp`, written without parentheses, in a join's select
//!    list — "Column 'current_timestamp' not found in schema".
//! 7. A quoted column name holding a space, `"Report Id"` — refused at
//!    `CREATE TABLE`.
//!
//! And one found on the way: a column name with a letter outside ASCII in a
//! `WHERE` panicked the statement (the tokenizer cut the name inside the
//! letter's encoding).

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, SimpleQueryMessage};

struct OnDisk(std::path::PathBuf);

impl Drop for OnDisk {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn rows(c: &Client, sql: &str) -> Vec<String> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

async fn run(c: &Client, sql: &str) {
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The SQLSTATE a statement is refused with.
async fn refused(c: &Client, sql: &str) -> String {
    match c.simple_query(sql).await {
        Ok(_) => panic!("accepted: {sql}"),
        Err(e) => e.code().map(|c| c.code().to_string()).unwrap_or_else(|| format!("no code: {e}")),
    }
}

async fn connect(name: &str) -> (TestServer, Client, OnDisk) {
    let root = std::env::temp_dir().join(format!("{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let dir = OnDisk(root.clone());
    let server = TestServer::start_file_backed(&root.to_string_lossy()).await.expect("server");
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    (server, c, dir)
}

#[tokio::test(flavor = "multi_thread")]
async fn timezone_is_the_function_spelling_of_at_time_zone() {
    let (_server, c, _dir) = connect("gaps_timezone").await;
    assert_eq!(
        rows(&c, "SELECT timezone('UTC', TIMESTAMPTZ '2024-03-01 12:00:00+02')").await,
        rows(&c, "SELECT TIMESTAMPTZ '2024-03-01 12:00:00+02' AT TIME ZONE 'UTC'").await,
    );
    assert_eq!(rows(&c, "SELECT timezone('UTC', TIMESTAMPTZ '2024-03-01 12:00:00+02')").await, ["2024-03-01 10:00:00"]);
    // Nested, and beside text that only looks like a call.
    assert_eq!(
        rows(&c, "SELECT 'timezone(''UTC'', x)', timezone('UTC', timezone('UTC', TIMESTAMP '2024-03-01 10:00:00'))").await,
        ["timezone('UTC', x)|2024-03-01 10:00:00"],
    );
    // As a column default, where the migrations put it.
    run(&c, "CREATE TABLE ev (id INT PRIMARY KEY, created_at TIMESTAMP NOT NULL DEFAULT timezone('UTC', now()))").await;
    run(&c, "INSERT INTO ev (id) VALUES (1)").await;
    assert_eq!(
        rows(&c, "SELECT count(*) FROM ev WHERE created_at > now() - INTERVAL '1 day' AND created_at < now() + INTERVAL '1 day'").await,
        ["1"],
    );
    assert_eq!(rows(&c, "SELECT id FROM ev WHERE created_at <= timezone('UTC', now())").await, ["1"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_values_item_joins_in_any_position_and_a_cte_body_may_be_values() {
    let (_server, c, _dir) = connect("gaps_values").await;
    run(&c, "CREATE TABLE a (id INT PRIMARY KEY, k TEXT)").await;
    run(&c, "CREATE TABLE b (id INT PRIMARY KEY, a_id INT, k TEXT)").await;
    run(&c, "INSERT INTO a VALUES (1, 'x'), (2, 'y'), (3, 'z')").await;
    run(&c, "INSERT INTO b VALUES (10, 1, 'x'), (20, 2, 'y'), (30, 3, 'q')").await;
    // Third item.
    assert_eq!(
        rows(
            &c,
            "SELECT a.id, b.id, m.n FROM a JOIN b ON b.a_id = a.id \
             JOIN (VALUES ('x', 'ex'), ('y', 'why')) AS m(o, n) ON m.o = a.k ORDER BY a.id",
        )
        .await,
        ["1|10|ex", "2|20|why"],
    );
    // Fourth, after another join's ON, and outer-joined.
    assert_eq!(
        rows(
            &c,
            "SELECT a.id, m.n FROM a JOIN b ON b.a_id = a.id JOIN a a2 ON a2.id = b.a_id \
             LEFT JOIN (VALUES ('x', 'ex')) AS m(o, n) ON m.o = a2.k ORDER BY a.id",
        )
        .await,
        ["1|ex", "2|NULL", "3|NULL"],
    );
    // The same list as a CTE, with and without its column names.
    assert_eq!(
        rows(
            &c,
            "WITH m(o, n) AS (VALUES ('x', 'ex'), ('y', 'why')) \
             SELECT a.id, m.n FROM a JOIN m ON m.o = a.k ORDER BY a.id",
        )
        .await,
        ["1|ex", "2|why"],
    );
    assert_eq!(rows(&c, "WITH m AS (VALUES (1, 'a'), (2, 'b')) SELECT column1, column2 FROM m ORDER BY 1").await, ["1|a", "2|b"]);
    // Written from it.
    run(
        &c,
        "WITH m(o, n) AS (VALUES ('x', 'renamed')) UPDATE a SET k = m.n FROM m WHERE a.k = m.o",
    )
    .await;
    assert_eq!(rows(&c, "SELECT k FROM a ORDER BY id").await, ["renamed", "y", "z"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_unique_index_over_an_expression_refuses_what_it_forbids() {
    let (_server, c, _dir) = connect("gaps_expression_key").await;
    run(&c, "CREATE TABLE team (id INT PRIMARY KEY, org INT NOT NULL, name TEXT NOT NULL, gone BOOLEAN NOT NULL DEFAULT false)").await;
    run(&c, "INSERT INTO team (id, org, name) VALUES (1, 1, 'Ops'), (2, 2, 'ops')").await;
    run(&c, "CREATE UNIQUE INDEX team_name_key ON team (org, lower(name))").await;
    // The same statement again, as a migration rerun sends it.
    run(&c, "CREATE UNIQUE INDEX IF NOT EXISTS team_name_key ON team (org, lower(name))").await;

    assert_eq!(refused(&c, "INSERT INTO team (id, org, name) VALUES (3, 1, 'OPS')").await, "23505");
    run(&c, "INSERT INTO team (id, org, name) VALUES (3, 1, 'Dev')").await;
    assert_eq!(refused(&c, "UPDATE team SET name = 'oPs' WHERE id = 3").await, "23505");
    run(&c, "UPDATE team SET name = 'QA' WHERE id = 3").await;
    run(&c, "INSERT INTO team (id, org, name) VALUES (4, 1, 'dev')").await;

    // The column the index keeps its key in is nobody's to see or to fill.
    assert_eq!(rows(&c, "SELECT * FROM team ORDER BY id").await, ["1|1|Ops|f", "2|2|ops|f", "3|1|QA|f", "4|1|dev|f"]);
    run(&c, "INSERT INTO team VALUES (5, 3, 'New', false)").await;
    assert_eq!(
        rows(&c, "SELECT column_name FROM information_schema.columns WHERE table_name = 'team' ORDER BY ordinal_position").await,
        ["id", "org", "name", "gone"],
    );
    let definition = rows(&c, "SELECT indexdef FROM pg_indexes WHERE indexname = 'team_name_key'").await;
    assert_eq!(definition.len(), 1, "{definition:?}");
    assert!(definition[0].contains("lower(name)"), "{definition:?}");
    assert!(!definition[0].contains("__ux_"), "{definition:?}");

    // Rows already breaking the rule refuse the index, and leave nothing behind.
    run(&c, "CREATE TABLE tag (id INT PRIMARY KEY, label TEXT)").await;
    run(&c, "INSERT INTO tag VALUES (1, 'A'), (2, 'a')").await;
    assert_eq!(refused(&c, "CREATE UNIQUE INDEX tag_label_key ON tag (lower(label))").await, "23505");
    assert_eq!(rows(&c, "SELECT count(*) FROM pg_indexes WHERE indexname = 'tag_label_key'").await, ["0"]);
    run(&c, "DELETE FROM tag WHERE id = 2").await;
    run(&c, "CREATE UNIQUE INDEX tag_label_key ON tag (lower(label))").await;
    assert_eq!(refused(&c, "INSERT INTO tag VALUES (3, 'A')").await, "23505");

    // Rolled back with its block.
    run(&c, "CREATE TABLE note (id INT PRIMARY KEY, title TEXT)").await;
    run(&c, "BEGIN").await;
    run(&c, "CREATE UNIQUE INDEX note_title_key ON note (upper(title))").await;
    run(&c, "ROLLBACK").await;
    run(&c, "INSERT INTO note VALUES (1, 't'), (2, 'T')").await;
    assert_eq!(rows(&c, "SELECT * FROM note ORDER BY id").await, ["1|t", "2|T"]);

    // A value that changes between calls cannot be a key.
    assert_eq!(refused(&c, "CREATE UNIQUE INDEX note_random_key ON note ((random()))").await, "42P17");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subquery_reads_two_outer_items() {
    let (_server, c, _dir) = connect("gaps_two_outer").await;
    run(&c, "CREATE TABLE org (id INT PRIMARY KEY, name TEXT)").await;
    run(&c, "CREATE TABLE usr (id INT PRIMARY KEY, org_id INT, lvl INT)").await;
    run(&c, "CREATE TABLE grant_row (id INT PRIMARY KEY, org_id INT, usr_id INT, lvl INT)").await;
    run(&c, "INSERT INTO org VALUES (1, 'one'), (2, 'two')").await;
    run(&c, "INSERT INTO usr VALUES (10, 1, 1), (11, 1, 5), (20, 2, 1), (21, 2, 9)").await;
    run(&c, "INSERT INTO grant_row VALUES (100, 1, 10, 3), (101, 2, 21, 4), (102, 2, 20, 0)").await;
    // A grant of the pair's organisation, for the pair's user, above the user's level.
    let expected = ["10|f", "11|t", "20|t", "21|t"];
    assert_eq!(
        rows(
            &c,
            "SELECT u.id, NOT EXISTS (SELECT 1 FROM grant_row g WHERE g.org_id = o.id AND g.usr_id = u.id AND g.lvl > u.lvl) \
             FROM org o JOIN usr u ON u.org_id = o.id ORDER BY u.id",
        )
        .await,
        expected,
    );
    assert_eq!(
        rows(
            &c,
            "SELECT u.id FROM org o JOIN usr u ON u.org_id = o.id \
             WHERE NOT EXISTS (SELECT 1 FROM grant_row g WHERE g.org_id = o.id AND g.usr_id = u.id AND g.lvl > u.lvl) \
             ORDER BY u.id",
        )
        .await,
        ["11", "20", "21"],
    );
    // After a derived table, as the application writes it.
    assert_eq!(
        rows(
            &c,
            "SELECT u.id FROM (SELECT id FROM org WHERE id > 0) o JOIN usr u ON u.org_id = o.id \
             WHERE NOT EXISTS (SELECT 1 FROM grant_row g WHERE g.org_id = o.id AND g.usr_id = u.id + 0) \
             ORDER BY u.id",
        )
        .await,
        ["11"],
    );
    // A scalar subquery over both.
    assert_eq!(
        rows(
            &c,
            "SELECT u.id, (SELECT max(g.lvl) FROM grant_row g WHERE g.org_id = o.id AND g.usr_id <> u.id) \
             FROM org o JOIN usr u ON u.org_id = o.id ORDER BY u.id",
        )
        .await,
        ["10|NULL", "11|3", "20|4", "21|0"],
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_value_keyword_is_a_value_in_a_joins_select_list() {
    let (_server, c, _dir) = connect("gaps_value_keyword").await;
    run(&c, "CREATE TABLE a (id INT PRIMARY KEY)").await;
    run(&c, "CREATE TABLE b (id INT PRIMARY KEY, a_id INT)").await;
    run(&c, "INSERT INTO a VALUES (1)").await;
    run(&c, "INSERT INTO b VALUES (7, 1)").await;
    for keyword in ["current_timestamp", "CURRENT_TIMESTAMP", "localtimestamp", "current_date", "current_time", "localtime"] {
        let got = rows(&c, &format!("SELECT a.id, {keyword}, b.id FROM a JOIN b ON b.a_id = a.id")).await;
        assert_eq!(got.len(), 1, "{keyword}: {got:?}");
        let cells: Vec<&str> = got[0].split('|').collect();
        assert_eq!((cells[0], cells[2]), ("1", "7"), "{keyword}: {got:?}");
        assert!(cells[1] != "NULL" && !cells[1].is_empty(), "{keyword}: {got:?}");
    }
    assert_eq!(
        rows(&c, "SELECT a.id, current_timestamp = now(), current_timestamp IS NOT NULL AS at_time FROM a JOIN b ON b.a_id = a.id").await,
        ["1|t|t"],
    );
    assert_eq!(
        rows(&c, "SELECT a.id, current_date = now()::date FROM a JOIN b ON b.a_id = a.id").await,
        ["1|t"],
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_column_name_may_hold_spaces() {
    let (_server, c, _dir) = connect("gaps_spaced_names").await;
    run(&c, r#"CREATE TABLE rp (id INT PRIMARY KEY, "Report Id" TEXT, "Total Amount x" INT NOT NULL DEFAULT 0, plain TEXT)"#).await;
    run(&c, r#"INSERT INTO rp (id, "Report Id", "Total Amount x") VALUES (1, 'r1', 5), (2, NULL, 7)"#).await;
    // Text that only looks like a name is data, and stays as written.
    run(&c, r#"INSERT INTO rp VALUES (3, 'r3', 9, 'two  spaces "Not A Name" _0x20_')"#).await;
    assert_eq!(rows(&c, "SELECT plain FROM rp WHERE id = 3").await, [r#"two  spaces "Not A Name" _0x20_"#]);
    assert_eq!(
        rows(&c, r#"SELECT "Report Id", "Total Amount x" FROM rp WHERE "Report Id" = 'r1' OR "Total Amount x" > 6 ORDER BY "Total Amount x" DESC"#).await,
        ["r3|9", "NULL|7", "r1|5"],
    );
    assert_eq!(
        rows(&c, r#"UPDATE rp SET "Report Id" = 'zz', "Total Amount x" = "Total Amount x" + 1 WHERE "Report Id" IS NULL RETURNING "Report Id", "Total Amount x""#).await,
        ["zz|8"],
    );
    assert_eq!(
        rows(&c, r#"SELECT s."Report Id", count(*), max(s."Total Amount x") FROM rp s GROUP BY s."Report Id" ORDER BY 1"#).await,
        ["r1|1|5", "r3|1|9", "zz|1|8"],
    );
    assert_eq!(
        rows(&c, r#"SELECT a."Report Id", b."Total Amount x" FROM rp a JOIN rp b ON b."Report Id" = a."Report Id" ORDER BY 1"#).await,
        ["r1|5", "r3|9", "zz|8"],
    );
    run(&c, r#"ALTER TABLE rp ADD COLUMN "New Col" INT DEFAULT 3"#).await;
    run(&c, r#"ALTER TABLE rp RENAME COLUMN "New Col" TO "Other Col""#).await;
    run(&c, r#"CREATE UNIQUE INDEX rp_u ON rp ("Total Amount x")"#).await;
    assert_eq!(
        rows(&c, r#"INSERT INTO rp (id, "Report Id", "Total Amount x") VALUES (4, 'q', 5) ON CONFLICT ("Total Amount x") DO UPDATE SET "Report Id" = EXCLUDED."Report Id" RETURNING id, "Report Id""#).await,
        ["1|q"],
    );
    assert_eq!(refused(&c, r#"INSERT INTO rp (id, "Report Id", "Total Amount x") VALUES (5, 'q', 5)"#).await, "23505");
    assert_eq!(refused(&c, r#"SELECT "No Such" FROM rp"#).await, "42703");

    // The names a client reads: a result's columns, an alias, the catalogue.
    let described = c.prepare(r#"SELECT "Report Id", "Other Col" AS "An Alias", * FROM rp"#).await.expect("prepare");
    let names: Vec<&str> = described.columns().iter().map(|col| col.name()).collect();
    assert_eq!(names, ["Report Id", "An Alias", "id", "Report Id", "Total Amount x", "plain", "Other Col"]);
    let row = c.query_one(r#"SELECT "Report Id", "Total Amount x" FROM rp WHERE id = $1"#, &[&3i32]).await.expect("row");
    assert_eq!((row.get::<_, &str>("Report Id"), row.get::<_, i32>("Total Amount x")), ("r3", 9));
    assert_eq!(
        rows(&c, "SELECT column_name FROM information_schema.columns WHERE table_name = 'rp' ORDER BY ordinal_position").await,
        ["id", "Report Id", "Total Amount x", "plain", "Other Col"],
    );
    assert_eq!(
        rows(&c, "SELECT indexdef FROM pg_indexes WHERE indexname = 'rp_u'").await,
        [r#"CREATE UNIQUE INDEX rp_u ON public.rp USING btree ("Total Amount x")"#],
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_column_name_with_a_letter_outside_ascii_filters() {
    let (_server, c, _dir) = connect("gaps_non_ascii_names").await;
    run(&c, r#"CREATE TABLE nv (id INT PRIMARY KEY, "naïve" TEXT, "größe" INT, "Reportꞏx" INT)"#).await;
    run(&c, "INSERT INTO nv VALUES (1, 'a', 3, 1), (2, 'b', 9, 2)").await;
    assert_eq!(rows(&c, r#"SELECT "naïve" FROM nv WHERE "größe" > 5 AND "naïve" <> 'ö' ORDER BY "größe""#).await, ["b"]);
    assert_eq!(rows(&c, r#"SELECT id FROM nv WHERE "Reportꞏx" = 1 OR "größe" = 9 ORDER BY id"#).await, ["1", "2"]);
}

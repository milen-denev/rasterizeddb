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

/// `host(inet)` and `abbrev(inet)`: an address as text, without and with its
/// netmask. Both were "function … is not supported yet".
#[tokio::test(flavor = "multi_thread")]
async fn host_and_abbrev_show_an_address() {
    let (_server, c, _dir) = connect("gaps_inet_text").await;
    assert_eq!(
        rows(&c, "SELECT host('10.1.2.3/24'::inet), abbrev('10.1.2.3/24'::inet), host('10.1.2.3'::inet), abbrev('::1'::inet), host(NULL::inet)").await,
        ["10.1.2.3|10.1.2.3/24|10.1.2.3|::1|NULL"],
    );
    run(&c, "CREATE TABLE ips (id INT PRIMARY KEY, ip INET)").await;
    run(&c, "INSERT INTO ips VALUES (1, '192.168.1.7'), (2, 'fe80::1/64'), (3, NULL)").await;
    assert_eq!(
        rows(&c, "SELECT id, host(ip), abbrev(ip) FROM ips ORDER BY id").await,
        ["1|192.168.1.7|192.168.1.7", "2|fe80::1|fe80::1/64", "3|NULL|NULL"],
    );
    assert_eq!(rows(&c, "SELECT id FROM ips WHERE host(ip) = '192.168.1.7'").await, ["1"]);
}

/// The shapes a time-series store's readers use, each refused before:
/// a DISTINCT aggregate inside an expression, a grouping column beside an
/// aggregate in one item, `'{…}'::text[]::inet[]`, an operator over
/// `ANY(array)`, `ANY(ARRAY(SELECT …))`, an `inet[]`'s elements as
/// addresses, and `s.*` over a LATERAL item.
#[tokio::test(flavor = "multi_thread")]
async fn time_series_reader_shapes() {
    let (_server, c, _dir) = connect("gaps_reader_shapes").await;
    run(&c, "CREATE TABLE ips (id INT PRIMARY KEY, ip INET, answers INET[], grp TEXT, name TEXT, ts TIMESTAMPTZ)").await;
    run(
        &c,
        "INSERT INTO ips VALUES (1, '192.168.1.7', '{10.0.0.1,10.0.0.2}', 'a', 'x', '2026-12-01'), \
         (2, '10.0.0.9', NULL, 'a', 'y', '2026-12-02'), (3, '10.0.0.9', '{8.8.8.8}', 'b', '', '2026-12-03')",
    )
    .await;
    let cases: &[(&str, &[&str])] = &[
        ("SELECT grp, (array_agg(DISTINCT name))[1:2] FROM ips GROUP BY grp ORDER BY grp", &["a|{x,y}", "b|{\"\"}"]),
        (
            "SELECT grp, (array_agg(DISTINCT host(ip)))[1:8] FROM ips GROUP BY grp ORDER BY grp",
            &["a|{10.0.0.9,192.168.1.7}", "b|{10.0.0.9}"],
        ),
        ("SELECT grp, count(DISTINCT ip) * 10 FROM ips GROUP BY grp ORDER BY grp", &["a|20", "b|10"]),
        (
            "SELECT grp, coalesce(nullif((array_agg(name ORDER BY ts DESC))[1], ''), grp) AS host FROM ips GROUP BY grp ORDER BY grp",
            &["a|y", "b|b"],
        ),
        (
            "WITH a AS (SELECT grp, coalesce(nullif((array_agg(name ORDER BY ts DESC))[1], ''), grp) AS host FROM ips GROUP BY grp) \
             SELECT grp, host, count(*) OVER ()::bigint AS total FROM a ORDER BY grp LIMIT 5",
            &["a|y|2", "b|b|2"],
        ),
        ("SELECT id FROM ips WHERE ip = ANY('{10.0.0.9}'::text[]::inet[]) ORDER BY id", &["2", "3"]),
        ("SELECT id FROM ips WHERE ip <<= ANY('{10.0.0.0/8}'::inet[]) ORDER BY id", &["2", "3"]),
        ("SELECT id FROM ips WHERE ip <<= ANY('{10.0.0.0/8,192.168.0.0/16}'::inet[]) ORDER BY id", &["1", "2", "3"]),
        ("SELECT id FROM ips WHERE ip <<= ANY('{}'::inet[]) ORDER BY id", &[]),
        ("SELECT id FROM ips WHERE id = ANY(ARRAY(SELECT id FROM ips WHERE id > 1)) ORDER BY id", &["2", "3"]),
        (
            "SELECT id, ARRAY(SELECT host(a) FROM unnest(answers) AS a) FROM ips ORDER BY id",
            &["1|{10.0.0.1,10.0.0.2}", "2|{}", "3|{8.8.8.8}"],
        ),
        (
            "SELECT id FROM ips WHERE EXISTS (SELECT 1 FROM unnest(answers) AS x WHERE x <<= '10.0.0.0/8'::inet) ORDER BY id",
            &["1"],
        ),
        (
            "SELECT s.* FROM unnest('{a,b}'::text[], '{x,y}'::text[]) AS k(g, n) CROSS JOIN LATERAL \
             (SELECT h.id, h.name FROM ips h WHERE h.grp = k.g AND (k.n = '' OR h.name <> k.n) ORDER BY h.ts DESC LIMIT 2) s ORDER BY 1",
            &["2|y", "3|"],
        ),
    ];
    for (sql, want) in cases {
        assert_eq!(rows(&c, sql).await, *want, "{sql}");
    }
    // A column that is no grouping key has no one value in a group.
    assert_eq!(refused(&c, "SELECT grp, coalesce(max(name), ip::text) FROM ips GROUP BY grp").await, "42803");

    // A prepared statement with an array parameter describes its columns:
    // sqlx reads rows by the names the Describe gave.
    let described = c
        .prepare("SELECT host(ip) AS dst, sum(id)::bigint AS hits FROM ips WHERE grp = ANY($1) GROUP BY ip ORDER BY 2 DESC, 1")
        .await
        .expect("prepare");
    let names: Vec<&str> = described.columns().iter().map(|col| col.name()).collect();
    assert_eq!(names, ["dst", "hits"]);
    let got = c.query(&described, &[&vec!["a".to_string()]]).await.expect("query");
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].get::<_, &str>("dst"), "10.0.0.9");
}

/// A `float8[]` parameter a driver sends in binary: each element is the
/// number. It was rendered as the typed literal a lone float parameter is,
/// so the element's text was `'0'::float8` and the statement failed (22P02).
#[tokio::test(flavor = "multi_thread")]
async fn a_float_array_parameter_is_its_numbers() {
    let (_server, c, _dir) = connect("gaps_float_array").await;
    run(&c, "CREATE TABLE fm (id BIGINT PRIMARY KEY, load DOUBLE PRECISION, pct DOUBLE PRECISION)").await;
    let ids: Vec<i64> = vec![1, 2, 3];
    let load: Vec<Option<f64>> = vec![Some(0.0), Some(1.5), None];
    let pct: Vec<f64> = vec![0.0, 99.25, -3.0];
    let written = c
        .execute(
            "INSERT INTO fm (id, load, pct) \
             SELECT r.id, r.load, r.pct FROM unnest($1::bigint[], $2::float8[], $3::float8[]) AS r(id, load, pct) \
             ORDER BY 1 ON CONFLICT DO NOTHING",
            &[&ids, &load, &pct],
        )
        .await
        .expect("insert");
    assert_eq!(written, 3);
    assert_eq!(
        rows(&c, "SELECT id, load, pct FROM fm ORDER BY id").await,
        vec!["1|0|0", "2|1.5|99.25", "3|NULL|-3"]
    );
    let hit = c.query("SELECT id FROM fm WHERE pct = ANY($1::float8[]) ORDER BY id", &[&vec![99.25f64, -3.0]]).await.expect("any");
    assert_eq!(hit.iter().map(|r| r.get::<_, i64>(0)).collect::<Vec<_>>(), vec![2, 3]);
}

/// A database is dropped right after its last client disconnects. The server
/// may not have let the session go yet; as PostgreSQL does, the DROP waits
/// for it (up to five seconds) and is refused only if it stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_database_is_dropped_right_after_its_client_leaves() {
    let (server, c, _dir) = connect("gaps_drop_after_close").await;
    for round in 0..5 {
        run(&c, "CREATE DATABASE gone").await;
        let mut others = Vec::new();
        for _ in 0..3 {
            let (other, conn) = tokio_postgres::connect(&server.url_for("gone", "rasterized", None), tokio_postgres::NoTls)
                .await
                .expect("connect to the new database");
            let task = tokio::spawn(conn);
            run(&other, "CREATE TABLE IF NOT EXISTS t (id BIGINT PRIMARY KEY)").await;
            others.push((other, task));
        }
        drop(others);
        c.simple_query("DROP DATABASE IF EXISTS gone").await.unwrap_or_else(|e| panic!("round {round}: {e}"));
    }
    // One that stays is still refused.
    run(&c, "CREATE DATABASE held").await;
    let (other, conn) =
        tokio_postgres::connect(&server.url_for("held", "rasterized", None), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    assert_eq!(refused(&c, "DROP DATABASE held").await, "55006");
    drop(other);
}

/// `DELETE … USING` and `UPDATE … FROM` return columns of the joined
/// relation, described with their own names and types. They were refused
/// (0A000), so a worker deleting expired grants never removed one.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_write_returns_the_other_relations_columns() {
    let (_server, c, _dir) = connect("gaps_joined_returning").await;
    run(&c, "CREATE TABLE ur (user_id BIGINT, role_id INT, expires_at TIMESTAMPTZ, PRIMARY KEY (user_id, role_id))").await;
    run(&c, "CREATE TABLE rl (id INT PRIMARY KEY, organization_id UUID, name TEXT, weight NUMERIC(6,2), born DATE)").await;
    run(&c, "INSERT INTO rl VALUES (1, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'admin', 1.50, '2026-01-02'), (2, NULL, 'it''s', NULL, NULL)").await;
    run(&c, "INSERT INTO ur VALUES (10, 1, '2026-01-01'), (11, 2, '2026-01-01'), (12, 1, NULL), (13, 1, '2026-02-01')").await;

    let sql = "DELETE FROM ur USING rl r WHERE r.id = ur.role_id AND ur.expires_at IS NOT NULL AND ur.expires_at <= '2026-01-15 00:00:00+00'::timestamptz AND r.id < $1 \
               RETURNING ur.user_id, r.organization_id::text AS org, r.name, r.weight::text AS weight, r.born::text AS born";
    let statement = c.prepare(sql).await.expect("prepare");
    let names: Vec<&str> = statement.columns().iter().map(|col| col.name()).collect();
    assert_eq!(names, vec!["user_id", "org", "name", "weight", "born"]);
    let mut gone: Vec<(i64, Option<String>, String, Option<String>, Option<String>)> = c
        .query(&statement, &[&100i32])
        .await
        .expect("delete")
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4)))
        .collect();
    gone.sort();
    assert_eq!(
        gone,
        vec![
            (10, Some("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11".into()), "admin".into(), Some("1.50".into()), Some("2026-01-02".into())),
            (11, None, "it's".into(), None, None),
        ]
    );
    assert_eq!(rows(&c, "SELECT user_id FROM ur ORDER BY 1").await, vec!["12", "13"]);

    // The bare columns, typed as they are declared.
    let statement = c.prepare("DELETE FROM ur USING rl r WHERE r.id = ur.role_id AND ur.user_id = 12 RETURNING r.id, r.born, r.name").await.expect("prepare");
    let types: Vec<String> = statement.columns().iter().map(|col| col.type_().name().to_string()).collect();
    assert_eq!(types, vec!["int4", "date", "text"]);

    assert_eq!(
        rows(&c, "UPDATE ur SET expires_at = '2027-01-01' FROM rl c WHERE ur.role_id = c.id AND ur.user_id = 13 RETURNING ur.user_id, c.name AS was").await,
        vec!["13|admin"]
    );
    assert_eq!(
        rows(&c, "WITH done AS (UPDATE ur SET expires_at = '2028-01-01' FROM rl c WHERE ur.role_id = c.id RETURNING ur.user_id, c.name AS was) SELECT user_id, was FROM done ORDER BY 1").await,
        vec!["12|admin", "13|admin"]
    );
}

/// What a time-series reader's statements are described as, and two values
/// they depend on. Each of these ran but was described as returning nothing
/// (or as text), so a driver reading by name or type refused the rows.
#[tokio::test(flavor = "multi_thread")]
async fn time_series_statements_are_described() {
    let (_server, c, _dir) = connect("gaps_ts_described").await;
    run(&c, "CREATE TABLE fd (ts TIMESTAMPTZ NOT NULL, tenant_id TEXT NOT NULL, instance_id TEXT NOT NULL, src_ip INET NOT NULL, dst_ip INET NOT NULL, hits BIGINT NOT NULL, PRIMARY KEY (ts, tenant_id, instance_id, src_ip, dst_ip))").await;
    run(&c, "CREATE TABLE dd (ts TIMESTAMPTZ NOT NULL, tenant_id TEXT NOT NULL, qname TEXT NOT NULL, lookups BIGINT NOT NULL, answers INET[] NOT NULL, PRIMARY KEY (ts, tenant_id, qname))").await;
    run(&c, "INSERT INTO fd VALUES ('2026-12-05','t1','r1','192.168.1.10','203.0.113.7',40), ('2026-12-05','t1','r1','192.168.1.11','198.51.100.9',5)").await;
    run(&c, "INSERT INTO dd VALUES ('2026-12-05','t1','evil.example',3,'{203.0.113.7,203.0.113.8}'), ('2026-12-05','t1','sub.evil.example',1,'{203.0.113.9}'), ('2026-12-05','t1','empty.example',1,'{}')").await;

    let described = |sql: &'static str| {
        let c = &c;
        async move {
            let statement = c.prepare(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            statement.columns().iter().map(|col| format!("{} {}", col.name(), col.type_().name())).collect::<Vec<_>>()
        }
    };

    // A LATERAL item beside a computed item (`unnest($n::text[]) AS ind(name)`), over a derived table.
    assert_eq!(
        described(
            "SELECT q.tenant_id, (array_agg(DISTINCT q.qname))[1:$3] AS names \
             FROM (SELECT DISTINCT tenant_id, qname FROM dd WHERE ts >= to_timestamp($1)) q \
             CROSS JOIN LATERAL (SELECT array_to_string(l.labels[i:], '.') AS suffix \
                                 FROM (SELECT string_to_array(q.qname, '.') AS labels) l, \
                                      generate_series(1, greatest(coalesce(array_length(l.labels, 1), 0) - 1, 0)) AS i) s \
             JOIN unnest($2::text[]) AS ind(name) ON ind.name = s.suffix \
             GROUP BY q.tenant_id ORDER BY q.tenant_id LIMIT $4"
        )
        .await,
        vec!["tenant_id text", "names _text"]
    );
    // A grouped statement filtered by `= ANY(ARRAY(SELECT …))`, alone and as a WITH body.
    assert_eq!(
        described(
            "SELECT instance_id, host(src_ip) AS src, sum(hits)::bigint AS hits FROM fd \
             WHERE tenant_id = $1 AND dst_ip = ANY(ARRAY(SELECT DISTINCT a FROM dd, unnest(answers) AS a WHERE tenant_id = $2 AND (qname = $3 OR qname LIKE $4) LIMIT 500)) \
             GROUP BY instance_id, src_ip"
        )
        .await,
        vec!["instance_id text", "src text", "hits int8"]
    );
    assert_eq!(
        described(
            "WITH fl AS (SELECT instance_id, host(src_ip) AS src, sum(hits)::bigint AS hits FROM fd \
                         WHERE dst_ip = ANY(ARRAY(SELECT DISTINCT a FROM dd, unnest(answers) AS a WHERE tenant_id = $1 LIMIT 500)) \
                         GROUP BY instance_id, src_ip), \
                  per AS (SELECT fl.instance_id, fl.src AS host, fl.hits AS packets FROM fl UNION ALL SELECT fl.instance_id, fl.src, 0::bigint FROM fl) \
             SELECT instance_id, host, sum(packets)::bigint AS packets FROM per GROUP BY instance_id, host"
        )
        .await,
        vec!["instance_id text", "host text", "packets int8"]
    );
    // An element of `array_agg` is of its argument's type.
    assert_eq!(
        described("SELECT (array_agg(hits ORDER BY ts DESC))[1] AS last_hits, (array_agg(src_ip ORDER BY ts))[1] AS ip FROM fd GROUP BY instance_id").await,
        vec!["last_hits int8", "ip inet"]
    );
    assert_eq!(rows(&c, "SELECT (array_agg(hits ORDER BY hits DESC))[1] AS top FROM fd GROUP BY instance_id").await, vec!["40"]);

    // A WITH column under the alias of a source column of another type is
    // what its expression is: this text was read as the inet[] `answers`.
    assert_eq!(
        rows(&c, "WITH dn AS (SELECT qname, array_to_string(answers::text[], ' ') AS answers FROM dd) SELECT answers FROM dn WHERE qname = 'evil.example'").await,
        vec!["203.0.113.7/32 203.0.113.8/32"]
    );
    // An empty array's elements are of the type its cast names: the row
    // whose array is empty refused the whole statement.
    assert_eq!(
        rows(&c, "SELECT qname FROM dd WHERE EXISTS (SELECT 1 FROM unnest(answers) AS x WHERE x <<= '203.0.113.0/24'::inet) ORDER BY 1").await,
        vec!["evil.example", "sub.evil.example"]
    );
    assert!(rows(&c, "SELECT x FROM unnest('{}'::inet[]) AS x WHERE x <<= '10.0.0.0/8'::inet").await.is_empty());
    assert!(rows(&c, "SELECT x FROM unnest('{}'::int[]) AS x WHERE x > 1").await.is_empty());
}

//! A rollup into a RANGE-partitioned table: `INSERT … SELECT … ON CONFLICT DO
//! UPDATE`, re-run over the same window. The rows reach each partition as
//! typed literals (`CAST('…' AS timestamptz)`), and a conflicting row is then
//! updated by its key. That update has to find the row through the key, not
//! by reading the partition once per row; and a read bounded by
//! `to_timestamp($n)` has to leave the partitions outside the bound alone.
//! The partitioned table must hold what a plain twin holds.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn connect(url: &str) -> Client {
    let (c, conn) = tokio_postgres::connect(url, NoTls).await.unwrap_or_else(|e| panic!("connect {url}: {e}"));
    tokio::spawn(conn);
    c
}

async fn rows(c: &Client, sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    for m in c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")) {
        if let SimpleQueryMessage::Row(r) = m {
            out.push((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"));
        }
    }
    out
}

/// Rows the statements matching `like` have scanned so far.
async fn scanned(c: &Client, like: &str) -> i64 {
    let r = rows(c, &format!("SELECT coalesce(sum(rows_scanned), 0)::bigint FROM pg_stat_statements WHERE query LIKE '{like}'")).await;
    r[0].parse().unwrap_or_else(|_| panic!("rows_scanned: {r:?}"))
}

const SRC_ROWS: i64 = 3000;
const T0: i64 = 1_795_000_000;

fn rollup(target: &str) -> String {
    format!(
        "INSERT INTO {target} (bucket, tenant_id, instance_id, events, newest) \
         SELECT to_timestamp(floor(extract(epoch FROM ts) / 3600) * 3600), tenant_id, instance_id, count(*)::bigint, max(ts) \
         FROM ru_src WHERE ts >= to_timestamp($1::float8) AND ts < to_timestamp($2::float8) GROUP BY 1, tenant_id, instance_id \
         ON CONFLICT (tenant_id, instance_id, bucket) DO UPDATE SET events = EXCLUDED.events, newest = EXCLUDED.newest"
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rollup_upsert_into_partitions_finds_its_rows_by_key() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    for sql in [
        "CREATE TABLE ru_src (id bigint, ts timestamptz NOT NULL, tenant_id text NOT NULL, instance_id text NOT NULL) PARTITION BY RANGE (ts)",
        "CREATE TABLE ru_src_p11 PARTITION OF ru_src FOR VALUES FROM ('2026-11-01') TO ('2026-12-01')",
        "CREATE TABLE ru_src_p12 PARTITION OF ru_src FOR VALUES FROM ('2026-12-01') TO ('2027-01-01')",
        "CREATE TABLE ru_part (bucket timestamptz NOT NULL, tenant_id text NOT NULL, instance_id text NOT NULL, events bigint NOT NULL, newest timestamptz NOT NULL, \
         CONSTRAINT ru_part_key PRIMARY KEY (tenant_id, instance_id, bucket)) PARTITION BY RANGE (bucket)",
        "CREATE TABLE ru_part_p11 PARTITION OF ru_part FOR VALUES FROM ('2026-11-01') TO ('2026-12-01')",
        "CREATE TABLE ru_part_p12 PARTITION OF ru_part FOR VALUES FROM ('2026-12-01') TO ('2027-01-01')",
        "CREATE TABLE ru_flat (bucket timestamptz NOT NULL, tenant_id text NOT NULL, instance_id text NOT NULL, events bigint NOT NULL, newest timestamptz NOT NULL, \
         CONSTRAINT ru_flat_key PRIMARY KEY (tenant_id, instance_id, bucket))",
    ] {
        c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // Both months hold rows: 363 s apart from 2026-11-18 on.
    c.simple_query(&format!(
        "INSERT INTO ru_src SELECT g, to_timestamp({T0} + g * 363), 'demo', 'r' || (g % 8) FROM generate_series(0, {}) g",
        SRC_ROWS - 1
    ))
    .await
    .expect("seed");

    let (lo, hi) = (T0 as f64 - 1_000_000.0, T0 as f64 + 3_000_000.0);
    let dump = |t: &str| format!("SELECT bucket, tenant_id, instance_id, events, newest FROM {t} ORDER BY bucket, instance_id");
    let mut written = 0;
    for pass in 0..3 {
        if pass == 2 {
            // The window's newest rows change, so the last pass updates values.
            c.simple_query(&format!("INSERT INTO ru_src SELECT g, to_timestamp({T0} + g * 363 + 5), 'demo', 'r' || (g % 8) FROM generate_series(0, 499) g"))
                .await
                .expect("more");
        }
        let p = c.execute(&rollup("ru_part"), &[&lo, &hi]).await.unwrap_or_else(|e| panic!("partitioned, pass {pass}: {e}"));
        let f = c.execute(&rollup("ru_flat"), &[&lo, &hi]).await.unwrap_or_else(|e| panic!("flat, pass {pass}: {e}"));
        assert_eq!(p, f, "pass {pass}: rows written");
        assert_eq!(rows(&c, &dump("ru_part")).await, rows(&c, &dump("ru_flat")).await, "pass {pass}");
        written = p as i64;
    }
    assert!(written > 500, "the rollup wrote {written} rows");

    // Three passes of `written` rows over a table of `written` rows: by key
    // that is a few rows read per row written; a scan per row is the square.
    let part = scanned(&c, "INSERT INTO ru_part%").await;
    assert!(part > 0, "pg_stat_statements counts the rollup");
    assert!(
        part < 40 * (written + SRC_ROWS),
        "the partitioned rollup scanned {part} rows to write {written} three times"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_to_timestamp_bound_leaves_the_other_partitions_alone() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    for sql in [
        "CREATE TABLE pr (id bigint, ts timestamptz NOT NULL, v text) PARTITION BY RANGE (ts)",
        "CREATE TABLE pr_a PARTITION OF pr FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "CREATE TABLE pr_b PARTITION OF pr FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')",
        "CREATE TABLE pr_c PARTITION OF pr FOR VALUES FROM ('2026-03-01') TO ('2026-04-01')",
        // 2026-01-01 is 1767225600; a row an hour: 744 in January, 672 in February, the rest in March.
        "INSERT INTO pr SELECT g, to_timestamp(1767225600 + g * 3600), 'v' || g FROM generate_series(0, 1999) g",
    ] {
        c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let count = |r: Vec<String>| r[0].parse::<i64>().unwrap();
    assert_eq!(count(rows(&c, "SELECT count(*) FROM pr_a").await), 744);

    // Ten hours inside January, by each spelling of the bound.
    let (lo, hi) = (1767225600.0f64 + 36000.0, 1767225600.0f64 + 72000.0);
    let by_param = c
        .query_one("SELECT count(*) FROM pr WHERE ts >= to_timestamp($1::float8) AND ts < to_timestamp($2::float8)", &[&lo, &hi])
        .await
        .expect("param bound");
    assert_eq!(by_param.get::<_, i64>(0), 10);
    let by_cast = rows(&c, "SELECT count(*) FROM pr WHERE ts >= '2026-01-01 10:00:00+00'::timestamptz AND ts < CAST('2026-01-01 20:00:00+00' AS timestamptz)").await;
    assert_eq!(count(by_cast), 10);
    // A bound that straddles two months still reads both.
    let (lo, hi) = (1767225600.0f64 + 743.0 * 3600.0, 1767225600.0f64 + 746.0 * 3600.0);
    let straddle = c
        .query_one("SELECT count(*) FROM pr WHERE ts >= to_timestamp($1::float8) AND ts < to_timestamp($2::float8)", &[&lo, &hi])
        .await
        .expect("straddle");
    assert_eq!(straddle.get::<_, i64>(0), 3);

    // As sqlx sends it: no cast in the text, the parameter declared int8 and
    // bound in binary.
    let typed = c
        .prepare_typed(
            "SELECT count(*) FROM pr WHERE ts >= to_timestamp($1) AND ts < to_timestamp($2) AND v IS NOT NULL",
            &[tokio_postgres::types::Type::INT8, tokio_postgres::types::Type::INT8],
        )
        .await
        .expect("prepare typed");
    let before = scanned(&c, "SELECT count(*) FROM pr WHERE ts >=%v IS NOT NULL").await;
    let by_int = c.query_one(&typed, &[&(1767225600i64 + 36000), &(1767225600i64 + 72000)]).await.expect("int8 bound");
    assert_eq!(by_int.get::<_, i64>(0), 10);
    let int_read = scanned(&c, "SELECT count(*) FROM pr WHERE ts >=%v IS NOT NULL").await - before;
    assert!(int_read > 0 && int_read < 2 * 744 + 100, "the int8-bound read scanned {int_read} rows");

    // Three reads: two of January alone, one of January and February. Reading
    // all three partitions each time would be 6000 rows before any copy.
    let read = scanned(&c, "SELECT count(*) FROM pr WHERE ts >=%").await;
    assert!(read > 0, "pg_stat_statements counts the reads");
    assert!(read < 2 * (744 + 744 + 744 + 672) + 200, "the bounded reads scanned {read} rows");
}

/// `SHOW COLUMNS FROM parent` answers with the parent's columns. The parent's
/// name was written out as its partitions before the statement was read, and
/// the statement was refused as naming more than one table.
#[tokio::test(flavor = "multi_thread")]
async fn show_columns_answers_for_a_partitioned_parent() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    for sql in [
        "CREATE TABLE sc (id bigint, ts timestamptz NOT NULL, v text) PARTITION BY RANGE (ts)",
        "CREATE TABLE sc_a PARTITION OF sc FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "CREATE TABLE sc_b PARTITION OF sc FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')",
    ] {
        c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let parent = rows(&c, "SHOW COLUMNS FROM sc").await;
    let partition = rows(&c, "SHOW COLUMNS FROM sc_a").await;
    assert_eq!(parent.len(), 3, "{parent:?}");
    let names = |r: &[String]| r.iter().map(|l| l.split('|').nth(1).unwrap_or("").to_string()).collect::<Vec<_>>();
    assert_eq!(names(&parent), ["id", "ts", "v"]);
    assert_eq!(names(&parent), names(&partition));
}

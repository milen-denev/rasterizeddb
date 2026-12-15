//! Aggregates over a RANGE-partitioned table are computed in each partition
//! and combined (`pgwire/partition_aggregates.rs`), where they used to read
//! every row of every partition into one derived table first. Combined or
//! not, a statement must answer what it answers over a plain table holding
//! the same rows: the same rows, column names and column types.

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

/// Each column's name and type as a prepared statement describes them.
async fn described(c: &Client, sql: &str) -> Vec<String> {
    let stmt = c.prepare(sql).await.unwrap_or_else(|e| panic!("prepare {sql}: {e}"));
    stmt.columns().iter().map(|col| format!("{}:{}", col.name(), col.type_().name())).collect()
}

const ROWS: i64 = 6000;

async fn seed(c: &Client) {
    let columns = "id bigint, ts timestamptz NOT NULL, host text, n int, s smallint, big bigint, v double precision, \
                   r real, amount numeric(12,2), ok boolean, a inet";
    for sql in [
        format!("CREATE TABLE pa ({columns}, PRIMARY KEY (id, ts)) PARTITION BY RANGE (ts)"),
        "CREATE TABLE pa_1 PARTITION OF pa FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')".to_string(),
        "CREATE TABLE pa_2 PARTITION OF pa FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')".to_string(),
        "CREATE TABLE pa_3 PARTITION OF pa FOR VALUES FROM ('2026-03-01') TO ('2026-04-01')".to_string(),
        // Holds no row: a partition's aggregate over nothing is combined too.
        "CREATE TABLE pa_4 PARTITION OF pa FOR VALUES FROM ('2026-04-01') TO ('2026-05-01')".to_string(),
        format!("CREATE TABLE pa_flat ({columns}, PRIMARY KEY (id, ts))"),
    ] {
        c.simple_query(&sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // 1,250 s apart from 2026-01-01: 87 days, three partitions. Halves and
    // quarters, so a sum of floats is exact in whatever order it is added.
    for t in ["pa", "pa_flat"] {
        let sql = format!(
            "INSERT INTO {t} SELECT g, timestamptz '2026-01-01 00:00:00+00' + g * interval '1250 seconds', \
             CASE WHEN g % 11 = 0 THEN NULL ELSE 'h' || (g % 7) END, \
             CASE WHEN g % 5 = 0 THEN NULL ELSE (g % 100)::int END, (g % 30)::smallint, g::bigint * 1000000, g * 0.5, \
             ((g % 16) * 0.25)::real, (g % 1000) * 1.25, CASE WHEN g % 13 = 0 THEN NULL ELSE g % 3 = 0 END, \
             ('10.0.' || (g % 4) || '.' || (g % 9))::inet FROM generate_series(0, {}) g",
            ROWS - 1
        );
        c.simple_query(&sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// Statements over `{t}`: each is run over the partitioned table and the
/// plain one.
const STATEMENTS: &[&str] = &[
    "SELECT count(*) FROM {t}",
    "SELECT count(*), count(host), min(ts), max(ts), sum(n), sum(s), sum(big), sum(v), sum(r), sum(amount), \
     bool_or(ok), bool_and(ok), every(ok) FROM {t}",
    "SELECT count(*)::int AS c, coalesce(sum(n), 0)::bigint AS total FROM {t} WHERE host = 'h3'",
    "SELECT host, count(*) FROM {t} GROUP BY host ORDER BY host",
    "SELECT host, count(*) AS c, sum(big)::bigint AS b FROM {t} WHERE ts >= '2026-01-10' AND ts < '2026-03-20' \
     GROUP BY host HAVING count(*) > 1 ORDER BY count(*) DESC, host LIMIT 5",
    "SELECT extract(epoch FROM ts)::bigint / 86400 AS day, count(*)::bigint AS c FROM {t} GROUP BY 1 ORDER BY 1 LIMIT 7",
    "SELECT (extract(epoch FROM ts)::bigint / 3600) * 3600 AS bucket, sum(n)::bigint AS hits FROM {t} WHERE host = 'h1' \
     GROUP BY bucket ORDER BY bucket DESC LIMIT 4",
    "SELECT count(*) FILTER (WHERE ok)::bigint AS yes, count(*) FILTER (WHERE NOT ok) AS no, \
     coalesce(extract(epoch FROM max(ts) FILTER (WHERE ok))::bigint, 0) AS newest FROM {t}",
    "SELECT upper(host) AS h, max(v) - min(v) AS spread FROM {t} GROUP BY host ORDER BY 1",
    "SELECT host, ok, count(*) FROM {t} GROUP BY host, ok ORDER BY host, ok",
    "SELECT sum(n) + sum(s) AS both, max(amount) FROM {t} WHERE n IS NOT NULL",
    "SELECT count(*) FROM {t} WHERE host = 'nobody'",
    "SELECT sum(n), min(ts), max(v), bool_or(ok) FROM {t} WHERE host = 'nobody'",
    "SELECT host, count(*) FROM {t} WHERE host = 'nobody' GROUP BY host",
    "SELECT host(a) AS addr, count(*) FROM {t} GROUP BY a ORDER BY 1 LIMIT 5",
    "SELECT x.host, count(*) AS c FROM {t} AS x WHERE x.n > 2 GROUP BY x.host ORDER BY c DESC, x.host LIMIT 3",
    "SELECT count(*)::bigint, sum(n)::bigint, max(ts), extract(epoch FROM min(ts)) FROM {t}",
    "SELECT host FROM {t} GROUP BY host ORDER BY max(ts) DESC, host LIMIT 3",
    "SELECT host, count(*) n FROM {t} WHERE ts < '2026-02-15' GROUP BY host ORDER BY 2 DESC, 1 LIMIT 4 OFFSET 1",
    "SELECT s, sum(amount), count(n) FROM {t} WHERE s < 4 GROUP BY s ORDER BY s",
    // Not combined: read through the partitions as ever.
    "SELECT avg(v) FROM {t}",
    "SELECT count(DISTINCT host) FROM {t}",
    "SELECT host, avg(n) FROM {t} GROUP BY host ORDER BY host",
    "SELECT sum(n + 1) FROM {t}",
    "SELECT id, host FROM {t} WHERE n = 7 ORDER BY id LIMIT 5",
];

#[tokio::test(flavor = "multi_thread")]
async fn an_aggregate_over_partitions_answers_as_over_one_table() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    seed(&c).await;
    assert_eq!(rows(&c, "SELECT count(*) FROM pa_flat").await, [ROWS.to_string()]);
    assert_eq!(rows(&c, "SELECT count(*) FROM pa_4").await, ["0"]);

    let mut problems: Vec<String> = Vec::new();
    for statement in STATEMENTS {
        let (part, flat) = (statement.replace("{t}", "pa"), statement.replace("{t}", "pa_flat"));
        let (got, want) = (rows(&c, &part).await, rows(&c, &flat).await);
        if got != want {
            problems.push(format!("{statement}\n  partitioned: {got:?}\n  plain:       {want:?}"));
        }
        let (got, want) = (described(&c, &part).await, described(&c, &flat).await);
        if got != want {
            problems.push(format!("{statement}\n  partitioned describes: {got:?}\n  plain describes:       {want:?}"));
        }
    }
    assert!(problems.is_empty(), "{} statements differ:\n{}", problems.len(), problems.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn bound_parameters_reach_every_partition() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    seed(&c).await;
    let mut answers = Vec::new();
    for t in ["pa", "pa_flat"] {
        // 2026-01-20 on, which leaves the first partition's first 19 days.
        let counted = c
            .query_one(
                &format!("SELECT count(*)::bigint AS c, max(n) AS top FROM {t} WHERE ts >= to_timestamp($1::float8) AND host = $2"),
                &[&1_768_867_200f64, &"h2"],
            )
            .await
            .unwrap_or_else(|e| panic!("{t}: {e}"));
        let counted: (i64, Option<i32>) = (counted.get("c"), counted.get("top"));

        let grouped = c
            .query(
                &format!(
                    "SELECT (extract(epoch FROM ts)::bigint / $1) * $1 AS bucket, count(*)::bigint AS c FROM {t} \
                     WHERE n < $2 GROUP BY bucket ORDER BY bucket LIMIT $3"
                ),
                &[&2_592_000i64, &50i32, &10i64],
            )
            .await
            .unwrap_or_else(|e| panic!("{t}: {e}"));
        let grouped: Vec<(i64, i64)> = grouped.iter().map(|r| (r.get(0), r.get(1))).collect();
        answers.push((counted, grouped));
    }
    assert_eq!(answers[0], answers[1], "partitioned, then plain");
    let ((rows, top), buckets) = &answers[0];
    assert_eq!((*rows, *top), (608, Some(99)));
    assert_eq!(buckets.len(), 4, "{buckets:?}");
    assert_eq!(buckets.iter().map(|(_, c)| c).sum::<i64>(), 2400, "{buckets:?}");
}

/// A combined statement reads each partition's rows once and a row per
/// partition and group after: read through the union it read every row a
/// second time, out of the derived table it had copied them into.
#[tokio::test(flavor = "multi_thread")]
async fn a_combined_aggregate_reads_each_row_once() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    seed(&c).await;
    // The statistics are the process's, and the tests beside this one run
    // their servers in it: statements of its own, by their alias.
    assert_eq!(rows(&c, "SELECT count(*) AS once_counted FROM pa").await, [ROWS.to_string()]);
    assert_eq!(rows(&c, "SELECT host, count(*) AS once_grouped FROM pa GROUP BY host ORDER BY host").await.len(), 8);
    assert_eq!(rows(&c, "SELECT avg(v) AS twice_read FROM pa").await.len(), 1);
    let scanned = |like: &'static str| {
        let c = &c;
        async move {
            let r = rows(c, &format!("SELECT coalesce(sum(rows_scanned), 0)::bigint FROM pg_stat_statements WHERE query LIKE '{like}'")).await;
            r[0].parse::<i64>().unwrap_or_else(|_| panic!("rows_scanned: {r:?}"))
        }
    };
    let (count, grouped, average) =
        (scanned("%AS once_counted FROM pa").await, scanned("%AS once_grouped FROM pa%").await, scanned("%AS twice_read FROM pa").await);
    assert!(count < ROWS + 50, "count(*) scanned {count} rows of {ROWS}");
    assert!(grouped < ROWS + 100, "the grouped count scanned {grouped} rows of {ROWS}");
    // `avg` is not combined: the control, read twice.
    assert!(average >= 2 * ROWS, "avg scanned {average} rows of {ROWS}");
}

/// An `INSERT … SELECT` that reads a partitioned table is narrowed by its
/// query's own condition, an expression on the key in its select list or
/// not: a rollup of one day read every partition, copied whole, to find it.
#[tokio::test(flavor = "multi_thread")]
async fn an_insert_select_reads_the_partitions_its_condition_reaches() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    seed(&c).await;
    for sql in [
        "CREATE TABLE sink_part (bucket timestamptz, host text, n bigint)",
        "CREATE TABLE sink_flat (bucket timestamptz, host text, n bigint)",
        "CREATE TABLE roll_part (bucket timestamptz, host text, events bigint, total bigint)",
        "CREATE TABLE roll_flat (bucket timestamptz, host text, events bigint, total bigint)",
    ] {
        c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // One day of March: the third partition alone. The zone is written: a
    // literal without one depends on the session's, and narrows nothing.
    let day = |sink: &str, t: &str| {
        format!(
            "INSERT INTO {sink} SELECT to_timestamp(floor(extract(epoch FROM ts) / 3600) * 3600), host, n FROM {t} \
             WHERE ts >= '2026-03-10 00:00:00+00' AND ts < '2026-03-11 00:00:00+00' AND host = 'h1'"
        )
    };
    c.simple_query(&day("sink_part", "pa")).await.expect("insert from the partitions");
    c.simple_query(&day("sink_flat", "pa_flat")).await.expect("insert from the plain table");
    let dump = |t: &str| format!("SELECT bucket, host, n FROM {t} ORDER BY bucket, n");
    let (got, want) = (rows(&c, &dump("sink_part")).await, rows(&c, &dump("sink_flat")).await);
    assert!(!want.is_empty());
    assert_eq!(got, want);
    let scanned = rows(&c, "SELECT coalesce(sum(rows_scanned), 0)::bigint FROM pg_stat_statements WHERE query LIKE 'INSERT INTO sink_part SELECT%'").await;
    let scanned: i64 = scanned[0].parse().unwrap_or_else(|_| panic!("rows_scanned: {scanned:?}"));
    // The third partition holds under 2,000 of the 6,000 rows.
    assert!(scanned < 2500, "the insert scanned {scanned} rows");

    // A grouped rollup over two partitions: aggregated in each, combined,
    // inside the INSERT.
    let roll = |sink: &str, t: &str| {
        format!(
            "INSERT INTO {sink} SELECT to_timestamp(floor(extract(epoch FROM ts) / 86400) * 86400), host, count(*)::bigint, \
             coalesce(sum(n), 0)::bigint FROM {t} WHERE ts >= '2026-01-20' AND ts < '2026-02-10' GROUP BY 1, host"
        )
    };
    c.simple_query(&roll("roll_part", "pa")).await.expect("rollup from the partitions");
    c.simple_query(&roll("roll_flat", "pa_flat")).await.expect("rollup from the plain table");
    let dump = |t: &str| format!("SELECT bucket, host, events, total FROM {t} ORDER BY bucket, host");
    let (got, want) = (rows(&c, &dump("roll_part")).await, rows(&c, &dump("roll_flat")).await);
    assert!(want.len() > 100, "{}", want.len());
    assert_eq!(got, want);
}

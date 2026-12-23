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
    "SELECT avg(v), avg(n), avg(s), avg(big), avg(r), avg(amount) FROM {t}",
    "SELECT host, avg(n) FROM {t} GROUP BY host ORDER BY host",
    "SELECT avg(n), avg(v), avg(amount) FROM {t} WHERE host = 'nobody'",
    "SELECT round(avg(n), 2) AS a, avg(v)::real AS b, coalesce(avg(amount), 0) AS c, avg(n::float8) AS d, avg(v::int) AS e FROM {t}",
    "SELECT host, avg(v) FILTER (WHERE ok) AS a, count(v) FILTER (WHERE ok) AS c, sum(n) FROM {t} GROUP BY host ORDER BY host",
    "SELECT host FROM {t} GROUP BY host ORDER BY avg(v) DESC NULLS LAST, host LIMIT 4",
    "SELECT host, avg(big) AS a FROM {t} GROUP BY host ORDER BY a, host",
    "SELECT host, avg(n) AS a, count(*) AS c, max(r) AS m FROM {t} GROUP BY host HAVING avg(n) > 49 ORDER BY avg(n), host",
    "SELECT x.host, sum(x.s) FROM {t} x GROUP BY x.host HAVING avg(x.v) >= 1499 AND count(*) > 10 ORDER BY x.host LIMIT 3",
    "SELECT extract(epoch FROM ts)::bigint / 604800 AS week, avg(amount), avg(r) FROM {t} GROUP BY 1 HAVING avg(amount) < 625 ORDER BY 1",
    "SELECT count(*) FROM {t} HAVING avg(n) > 1000",
    "SELECT count(*) FROM {t} HAVING avg(n) > 10",
    // In a derived table, a `WITH` query and a join's side; beside a read
    // that names an outer column, which is left alone.
    "SELECT host, avg(n) FROM {t} GROUP BY host ORDER BY max(v) DESC NULLS LAST, host LIMIT 3",
    "SELECT count(*), max(a) FROM (SELECT host, avg(n) AS a FROM {t} WHERE ts >= '2026-02-10' GROUP BY host) q",
    "WITH w AS (SELECT host, count(*) AS c FROM {t} GROUP BY host) SELECT host, c FROM w WHERE c > 700 ORDER BY host",
    "WITH w AS (SELECT s, sum(n) AS t FROM {t} WHERE ts < '2026-02-01' GROUP BY s) SELECT w.s, w.t, q.c FROM w \
     JOIN (SELECT s, count(*) AS c FROM {t} GROUP BY s) q ON q.s = w.s ORDER BY w.s LIMIT 6",
    "SELECT q.s, (SELECT count(*) FROM {t} i WHERE i.s = q.s) FROM (SELECT DISTINCT s FROM {t} WHERE s < 3) q ORDER BY q.s",
    "SELECT count(*) FROM {t} o WHERE o.id < 40 AND o.v = (SELECT max(v) FROM (SELECT v FROM {t} WHERE id < 20) d)",
    // Not combined: read through the partitions as ever.
    "SELECT stddev(v) FROM {t}",
    "SELECT avg(n * 2) FROM {t}",
    "SELECT count(DISTINCT host), count(DISTINCT n) FROM {t}",
    "SELECT count(DISTINCT n) FILTER (WHERE ok) FROM {t}",
    "SELECT host, string_agg(DISTINCT s::text, ',') FROM {t} GROUP BY host ORDER BY host",
    "SELECT array_agg(id ORDER BY v DESC) FROM {t} WHERE id % 500 = 0",
    "SELECT DISTINCT host FROM {t} ORDER BY host",
    "SELECT DISTINCT ON (host) host, id FROM {t} ORDER BY host, id DESC",
    "SELECT x.* FROM {t} x WHERE x.id IN (5, 2500, 5999) ORDER BY x.id",
    // Distinct values, a key of each partition's groups.
    "SELECT count(DISTINCT host) FROM {t}",
    "SELECT count(DISTINCT r), count(DISTINCT r) + 1 AS more FROM {t}",
    "SELECT host, count(DISTINCT n) AS d, count(*), sum(n), avg(v), max(ts), bool_or(ok) FROM {t} GROUP BY host ORDER BY host",
    "SELECT host FROM {t} GROUP BY host HAVING count(DISTINCT s) > 29 ORDER BY count(DISTINCT n) DESC, host",
    "SELECT host, count(DISTINCT s) FROM {t} GROUP BY host HAVING avg(n) > 49 ORDER BY host",
    "SELECT count(DISTINCT lower(host)) FROM {t} WHERE host = 'nobody'",
    "SELECT array_agg(DISTINCT host), array_agg(DISTINCT s) FROM {t}",
    "SELECT ok, array_agg(DISTINCT host) FROM {t} GROUP BY ok ORDER BY ok",
    // Arrays, joined in the partitions' order.
    "SELECT array_agg(id ORDER BY ts) FROM {t}",
    "SELECT host, array_agg(id ORDER BY ts DESC) FROM {t} GROUP BY host ORDER BY host",
    "SELECT host, (array_agg(v ORDER BY ts DESC, id))[1] AS last, (array_agg(r ORDER BY ts))[1:3], count(*) FROM {t} GROUP BY host ORDER BY host",
    "SELECT host, (array_agg(amount ORDER BY ts DESC) FILTER (WHERE ok))[1] AS last FROM {t} WHERE ts >= '2026-01-20' GROUP BY host ORDER BY host",
    "SELECT array_agg(a ORDER BY ts), array_agg(ok ORDER BY ts), array_agg(ts ORDER BY ts) FROM {t} WHERE id % 400 = 3",
    "SELECT array_agg(id ORDER BY ts) FROM {t} WHERE host = 'nobody'",
    "SELECT host, array_agg(id ORDER BY ts) FROM {t} WHERE id < 30 GROUP BY host ORDER BY host",
    "SELECT array_length(array_agg(n), 1) FROM {t}",
    // `BETWEEN`, and an `AND` that joins no conditions.
    "SELECT count(*), min(id) FROM {t} WHERE ts BETWEEN '2026-02-10' AND '2026-02-20' AND n > 3",
    "SELECT count(*), min(id) FROM {t} WHERE ts NOT BETWEEN '2026-01-10' AND '2026-03-20' AND n > 3",
    "SELECT count(*) FROM {t} WHERE n BETWEEN 3 AND 9 AND ts < '2026-02-01'",
    "SELECT count(*) FROM {t} WHERE CASE WHEN n > 50 AND ts < '2026-01-10' AND n > 0 THEN false ELSE true END",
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
    assert_eq!(rows(&c, "SELECT stddev(v) AS twice_read FROM pa").await.len(), 1);
    let scanned = |like: &'static str| {
        let c = &c;
        async move {
            let r = rows(c, &format!("SELECT coalesce(sum(rows_scanned), 0)::bigint FROM pg_stat_statements WHERE query LIKE '{like}'")).await;
            r[0].parse::<i64>().unwrap_or_else(|_| panic!("rows_scanned: {r:?}"))
        }
    };
    let (count, grouped, deviation) =
        (scanned("%AS once_counted FROM pa").await, scanned("%AS once_grouped FROM pa%").await, scanned("%AS twice_read FROM pa").await);
    assert_eq!(rows(&c, "SELECT avg(v) AS once_averaged FROM pa").await.len(), 1);
    let averaged = scanned("%AS once_averaged FROM pa").await;
    assert!(averaged < ROWS + 50, "avg scanned {averaged} rows of {ROWS}");
    assert!(count < ROWS + 50, "count(*) scanned {count} rows of {ROWS}");
    assert!(grouped < ROWS + 100, "the grouped count scanned {grouped} rows of {ROWS}");
    // Ordered by an aggregate it does not select, and in a derived table.
    assert_eq!(rows(&c, "SELECT host AS once_ordered FROM pa GROUP BY host ORDER BY avg(v) DESC LIMIT 2").await.len(), 2);
    let ordered = scanned("%AS once_ordered FROM pa%").await;
    assert!(ordered < ROWS + 100, "ordered by an average, scanned {ordered} rows of {ROWS}");
    assert_eq!(rows(&c, "SELECT count(*) AS once_nested FROM (SELECT host, avg(n) FROM pa GROUP BY host) q").await, ["8"]);
    let nested = scanned("%AS once_nested FROM%").await;
    assert!(nested < ROWS + 100, "the derived table scanned {nested} rows of {ROWS}");
    // `stddev` is not combined: the control, read twice.
    assert!(deviation >= 2 * ROWS, "stddev scanned {deviation} rows of {ROWS}");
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

/// An average's digits depend on its size (`numeric` division keeps sixteen
/// significant ones): the partitions' sums over their counts print what the
/// plain table's average does, from the smallest to the largest.
#[tokio::test(flavor = "multi_thread")]
async fn an_average_prints_the_same_digits_at_every_size() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    let columns = "g int, k int, b bigint, a numeric(12,2), w numeric(28,10), z numeric(20,0), f double precision, u numeric";
    for sql in [
        format!("CREATE TABLE av ({columns}) PARTITION BY RANGE (k)"),
        "CREATE TABLE av_1 PARTITION OF av FOR VALUES FROM (0) TO (10)".to_string(),
        "CREATE TABLE av_2 PARTITION OF av FOR VALUES FROM (10) TO (20)".to_string(),
        "CREATE TABLE av_3 PARTITION OF av FOR VALUES FROM (20) TO (30)".to_string(),
        format!("CREATE TABLE av_flat ({columns})"),
    ] {
        c.simple_query(&sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // A group for each size, its rows over all three partitions.
    let mut values = Vec::new();
    for g in 0..18i64 {
        let size = 10i64.pow(g as u32);
        for k in 0..30i64 {
            let sign = if g % 3 == 2 { -1 } else { 1 };
            let b = sign * (size / 7 + k * (size / 50 + 1));
            let cents = (b % 99_999_999_999) as f64 / 100.0;
            let null = k % 7 == 3;
            values.push(format!(
                "({g}, {k}, {}, {cents:.2}, {}.{:010}, {b}, {}, {}.{})",
                if null { "NULL".to_string() } else { b.to_string() },
                b % 100_000_000_000_000_000,
                (k * 12_345_678 + 1) % 10_000_000_000,
                b as f64 * 0.25,
                g * k,
                k + 1
            ));
        }
    }
    for t in ["av", "av_flat"] {
        c.simple_query(&format!("INSERT INTO {t} VALUES {}", values.join(", "))).await.unwrap_or_else(|e| panic!("{t}: {e}"));
    }
    for statement in [
        "SELECT g, avg(b) FROM {t} GROUP BY g ORDER BY g",
        "SELECT g, avg(a) FROM {t} GROUP BY g ORDER BY g",
        "SELECT g, avg(w) FROM {t} GROUP BY g ORDER BY g",
        "SELECT g, avg(z) FROM {t} GROUP BY g ORDER BY g",
        "SELECT g, avg(u) FROM {t} GROUP BY g ORDER BY g",
        "SELECT g, avg(k), avg(g) FROM {t} GROUP BY g ORDER BY g",
        "SELECT avg(b), avg(a), avg(w), avg(z), avg(u) FROM {t}",
        "SELECT g, round(avg(f)::numeric, 3) FROM {t} GROUP BY g ORDER BY g",
    ] {
        let (got, want) = (rows(&c, &statement.replace("{t}", "av")).await, rows(&c, &statement.replace("{t}", "av_flat")).await);
        assert!(!want.is_empty(), "{statement}");
        assert_eq!(got, want, "{statement}");
    }
}

/// The partition, from 0, of `seed`'s row `id`.
fn partition_of(id: i64) -> usize {
    const DAY: i64 = 86_400;
    match id * 1250 {
        s if s < 31 * DAY => 0,
        s if s < 59 * DAY => 1,
        _ => 2,
    }
}

/// A date with no zone is that day in the session's zone where the column has
/// one, and that day as written where it has none: it reaches the partitions
/// it lies in and answers as over a plain table.
#[tokio::test(flavor = "multi_thread")]
async fn a_date_without_a_zone_reaches_its_partition_alone() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    seed(&c).await;
    for sql in [
        "CREATE TABLE lt (id bigint, ts timestamp NOT NULL) PARTITION BY RANGE (ts)",
        "CREATE TABLE lt_1 PARTITION OF lt FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "CREATE TABLE lt_2 PARTITION OF lt FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')",
        "CREATE TABLE lt_3 PARTITION OF lt FOR VALUES FROM ('2026-03-01') TO ('2026-04-01')",
        "CREATE TABLE lt_flat (id bigint, ts timestamp NOT NULL)",
        "INSERT INTO lt SELECT id, ts::timestamp FROM pa_flat",
        "INSERT INTO lt_flat SELECT id, ts::timestamp FROM pa_flat",
    ] {
        c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // In UTC each lies in, or ends exactly at the edge of, one partition.
    let conditions = [
        "ts >= '2026-03-10' AND ts < '2026-03-11'",
        "ts >= '2026-03-01' AND ts < '2026-04-01'",
        "ts < '2026-02-01'",
        "ts >= '2026-02-01 00:00:00' AND ts < '2026-03-01 00:00'",
        "ts >= '2026-03-10T05:30:00' AND ts < '2026-03-11T00:00:00.5'",
        "ts >= DATE '2026-03-10' AND ts < DATE '2026-03-12'",
        "ts >= '2026-03-10'::date AND ts < '2026-03-12'::date",
        "ts >= TIMESTAMP '2026-02-10 10:00:00' AND ts < '2026-02-11'::timestamp",
        "ts >= TIMESTAMPTZ '2026-02-10' AND ts < CAST('2026-02-11' AS timestamptz)",
        "ts >= '2026-03-01 02:00:00+02'::timestamptz AND ts < '2026-04-01'",
        "ts < '2026-01-31 22:00:00-02'::timestamptz",
        "ts = '2026-01-01'",
        "ts BETWEEN '2026-03-10' AND '2026-03-12'",
        "id > 0 AND ts BETWEEN DATE '2026-02-10' AND '2026-02-12 10:00:00'::timestamp AND id < 100000",
    ];
    let mut problems = Vec::new();
    let mut n = 0;
    for zone in ["UTC", "Europe/Sofia"] {
        c.simple_query(&format!("SET timezone = '{zone}'")).await.expect("set");
        for (part, flat) in [("pa", "pa_flat"), ("lt", "lt_flat")] {
            for condition in conditions {
                n += 1;
                let got = rows(&c, &format!("SELECT id AS zoneless_{n}_, ts FROM {part} WHERE {condition} ORDER BY id")).await;
                let want = rows(&c, &format!("SELECT id, ts FROM {flat} WHERE {condition} ORDER BY id")).await;
                // (In Sofia the first of January began before the first row.)
                assert!(zone != "UTC" || !want.is_empty(), "{condition}");
                if got != want {
                    problems.push(format!("{part} {zone} {condition}: {} rows, {} over the plain table", got.len(), want.len()));
                }
                let scanned =
                    rows(&c, &format!("SELECT max(rows_scanned)::bigint FROM pg_stat_statements WHERE query LIKE 'SELECT id AS zoneless_{n}_,%'")).await;
                let scanned: i64 = scanned[0].parse().unwrap_or_else(|_| panic!("rows_scanned: {scanned:?}"));
                // The rows of the partitions that hold a match. A month of
                // another zone can lie in two of UTC's; the matches of
                // several partitions are gathered, then read once more.
                let mut held = [0i64; 3];
                for row in &want {
                    let id: i64 = row.split(|c: char| !c.is_ascii_digit()).next().unwrap().parse().unwrap_or_else(|_| panic!("{row}"));
                    held[partition_of(id)] += 1;
                }
                let touched: Vec<usize> = (0..3).filter(|p| held[*p] > 0).collect();
                assert!(zone != "UTC" || touched.len() == 1, "{condition}: {held:?}");
                let read: i64 = touched.iter().map(|p| (0..ROWS).filter(|id| partition_of(*id) == *p).count() as i64).sum();
                let most = match touched.len() {
                    0 => 2200,
                    1 => read,
                    _ => read + want.len() as i64,
                };
                if scanned > most {
                    problems.push(format!("{part} {zone} {condition}: scanned {scanned} rows, {most} at most"));
                }
            }
        }
    }
    assert!(problems.is_empty(), "{} problems:\n{}", problems.len(), problems.join("\n"));
}

/// A `timestamp` key beside a `timestamptz` in a zone whose clock skips an
/// hour and repeats one: no partition that holds a match is passed over, with
/// the partitions cut inside those hours.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_of_offset_hides_no_partition() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    for sql in [
        "CREATE TABLE ch (id bigint, ts timestamp NOT NULL) PARTITION BY RANGE (ts)",
        "CREATE TABLE ch_1 PARTITION OF ch FOR VALUES FROM ('2026-03-01') TO ('2026-03-29 03:00')",
        "CREATE TABLE ch_2 PARTITION OF ch FOR VALUES FROM ('2026-03-29 03:00') TO ('2026-03-29 03:30')",
        "CREATE TABLE ch_3 PARTITION OF ch FOR VALUES FROM ('2026-03-29 03:30') TO ('2026-03-29 04:00')",
        "CREATE TABLE ch_4 PARTITION OF ch FOR VALUES FROM ('2026-03-29 04:00') TO ('2026-10-25 03:00')",
        "CREATE TABLE ch_5 PARTITION OF ch FOR VALUES FROM ('2026-10-25 03:00') TO ('2026-10-25 03:30')",
        "CREATE TABLE ch_6 PARTITION OF ch FOR VALUES FROM ('2026-10-25 03:30') TO ('2026-10-25 04:00')",
        "CREATE TABLE ch_7 PARTITION OF ch FOR VALUES FROM ('2026-10-25 04:00') TO ('2026-11-01')",
        "CREATE TABLE ch_flat (id bigint, ts timestamp NOT NULL)",
        "INSERT INTO ch_flat SELECT g, timestamp '2026-03-29 00:00' + g * interval '10 minutes' FROM generate_series(0, 47) g",
        "INSERT INTO ch_flat SELECT 100 + g, timestamp '2026-10-25 00:00' + g * interval '10 minutes' FROM generate_series(0, 47) g",
        "INSERT INTO ch SELECT id, ts FROM ch_flat",
        "SET timezone = 'Europe/Sofia'",
    ] {
        c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let mut problems = Vec::new();
    let mut found = 0;
    // Both changes are at 01:00 UTC.
    for day in ["2026-03-29", "2026-10-25"] {
        for at in ["00:00", "00:20", "00:30", "00:50", "01:00", "01:20", "01:30", "01:50", "02:00"] {
            for op in ["<", "<=", "=", ">=", ">"] {
                let condition = format!("ts {op} TIMESTAMPTZ '{day} {at}:00+00'");
                let got = rows(&c, &format!("SELECT id FROM ch WHERE {condition} ORDER BY id")).await;
                let want = rows(&c, &format!("SELECT id FROM ch_flat WHERE {condition} ORDER BY id")).await;
                found += want.len();
                if got != want {
                    problems.push(format!("{condition}: {got:?}, {want:?} over the plain table"));
                }
            }
        }
    }
    assert!(found > 0);
    assert!(problems.is_empty(), "{} problems:\n{}", problems.len(), problems.join("\n"));
    // 01:10 UTC is 04:10 by the clock, and 03:10, which it skipped.
    let skipped = rows(&c, "SELECT id FROM ch WHERE ts = TIMESTAMPTZ '2026-03-29 01:10:00+00' ORDER BY id").await;
    assert_eq!(skipped, rows(&c, "SELECT id FROM ch_flat WHERE id IN (19, 25) ORDER BY id").await);
}

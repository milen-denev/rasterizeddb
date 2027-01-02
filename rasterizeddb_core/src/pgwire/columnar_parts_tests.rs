//! Declared partitions and analytics tables whose rows are in row groups, in
//! row files, or in both: which rows a partition takes, by whatever statement
//! they come. The answers are PostgreSQL's.

use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;

async fn failed(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    send(db, s, sql).await.expect_err(sql)
}

async fn one(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    pg_rows(db, s, sql).await[0][0].clone().unwrap_or_default()
}

/// The rows of `sql`, their columns joined by `|`, NULL as nothing.
async fn lines(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    let rows = pg_rows(db, s, sql).await;
    let row = |r: Vec<Option<String>>| r.into_iter().map(Option::unwrap_or_default).collect::<Vec<_>>().join("|");
    rows.into_iter().map(row).collect::<Vec<_>>().join(" ")
}

/// Moves the rows of `table` that are still in row files into row groups.
async fn group(db: &Arc<Database>, table: &str) {
    super::declared_partition_statements::analytics::move_waiting(db, table).await.unwrap();
}

/// `COPY table FROM STDIN` of `data`: the tag, or the error.
async fn copy_in(db: &Arc<Database>, s: &mut Session, table: &str, data: &str) -> Result<String, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut frames = vec![b'd'];
    frames.extend_from_slice(&((data.len() + 4) as i32).to_be_bytes());
    frames.extend_from_slice(data.as_bytes());
    frames.push(b'c');
    frames.extend_from_slice(&4i32.to_be_bytes());
    s.client.write_all(&frames).await.unwrap();
    let sql = format!("COPY {table} FROM STDIN");
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, &sql, &[], false, None)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        match kind {
            b'C' => return Ok(String::from_utf8_lossy(&body).trim_end_matches('\0').to_string()),
            b'E' => return Err(String::from_utf8_lossy(&body).to_string()),
            _ => {}
        }
    }
}

fn misplaced(table: &str, e: &str) {
    assert!(e.contains("23514"), "{table}: {e}");
    assert!(e.contains(&format!("new row for relation \"{table}\" violates partition constraint")), "{table}: {e}");
}

/// A partition named by itself takes the rows of its bound and no other, by
/// each statement that writes rows and in each kind of table: one it took
/// against its bound was in `count(*)` of the parent and in no query
/// narrowed by the key.
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_takes_only_its_own_rows() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE src (id INT, d DATE, v INT)").await;
    ok(&db, &mut s, "INSERT INTO src VALUES (7, '2026-01-07', 7), (8, '2026-03-08', 8)").await;
    for (name, using) in [("ph", ""), ("pc", "columnar"), ("po", "column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {name} (id INT, d DATE, v INT) PARTITION BY RANGE (d)")).await;
        ok(&db, &mut s, &format!("CREATE TABLE {name}_1 PARTITION OF {name} FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')")).await;
        ok(&db, &mut s, &format!("CREATE TABLE {name}_2 PARTITION OF {name} FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')")).await;
        ok(&db, &mut s, &format!("CREATE TABLE {name}_d PARTITION OF {name} DEFAULT")).await;
        let p1 = format!("{name}_1");
        if !using.is_empty() {
            for p in ["1", "2", "d"] {
                ok(&db, &mut s, &format!("ALTER TABLE {name}_{p} SET ACCESS METHOD {using}")).await;
            }
        }
        // Its own rows, at both ends of the bound.
        ok(&db, &mut s, &format!("INSERT INTO {p1} VALUES (1, '2026-01-01', 1), (2, '2026-01-31', 2)")).await;
        if !using.is_empty() {
            group(&db, &p1).await;
        }
        ok(&db, &mut s, &format!("INSERT INTO {p1} VALUES (3, '2026-01-15', 3)")).await;
        assert_eq!(copy_in(&db, &mut s, &p1, "4\t2026-01-04\t4\n").await.unwrap(), "COPY 1");
        ok(&db, &mut s, &format!("INSERT INTO {p1} SELECT * FROM src WHERE id = 7")).await;
        ok(&db, &mut s, &format!("INSERT INTO {name}_d VALUES (5, '2027-01-01', 5), (6, NULL, 6)")).await;

        for sql in [
            format!("INSERT INTO {p1} VALUES (90, '2026-02-01', 0)"),
            format!("INSERT INTO {p1} (id, d) VALUES (90, '2025-12-31')"),
            format!("INSERT INTO {p1} VALUES (90, NULL, 0)"),
            format!("INSERT INTO {p1} (id) VALUES (90)"),
            format!("INSERT INTO {p1} VALUES (90, '2026-01-02', 0), (91, '2026-02-02', 0)"),
            format!("INSERT INTO {p1} SELECT * FROM src"),
        ] {
            misplaced(&p1, &failed(&db, &mut s, &sql).await);
        }
        misplaced(&p1, &copy_in(&db, &mut s, &p1, "90\t2026-01-04\t4\n91\t2026-04-04\t4\n").await.unwrap_err());
        // The default partition takes what no other one does.
        misplaced(&format!("{name}_d"), &failed(&db, &mut s, &format!("INSERT INTO {name}_d VALUES (90, '2026-01-05', 0)")).await);

        assert_eq!(lines(&db, &mut s, &format!("SELECT id FROM {name} ORDER BY id")).await, "1 2 3 4 5 6 7", "{name}");
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {name} WHERE d >= '2026-01-01' AND d < '2026-02-01'")).await, "5", "{name}");
        if using == "column_only" {
            continue;
        }
        // An UPDATE of the partition itself moves no row.
        misplaced(&p1, &failed(&db, &mut s, &format!("UPDATE {p1} SET d = '2026-02-03' WHERE id = 1")).await);
        misplaced(&p1, &failed(&db, &mut s, &format!("UPDATE {p1} SET d = d + 31 WHERE id = 1")).await);
        misplaced(&p1, &failed(&db, &mut s, &format!("UPDATE {p1} SET d = NULL WHERE id = 1")).await);
        ok(&db, &mut s, &format!("UPDATE {p1} SET d = '2026-01-20', v = 10 WHERE id = 1")).await;
        // One of the parent does.
        ok(&db, &mut s, &format!("UPDATE {name} SET d = '2026-02-03' WHERE id = 1")).await;
        assert_eq!(lines(&db, &mut s, &format!("SELECT id, d, v FROM {name}_2")).await, "1|2026-02-03|10", "{name}");
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {name} WHERE d = '2026-02-03'")).await, "1", "{name}");
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {name}")).await, "7", "{name}");
    }
}

/// The bound follows the catalogue: a table attached, detached, renamed, or
/// made a partition and written to in one block; and a default partition
/// takes fewer rows once another one is made.
#[tokio::test(flavor = "multi_thread")]
async fn a_partitions_bound_is_the_catalogues() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let mut other = session(&db);
    ok(&db, &mut s, "CREATE TABLE p (k INT, r TEXT) PARTITION BY RANGE (k)").await;
    ok(&db, &mut s, "CREATE TABLE p_d PARTITION OF p DEFAULT").await;
    ok(&db, &mut s, "CREATE TABLE t (k INT, r TEXT)").await;
    ok(&db, &mut s, "INSERT INTO t VALUES (500, 'x')").await;
    let e = failed(&db, &mut s, "ALTER TABLE p ATTACH PARTITION t FOR VALUES FROM (0) TO (100)").await;
    assert!(e.contains("23514") && e.contains("is violated by some row"), "{e}");
    ok(&db, &mut s, "INSERT INTO t VALUES (501, 'x')").await;
    ok(&db, &mut s, "DELETE FROM t").await;

    // Seen by the block that attaches it, and by others when it commits.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "ALTER TABLE p ATTACH PARTITION t FOR VALUES FROM (0) TO (100)").await;
    ok(&db, &mut s, "INSERT INTO t VALUES (1, 'x')").await;
    misplaced("t", &failed(&db, &mut s, "INSERT INTO t VALUES (100, 'x')").await);
    ok(&db, &mut s, "ROLLBACK").await;
    ok(&db, &mut other, "INSERT INTO t VALUES (500, 'x')").await;
    ok(&db, &mut other, "DELETE FROM t").await;
    ok(&db, &mut s, "ALTER TABLE p ATTACH PARTITION t FOR VALUES FROM (0) TO (100)").await;
    misplaced("t", &failed(&db, &mut other, "INSERT INTO t VALUES (100, 'x')").await);
    misplaced("p_d", &failed(&db, &mut other, "INSERT INTO p_d VALUES (99, 'x')").await);
    ok(&db, &mut other, "INSERT INTO p_d VALUES (100, 'x')").await;

    ok(&db, &mut s, "ALTER TABLE t RENAME TO p_1").await;
    misplaced("p_1", &failed(&db, &mut other, "INSERT INTO p_1 VALUES (100, 'x')").await);
    ok(&db, &mut s, "ALTER TABLE p DETACH PARTITION p_1").await;
    ok(&db, &mut other, "INSERT INTO p_1 VALUES (100, 'x')").await;
    ok(&db, &mut other, "INSERT INTO p_d VALUES (99, 'x')").await;
    // A new table of a dropped partition's name is bound to nothing.
    ok(&db, &mut s, "DROP TABLE p").await;
    ok(&db, &mut s, "CREATE TABLE p_d (k INT, r TEXT)").await;
    ok(&db, &mut other, "INSERT INTO p_d VALUES (5, 'x')").await;
}

/// LIST partitions, and an analytics table's buckets.
#[tokio::test(flavor = "multi_thread")]
async fn list_and_bucket_partitions_take_only_their_own_rows() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE l (r TEXT, v INT) PARTITION BY LIST (r)").await;
    ok(&db, &mut s, "CREATE TABLE l_a PARTITION OF l FOR VALUES IN ('a', NULL)").await;
    ok(&db, &mut s, "CREATE TABLE l_b PARTITION OF l FOR VALUES IN ('b', 'c')").await;
    ok(&db, &mut s, "INSERT INTO l_a VALUES ('a', 1), (NULL, 2)").await;
    ok(&db, &mut s, "INSERT INTO l_b VALUES ('c', 3)").await;
    misplaced("l_b", &failed(&db, &mut s, "INSERT INTO l_b VALUES (NULL, 9)").await);
    misplaced("l_a", &failed(&db, &mut s, "INSERT INTO l_a VALUES ('A', 9)").await);
    misplaced("l_a", &failed(&db, &mut s, "UPDATE l_a SET r = 'b' WHERE v = 2").await);
    ok(&db, &mut s, "UPDATE l SET r = 'b' WHERE v = 2").await;
    assert_eq!(lines(&db, &mut s, "SELECT v FROM l_b ORDER BY v").await, "2 3");

    ok(
        &db,
        &mut s,
        "CREATE ANALYTICS TABLE b (ts TIMESTAMPTZ NOT NULL, tenant BIGINT, v INT) \
         WITH (partition_interval = '1 month', partition_by = 'tenant', partitions = 2, column_only_after = '0')",
    )
    .await;
    let values: Vec<String> = (0..20).map(|i| format!("('2026-01-10 00:00:00+00', {i}, {i})")).collect();
    ok(&db, &mut s, &format!("INSERT INTO b VALUES {}, ('2026-01-10 00:00:00+00', NULL, 20)", values.join(", "))).await;
    let parts = pg_rows(&db, &mut s, "SELECT relname FROM pg_class WHERE relname LIKE 'b\\_p%' AND relkind = 'r' ORDER BY 1").await;
    let parts: Vec<String> = parts.into_iter().map(|mut r| r.remove(0).unwrap_or_default()).collect();
    assert_eq!(parts.len(), 2, "{parts:?}");
    group(&db, &parts[0]).await;
    for (own, not_own) in [(&parts[0], &parts[1]), (&parts[1], &parts[0])] {
        let tenant = one(&db, &mut s, &format!("SELECT min(tenant) FROM {own}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {own} VALUES ('2026-01-11 00:00:00+00', {tenant}, 1000)")).await;
        misplaced(not_own, &failed(&db, &mut s, &format!("INSERT INTO {not_own} VALUES ('2026-01-11 00:00:00+00', {tenant}, 1000)")).await);
        misplaced(own, &failed(&db, &mut s, &format!("INSERT INTO {own} VALUES ('2026-02-11 00:00:00+00', {tenant}, 1000)")).await);
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM b WHERE tenant = {tenant}")).await, "2");
    }
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM b").await, "23");
}

/// A generated column is no partition key, as in PostgreSQL: a row's
/// partition is chosen before the value is there.
#[tokio::test(flavor = "multi_thread")]
async fn a_generated_column_is_no_partition_key() {
    use crate::core::rql::declared_partitions::{Strategy, store_parent};
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE q (a INT, b INT GENERATED ALWAYS AS (a * 2) STORED) PARTITION BY RANGE (b)",
        "CREATE TABLE q (a INT, b INT GENERATED ALWAYS AS (a * 2) STORED) PARTITION BY LIST (b)",
        "CREATE ANALYTICS TABLE q (ts TIMESTAMPTZ NOT NULL, a INT, b INT GENERATED ALWAYS AS (a * 2) STORED) WITH (partition_by = 'b')",
    ] {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains("42P17") && e.contains("cannot use generated column in partition key"), "{sql}: {e}");
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pg_class WHERE relname = 'q'").await, "0", "{sql}");
    }
    // Nor is one whose equal values have other bytes.
    for sql in [
        "CREATE TABLE q (a INT, n TEXT COLLATE rdb_ci) PARTITION BY LIST (n)",
        "CREATE ANALYTICS TABLE q (ts TIMESTAMPTZ NOT NULL, n TEXT COLLATE rdb_ci) WITH (partition_by = 'n')",
    ] {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains("0A000") && e.contains("case-insensitive collation"), "{sql}: {e}");
        assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pg_class WHERE relname = 'q'").await, "0", "{sql}");
    }
    // Any other column may be one.
    ok(&db, &mut s, "CREATE TABLE q (a INT, b INT GENERATED ALWAYS AS (a * 2) STORED) PARTITION BY RANGE (a)").await;
    ok(&db, &mut s, "CREATE TABLE q_1 PARTITION OF q FOR VALUES FROM (0) TO (10)").await;
    ok(&db, &mut s, "CREATE TABLE q_2 PARTITION OF q FOR VALUES FROM (10) TO (20)").await;
    ok(&db, &mut s, "INSERT INTO q (a) VALUES (5), (15)").await;
    assert_eq!(lines(&db, &mut s, "SELECT a, b FROM q WHERE a = 15").await, "15|30");
    assert_eq!(lines(&db, &mut s, "SELECT a, b FROM q_1").await, "5|10");

    // One made before a case-insensitive key was refused finds its rows.
    let table = "CREATE TABLE spelt (a INT, n TEXT COLLATE rdb_ci)";
    ok(&db, &mut s, table).await;
    store_parent(&db, "spelt", Strategy::List, &["n".to_string()], &[table.to_string()], None, None).await.unwrap();
    ok(&db, &mut s, "CREATE TABLE spelt_1 PARTITION OF spelt FOR VALUES IN ('ab')").await;
    ok(&db, &mut s, "CREATE TABLE spelt_d PARTITION OF spelt DEFAULT").await;
    ok(&db, &mut s, "INSERT INTO spelt VALUES (1, 'ab'), (2, 'AB')").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM spelt WHERE n = 'Ab'").await, "2");
    // Its rows are moved by the bytes they are placed by.
    ok(&db, &mut s, "UPDATE spelt SET n = 'x' WHERE a = 3").await;
    assert_eq!(lines(&db, &mut s, "SELECT a, n FROM spelt ORDER BY a").await, "1|ab 2|AB");
    ok(&db, &mut s, "UPDATE spelt SET n = 'Ab' WHERE a = 1").await;
    assert_eq!(lines(&db, &mut s, "SELECT a, n FROM spelt ORDER BY a").await, "1|Ab 2|AB");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM spelt_1").await, "0");
    ok(&db, &mut s, "UPDATE spelt SET n = 'ab' WHERE n = 'AB'").await;
    assert_eq!(lines(&db, &mut s, "SELECT a, n FROM spelt_1 ORDER BY a").await, "1|ab 2|ab");

    // One made before that was refused, whose rows are in its default
    // partition: read, not looked for where the key says.
    let table = "CREATE TABLE old (a INT, b INT GENERATED ALWAYS AS (a * 2) STORED)";
    ok(&db, &mut s, table).await;
    store_parent(&db, "old", Strategy::Range, &["b".to_string()], &[table.to_string()], None, None).await.unwrap();
    ok(&db, &mut s, "CREATE TABLE old_1 PARTITION OF old FOR VALUES FROM (0) TO (100)").await;
    ok(&db, &mut s, "CREATE TABLE old_d PARTITION OF old DEFAULT").await;
    ok(&db, &mut s, "INSERT INTO old (a) VALUES (5), (6), (70)").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM old").await, "3");
    assert_eq!(lines(&db, &mut s, "SELECT a FROM old WHERE b = 10").await, "5");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM old WHERE b < 100").await, "2");
    assert_eq!(lines(&db, &mut s, "SELECT b FROM old ORDER BY b LIMIT 2").await, "10 12");
}

/// A partition of an analytics table with `partition_by` can be taken off
/// and attached again, which is what the restore of a dump does: each row is
/// looked at for the bucket its tenant falls in.
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_of_a_bucketed_table_is_attached_with_its_rows() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let kinds = [
        ("bi", "BIGINT", "i % 9", "3"),
        ("te", "TEXT", "'t' || (i % 9)", "'t3'"),
        ("uu", "UUID", "('00000000-0000-4000-8000-00000000000' || (i % 9))::uuid", "'00000000-0000-4000-8000-000000000003'"),
    ];
    for (n, (kind, ty, tenant, third)) in kinds.into_iter().enumerate() {
        // Rows in row groups and in row files, or in row files alone.
        let column_only = n != 1;
        let more = if column_only { ", column_only_after = '0'" } else { "" };
        let (from, to) = (format!("{kind}_from"), format!("{kind}_to"));
        let columns = format!("ts TIMESTAMPTZ NOT NULL, tenant {ty}, v INT");
        for t in [&from, &to] {
            ok(
                &db,
                &mut s,
                &format!("CREATE ANALYTICS TABLE {t} ({columns}) WITH (partition_by = 'tenant', partitions = 4, partition_interval = '1 month'{more})"),
            )
            .await;
        }
        for (low, high) in [(1, 1500), (1501, 2000)] {
            ok(
                &db,
                &mut s,
                &format!(
                    "INSERT INTO {from} SELECT TIMESTAMPTZ '2026-01-02 00:00:00+00' + (i || ' minutes')::interval, \
                     CASE WHEN i % 13 = 0 THEN NULL ELSE {tenant} END, i FROM generate_series({low}, {high}) i"
                ),
            )
            .await;
            if column_only && low == 1 {
                let parts = pg_rows(&db, &mut s, &format!("SELECT relname FROM pg_class WHERE relname LIKE '{from}\\_p%' AND relkind = 'r'")).await;
                for part in parts {
                    group(&db, part[0].as_deref().unwrap()).await;
                }
            }
        }
        let listed = crate::core::rql::declared_partitions::listing(&db).await.unwrap();
        let parts: Vec<(String, String)> =
            listed.into_iter().filter(|r| r[0] == from && !r[1].is_empty()).map(|[_, name, _, _, bound]| (name, bound)).collect();
        assert_eq!(parts.len(), 4, "{kind}: {parts:?}");
        let asked = |t: &str| format!("SELECT count(*), sum(v), count(tenant) FROM {t}");
        let of_one = |t: &str| format!("SELECT count(*), sum(v) FROM {t} WHERE tenant = {third}");
        let (all, one_tenant) = (lines(&db, &mut s, &asked(&from)).await, lines(&db, &mut s, &of_one(&from)).await);
        assert_eq!(all, "2000|2001000|1847", "{kind}");

        for (name, _) in &parts {
            ok(&db, &mut s, &format!("ALTER TABLE {from} DETACH PARTITION {name}")).await;
        }
        // One row of another bucket.
        ok(&db, &mut s, &format!("CREATE TABLE {kind}_loose ({columns})")).await;
        ok(&db, &mut s, &format!("INSERT INTO {kind}_loose SELECT * FROM {} LIMIT 5", parts[0].0)).await;
        ok(&db, &mut s, &format!("INSERT INTO {kind}_loose SELECT * FROM {} LIMIT 1", parts[1].0)).await;
        let e = failed(&db, &mut s, &format!("ALTER TABLE {to} ATTACH PARTITION {kind}_loose {}", parts[0].1)).await;
        assert!(e.contains("23514") && e.contains("is violated by some row"), "{kind}: {e}");

        for (name, bound) in &parts {
            ok(&db, &mut s, &format!("ALTER TABLE {to} ATTACH PARTITION {name} {bound}")).await;
        }
        assert_eq!(lines(&db, &mut s, &asked(&to)).await, all, "{kind}");
        assert_eq!(lines(&db, &mut s, &of_one(&to)).await, one_tenant, "{kind}");
        // A tenant's next row goes where its others are.
        ok(&db, &mut s, &format!("INSERT INTO {to} VALUES ('2026-01-20 00:00:00+00', {third}, 0), ('2026-01-20 00:00:00+00', NULL, 0)")).await;
        let listed = crate::core::rql::declared_partitions::listing(&db).await.unwrap();
        assert_eq!(listed.iter().filter(|r| r[0] == to && !r[1].is_empty()).count(), 4, "{kind}");
        let by_bucket = lines(&db, &mut s, &format!("SELECT count(*) FROM {} WHERE __rdb_bucket(tenant, 4) = 0", parts[0].0)).await;
        let bucket_zero = lines(&db, &mut s, &format!("SELECT count(*) FROM {to} WHERE __rdb_bucket(tenant, 4) = 0")).await;
        assert_eq!(by_bucket, bucket_zero, "{kind}");
        ok(&db, &mut s, &format!("DROP TABLE {kind}_loose")).await;
    }
}

/// A column-only table, or a `WITH` item, named like a column or an alias of
/// a statement that does not read it changes nothing there; where it is
/// read, it is found.
#[tokio::test(flavor = "multi_thread")]
async fn a_relation_named_like_a_column_or_an_alias_is_not_taken_for_it() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE h (id INT, k INT, d INT)").await;
    ok(&db, &mut s, "INSERT INTO h VALUES (1, 10, 3)").await;
    ok(&db, &mut s, "CREATE TABLE hh (id INT)").await;
    ok(&db, &mut s, "INSERT INTO hh VALUES (5)").await;
    ok(&db, &mut s, "CREATE TABLE ph (id INT, k INT) PARTITION BY RANGE (id)").await;
    ok(&db, &mut s, "CREATE TABLE ph_1 PARTITION OF ph FOR VALUES FROM (0) TO (10)").await;
    ok(&db, &mut s, "CREATE TABLE ph_2 PARTITION OF ph FOR VALUES FROM (10) TO (20)").await;
    ok(&db, &mut s, "INSERT INTO ph VALUES (1, 4), (11, 6)").await;
    ok(&db, &mut s, "CREATE TABLE k (a INT, b INT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO k VALUES (7, 8)").await;
    for grouped in [false, true] {
        if grouped {
            group(&db, "k").await;
        }
        for (sql, expected) in [
            ("SELECT * FROM (SELECT id, k, d FROM h) x", "1|10|3"),
            ("WITH k AS (SELECT 5 a) SELECT x.k FROM (SELECT id, k FROM h) x, k", "10"),
            ("WITH k AS (SELECT 5 a) SELECT k.a, x.id FROM (SELECT id, k FROM h) x, k", "5|1"),
            ("SELECT k.id FROM hh k", "5"),
            ("WITH k AS (SELECT 5 a) SELECT k.id FROM hh k", "5"),
            ("SELECT * FROM ph ORDER BY id", "1|4 11|6"),
            ("SELECT k FROM ph WHERE id > 5", "6"),
            // And read where it is meant.
            ("SELECT x.id, k.a FROM (SELECT id, k FROM h) x, k", "1|7"),
            ("SELECT h.id, k.b FROM h JOIN k ON k.a < h.k", "1|8"),
            ("SELECT k.id FROM hh k WHERE EXISTS (SELECT 1 FROM k WHERE k.a = 7)", "5"),
        ] {
            assert_eq!(lines(&db, &mut s, sql).await, expected, "{sql}, in row groups: {grouped}");
        }
    }
    // The table a statement deletes from is the table.
    ok(&db, &mut s, "WITH k AS (SELECT 1 id) UPDATE hh SET id = k.id + 1 FROM k WHERE k.id = 1").await;
    assert_eq!(one(&db, &mut s, "SELECT id FROM hh").await, "2");
    ok(&db, &mut s, "WITH hh AS (SELECT 2 id) DELETE FROM hh WHERE id IN (SELECT id FROM hh)").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM hh").await, "0");

    // The names of the tables a file's statements make for themselves.
    for sql in [
        "CREATE TABLE crdb_stage_0123456789abcdef (a INT)",
        "CREATE TABLE crdb_stage_p_0123456789abcdef AS SELECT 1 AS a",
        "ALTER TABLE hh RENAME TO crdb_stage_0123456789abcdef",
        "EXPORT CRDB FROM k INTO crdb_stage_0123456789abcdef",
    ] {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains("42939"), "{sql}: {e}");
    }
    ok(&db, &mut s, "CREATE TABLE crdb_stage_loads (a INT)").await;
    ok(&db, &mut s, "EXPORT CRDB FROM h INTO pieces").await;
    ok(&db, &mut s, "CREATE TABLE h2 (id INT, k INT, d INT)").await;
    ok(&db, &mut s, "IMPORT CRDB INTO h2 FROM pieces").await;
    assert_eq!(lines(&db, &mut s, "SELECT * FROM h2").await, "1|10|3");
}

/// A column's statistics target is the default in a dump: `pg_dump` before 17
/// read none as 0 and wrote `SET STATISTICS 0` for every column.
#[tokio::test(flavor = "multi_thread")]
async fn a_dump_reads_the_default_statistics_target() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE st (a INT, b TEXT) USING column_only").await;
    let oid = one(&db, &mut s, "SELECT oid FROM pg_class WHERE relname = 'st'").await;
    ok(&db, &mut s, "SET synchronize_seqscans TO off").await;
    let asked = format!(
        "SELECT\na.attrelid,\na.attnum,\na.attname,\na.attstattarget\nFROM unnest('{{{oid}}}'::pg_catalog.oid[]) AS src(tbloid)\n\
         JOIN pg_catalog.pg_attribute a ON (src.tbloid = a.attrelid) LEFT JOIN pg_catalog.pg_type t ON (a.atttypid = t.oid)\n\
         WHERE a.attnum > 0::pg_catalog.int2\nORDER BY a.attrelid, a.attnum"
    );
    assert_eq!(lines(&db, &mut s, &asked).await, format!("{oid}|1|a|-1 {oid}|2|b|-1"));
}

/// `count_if` in a continuous view needs no columnar engine, in a
/// serializable block too.
#[tokio::test(flavor = "multi_thread")]
async fn count_if_in_a_continuous_view_is_a_filtered_count() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ANALYTICS TABLE cv (ts TIMESTAMPTZ NOT NULL, v INT) WITH (partition_interval = '1 month')").await;
    ok(&db, &mut s, "INSERT INTO cv SELECT TIMESTAMPTZ '2026-10-20 00:00:00+00' + (i || ' hours')::interval, i FROM generate_series(1, 1000) i").await;
    ok(&db, &mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
    ok(
        &db,
        &mut s,
        "CREATE MATERIALIZED VIEW cv_d WITH (refresh = 'continuous') AS SELECT time_bucket('1 day', ts) AS d, count_if(v > 500), \
         count_if(v % 2 = 0) FILTER (WHERE v > 100 OR v < 10) AS n, count(*) AS c FROM cv GROUP BY 1",
    )
    .await;
    ok(&db, &mut s, "COMMIT").await;
    let want = pg_rows(
        &db,
        &mut s,
        "SELECT time_bucket('1 day', ts), count(*) FILTER (WHERE v > 500), count(*) FILTER (WHERE (v > 100 OR v < 10) AND v % 2 = 0), count(*) \
         FROM cv GROUP BY 1 ORDER BY 1",
    )
    .await;
    assert!(want.len() > 40, "{}", want.len());
    let view = "SELECT d, count_if, n, c FROM cv_d ORDER BY 1";
    assert_eq!(pg_rows(&db, &mut s, view).await, want);
    ok(&db, &mut s, "REFRESH MATERIALIZED VIEW cv_d").await;
    assert_eq!(pg_rows(&db, &mut s, view).await, want);
    assert_eq!(lines(&db, &mut s, "SELECT sum(count_if), sum(n), sum(c) FROM cv_d").await, "500|454|1000");
}

/// A bound and a compared literal with no zone are wall clocks of the
/// session's zone: read as UTC, the partition that holds the row was left
/// out and the answer had no rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_literal_without_a_zone_finds_its_partition_in_every_time_zone() {
    let db = crate::replication::test_support::in_memory_database().await;
    crate::core::session_zone::connection(async {
        let mut s = session(&db);
        ok(&db, &mut s, "SET TIME ZONE 'Europe/Athens'").await;
        ok(&db, &mut s, "CREATE TABLE z (id INT, at TIMESTAMPTZ) PARTITION BY RANGE (at)").await;
        ok(&db, &mut s, "CREATE TABLE z_1 PARTITION OF z FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')").await;
        ok(&db, &mut s, "CREATE TABLE z_2 PARTITION OF z FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')").await;
        // The month's first and last hour of Athens: in UTC another month's.
        ok(&db, &mut s, "INSERT INTO z VALUES (1, '2026-01-01 00:30:00'), (2, '2026-02-01 00:30:00'), (3, '2026-01-31 23:30:00')").await;
        assert_eq!(copy_in(&db, &mut s, "z", "4\t2026-02-01 01:00:00\n").await.unwrap(), "COPY 1");
        for grouped in [false, true] {
            if grouped {
                for p in ["z_1", "z_2"] {
                    ok(&db, &mut s, &format!("ALTER TABLE {p} SET ACCESS METHOD column_only")).await;
                }
            }
            assert_eq!(lines(&db, &mut s, "SELECT id FROM z_1 ORDER BY id").await, "1 3");
            assert_eq!(lines(&db, &mut s, "SELECT id FROM z_2 ORDER BY id").await, "2 4");
            for (condition, ids) in [
                ("at = '2026-02-01 00:30:00'", "2"),
                ("at < '2026-02-01'", "1 3"),
                ("at >= '2026-02-01'", "2 4"),
                ("at >= TIMESTAMP '2026-02-01 00:00:00'", "2 4"),
                ("at < DATE '2026-02-01'", "1 3"),
                ("at = '2026-01-31 22:30:00+00'", "2"),
                ("at < '2026-01-31 22:00:00Z'", "1 3"),
            ] {
                assert_eq!(lines(&db, &mut s, &format!("SELECT id FROM z WHERE {condition} ORDER BY id")).await, ids, "{condition}");
            }
        }
        // The same instants from another zone.
        ok(&db, &mut s, "SET TIME ZONE 'UTC'").await;
        assert_eq!(lines(&db, &mut s, "SELECT id FROM z WHERE at >= '2026-01-31 22:00:00' ORDER BY id").await, "2 4");
        assert_eq!(lines(&db, &mut s, "SELECT id FROM z WHERE at < '2026-01-31 22:00:00' ORDER BY id").await, "1 3");
    })
    .await;
}

/// A database on disk, and what closes it again as a stop of the server does.
async fn open(path: &str) -> Arc<Database> {
    Arc::new(Database::new_named(path, false, "columnar_parts").await)
}

fn close(db: Arc<Database>, s: Session, path: &str) {
    drop(s);
    drop(db);
    crate::core::wal::remove_for(path);
}

/// The partitions a continuous view has good rows of.
fn stored(db: &Arc<Database>) -> usize {
    db.views.rollups.iter().map(|k| k.iter().filter(|(name, s)| crate::core::rql::rollups::holds(db, name, s)).count()).sum()
}

/// What the store has is not trusted after a start. The view was read from
/// its whole source until two refreshes had passed, two days of a view that
/// is refreshed once a day.
#[tokio::test(flavor = "multi_thread")]
async fn a_continuous_view_is_ready_soon_after_a_start() {
    use super::declared_partition_statements::analytics::pass_now;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live").to_string_lossy().into_owned();
    std::fs::create_dir_all(&path).unwrap();
    let db = open(&path).await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE ANALYTICS TABLE av (ts TIMESTAMPTZ NOT NULL, k INT, v INT) WITH (partition_interval = '1 day')").await;
    ok(&db, &mut s, "INSERT INTO av VALUES ('2026-01-01 05:00+00', 1, 10), ('2026-01-02 05:00+00', 1, 20), ('2026-01-03 05:00+00', 2, 30)").await;
    ok(
        &db,
        &mut s,
        "CREATE MATERIALIZED VIEW av_d WITH (refresh = 'continuous', refresh_every = '1 day') AS \
         SELECT time_bucket('1 day', ts) AS d, k, count(*) AS n, sum(v) AS total FROM av GROUP BY 1, 2",
    )
    .await;
    assert_eq!(stored(&db), 3);
    let read = "SELECT d::date, k, n, total FROM av_d ORDER BY 1, 2";
    let before = "2026-01-01|1|1|10 2026-01-02|1|1|20 2026-01-03|2|1|30";
    assert_eq!(lines(&db, &mut s, read).await, before);
    close(db, s, &path);

    let db = open(&path).await;
    let mut s = session(&db);
    let mut writer = session(&db);
    assert_eq!(stored(&db), 0);
    assert_eq!(lines(&db, &mut s, read).await, before);
    // One partition has a writer at the first pass, and only waits for the next.
    ok(&db, &mut writer, "BEGIN").await;
    ok(&db, &mut writer, "INSERT INTO av VALUES ('2026-01-03 06:00+00', 2, 5)").await;
    pass_now(&db).await;
    assert_eq!(stored(&db), 2);
    ok(&db, &mut writer, "COMMIT").await;
    assert_eq!(lines(&db, &mut s, read).await, "2026-01-01|1|1|10 2026-01-02|1|1|20 2026-01-03|2|2|35");
    pass_now(&db).await;
    assert_eq!(stored(&db), 3);
    assert_eq!(lines(&db, &mut s, read).await, "2026-01-01|1|1|10 2026-01-02|1|1|20 2026-01-03|2|2|35");
    // With rows of each, the view's own time is waited for.
    ok(&db, &mut s, "INSERT INTO av VALUES ('2026-01-01 07:00+00', 1, 1)").await;
    for _ in 0..3 {
        pass_now(&db).await;
    }
    assert_eq!(stored(&db), 2);
    assert_eq!(lines(&db, &mut s, read).await, "2026-01-01|1|2|11 2026-01-02|1|1|20 2026-01-03|2|2|35");
    drop(writer);
    close(db, s, &path);
}

/// The partitions of one stretch of time, one for each `partition_by` bucket,
/// share the store's rows of it. When the retention drops one and a reader
/// holds the other, the view still has the rows of both.
#[tokio::test(flavor = "multi_thread")]
async fn a_continuous_view_has_the_bucket_that_outlives_the_other() {
    use super::declared_partition_statements::analytics::pass_now;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live").to_string_lossy().into_owned();
    std::fs::create_dir_all(&path).unwrap();
    let db = open(&path).await;
    let mut s = session(&db);
    ok(
        &db,
        &mut s,
        "CREATE ANALYTICS TABLE bv (ts TIMESTAMPTZ NOT NULL, k INT NOT NULL, v INT) \
         WITH (partition_interval = '1 day', partition_by = 'k', partitions = 2)",
    )
    .await;
    ok(&db, &mut s, "CREATE MATERIALIZED VIEW bv_k WITH (refresh = 'continuous') AS SELECT k, count(*) AS c, sum(v) AS total FROM bv GROUP BY k").await;
    // pg_dump writes an ALTER of any other replica identity, which no view takes.
    assert_eq!(pg_rows(&db, &mut s, "SELECT relkind, relreplident FROM pg_class WHERE relname = 'bv_k'").await, [[Some("m".to_string()), Some("d".to_string())]]);
    ok(&db, &mut s, "INSERT INTO bv SELECT TIMESTAMPTZ '2026-01-01 05:00+00', g, 1 FROM generate_series(1, 8) g").await;
    ok(&db, &mut s, "REFRESH MATERIALIZED VIEW bv_k").await;
    let buckets = "SELECT relname FROM pg_class WHERE relname LIKE 'bv_p%' ORDER BY 1";
    let names = lines(&db, &mut s, buckets).await;
    let names: Vec<&str> = names.split(' ').collect();
    assert_eq!(names.len(), 2, "{names:?}");
    assert_eq!(stored(&db), 2);
    let read = "SELECT count(*), sum(c), sum(total) FROM bv_k";
    assert_eq!(lines(&db, &mut s, read).await, "8|8|8");
    let mut reader = session(&db);
    ok(&db, &mut reader, "BEGIN").await;
    one(&db, &mut reader, &format!("SELECT count(*) FROM {}", names[1])).await;
    ok(&db, &mut s, "ALTER TABLE bv SET (retention = '1 day')").await;
    // The second pass aggregates the bucket that is left.
    for _ in 0..2 {
        pass_now(&db).await;
        assert_eq!(lines(&db, &mut s, buckets).await, names[1]);
        assert_eq!(lines(&db, &mut s, read).await, "8|8|8");
    }
    ok(&db, &mut reader, "COMMIT").await;
    pass_now(&db).await;
    assert_eq!(lines(&db, &mut s, buckets).await, "");
    assert_eq!(lines(&db, &mut s, read).await, "8|8|8");
    drop(reader);
    close(db, s, &path);
}

/// Two nodes that are sent each other's statements both run the job: a view
/// has a partition's rows once on each, also those kept of one the retention
/// drops on both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_continuous_view_counts_once_on_each_of_two_nodes() {
    use super::declared_partition_statements::analytics::pass_now;
    use crate::replication::config::{PeerConfig, ReplicationConfig, SyncMode};
    use std::time::Duration;
    async fn until(db: &Arc<Database>, sql: &str, want: &str) {
        let mut got = Err(String::new());
        for _ in 0..400 {
            // (The table may not be there yet.)
            let mut s = session(db);
            got = send(db, &mut s, sql).await.map(|_| String::new());
            if got.is_ok() {
                got = Ok(lines(db, &mut s, sql).await);
            }
            if got.as_deref() == Ok(want) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{sql}: {got:?}, not {want}");
    }
    let bound = [crate::replication::test_support::listener(), crate::replication::test_support::listener()];
    let ports = [bound[0].1, bound[1].1];
    let mut nodes = Vec::new();
    for (at, (socket, port)) in bound.into_iter().enumerate() {
        let db = crate::replication::test_support::in_memory_database().await;
        let config = ReplicationConfig {
            node_id: at as u64 + 1,
            listen_port: port,
            listen_addr: "127.0.0.1".to_string(),
            sync_mode: SyncMode::Async,
            reconnect_base: Duration::from_millis(25),
            reconnect_max: Duration::from_millis(200),
            peers: vec![PeerConfig::new("other", format!("127.0.0.1:{}", ports[1 - at]))],
            ..Default::default()
        };
        db.replication.set_config(config).unwrap();
        db.replication.serve_on(socket);
        Database::start_replication(db.clone()).unwrap();
        nodes.push(db);
    }
    let mut s = session(&nodes[0]);
    ok(&nodes[0], &mut s, "CREATE ANALYTICS TABLE tw (ts TIMESTAMPTZ NOT NULL, v INT) WITH (partition_interval = '1 day')").await;
    ok(
        &nodes[0],
        &mut s,
        "CREATE MATERIALIZED VIEW tw_v WITH (refresh = 'continuous') AS SELECT time_bucket('1 day', ts) AS d, count(*) AS n, sum(v) AS total FROM tw GROUP BY 1",
    )
    .await;
    ok(&nodes[0], &mut s, "INSERT INTO tw VALUES ('2026-01-01 05:00+00', 1), ('2026-01-01 06:00+00', 2), ('2026-01-02 05:00+00', 4)").await;
    let read = "SELECT d::date, n, total FROM tw_v ORDER BY 1";
    let right = "2026-01-01|2|3 2026-01-02|1|4";
    for db in &nodes {
        until(db, "SELECT count(*) FROM tw", "3").await;
        until(db, read, right).await;
    }
    // Written last on both, so that whatever a job sent has come before it.
    let mut marks = 0;
    for retention in [false, true] {
        if retention {
            ok(&nodes[0], &mut s, "ALTER TABLE tw SET (retention = '1 day')").await;
            until(&nodes[1], "SELECT count(*) FROM pg_rdb_analytics_tables WHERE retention IS NOT NULL", "1").await;
        }
        for _ in 0..3 {
            tokio::join!(pass_now(&nodes[0]), pass_now(&nodes[1]));
        }
        marks += 1;
        for (at, db) in nodes.iter().enumerate() {
            let mut s = session(db);
            ok(db, &mut s, &format!("CREATE TABLE tw_mark_{marks}_{at} (id INT PRIMARY KEY)")).await;
        }
        for (at, db) in nodes.iter().enumerate() {
            until(db, &format!("SELECT count(*) FROM tw_mark_{marks}_{}", 1 - at), "0").await;
            until(db, "SELECT count(*) FROM tw", if retention { "0" } else { "3" }).await;
            until(db, read, right).await;
        }
    }
    for db in &nodes {
        db.replication.set_active(false);
    }
}

/// A column-only partition's rows are in its row groups, not in its row
/// files: the figures and the automatic interval go by them.
#[tokio::test(flavor = "multi_thread")]
async fn an_analytics_table_shows_its_settings_and_all_its_rows() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(
        &db,
        &mut s,
        "CREATE ANALYTICS TABLE ax (ts TIMESTAMPTZ NOT NULL, tenant INT, v INT) \
         WITH (column_only_after = '0', partition_by = 'tenant', partitions = 2, row_group_size = 2048)",
    )
    .await;
    // One value of the key: all in one bucket.
    ok(&db, &mut s, "INSERT INTO ax SELECT '2026-01-05 00:00+00'::timestamptz + g * interval '1 second', 1, g FROM generate_series(1, 5000) g").await;
    let names = lines(&db, &mut s, "SELECT partition_name FROM pg_rdb_columnar_partitions WHERE table_name = 'ax'").await;
    assert!(!names.contains(' '), "{names}");
    group(&db, &names).await;
    ok(&db, &mut s, "INSERT INTO ax VALUES ('2026-01-05 12:00+00', 1, 1), ('2026-01-05 12:00+00', 1, 2)").await;
    assert_eq!(
        lines(&db, &mut s, "SELECT rows_in_columns + rows_outside, partitions FROM pg_rdb_analytics_tables").await,
        "5002|1"
    );
    assert_eq!(
        lines(&db, &mut s, "SELECT column_only_after, partition_by, buckets, row_group_size, store, store_after FROM pg_rdb_analytics_tables").await,
        "0|tenant|2|2048||"
    );
    assert!(super::declared_partition_statements::analytics::rows_in(&db, &names).await >= 5002);
    // A table by time alone has no buckets.
    ok(&db, &mut s, "CREATE ANALYTICS TABLE ay (d DATE NOT NULL, v INT)").await;
    let sql = "SELECT partition_by, buckets, row_group_size FROM pg_rdb_analytics_tables WHERE table_name = 'ay'";
    assert_eq!(lines(&db, &mut s, sql).await, "||");
}

/// A time column that is a number: its partitions are cut at the instants
/// the number stands for in the table's unit, whichever way a row comes, and
/// the retention goes by them too.
#[tokio::test(flavor = "multi_thread")]
async fn a_bigint_time_column_is_partitioned_by_its_unit() {
    use super::declared_partition_statements::analytics::pass_now;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    for (unit, per) in [("seconds", 1i64), ("milliseconds", 1_000), ("microseconds", 1_000_000)] {
        let t = format!("tu_{unit}");
        ok(
            &db,
            &mut s,
            &format!("CREATE ANALYTICS TABLE {t} (ts BIGINT NOT NULL, v INT) WITH (time_unit = '{unit}', partition_interval = '1 day', column_only_after = '0')"),
        )
        .await;
        // The first instant of 2026-01-01, the last before it, and one of 1969.
        let day = 1_767_225_600 * per;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES ({day}, 1), ({}, 2), (-1, 4)", day - 1)).await;
        for p in [format!("{t}_p20260101"), format!("{t}_p20251231"), format!("{t}_p19691231")] {
            assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {p}")).await, "1", "{p}");
            group(&db, &p).await;
        }
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES ({}, 8)", day + 86_400 * per - 1)).await;
        assert_eq!(copy_in(&db, &mut s, &t, &format!("{}\t16\n{}\t32\n", day + 5, now as i64 * per)).await.unwrap(), "COPY 2");
        assert_eq!(one(&db, &mut s, &format!("SELECT sum(v) FROM {t}_p20260101")).await, "25", "{t}");
        for (condition, total) in [
            (format!("ts >= {day} AND ts < {}", day + 86_400 * per), "25"),
            (format!("ts < {day}"), "6"),
            (format!("ts = {}", day + 5), "16"),
            ("ts < 0".to_string(), "4"),
        ] {
            assert_eq!(one(&db, &mut s, &format!("SELECT sum(v) FROM {t} WHERE {condition}")).await, total, "{t}: {condition}");
        }
        assert_eq!(
            lines(&db, &mut s, &format!("SELECT range_from, range_to FROM pg_rdb_columnar_partitions WHERE partition_name = '{t}_p20260101'")).await,
            format!("{day}|{}", day + 86_400 * per)
        );
        assert_eq!(one(&db, &mut s, &format!("SELECT time_unit FROM pg_rdb_analytics_tables WHERE table_name = '{t}'")).await, unit);
        // No instant, by a statement or by COPY: never another day's row.
        for far in [i64::MAX, i64::MIN + 1] {
            let e = failed(&db, &mut s, &format!("INSERT INTO {t} VALUES ({far}, 0)")).await;
            assert!(e.contains("22008") && e.contains(unit), "{e}");
            let e = copy_in(&db, &mut s, &t, &format!("{far}\t0\n")).await.unwrap_err();
            assert!(e.contains("22008"), "{e}");
        }
        // The view over it, its rows stored and read from the source.
        ok(
            &db,
            &mut s,
            &format!("CREATE MATERIALIZED VIEW {t}_v WITH (refresh = 'continuous') AS SELECT CASE WHEN ts < {day} THEN 1 ELSE 0 END AS early, sum(v) AS total FROM {t} GROUP BY 1"),
        )
        .await;
        assert_eq!(lines(&db, &mut s, &format!("SELECT early, total FROM {t}_v ORDER BY 1")).await, "0|57 1|6");
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES ({day}, 1)")).await;
        assert_eq!(lines(&db, &mut s, &format!("SELECT early, total FROM {t}_v ORDER BY 1")).await, "0|58 1|6");
        ok(&db, &mut s, &format!("DROP MATERIALIZED VIEW {t}_v")).await;
        // What is old goes, and what is of today stays.
        ok(&db, &mut s, &format!("ALTER TABLE {t} DROP PARTITIONS OLDER THAN '50 years'")).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT sum(v) FROM {t}")).await, "60");
        ok(&db, &mut s, &format!("ALTER TABLE {t} SET (retention = '2 days')")).await;
        pass_now(&db).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT sum(v) FROM {t}")).await, "32");
        let e = failed(&db, &mut s, &format!("ALTER TABLE {t} SET (time_unit = 'seconds')")).await;
        assert!(e.contains("0A000"), "{e}");
        ok(&db, &mut s, &format!("DROP TABLE {t}")).await;
    }
    for sql in [
        "CREATE ANALYTICS TABLE tu (ts BIGINT) WITH (time_column = 'ts')",
        "CREATE ANALYTICS TABLE tu (ts INT) WITH (time_column = 'ts', time_unit = 'seconds')",
        "CREATE ANALYTICS TABLE tu (ts TIMESTAMPTZ) WITH (time_column = 'ts', time_unit = 'seconds')",
    ] {
        let e = failed(&db, &mut s, sql).await;
        assert!(e.contains("42P16"), "{sql}: {e}");
    }
}

/// What a continuous view may ask since: each value once, the bits, any
/// value, and distinct rows. A value in two partitions is one value, whether
/// its rows are stored, read from the source, or outlived by the store.
#[tokio::test(flavor = "multi_thread")]
async fn a_continuous_view_counts_a_value_of_two_partitions_once() {
    use super::declared_partition_statements::analytics::pass_now;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    // In row files, in row groups with the row copy, and in row groups alone.
    for (t, with) in [("dr", ""), ("dc", ""), ("dn", ", column_only_after = '0'")] {
        ok(
            &db,
            &mut s,
            &format!("CREATE ANALYTICS TABLE {t} (ts TIMESTAMPTZ NOT NULL, k INT, v INT, f REAL, n NUMERIC, t TEXT) WITH (partition_interval = '1 day'{with})"),
        )
        .await;
        ok(
            &db,
            &mut s,
            &format!(
                "INSERT INTO {t} VALUES ('2026-01-01 05:00+00',1,6,1.5,1.5,'a'), ('2026-01-01 06:00+00',1,6,1.5,2.25,'a'), \
                 ('2026-01-01 07:00+00',1,NULL,NULL,NULL,NULL), ('2026-01-01 08:00+00',2,NULL,NULL,NULL,'z'), \
                 ('2026-01-02 05:00+00',1,6,2.5,1.5,'a'), ('2026-01-02 06:00+00',1,12,2.5,7,'b'), ('2026-01-02 07:00+00',2,NULL,NULL,NULL,'z'), \
                 ('2026-01-03 05:00+00',1,3,1.5,2.25,'b'), ('2026-01-03 06:00+00',3,9,4,4,'c')"
            ),
        )
        .await;
        if t == "dc" {
            ok(&db, &mut s, &format!("ALTER TABLE {t} CONVERT PARTITIONS OLDER THAN '1 day'")).await;
        }
        for (view, query) in [
            (
                "agg",
                "SELECT k, count(DISTINCT v) AS cv, sum(DISTINCT v) AS sv, avg(DISTINCT v) AS av, count(DISTINCT t) FILTER (WHERE v > 5) AS ct, \
                 avg(DISTINCT f) AS af, sum(DISTINCT n) AS sn, count(*) AS c, sum(v) AS s, bit_and(v) AS ba, bit_or(v) AS bo, bit_xor(v) AS bx, \
                 max(DISTINCT v) AS m, any_value(k) AS any_k FROM {t} GROUP BY k",
            ),
            ("one", "SELECT count(DISTINCT v) AS n FROM {t}"),
            ("rows", "SELECT DISTINCT k, t FROM {t} WHERE t IS NOT NULL"),
        ] {
            let query = query.replace("{t}", t);
            ok(&db, &mut s, &format!("CREATE MATERIALIZED VIEW {t}_{view} WITH (refresh = 'continuous') AS {query}")).await;
        }
        let read = format!("SELECT * FROM {t}_agg ORDER BY k");
        assert_eq!(
            lines(&db, &mut s, &read).await,
            "1|3|21|7.0000000000000000|2|2|10.75|6|33|0|15|9|12|1 2|0|||0|||2||||||2 3|1|9|9.0000000000000000|1|4|4|1|9|9|9|9|9|3",
            "{t}"
        );
        assert_eq!(one(&db, &mut s, &format!("SELECT n FROM {t}_one")).await, "4", "{t}");
        assert_eq!(lines(&db, &mut s, &format!("SELECT * FROM {t}_rows ORDER BY 1, 2")).await, "1|a 1|b 2|z 3|c", "{t}");
        // A stored partition written to again, and a new one.
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES ('2026-01-03 07:00+00',3,10,1,1,'a'), ('2026-01-04 05:00+00',4,6,1.5,1.5,'a')")).await;
        let after = "1|3|21|7.0000000000000000|2|2|10.75|6|33|0|15|9|12|1 2|0|||0|||2||||||2 \
                     3|2|19|9.5000000000000000|2|2.5|5|2|19|8|11|3|10|3 4|1|6|6.0000000000000000|1|1.5|1.5|1|6|6|6|6|6|4";
        assert_eq!(lines(&db, &mut s, &read).await, after, "{t}");
        for view in ["agg", "one", "rows"] {
            ok(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW {t}_{view}")).await;
        }
        assert_eq!(lines(&db, &mut s, &read).await, after, "{t}");
        assert_eq!(one(&db, &mut s, &format!("SELECT n FROM {t}_one")).await, "5", "{t}");
        // What is counted once follows a renamed column, also when a
        // partition is counted again.
        ok(&db, &mut s, &format!("ALTER TABLE {t} RENAME COLUMN v TO worth")).await;
        assert_eq!(lines(&db, &mut s, &read).await, after, "{t}");
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES ('2026-01-04 06:00+00',4,6,1.5,1.5,'a')")).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT cv || ' ' || sv || ' ' || ct || ' ' || c FROM {t}_agg WHERE k = 4")).await, "1 6 1 2", "{t}");
        ok(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW {t}_agg")).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT cv || ' ' || sv || ' ' || ct || ' ' || c FROM {t}_agg WHERE k = 4")).await, "1 6 1 2", "{t}");
        ok(&db, &mut s, &format!("REFRESH MATERIALIZED VIEW {t}_one")).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT n FROM {t}_one")).await, "5", "{t}");
        let after = after.replace("4|1|6|6.0000000000000000|1|1.5|1.5|1|6|6|6|6|6|4", "4|1|6|6.0000000000000000|1|1.5|1.5|2|12|6|6|0|6|4");
        // The partitions go, and what the views have of them stays.
        ok(&db, &mut s, &format!("ALTER TABLE {t} SET (retention = '1 day')")).await;
        pass_now(&db).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {t}")).await, "0", "{t}");
        assert_eq!(lines(&db, &mut s, &read).await, after, "{t}");
        assert_eq!(one(&db, &mut s, &format!("SELECT n FROM {t}_one")).await, "5", "{t}");
        assert_eq!(lines(&db, &mut s, &format!("SELECT * FROM {t}_rows ORDER BY 1, 2")).await, "1|a 1|b 2|z 3|a 3|c 4|a", "{t}");
        for view in ["agg", "one", "rows"] {
            ok(&db, &mut s, &format!("DROP MATERIALIZED VIEW {t}_{view}")).await;
        }
        ok(&db, &mut s, &format!("DROP TABLE {t}")).await;
    }
}

/// A `character(n)` key is the same value with and without its blanks, in a
/// bound, in a row and in a condition.
#[tokio::test(flavor = "multi_thread")]
async fn a_blank_at_the_end_of_a_character_key_counts_for_nothing() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for (t, using) in [("lh", ""), ("lc", "columnar"), ("lo", "column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {t} (c CHAR(4), v INT) PARTITION BY LIST (c)")).await;
        ok(&db, &mut s, &format!("CREATE TABLE {t}_a PARTITION OF {t} FOR VALUES IN ('ab  ')")).await;
        ok(&db, &mut s, &format!("CREATE TABLE {t}_b PARTITION OF {t} FOR VALUES IN ('cd')")).await;
        if !using.is_empty() {
            for p in ["a", "b"] {
                ok(&db, &mut s, &format!("ALTER TABLE {t}_{p} SET ACCESS METHOD {using}")).await;
            }
        }
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES ('ab', 1), ('ab ', 2), ('cd  ', 4)")).await;
        if !using.is_empty() {
            group(&db, &format!("{t}_a")).await;
        }
        ok(&db, &mut s, &format!("INSERT INTO {t}_a VALUES ('ab', 8), ('ab   ', 16)")).await;
        assert_eq!(copy_in(&db, &mut s, t, "ab \t32\ncd\t64\n").await.unwrap(), "COPY 2");
        misplaced(&format!("{t}_a"), &failed(&db, &mut s, &format!("INSERT INTO {t}_a VALUES ('cd', 0)")).await);
        failed(&db, &mut s, &format!("CREATE TABLE {t}_x PARTITION OF {t} FOR VALUES IN ('ab')")).await;
        assert_eq!(one(&db, &mut s, &format!("SELECT sum(v) FROM {t}_a")).await, "59", "{t}");
        assert_eq!(one(&db, &mut s, &format!("SELECT sum(v) FROM {t}_b")).await, "68", "{t}");
        for (condition, total) in [("c = 'ab '", "59"), ("c = 'ab'::text", "59"), ("c IN ('ab', 'cd ')", "127")] {
            assert_eq!(one(&db, &mut s, &format!("SELECT sum(v) FROM {t} WHERE {condition}")).await, total, "{t}: {condition}");
        }
        if using != "column_only" {
            ok(&db, &mut s, &format!("UPDATE {t} SET c = 'cd ' WHERE v = 1")).await;
            assert_eq!(one(&db, &mut s, &format!("SELECT sum(v) FROM {t}_b")).await, "69", "{t}");
        }
    }
}

/// While a parent's UPDATE writes one partition, a trigger's UPDATE of
/// another one by its own name is held to that one's bound: nothing would
/// move its rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_trigger_does_not_misplace_another_partitions_row() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE tm (k INT, v INT, PRIMARY KEY (k, v)) PARTITION BY RANGE (k)",
        "CREATE TABLE tm_1 PARTITION OF tm FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE tm_2 PARTITION OF tm FOR VALUES FROM (10) TO (20)",
        "INSERT INTO tm VALUES (1, 1), (2, 2), (11, 3)",
        "CREATE FUNCTION tmf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE tm_2 SET k = 5 WHERE v = 3; RETURN NULL; END $$",
        "CREATE TRIGGER tmt AFTER UPDATE ON tm_1 FOR EACH ROW EXECUTE FUNCTION tmf()",
    ] {
        ok(&db, &mut s, sql).await;
    }
    misplaced("tm_2", &failed(&db, &mut s, "UPDATE tm SET k = k + 1 WHERE k = 1").await);
    ok(&db, &mut s, "CREATE OR REPLACE FUNCTION tmf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN UPDATE tm_2 SET k = k + 1 WHERE v = 3; RETURN NULL; END $$").await;
    ok(&db, &mut s, "UPDATE tm SET k = k + 1 WHERE k = 1").await;
    assert_eq!(lines(&db, &mut s, "SELECT * FROM tm ORDER BY v").await, "2|1 2|2 12|3");
}

/// The days of a view are those of the session that reads it, also of the
/// rows the store has: it had made them of UTC's days, and one answer mixed
/// the two.
#[tokio::test(flavor = "multi_thread")]
async fn a_continuous_view_goes_by_the_time_zone_of_its_reader() {
    use super::declared_partition_statements::analytics::pass_now;
    let db = crate::replication::test_support::in_memory_database().await;
    crate::core::session_zone::connection(async {
        let mut s = session(&db);
        ok(&db, &mut s, "CREATE ANALYTICS TABLE zv (ts TIMESTAMPTZ NOT NULL, v INT) WITH (partition_interval = '1 day')").await;
        // 23:00 of the first is 01:00 of the second in Athens.
        ok(&db, &mut s, "INSERT INTO zv VALUES ('2026-01-01 10:00+00', 1), ('2026-01-01 23:00+00', 2), ('2026-01-02 10:00+00', 4)").await;
        for (view, key) in [("zv_day", "date_trunc('day', ts)"), ("zv_date", "ts::date"), ("zv_hour", "date_trunc('hour', ts)"), ("zv_utc", "(ts AT TIME ZONE 'UTC')::date")] {
            ok(&db, &mut s, &format!("CREATE MATERIALIZED VIEW {view} WITH (refresh = 'continuous') AS SELECT {key} AS d, sum(v) AS total FROM zv GROUP BY 1")).await;
        }
        let totals = |view: &str| format!("SELECT total FROM {view} ORDER BY d");
        assert_eq!(lines(&db, &mut s, "SELECT d, total FROM zv_date ORDER BY d").await, "2026-01-01|3 2026-01-02|4");
        // One partition's rows are read from the source, beside the stored.
        ok(&db, &mut s, "INSERT INTO zv VALUES ('2026-01-02 23:30+00', 8)").await;
        ok(&db, &mut s, "SET TIME ZONE 'Europe/Athens'").await;
        assert_eq!(lines(&db, &mut s, "SELECT d, total FROM zv_date ORDER BY d").await, "2026-01-01|1 2026-01-02|6 2026-01-03|8");
        assert_eq!(lines(&db, &mut s, &totals("zv_day")).await, "1 6 8");
        assert_eq!(lines(&db, &mut s, &totals("zv_hour")).await, "1 2 4 8");
        assert_eq!(lines(&db, &mut s, &totals("zv_utc")).await, "3 12");
        ok(&db, &mut s, "SET TIME ZONE 'UTC'").await;
        assert_eq!(lines(&db, &mut s, "SELECT d, total FROM zv_date ORDER BY d").await, "2026-01-01|3 2026-01-02|12");
        // What only the store has cannot be cut into other days.
        ok(&db, &mut s, "ALTER TABLE zv SET (retention = '1 day')").await;
        pass_now(&db).await;
        assert_eq!(lines(&db, &mut s, &totals("zv_day")).await, "3 12");
        ok(&db, &mut s, "SET TIME ZONE 'Europe/Athens'").await;
        let e = failed(&db, &mut s, &totals("zv_day")).await;
        assert!(e.contains("0A000") && e.contains("TIME ZONE"), "{e}");
        assert_eq!(lines(&db, &mut s, &totals("zv_hour")).await, "1 2 4 8");
        assert_eq!(lines(&db, &mut s, &totals("zv_utc")).await, "3 12");
    })
    .await;
}

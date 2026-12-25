//! What a client is told of a database's objects, and what outlives them:
//! defaults, partial and expression indexes, enum types in views, partitions'
//! keys, the reads of SQLAlchemy, Django and pg_dumpall, and the order of a
//! long series. The answers are PostgreSQL 18's.

use super::correlated_subquery_tests::{pg_named, pg_rows};
use super::owner_tests::{ok, send, session};

/// Rows with `NULL` as `-`, joined by `|`.
fn shown(rows: Vec<Vec<Option<String>>>) -> Vec<String> {
    rows.into_iter()
        .map(|row| row.into_iter().map(|v| v.unwrap_or_else(|| "-".to_string())).collect::<Vec<_>>().join("|"))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_of_joined_literals_is_their_text() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE w2 (id int, r text DEFAULT 'a' || 'b', s text DEFAULT ('it''s ' || 'x'))").await;
    ok(&db, &mut s, "INSERT INTO w2 (id) VALUES (1)").await;
    assert_eq!(shown(pg_rows(&db, &mut s, "SELECT r, s FROM w2").await), ["ab|it's x"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partial_index_goes_with_its_table_and_follows_its_name() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let listed = "SELECT tablename, indexname FROM pg_indexes WHERE indexname = 'kq1'";
    ok(&db, &mut s, "CREATE TABLE z9 (id int, q int)").await;
    ok(&db, &mut s, "CREATE INDEX kq1 ON z9 (q) WHERE q > 5").await;
    ok(&db, &mut s, "DROP TABLE z9").await;
    ok(&db, &mut s, "CREATE TABLE z9 (id int, other text)").await;
    assert!(pg_rows(&db, &mut s, listed).await.is_empty());
    ok(&db, &mut s, "CREATE INDEX kq1 ON z9 (lower(other))").await;
    ok(&db, &mut s, "ALTER TABLE z9 RENAME TO z10").await;
    assert_eq!(shown(pg_rows(&db, &mut s, listed).await), ["z10|kq1"]);
    ok(&db, &mut s, "DROP TABLE z10").await;

    // One that release 1.2.9 left behind its table.
    let left = "INSERT INTO __rdb_index_decl (name, tbl, items, predicate) VALUES ('kq1', 'z9', 'q', 'q > 5')";
    crate::core::rql::declared_indexes::run(&db, left, None).await.unwrap();
    ok(&db, &mut s, "CREATE TABLE z9 (id int, other text)").await;
    assert!(pg_rows(&db, &mut s, listed).await.is_empty());
    ok(&db, &mut s, "CREATE INDEX kq1 ON z9 (lower(other))").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partial_index_follows_a_renamed_column_and_a_block() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let listed = "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'ib' ORDER BY 1";
    let create = "CREATE TABLE ib (id int, q int, \"My Col\" text)";
    ok(&db, &mut s, create).await;
    ok(&db, &mut s, "CREATE INDEX ib_a ON ib (q) WHERE (q > 5) AND (id < 3)").await;
    ok(&db, &mut s, "CREATE INDEX ib_b ON ib (\"My Col\") WHERE id IN (1, 2)").await;
    let keys = "SELECT indkey::text FROM pg_index WHERE indexrelid = 'ib_b'::regclass";
    assert_eq!(shown(pg_rows(&db, &mut s, keys).await), ["3"]);
    ok(&db, &mut s, "ALTER TABLE ib RENAME COLUMN q TO n").await;
    let held = [
        "ib_a|CREATE INDEX ib_a ON public.ib USING btree (n) WHERE ((n > 5) AND (id < 3))",
        "ib_b|CREATE INDEX ib_b ON public.ib USING btree (\"My Col\") WHERE (id = ANY (ARRAY[1, 2]))",
    ];
    assert_eq!(shown(pg_rows(&db, &mut s, listed).await), held);
    // One whose expression or predicate reads a dropped column goes with it.
    ok(&db, &mut s, "CREATE TABLE ig (a text, b int, c date)").await;
    ok(&db, &mut s, "CREATE INDEX ig_e ON ig (lower(a), b)").await;
    ok(&db, &mut s, "CREATE INDEX ig_p ON ig (b) WHERE length(a) > 3").await;
    ok(&db, &mut s, "CREATE INDEX ig_c ON ig (b) WHERE c > date '2020-01-01' AND b IS NOT NULL").await;
    let left = "SELECT indexname FROM pg_indexes WHERE tablename = 'ig' ORDER BY 1";
    assert_eq!(shown(pg_rows(&db, &mut s, left).await), ["ig_c", "ig_e", "ig_p"]);
    ok(&db, &mut s, "ALTER TABLE ig DROP COLUMN a").await;
    assert_eq!(shown(pg_rows(&db, &mut s, left).await), ["ig_c"]);
    // A block's DROP: taken back with it, and done with it.
    for (end, left) in [("ROLLBACK", 2), ("COMMIT", 0)] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "DROP TABLE ib").await;
        ok(&db, &mut s, "CREATE TABLE ib (id int, n int, \"My Col\" text)").await;
        ok(&db, &mut s, end).await;
        assert_eq!(pg_rows(&db, &mut s, listed).await.len(), left, "{end}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_view_keeps_the_enum_its_query_names() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TYPE mood AS ENUM ('sad', 'ok')").await;
    ok(&db, &mut s, "CREATE TABLE ev (id int, m mood)").await;
    ok(&db, &mut s, "INSERT INTO ev VALUES (1, 'sad'), (2, 'ok')").await;
    ok(&db, &mut s, "CREATE VIEW ev1 AS SELECT id, 'ok'::mood AS x FROM ev WHERE m = 'sad'::mood").await;
    assert_eq!(shown(pg_rows(&db, &mut s, "SELECT id, x FROM ev1").await), ["1|ok"]);
    let definition = shown(pg_rows(&db, &mut s, "SELECT definition FROM pg_views WHERE viewname = 'ev1'").await).remove(0);
    assert!(definition.contains("'sad'::mood") && !definition.contains("::text"), "{definition}");
    let typed = "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'ev1'::regclass AND attname = 'x'";
    assert_eq!(shown(pg_rows(&db, &mut s, typed).await), ["mood"]);
    let refused = send(&db, &mut s, "DROP TYPE mood").await.unwrap_err();
    assert!(refused.contains("2BP01"), "{refused}");
    ok(&db, &mut s, "ALTER TYPE mood RENAME VALUE 'sad' TO 'low'").await;
    assert_eq!(shown(pg_rows(&db, &mut s, "SELECT id, x FROM ev1").await), ["1|ok"]);
    // The other spelling of a cast.
    ok(&db, &mut s, "CREATE VIEW ev2 AS SELECT id FROM ev WHERE m = CAST('low' AS mood)").await;
    ok(&db, &mut s, "ALTER TYPE mood RENAME VALUE 'low' TO 'down'").await;
    assert_eq!(shown(pg_rows(&db, &mut s, "SELECT id FROM ev2").await), ["1"]);
    let refused = send(&db, &mut s, "SELECT CAST('bad' AS mood)").await.unwrap_err();
    assert!(refused.contains("22P02"), "{refused}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_has_its_own_key_and_a_missing_constraint_may_be_dropped() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ptl (id int, m text, k int, PRIMARY KEY (id, m)) PARTITION BY LIST (m)").await;
    ok(&db, &mut s, "CREATE TABLE ptl_a PARTITION OF ptl FOR VALUES IN ('a')").await;
    let keys = "SELECT conname, contype FROM pg_constraint WHERE conrelid = 'ptl_a'::regclass AND contype <> 'n'";
    assert_eq!(shown(pg_rows(&db, &mut s, keys).await), ["ptl_a_pkey|p"]);
    ok(&db, &mut s, "ALTER TABLE ptl DROP CONSTRAINT IF EXISTS nosuch").await;
    ok(&db, &mut s, "ALTER TABLE ptl DROP CONSTRAINT IF EXISTS ptl_pkey").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_as_regclass_is_quoted_where_it_has_to_be() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE \"All Types\" (id int PRIMARY KEY)").await;
    ok(&db, &mut s, "CREATE TABLE \"Mixed\" (id int)").await;
    let sql = "SELECT conrelid::regclass::text, conname FROM pg_constraint WHERE contype = 'p'";
    assert_eq!(shown(pg_rows(&db, &mut s, sql).await), ["\"All Types\"|All Types_pkey"]);
    assert_eq!(shown(pg_rows(&db, &mut s, "SELECT 'public.\"Mixed\"'::regclass::text").await), ["\"Mixed\""]);
    let (names, rows) = pg_named(&db, &mut s, "SELECT to_regtype('int4'), to_regtype('nosuch'), to_regclass('nosuch')").await;
    assert_eq!(names, ["to_regtype", "to_regtype", "to_regclass"]);
    assert_eq!(shown(rows), ["integer|-|-"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_series_is_in_order() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE o (id serial, v int)").await;
    ok(&db, &mut s, "INSERT INTO o (v) SELECT g FROM generate_series(1, 30000) g").await;
    assert_eq!(shown(pg_rows(&db, &mut s, "SELECT count(*) FROM o WHERE id <> v").await), ["0"]);
    let last = "SELECT g FROM generate_series(1, 30000) g OFFSET 29998";
    assert_eq!(shown(pg_rows(&db, &mut s, last).await), ["29999", "30000"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn arrays_in_a_select_list_stand_side_by_side() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE rfa (id int, a int[], b int[])").await;
    ok(&db, &mut s, "INSERT INTO rfa VALUES (1, '{1,2}', '{5}'), (2, '{}', NULL), (3, '{7}', '{8,9}')").await;
    let (names, rows) = pg_named(&db, &mut s, "SELECT id, unnest(a), unnest(b) FROM rfa ORDER BY 1, 2").await;
    assert_eq!(names, ["id", "unnest", "unnest"]);
    assert_eq!(shown(rows), ["1|1|5", "1|2|-", "3|7|8", "3|-|9"]);
    let sql = "SELECT unnest(ARRAY[1, 2]) AS x, unnest(ARRAY['a'])";
    let (names, rows) = pg_named(&db, &mut s, sql).await;
    assert_eq!(names, ["x", "unnest"]);
    assert_eq!(shown(rows), ["1|a", "2|-"]);
    let sql = "SELECT id, generate_subscripts(a, 1), unnest(a) AS v FROM rfa ORDER BY 1, 2";
    let (names, rows) = pg_named(&db, &mut s, sql).await;
    assert_eq!(names, ["id", "generate_subscripts", "v"]);
    assert_eq!(shown(rows), ["1|1|1", "1|2|2", "3|1|7"]);
    let sql = "SELECT unnest(ARRAY[4, 5]) AS u, generate_subscripts(ARRAY[4, 5], 1)";
    assert_eq!(shown(pg_rows(&db, &mut s, sql).await), ["4|1", "5|2"]);
    let sql = "SELECT * FROM rfa r, unnest(r.a, r.b) WITH ORDINALITY k(x, y, n) ORDER BY id, n";
    let (names, rows) = pg_named(&db, &mut s, sql).await;
    assert_eq!(names, ["id", "a", "b", "x", "y", "n"]);
    assert_eq!(
        shown(rows),
        ["1|{1,2}|{5}|1|5|1", "1|{1,2}|{5}|2|-|2", "3|{7}|{8,9}|7|8|1", "3|{7}|{8,9}|-|9|2"]
    );
}

/// The parts of SQLAlchemy's and Django's reads of a table that were refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tables_indexes_and_sequence_are_read_as_an_orm_reads_them() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE rf (id serial PRIMARY KEY, a text, b int, UNIQUE (a, b))").await;
    ok(&db, &mut s, "CREATE INDEX rf_l ON rf (lower(a), b)").await;
    let sql = "SELECT relname, unnest(indkey) AS k, generate_subscripts(indkey, 1) AS ord FROM pg_index \
               JOIN pg_class c ON c.oid = indexrelid WHERE indrelid = 'rf'::regclass ORDER BY 1, 3";
    assert_eq!(
        shown(pg_rows(&db, &mut s, sql).await),
        ["rf_a_b_key|2|0", "rf_a_b_key|3|1", "rf_l|0|0", "rf_l|3|1", "rf_pkey|1|0"]
    );
    let sql = "SELECT pg_get_indexdef('rf_l'::regclass, 1, true), pg_get_indexdef('rf_l'::regclass, 2, true)";
    assert_eq!(shown(pg_rows(&db, &mut s, sql).await), ["lower(a)|b"]);
    let sql = "SELECT count(*) FROM pg_index WHERE indrelid = 'rf'::regclass AND indexprs IS NOT NULL";
    assert_eq!(shown(pg_rows(&db, &mut s, sql).await), ["1"]);
    let sql = "SELECT a.attname, (SELECT s.seqincrement FROM pg_catalog.pg_sequence s WHERE s.seqrelid = \
               CAST(CAST(pg_catalog.pg_get_serial_sequence(CAST(CAST(a.attrelid AS REGCLASS) AS TEXT), a.attname) \
               AS REGCLASS) AS OID)) AS step FROM pg_catalog.pg_attribute a \
               WHERE a.attrelid = 'rf'::regclass AND a.attnum IN (1, 2) ORDER BY a.attnum";
    assert_eq!(shown(pg_rows(&db, &mut s, sql).await), ["id|1", "a|-"]);
    assert_eq!(shown(pg_rows(&db, &mut s, "SELECT CAST(oid AS regclass) FROM pg_class WHERE relname = 'rf'").await), ["rf"]);
    let sql = "SELECT acldefault('r', 10), acldefault('d', 10), acldefault('c', 10)";
    assert_eq!(
        shown(pg_rows(&db, &mut s, sql).await),
        ["{postgres=arwdDxtm/postgres}|{=Tc/postgres,postgres=CTc/postgres}|{}"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_a_cursor_reads_is_not_changed_under_it() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE c1 (id int PRIMARY KEY, v int)").await;
    ok(&db, &mut s, "CREATE TABLE c2 (id int)").await;
    ok(&db, &mut s, "CREATE VIEW vc AS SELECT * FROM c1").await;
    for query in ["SELECT * FROM c1", "SELECT id FROM vc", "SELECT count(*) FROM c2, c1"] {
        for (change, what) in [
            ("DROP TABLE c1 CASCADE", "DROP TABLE"),
            ("TRUNCATE c1", "TRUNCATE"),
            ("ALTER TABLE c1 ADD COLUMN z int", "ALTER TABLE"),
            ("CREATE INDEX ci ON c1 (v)", "CREATE INDEX"),
        ] {
            ok(&db, &mut s, "BEGIN").await;
            ok(&db, &mut s, &format!("DECLARE b CURSOR FOR {query}")).await;
            let refused = send(&db, &mut s, change).await.unwrap_err();
            let message = format!("cannot {what} \"c1\" because it is being used by active queries in this session");
            assert!(refused.contains("55006") && refused.contains(&message), "{query}: {change}: {refused}");
            ok(&db, &mut s, "ROLLBACK").await;
        }
    }
    // What depends on the table comes first, and the view is still there.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE b CURSOR FOR SELECT * FROM c1").await;
    let refused = send(&db, &mut s, "DROP TABLE c1").await.unwrap_err();
    assert!(refused.contains("2BP01"), "{refused}");
    ok(&db, &mut s, "ROLLBACK").await;
    assert!(pg_rows(&db, &mut s, "SELECT id FROM vc").await.is_empty());
    // A partition under its parent's cursor, and a temporary table.
    ok(&db, &mut s, "CREATE TABLE cp (id int, m int) PARTITION BY LIST (m)").await;
    ok(&db, &mut s, "CREATE TABLE cp1 PARTITION OF cp FOR VALUES IN (1)").await;
    ok(&db, &mut s, "CREATE TABLE cp2 PARTITION OF cp FOR VALUES IN (2)").await;
    ok(&db, &mut s, "CREATE TEMP TABLE ct (id int)").await;
    for (read, change, refusal) in [
        ("cp", "DROP TABLE cp1", Some("cannot DROP TABLE \"cp1\"")),
        ("cp", "TRUNCATE cp1", Some("cannot TRUNCATE \"cp1\"")),
        ("cp1", "DROP TABLE cp", Some("cannot DROP TABLE \"cp1\"")),
        ("cp1", "DROP TABLE cp2", None),
        ("ct", "DROP TABLE ct", Some("cannot DROP TABLE \"ct\"")),
        ("ct", "TRUNCATE ct", Some("cannot TRUNCATE \"ct\"")),
    ] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, &format!("DECLARE b CURSOR FOR SELECT * FROM {read}")).await;
        match (send(&db, &mut s, change).await, refusal) {
            (Ok(_), None) => {}
            (Err(e), Some(message)) => assert!(e.contains("55006") && e.contains(message), "{read}: {change}: {e}"),
            (other, _) => panic!("{read}: {change}: {other:?}"),
        }
        ok(&db, &mut s, "ROLLBACK").await;
    }
    // Another table, a rename, a WITH item of that name, and a closed cursor.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "DECLARE b CURSOR FOR SELECT * FROM c1").await;
    ok(&db, &mut s, "TRUNCATE c2").await;
    ok(&db, &mut s, "ALTER TABLE c1 RENAME COLUMN v TO w").await;
    ok(&db, &mut s, "CLOSE b").await;
    ok(&db, &mut s, "DECLARE d CURSOR FOR WITH c1 AS (SELECT 1 AS x) SELECT * FROM c1").await;
    ok(&db, &mut s, "ALTER TABLE c1 ADD COLUMN z int").await;
    ok(&db, &mut s, "COMMIT").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_may_be_missing_with_its_table() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE c1 (id int)").await;
    ok(&db, &mut s, "DROP POLICY IF EXISTS p1 ON nosuch").await;
    ok(&db, &mut s, "DROP POLICY IF EXISTS p1 ON c1").await;
    let refused = send(&db, &mut s, "DROP POLICY p1 ON nosuch").await.unwrap_err();
    assert!(refused.contains("42P01") && refused.contains("relation \"nosuch\" does not exist"), "{refused}");
}

//! Statements that copy many rows (`INSERT … SELECT`, `CREATE TABLE … AS`, a
//! `WITH` item, an import, an `ALTER TABLE` that writes a table again) hold
//! them as they were read and write them piece by piece. To a client each is
//! one statement: every answer here is PostgreSQL 18's. While a
//! [`SmallPieces`] lives a piece is of three rows.

use super::columnar_crdb_tests::{copied, copy_in};
use super::columnar_settle_tests::{failed, tag};
use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, session};
use super::*;
use crate::core::rql::row_pieces::SmallPieces;

/// The rows of `sql`, each its values between bars.
async fn rows(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    let rows = pg_rows(db, s, sql).await;
    rows.into_iter().map(|row| row.into_iter().map(Option::unwrap_or_default).collect::<Vec<_>>().join("|")).collect()
}

async fn all(db: &Arc<Database>, s: &mut Session, statements: &[&str]) {
    for sql in statements {
        ok(db, s, sql).await;
    }
}

/// Makes the table `name` as `kind` says: with its storage, or as one
/// partitioned by its column `a` at 5.
async fn table(db: &Arc<Database>, s: &mut Session, kind: &str, name: &str, columns: &str) {
    if kind != "partitioned" {
        ok(db, s, &format!("CREATE TABLE {name} ({columns}){kind}")).await;
        return;
    }
    ok(db, s, &format!("CREATE TABLE {name} ({columns}) PARTITION BY RANGE (a)")).await;
    ok(db, s, &format!("CREATE TABLE {name}_lo PARTITION OF {name} FOR VALUES FROM (0) TO (5)")).await;
    ok(db, s, &format!("CREATE TABLE {name}_hi PARTITION OF {name} FOR VALUES FROM (5) TO (5000)")).await;
}

/// Ten rows, with a NULL in each column but the first.
async fn source(db: &Arc<Database>, s: &mut Session) {
    ok(db, s, "CREATE TABLE src (a int, v text, n numeric(10,2), ts timestamptz, arr int[], j jsonb)").await;
    ok(
        db,
        s,
        "INSERT INTO src SELECT i, nullif('it''s ' || i, 'it''s 4'), nullif(i * 1.25, 5), \
         timestamptz '2026-01-01 00:00:00+00' + i * interval '1 hour', CASE WHEN i <> 5 THEN ARRAY[i, NULL] END, \
         CASE WHEN i <> 6 THEN jsonb_build_object('k', i) END FROM generate_series(1, 10) i",
    )
    .await;
}

/// The rows of a query are written in its order, returned in it, numbered in
/// it, and all of one instant.
#[tokio::test(flavor = "multi_thread")]
async fn the_rows_of_a_query_are_written_and_returned_in_order() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    source(&db, &mut s).await;
    let _small = SmallPieces::new();
    for (at, kind) in ["", " USING columnar", " USING column_only", "partitioned"].into_iter().enumerate() {
        let t = format!("t{at}");
        let columns = "id int GENERATED ALWAYS AS IDENTITY, a int, v text, n numeric(10,2), ts timestamptz, arr int[], j jsonb, \
                       d int DEFAULT 7, made timestamptz DEFAULT now(), twice int GENERATED ALWAYS AS (a * 2) STORED";
        table(&db, &mut s, kind, &t, columns).await;
        let into = format!("INSERT INTO {t} (a, v, n, ts, arr, j) SELECT * FROM src ORDER BY a DESC RETURNING id, a, v, n, twice, arr");
        assert_eq!(
            rows(&db, &mut s, &into).await,
            [
                "1|10|it's 10|12.50|20|{10,NULL}",
                "2|9|it's 9|11.25|18|{9,NULL}",
                "3|8|it's 8|10.00|16|{8,NULL}",
                "4|7|it's 7|8.75|14|{7,NULL}",
                "5|6|it's 6|7.50|12|{6,NULL}",
                "6|5|it's 5|6.25|10|",
                "7|4|||8|{4,NULL}",
                "8|3|it's 3|3.75|6|{3,NULL}",
                "9|2|it's 2|2.50|4|{2,NULL}",
                "10|1|it's 1|1.25|2|{1,NULL}",
            ],
            "{kind}"
        );
        let sums = format!("SELECT count(*), count(DISTINCT made), sum(id), sum(d), sum(twice), sum(n) FROM {t}");
        assert_eq!(rows(&db, &mut s, &sums).await, ["10|1|55|70|110|63.75"], "{kind}");
        let stored = format!("SELECT a, ts AT TIME ZONE 'UTC', arr, j FROM {t} WHERE a > 3 AND a < 8 ORDER BY a");
        assert_eq!(
            rows(&db, &mut s, &stored).await,
            [
                r#"4|2026-01-01 04:00:00|{4,NULL}|{"k": 4}"#,
                r#"5|2026-01-01 05:00:00||{"k": 5}"#,
                "6|2026-01-01 06:00:00|{6,NULL}|",
                r#"7|2026-01-01 07:00:00|{7,NULL}|{"k": 7}"#,
            ],
            "{kind}"
        );
        // The count is the whole statement's, and the rows it reads are
        // those from before it.
        assert_eq!(tag(&db, &mut s, &format!("INSERT INTO {t} (a) SELECT a + 10 FROM {t}")).await, "INSERT 0 10", "{kind}");
        assert_eq!(rows(&db, &mut s, &format!("SELECT count(*), max(id), sum(a) FROM {t}")).await, ["20|20|210"], "{kind}");
    }
    // Rows that go to one partition and the other by turns.
    table(&db, &mut s, "partitioned", "turns", "a int, b text").await;
    let into = "INSERT INTO turns SELECT CASE WHEN a % 2 = 0 THEN a + 10 ELSE a % 5 END, v FROM src ORDER BY src.a RETURNING a";
    assert_eq!(rows(&db, &mut s, into).await, ["1", "12", "3", "14", "0", "16", "2", "18", "4", "20"]);
}

/// A row meets those its own statement wrote before it, in whichever piece.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_given_twice_far_apart_is_one_statements() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let _small = SmallPieces::new();
    let twice = "SELECT * FROM (VALUES (1,1),(2,2),(3,3),(4,4),(5,5),(6,6),(7,7),(1,8)) s(a, b)";
    for (at, kind) in ["", " USING columnar", "partitioned"].into_iter().enumerate() {
        let k = format!("k{at}");
        table(&db, &mut s, kind, &k, "a int PRIMARY KEY, b int").await;
        ok(&db, &mut s, &format!("INSERT INTO {k} VALUES (2, 0)")).await;
        let kept = format!("SELECT count(*), sum(b) FROM {k}");
        let e = failed(&db, &mut s, &format!("INSERT INTO {k} {twice} ON CONFLICT (a) DO UPDATE SET b = excluded.b")).await;
        assert!(e.contains("21000"), "{kind}: {e}");
        assert_eq!(rows(&db, &mut s, &kept).await, ["1|0"], "{kind}");
        let mut given = rows(&db, &mut s, &format!("INSERT INTO {k} {twice} ON CONFLICT DO NOTHING RETURNING a, b")).await;
        if kind == "partitioned" {
            // (Rows were left out: the others come partition by partition.)
            given.sort_unstable();
        }
        assert_eq!(given, ["1|1", "3|3", "4|4", "5|5", "6|6", "7|7"], "{kind}");
        assert_eq!(rows(&db, &mut s, &kept).await, ["7|26"], "{kind}");
        let some = "SELECT * FROM (VALUES (8,1),(2,20),(9,3),(4,40),(10,5),(6,60),(11,7)) s(a, b)";
        let given = rows(&db, &mut s, &format!("INSERT INTO {k} {some} ON CONFLICT (a) DO UPDATE SET b = excluded.b RETURNING a, b")).await;
        assert_eq!(given, ["8|1", "2|20", "9|3", "4|40", "10|5", "6|60", "11|7"], "{kind}");
        assert_eq!(rows(&db, &mut s, &kept).await, ["11|152"], "{kind}");
    }
}

/// A row refused in a late piece takes the pieces before it back: alone, in
/// a block, and to a savepoint.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_row_refused_leaves_nothing_of_the_statement() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    source(&db, &mut s).await;
    let _small = SmallPieces::new();
    for (at, kind) in ["", " USING columnar", " USING column_only", "partitioned"].into_iter().enumerate() {
        let c = format!("c{at}");
        table(&db, &mut s, kind, &c, "a int CHECK (a < 10), b text").await;
        let into = format!("INSERT INTO {c} SELECT a, v FROM src ORDER BY a");
        let kept = format!("SELECT count(*), sum(a) FROM {c}");
        assert!(failed(&db, &mut s, &into).await.contains("23514"), "{kind}");
        assert_eq!(rows(&db, &mut s, &kept).await, ["0|"], "{kind}");
        all(&db, &mut s, &["BEGIN", &format!("INSERT INTO {c} VALUES (1, 'x')"), "SAVEPOINT s"]).await;
        assert!(failed(&db, &mut s, &into).await.contains("23514"), "{kind}");
        ok(&db, &mut s, "ROLLBACK TO s").await;
        assert_eq!(rows(&db, &mut s, &kept).await, ["1|1"], "{kind}");
        all(&db, &mut s, &[&format!("INSERT INTO {c} SELECT a, v FROM src WHERE a < 9"), "COMMIT"]).await;
        assert_eq!(rows(&db, &mut s, &kept).await, ["9|37"], "{kind}");
    }
    // A key met late, among the statement's own rows.
    ok(&db, &mut s, "CREATE TABLE k (a int PRIMARY KEY, b int)").await;
    let e = failed(&db, &mut s, "INSERT INTO k SELECT * FROM (VALUES (1,1),(2,2),(3,3),(4,4),(5,5),(1,6)) s(a, b)").await;
    assert!(e.contains("23505"), "{e}");
    assert_eq!(rows(&db, &mut s, "SELECT count(*) FROM k").await, ["0"]);
}

/// A row may name one the statement writes later as its parent: the key is
/// asked when the last is written. (The partitioned table's rows are of one
/// partition: its key is asked in the partition alone.)
#[tokio::test(flavor = "multi_thread")]
async fn a_row_names_one_of_a_later_piece() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let _small = SmallPieces::new();
    for (at, kind) in ["", " USING columnar", "partitioned"].into_iter().enumerate() {
        let up = format!("up{at}");
        table(&db, &mut s, kind, &up, &format!("a int PRIMARY KEY, up int REFERENCES {up} (a)")).await;
        let chain = "SELECT * FROM (VALUES (11,19),(12,11),(13,12),(14,13),(15,14),(16,15),(17,16),(18,17),(19,18)) s(a, b)";
        assert_eq!(tag(&db, &mut s, &format!("INSERT INTO {up} {chain}")).await, "INSERT 0 9", "{kind}");
        let broken = "SELECT * FROM (VALUES (21,11),(22,12),(23,13),(24,14),(25,15),(26,16),(27,99)) s(a, b)";
        assert!(failed(&db, &mut s, &format!("INSERT INTO {up} {broken}")).await.contains("23503"), "{kind}");
        assert_eq!(rows(&db, &mut s, &format!("SELECT count(*) FROM {up}")).await, ["9"], "{kind}");
    }
}

/// A default that reads a table is one value for the whole statement; one
/// that reads the table written sees the rows of the pieces before.
#[tokio::test(flavor = "multi_thread")]
async fn a_default_that_reads_a_table_is_the_statements() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE cnt (a int)",
            "INSERT INTO cnt VALUES (5)",
            "CREATE TABLE dv (a int, b int, c int)",
            "CREATE FUNCTION nx() RETURNS int LANGUAGE sql VOLATILE AS 'SELECT count(*)::int FROM dv'",
            "CREATE FUNCTION fx() RETURNS int LANGUAGE sql STABLE AS 'SELECT max(a)::int FROM cnt'",
            "ALTER TABLE dv ALTER COLUMN b SET DEFAULT fx()",
            "ALTER TABLE dv ALTER COLUMN c SET DEFAULT nx()",
        ],
    )
    .await;
    let _small = SmallPieces::new();
    let into = "INSERT INTO dv (a) SELECT g FROM generate_series(1, 8) g RETURNING a, b, c";
    assert_eq!(rows(&db, &mut s, into).await, ["1|5|0", "2|5|1", "3|5|2", "4|5|3", "5|5|4", "6|5|5", "7|5|6", "8|5|7"]);
}

/// A statement's triggers fire once, whatever the rows were written in.
#[tokio::test(flavor = "multi_thread")]
async fn a_statements_triggers_fire_once() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    source(&db, &mut s).await;
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE tr (a int, b text)",
            "CREATE TABLE seen (what text, n bigint)",
            "CREATE FUNCTION saw() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO seen SELECT TG_WHEN, count(*) FROM tr; RETURN NULL; END $$",
            "CREATE TRIGGER t1 BEFORE INSERT ON tr FOR EACH STATEMENT EXECUTE FUNCTION saw()",
            "CREATE TRIGGER t2 AFTER INSERT ON tr FOR EACH STATEMENT EXECUTE FUNCTION saw()",
        ],
    )
    .await;
    let _small = SmallPieces::new();
    assert_eq!(tag(&db, &mut s, "INSERT INTO tr SELECT a, v FROM src").await, "INSERT 0 10");
    assert_eq!(rows(&db, &mut s, "SELECT what, n FROM seen ORDER BY n").await, ["BEFORE|0", "AFTER|10"]);
}

/// The tables a query's rows go into otherwise: of a `CREATE TABLE … AS`, of
/// a `WITH` item, and the rows a `COPY` of a query sends.
#[tokio::test(flavor = "multi_thread")]
async fn a_querys_rows_are_kept_as_they_are_where_they_go_otherwise() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    source(&db, &mut s).await;
    let _small = SmallPieces::new();
    assert_eq!(tag(&db, &mut s, "CREATE TABLE made_as AS SELECT a, v, n, arr, j FROM src ORDER BY a").await, "SELECT 10");
    assert_eq!(rows(&db, &mut s, "SELECT count(*), sum(a), count(v), sum(n) FROM made_as").await, ["10|55|9|63.75"]);
    assert_eq!(
        rows(&db, &mut s, "SELECT a, v, n, arr, j FROM made_as WHERE a BETWEEN 4 AND 6 ORDER BY a").await,
        [r#"4|||{4,NULL}|{"k": 4}"#, r#"5|it's 5|6.25||{"k": 5}"#, "6|it's 6|7.50|{6,NULL}|"]
    );
    ok(&db, &mut s, "CREATE TABLE w (a int, b text)").await;
    let with = "WITH ins AS (INSERT INTO w SELECT a, v FROM src ORDER BY a RETURNING a, b), more AS (SELECT a * 2 AS a FROM src) \
                SELECT (SELECT count(*) FROM ins), (SELECT sum(a) FROM ins), (SELECT sum(a) FROM more), (SELECT max(b) FROM ins WHERE a < 10)";
    assert_eq!(rows(&db, &mut s, with).await, ["10|55|110|it's 9"]);
    ok(&db, &mut s, "INSERT INTO w WITH x AS (SELECT a, v FROM src WHERE a > 3) SELECT a + 20, v FROM x ORDER BY a").await;
    assert_eq!(rows(&db, &mut s, "SELECT count(*), sum(a), count(b) FROM w").await, ["17|244|15"]);
    let (text, done) = copied(&db, &mut s, "COPY (SELECT a, v, n, arr FROM src WHERE a > 3 AND a < 7 ORDER BY a DESC) TO STDOUT").await;
    assert_eq!(done.as_deref(), Ok("COPY 3"));
    assert_eq!(String::from_utf8(text).unwrap(), "6\tit's 6\t7.50\t{6,NULL}\n5\tit's 5\t6.25\t\\N\n4\t\\N\t\\N\t{4,NULL}\n");
    let (csv, done) = copied(&db, &mut s, "COPY (SELECT a, v, n, arr FROM src WHERE a < 5 ORDER BY a) TO STDOUT (FORMAT csv, HEADER)").await;
    assert_eq!(done.as_deref(), Ok("COPY 4"));
    let csv = String::from_utf8(csv).unwrap();
    assert_eq!(
        csv.lines().collect::<Vec<_>>(),
        ["a,v,n,arr", "1,it's 1,1.25,\"{1,NULL}\"", "2,it's 2,2.50,\"{2,NULL}\"", "3,it's 3,3.75,\"{3,NULL}\"", "4,,,\"{4,NULL}\""]
    );
}

/// A table written again keeps its rows, their values and their NULLs.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_written_again_keeps_its_rows() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    source(&db, &mut s).await;
    for (at, kind) in ["", "partitioned"].into_iter().enumerate() {
        let t = format!("t{at}");
        table(&db, &mut s, kind, &t, "a int, v text, n numeric(10,2), arr int[], j jsonb, d int DEFAULT 7").await;
        ok(&db, &mut s, &format!("INSERT INTO {t} SELECT a, v, n, arr, j FROM src")).await;
        for change in ["ALTER COLUMN d TYPE text USING d || '-' || a", "ADD COLUMN more int DEFAULT 3", "ALTER COLUMN n TYPE numeric(12,3)"] {
            ok(&db, &mut s, &format!("ALTER TABLE {t} {change}")).await;
        }
        assert_eq!(rows(&db, &mut s, &format!("SELECT count(*), sum(n), sum(more), count(v) FROM {t}")).await, ["10|63.750|30|9"], "{kind}");
        assert_eq!(
            rows(&db, &mut s, &format!("SELECT a, v, n, more, d, arr, j FROM {t} WHERE a > 3 AND a < 7 ORDER BY a")).await,
            [r#"4|||3|7-4|{4,NULL}|{"k": 4}"#, r#"5|it's 5|6.250|3|7-5||{"k": 5}"#, "6|it's 6|7.500|3|7-6|{6,NULL}|"],
            "{kind}"
        );
    }
}

/// A file goes into a table that takes no row groups some groups at a time,
/// and is one statement: its rows are all there or none, a row may name one
/// of a later group, and a statement's trigger fires once.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_of_several_groups_is_imported_as_one_statement() {
    use crate::core::columnar::crdb;
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    let mut groups = Vec::new();
    let mut header = None;
    for n in 0..7 {
        ok(&db, &mut s, "CREATE TABLE src (a int, up int, v text) USING column_only").await;
        let fill = format!("INSERT INTO src SELECT i, CASE WHEN i = 1 THEN 700 ELSE i - 1 END, 'v' || i FROM generate_series({}, {}) i", n * 100 + 1, n * 100 + 100);
        ok(&db, &mut s, &fill).await;
        let (file, done) = copied(&db, &mut s, "COPY src TO STDOUT (FORMAT crdb)").await;
        done.unwrap();
        let (read, more) = crdb::read(&file).unwrap();
        header = Some(read);
        groups.extend(more);
        ok(&db, &mut s, "DROP TABLE src").await;
    }
    let mut header = header.unwrap();
    header.rows = 700;
    header.groups = groups.len() as u32;
    let mut w = crdb::Writer::new(&header).unwrap();
    groups.iter().for_each(|g| w.group(g).unwrap());
    let file = w.finish().unwrap();
    let _small = SmallPieces::new();
    for (at, kind) in ["", " USING columnar", " USING column_only", "partitioned"].into_iter().enumerate() {
        let t = format!("t{at}");
        let key = match kind {
            " USING column_only" => "a int, up int".to_string(),
            "partitioned" => "a int PRIMARY KEY, up int".to_string(),
            _ => format!("a int PRIMARY KEY, up int REFERENCES {t} (a)"),
        };
        table(&db, &mut s, kind, &t, &format!("{key}, v text, made timestamptz DEFAULT now()")).await;
        assert_eq!(copy_in(&db, &mut s, &t, &file).await.as_deref(), Ok("COPY 700"), "{kind}");
        let sums = format!("SELECT count(*), sum(a), sum(up), count(DISTINCT made), count(DISTINCT v) FROM {t}");
        assert_eq!(rows(&db, &mut s, &sums).await, ["700|245350|245350|1|700"], "{kind}");
        assert_eq!(rows(&db, &mut s, &format!("SELECT up, v FROM {t} WHERE a = 301")).await, ["300|v301"], "{kind}");
        // The last group has rows it refuses.
        let c = format!("c{at}");
        table(&db, &mut s, kind, &c, "a int CHECK (a < 690), up int, v text").await;
        assert!(copy_in(&db, &mut s, &c, &file).await.expect_err(kind).contains("23514"), "{kind}");
        assert_eq!(rows(&db, &mut s, &format!("SELECT count(*) FROM {c}")).await, ["0"], "{kind}");
    }
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE tr (a int, up int, v text)",
            "CREATE TABLE seen (n bigint)",
            "CREATE FUNCTION saw() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO seen SELECT count(*) FROM tr; RETURN NULL; END $$",
            "CREATE TRIGGER t1 AFTER INSERT ON tr FOR EACH STATEMENT EXECUTE FUNCTION saw()",
        ],
    )
    .await;
    assert_eq!(copy_in(&db, &mut s, "tr", &file).await.as_deref(), Ok("COPY 700"));
    assert_eq!(rows(&db, &mut s, "SELECT n FROM seen").await, ["700"]);
}

/// A row group that takes much more written out than in its file is written
/// a part at a time, whatever takes it.
#[tokio::test(flavor = "multi_thread")]
async fn a_group_of_long_rows_is_imported_in_parts() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE src (a int, v text, w text) USING column_only").await;
    let fill = "INSERT INTO src SELECT i, repeat('x', 2000), CASE WHEN i % 3 > 0 THEN 'v' || i % 7 END FROM generate_series(1, 299) i";
    ok(&db, &mut s, fill).await;
    let (file, done) = copied(&db, &mut s, "COPY src TO STDOUT (FORMAT crdb)").await;
    done.unwrap();
    assert!(file.len() < 20_000, "{}", file.len());
    let _small = SmallPieces::new();
    for (at, kind) in ["", " USING columnar", "partitioned"].into_iter().enumerate() {
        let t = format!("lt{at}");
        table(&db, &mut s, kind, &t, "a int, v text, w text, made timestamptz DEFAULT now()").await;
        assert_eq!(copy_in(&db, &mut s, &t, &file).await.as_deref(), Ok("COPY 299"), "{kind}");
        let sums = format!("SELECT count(*), sum(a), sum(length(v)), count(w), min(w), max(w), count(DISTINCT made) FROM {t}");
        assert_eq!(rows(&db, &mut s, &sums).await, ["299|44850|598000|200|v0|v6|1"], "{kind}");
        assert_eq!(rows(&db, &mut s, &format!("SELECT length(v), w FROM {t} WHERE a IN (299, 150) ORDER BY a")).await, ["2000|", "2000|v5"], "{kind}");
        // The last row is refused, and with it the file.
        let c = format!("lc{at}");
        table(&db, &mut s, kind, &c, "a int CHECK (a < 299), v text, w text").await;
        assert!(copy_in(&db, &mut s, &c, &file).await.expect_err(kind).contains("23514"), "{kind}");
        assert_eq!(rows(&db, &mut s, &format!("SELECT count(*) FROM {c}")).await, ["0"], "{kind}");
    }
}

/// `sql`, a `COPY … FROM STDIN`, of the text `data`.
async fn load(db: &Arc<Database>, s: &mut Session, sql: &str, data: &str) -> Result<String, String> {
    use tokio::io::AsyncWriteExt;
    // (What the client sends waits in the pipe until it is read.)
    for piece in data.as_bytes().chunks(4000) {
        s.client.write_u8(b'd').await.unwrap();
        s.client.write_i32(piece.len() as i32 + 4).await.unwrap();
        s.client.write_all(piece).await.unwrap();
    }
    s.client.write_u8(b'c').await.unwrap();
    s.client.write_i32(4).await.unwrap();
    copied(db, s, sql).await.1
}

/// A COPY is one statement to its table's triggers, whatever the rows were
/// read in: statement triggers fire once, and row triggers behind all rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_fires_its_triggers_as_one_statement() {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE cl (id serial, w text)",
            "CREATE TABLE ct (id int GENERATED ALWAYS AS IDENTITY, a int CHECK (a <> 1111), b boolean, c text DEFAULT 'dflt')",
            "CREATE FUNCTION cs() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO cl(w) SELECT TG_WHEN || ' ' || count(*) FROM ct; RETURN NULL; END $$",
            "CREATE FUNCTION cb() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF NEW.a = 7 THEN RETURN NULL; END IF; NEW.c := NEW.c || '/' || NEW.b::text; RETURN NEW; END $$",
            "CREATE FUNCTION ca() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF NEW.a % 300 = 0 THEN INSERT INTO cl(w) SELECT 'row ' || NEW.a || ' of ' || count(*) FROM ct; END IF; RETURN NULL; END $$",
            "CREATE TRIGGER t1 BEFORE INSERT ON ct FOR EACH STATEMENT EXECUTE FUNCTION cs()",
            "CREATE TRIGGER t2 AFTER INSERT ON ct FOR EACH STATEMENT EXECUTE FUNCTION cs()",
            "CREATE TRIGGER t3 BEFORE INSERT ON ct FOR EACH ROW EXECUTE FUNCTION cb()",
            "CREATE TRIGGER t4 AFTER INSERT ON ct FOR EACH ROW EXECUTE FUNCTION ca()",
        ],
    )
    .await;
    let lines = |from: usize, to: usize, b: &str| (from..=to).map(|a| format!("{a}\t{b}\n")).collect::<String>();
    let into = "COPY ct (a, b) FROM STDIN";
    assert_eq!(load(&db, &mut s, into, &lines(1, 620, "yes")).await.as_deref(), Ok("COPY 619"));
    let told = ["BEFORE 0", "row 300 of 619", "row 600 of 619", "AFTER 619"];
    assert_eq!(rows(&db, &mut s, "SELECT w FROM cl ORDER BY id").await, told);
    assert_eq!(rows(&db, &mut s, "SELECT count(*), sum(a), min(c), max(c) FROM ct").await, ["619|192503|dflt/true|dflt/true"]);
    // A row that fails leaves nothing of the others, nor of their triggers.
    let e = load(&db, &mut s, into, &lines(1110, 1112, "yes")).await.unwrap_err();
    assert!(e.contains("23514"), "{e}");
    let e = load(&db, &mut s, into, &lines(1300, 1301, "maybe")).await.unwrap_err();
    assert!(e.contains("22P02"), "{e}");
    assert_eq!(rows(&db, &mut s, "SELECT w FROM cl ORDER BY id").await, told);
    // An identity's value is the file's; and no row at all is a statement.
    assert_eq!(load(&db, &mut s, "COPY ct (id, a, b) FROM STDIN (FORMAT csv)", "5000,1200,f\n").await.as_deref(), Ok("COPY 1"));
    assert_eq!(rows(&db, &mut s, "SELECT a, b, c FROM ct WHERE id = 5000").await, ["1200|f|dflt/false"]);
    assert_eq!(load(&db, &mut s, into, "").await.as_deref(), Ok("COPY 0"));
    let after = "SELECT w FROM cl ORDER BY id OFFSET 4";
    assert_eq!(rows(&db, &mut s, after).await, ["BEFORE 619", "row 1200 of 620", "AFTER 620", "BEFORE 620", "AFTER 620"]);
}

/// The rows a query gives a statement that stores them wait in a file, the
/// table's own among them: none is lost, and none is read again.
#[tokio::test(flavor = "multi_thread")]
async fn many_rows_wait_in_a_file_to_be_stored() {
    use std::sync::atomic::Ordering;
    let filed = || super::result_rest::FILED.load(Ordering::Relaxed);
    crate::core::row::row_stream::set_threshold(1);
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    all(
        &db,
        &mut s,
        &[
            "CREATE TABLE wide (a int, n numeric(10,2), pad text)",
            "INSERT INTO wide SELECT g, g * 1.25, CASE WHEN g % 10 <> 0 THEN repeat('w', 1000) END FROM generate_series(1, 20000) g",
            "CREATE TABLE copy_of (a int, n numeric(10,2), pad text)",
        ],
    )
    .await;
    let what = |t: &str| format!("SELECT count(*), sum(a), sum(n), count(pad), sum(length(pad)) FROM {t}");
    let once = ["20000|200010000|250012500.00|18000|18000000"];
    for (sql, table, rows_now) in [
        ("INSERT INTO copy_of SELECT a, n, pad FROM wide", "copy_of", once),
        ("CREATE TABLE made AS SELECT a, n, pad FROM wide WHERE a > 0", "made", once),
        ("INSERT INTO wide SELECT a, n, pad FROM wide", "wide", ["40000|400020000|500025000.00|36000|36000000"]),
    ] {
        let before = filed();
        ok(&db, &mut s, sql).await;
        assert!(filed() > before, "no row of it waited in a file: {sql}");
        assert_eq!(rows(&db, &mut s, &what(table)).await, rows_now, "{sql}");
    }
    // One that fails midway stores none.
    let e = failed(&db, &mut s, "INSERT INTO copy_of SELECT a, 1 / (a - 19999), pad FROM made").await;
    assert!(e.contains("22012"), "{e}");
    assert_eq!(rows(&db, &mut s, &what("copy_of")).await, once);
}

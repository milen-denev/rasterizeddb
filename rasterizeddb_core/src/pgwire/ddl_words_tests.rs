//! `DROP`, `ALTER` and `TRUNCATE` with words that belong to nothing: refused
//! with 42601 before any of it is run, on every way to a statement, and the
//! right forms beside them.

use super::feature_round_tests::{Rows, db_for, ok, q};
use super::owner_tests::{Session, session};
use super::*;

const TABLES: &[&str] = &[
    "CREATE TABLE t (id INT PRIMARY KEY, v INT, g INT NOT NULL DEFAULT 3, CONSTRAINT cv CHECK (v < 100), CONSTRAINT uq UNIQUE (g, id))",
    "INSERT INTO t VALUES (1, 1), (2, 2)",
    "CREATE INDEX i1 ON t (v)",
    "CREATE INDEX i2 ON t (g)",
    "CREATE TABLE r (id INT, v INT) PARTITION BY RANGE (id)",
    "CREATE TABLE r1 PARTITION OF r FOR VALUES FROM (0) TO (10)",
    "CREATE TABLE r2 PARTITION OF r FOR VALUES FROM (10) TO (20)",
    "INSERT INTO r VALUES (1, 1), (11, 2)",
    "CREATE TABLE l (id INT, v INT) PARTITION BY LIST (id)",
    "CREATE TABLE l1 PARTITION OF l FOR VALUES IN (1)",
    "INSERT INTO l VALUES (1, 1)",
    "CREATE TABLE h (id INT PRIMARY KEY, v INT) PARTITION BY HASH (id) PARTITIONS 4",
    "INSERT INTO h VALUES (1, 1), (2, 2)",
    // One with all that a DROP takes away before the table.
    "CREATE ROLE dw_owner",
    "CREATE ROLE dw_reader",
    "CREATE TABLE sec (id INT PRIMARY KEY, v INT)",
    "INSERT INTO sec VALUES (1, 1)",
    "CREATE VIEW sec_v AS SELECT v FROM sec",
    "CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'",
    "CREATE TRIGGER tg BEFORE INSERT ON sec FOR EACH ROW EXECUTE FUNCTION tf()",
    "ALTER TABLE sec ENABLE ROW LEVEL SECURITY",
    "CREATE POLICY po ON sec USING (true)",
    "GRANT SELECT ON sec TO dw_reader",
    "ALTER TABLE sec OWNER TO dw_owner",
    "CREATE FUNCTION f(int) RETURNS int LANGUAGE sql AS 'SELECT 1'",
    "CREATE DOMAIN d AS int",
    "CREATE SCHEMA sc",
];

/// What none of the refused statements may change.
const STATE: &[&str] = &[
    "SELECT * FROM t ORDER BY id",
    "SELECT * FROM r ORDER BY id",
    "SELECT * FROM l ORDER BY id",
    "SELECT * FROM h ORDER BY id",
    "SELECT * FROM sec_v",
    "SELECT pg_get_userbyid(relowner), relrowsecurity FROM pg_class WHERE relname = 'sec'",
    "SELECT policyname FROM pg_policies WHERE tablename = 'sec'",
    "SELECT tgname FROM pg_trigger WHERE tgname = 'tg'",
    "SELECT has_table_privilege('dw_reader', 'sec', 'select')",
    "SELECT indexname FROM pg_indexes WHERE tablename = 't' ORDER BY indexname",
    "SELECT conname FROM pg_constraint WHERE conname IN ('cv', 'uq') ORDER BY conname",
    "SELECT f(1), 5::d",
];

async fn state_of(db: &Arc<Database>, s: &mut Session) -> Vec<Rows> {
    let mut all = Vec::new();
    for sql in STATE {
        all.push(ok(db, s, sql).await);
    }
    all
}

fn code(error: &str) -> &str {
    error.split('\0').find_map(|field| field.strip_prefix('C')).unwrap_or("")
}

async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str) -> String {
    match q(db, s, sql).await {
        Ok(_) => panic!("{sql} ran"),
        Err(error) => error,
    }
}

const REFUSED: &[&str] = &[
    "TRUNCATE t,",
    "TRUNCATE t RESTRICT CASCADE",
    "TRUNCATE t RESTART IDENTITY CONTINUE IDENTITY",
    "TRUNCATE r PARTITION (r1)",
    "TRUNCATE r garbage",
    "TRUNCATE r WHERE id = 1",
    "TRUNCATE l garbage",
    "TRUNCATE l,",
    "TRUNCATE h garbage",
    "TRUNCATE t, r garbage",
    "DROP TABLE t garbage",
    "DROP TABLE r garbage",
    "DROP TABLE r PARTITION (r1)",
    "DROP TABLE l, t garbage",
    "DROP TABLE h garbage",
    "DROP TABLE r1 garbage",
    "DROP TABLE IF EXISTS r, l garbage",
    "DROP TABLE sec garbage",
    "DROP TABLE IF EXISTS sec RESTRCT",
    "DROP TABLE sec CASCADE garbage",
    "DROP TABLE sec CASCADE RESTRICT",
    "DROP VIEW sec_v garbage",
    "DROP INDEX i1 garbage",
    "DROP INDEX i1 i2",
    "DROP INDEX i1,",
    "DROP INDEX i1, i2 CASCADE garbage",
    "DROP DOMAIN d RESTRICT garbage",
    "DROP SCHEMA sc garbage",
    "DROP FUNCTION f(int) garbage",
    "DROP TRIGGER tg ON sec garbage",
    "DROP POLICY po ON sec garbage",
    "ALTER TABLE t DROP COLUMN v garbage",
    "ALTER TABLE t DROP v garbage",
    "ALTER TABLE t DROP COLUMN v WHERE id = 1",
    "ALTER TABLE t DROP COLUMN v CASCADE garbage",
    "ALTER TABLE t ADD COLUMN z INT, DROP COLUMN v garbage",
    "ALTER TABLE r DROP COLUMN v garbage",
    "ALTER TABLE l DROP COLUMN v WHERE id = 1",
    "ALTER TABLE h DROP COLUMN v garbage",
    "ALTER TABLE t DROP CONSTRAINT cv uq",
    "ALTER TABLE t DROP CONSTRAINT cv CASCADE garbage",
    "ALTER TABLE t RENAME TO t9 garbage",
    "ALTER TABLE t RENAME COLUMN v TO w garbage",
    "ALTER TABLE t RENAME CONSTRAINT cv TO cw garbage",
    "ALTER TABLE t ALTER COLUMN g DROP NOT NULL garbage",
    "ALTER TABLE t ALTER COLUMN g DROP garbage",
    "ALTER TABLE t ALTER COLUMN g DROP DEFAULT 5",
    "ALTER TABLE t ALTER COLUMN g TYPE bigint garbage",
    "ALTER TABLE t ADD COLUMN z INT NOT NULL garbage",
    "ALTER TABLE t ADD CHECK (v > 0) OR true",
    "ALTER TABLE t ADD UNIQUE (v) garbage",
    "ALTER TABLE sec OWNER garbage",
    "ALTER TABLE sec DISABLE ROW LEVEL SECURITY garbage",
    "ALTER TABLE sec ENABLE ROW LEVEL SECURTY",
    "ALTER VIEW sec_v RENAME TO v9 garbage",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn words_that_belong_to_nothing_are_refused_and_nothing_changes() {
    let db = db_for(&TABLES.concat()).await;
    let mut s = session(&db);
    for sql in TABLES {
        ok(&db, &mut s, sql).await;
    }
    let before = state_of(&db, &mut s).await;
    for (n, sql) in REFUSED.iter().enumerate() {
        let error = refused(&db, &mut s, sql).await;
        assert_eq!(code(&error), "42601", "{sql}: {error}");
        assert_eq!(state_of(&db, &mut s).await, before, "after {sql}");
        // In a function's body, and as a prepared statement.
        if n % 5 == 0 {
            let error = refused(&db, &mut s, &format!("DO $$ BEGIN {sql}; END $$")).await;
            assert_eq!(code(&error), "42601", "DO {sql}: {error}");
            let error = refused(&db, &mut s, &format!("DO $$ BEGIN EXECUTE '{sql}'; END $$")).await;
            assert_eq!(code(&error), "42601", "EXECUTE {sql}: {error}");
            // One of several of an EXECUTE.
            for text in [format!("SELECT 1; {sql}"), format!(";{sql}"), format!("{sql}; SELECT 1")] {
                let error = refused(&db, &mut s, &format!("DO $$ BEGIN EXECUTE '{text}'; END $$")).await;
                assert_eq!(code(&error), "42601", "EXECUTE {text}: {error}");
            }
            assert_eq!(state_of(&db, &mut s).await, before, "after {sql} in a body");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_is_not_dropped_of_a_parent_alone() {
    let db = db_for(&TABLES.concat()).await;
    let mut s = session(&db);
    for sql in TABLES {
        ok(&db, &mut s, sql).await;
    }
    for sql in ["ALTER TABLE ONLY r DROP COLUMN v", "ALTER TABLE ONLY l DROP v CASCADE", "ALTER TABLE ONLY r DROP COLUMN IF EXISTS v"] {
        let before = state_of(&db, &mut s).await;
        let error = refused(&db, &mut s, sql).await;
        assert_eq!(code(&error), "42P16", "{sql}: {error}");
        assert_eq!(state_of(&db, &mut s).await, before, "after {sql}");
    }
    // What is none of its columns, and a parent without partitions.
    ok(&db, &mut s, "ALTER TABLE ONLY r DROP COLUMN IF EXISTS nothing").await;
    ok(&db, &mut s, "CREATE TABLE bare (id INT, v INT) PARTITION BY RANGE (id)").await;
    ok(&db, &mut s, "ALTER TABLE ONLY bare DROP COLUMN v").await;
    ok(&db, &mut s, "ALTER TABLE ONLY t DROP COLUMN v").await;
}

/// Each runs, in this order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_right_forms_run() {
    let db = db_for(&TABLES.concat()).await;
    let mut s = session(&db);
    for sql in TABLES {
        ok(&db, &mut s, sql).await;
    }
    for sql in [
        "TRUNCATE r",
        "TRUNCATE TABLE l, h RESTART IDENTITY CASCADE;",
        "truncate only t continue identity restrict",
        "TRUNCATE t * /* all */ RESTRICT",
        "ALTER TABLE r DROP COLUMN v CASCADE",
        "ALTER TABLE l DROP v",
        "ALTER TABLE t DROP CONSTRAINT IF EXISTS cv RESTRICT, DROP CONSTRAINT uq",
        "ALTER TABLE t ADD CONSTRAINT cv CHECK (v < 100) NOT VALID",
        "ALTER TABLE t VALIDATE CONSTRAINT cv",
        "ALTER TABLE t ADD COLUMN n NUMERIC(10, 2) NOT NULL DEFAULT (1 + 2), ADD COLUMN ts TIMESTAMP(3) WITH TIME ZONE DEFAULT now() NOT NULL",
        "ALTER TABLE t ADD COLUMN c CHARACTER VARYING(5) DEFAULT 'a, b' UNIQUE",
        "ALTER TABLE t DROP CONSTRAINT cv RESTRICT",
        "ALTER TABLE t ALTER COLUMN v SET DATA TYPE DOUBLE PRECISION USING v::double precision",
        "ALTER TABLE t ALTER g DROP NOT NULL, ALTER g DROP DEFAULT",
        "ALTER TABLE t RENAME v TO \"garbage in\"",
        "ALTER TABLE t DROP COLUMN \"garbage in\" -- the end",
        "ALTER TABLE U&\"t\" ALTER COLUMN id SET STATISTICS +100",
        "TRUNCATE U&\"t\", U&\"h\"",
        "ALTER TABLE t DROP COLUMN U&\"c\" CASCADE",
        "DO $$ BEGIN EXECUTE 'SELECT 1; ALTER TABLE t DROP COLUMN ts;'; END $$",
        "ALTER TABLE t RENAME TO t9",
        "DROP INDEX IF EXISTS i1, i2 CASCADE",
        "DROP TRIGGER IF EXISTS tg ON sec CASCADE",
        "DROP POLICY po ON sec",
        "DROP FUNCTION IF EXISTS f(int), tf() RESTRICT",
        "DROP DOMAIN d RESTRICT",
        "DROP SCHEMA IF EXISTS sc CASCADE",
        "DROP VIEW sec_v RESTRICT",
        "DROP TABLE IF EXISTS sec, r, l CASCADE",
        "DROP TABLE h, t9",
    ] {
        ok(&db, &mut s, sql).await;
    }
}

/// A partition made later takes the parent's `ALTER TABLE` again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_later_partition_follows_the_parents_changes() {
    let db = db_for("").await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE p (id INT, v INT, w INT) PARTITION BY RANGE (id)",
        "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)",
        "ALTER TABLE p DROP COLUMN w",
        "ALTER TABLE p ADD CONSTRAINT pc CHECK (v > 0)",
        "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)",
        "INSERT INTO p VALUES (1, 1), (11, 2)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(code(&refused(&db, &mut s, "INSERT INTO p VALUES (12, 0)").await), "23514");
    assert_eq!(ok(&db, &mut s, "SELECT * FROM p2").await, [vec![Some("11".to_string()), Some("2".to_string())]]);
}

#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn analytics_and_settling_tables_refuse_them_too() {
    let db = db_for("").await;
    let mut s = session(&db);
    for sql in [
        "CREATE ANALYTICS TABLE an (ts TIMESTAMPTZ NOT NULL, v INT, w INT) WITH (partition_interval = '1 day')",
        "INSERT INTO an VALUES ('2026-01-01', 1, 1), ('2026-01-02', 2, 2)",
        "CREATE SETTLING TABLE st (id INT PRIMARY KEY, done BOOLEAN NOT NULL, v INT) SETTLE WHEN (done)",
        "INSERT INTO st VALUES (1, false, 1), (2, false, 2)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let rows = ["SELECT * FROM an ORDER BY ts", "SELECT * FROM st ORDER BY id"];
    let before = [ok(&db, &mut s, rows[0]).await, ok(&db, &mut s, rows[1]).await];
    for sql in [
        "TRUNCATE an garbage",
        "TRUNCATE an WHERE v = 1",
        "DROP TABLE an garbage",
        "ALTER TABLE an DROP COLUMN w garbage",
        "TRUNCATE st garbage",
        "ALTER TABLE st DROP COLUMN v garbage",
        "ALTER TABLE st DROP COLUMN v WHERE id = 1",
    ] {
        let error = refused(&db, &mut s, sql).await;
        assert_eq!(code(&error), "42601", "{sql}: {error}");
        assert_eq!([ok(&db, &mut s, rows[0]).await, ok(&db, &mut s, rows[1]).await], before, "after {sql}");
    }
    for sql in ["ALTER TABLE an DROP COLUMN w", "TRUNCATE an", "DROP TABLE an", "ALTER TABLE st DROP COLUMN v", "DROP SETTLING TABLE st"] {
        ok(&db, &mut s, sql).await;
    }
}

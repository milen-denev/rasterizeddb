//! Under `json_shadow_tables` a new JSON column is taken apart into a table
//! of its own, except in a table whose rows are in row groups or will be:
//! no document apart from its row is carried there.
#![cfg(all(feature = "columnar", not(feature = "enable_long_row")))]

mod partition_wire;

use partition_wire::*;

/// Whether `table` has a column that is taken apart, and one stored whole.
fn kinds(server: &Server, table: &str) -> (bool, bool) {
    use rasterizeddb_core::core::db_type::DbType;
    let view = server.db.schema_view(table).unwrap_or_else(|| panic!("{table} is there"));
    let schema = view.schema();
    let apart = schema.json_columns.iter().any(|c| !c.is_deleted);
    let whole = schema.fields.iter().any(|f| !f.is_deleted && matches!(f.db_type, DbType::JSONB | DbType::JSONTEXT));
    (apart, whole)
}

const APART: (bool, bool) = (true, false);
const WHOLE: (bool, bool) = (false, true);

#[track_caller]
fn one(c: &mut Client, sql: &str) -> String {
    c.ok(sql).rows[0][0].clone().unwrap_or_default()
}

#[test]
fn a_table_of_row_groups_stores_its_documents_whole() {
    // Process-wide; this file is its own process.
    let _ = rasterizeddb_core::JSON_SHADOW_TABLES.set(true);
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(dir.path().to_str().unwrap());
    let mut c = server.connect();

    // The setting still says it of every other table.
    c.ok("CREATE TABLE r (id INT, j JSONB)");
    assert_eq!(kinds(&server, "r"), APART);
    c.ok("CREATE TABLE r2 (id INT)");
    c.ok("ALTER TABLE r2 ADD COLUMN j JSONB");
    assert_eq!(kinds(&server, "r2"), APART);
    let e = c.simple("ALTER TABLE r2 SET ACCESS METHOD column_only").unwrap_err();
    assert_eq!(e.code, "0A000", "{e}");

    c.ok("CREATE TABLE made (id INT, j JSONB) USING column_only");
    c.ok("CREATE TABLE added (id INT) USING column_only");
    c.ok("INSERT INTO added VALUES (0)");
    c.ok("ALTER TABLE added ADD COLUMN j JSONB");
    for t in ["made", "added"] {
        assert_eq!(kinds(&server, t), WHOLE, "{t}");
        c.ok(&format!("INSERT INTO {t} VALUES (1, '{{\"b\": 1, \"a\": [1, 2]}}'), (2, NULL)"));
        assert_eq!(one(&mut c, &format!("SELECT j FROM {t} WHERE id = 1")), "{\"a\": [1, 2], \"b\": 1}", "{t}");
        assert_eq!(one(&mut c, &format!("SELECT count(j) FROM {t}")), "1", "{t}");
    }

    // An analytics table, its partitions, and those made after the ALTER.
    c.ok("CREATE ANALYTICS TABLE ev (ts TIMESTAMPTZ NOT NULL, j JSONB) WITH (partition_interval = '1 month', column_only_after = '0')");
    c.ok("CREATE ANALYTICS TABLE ew (ts TIMESTAMPTZ NOT NULL) WITH (partition_interval = '1 month')");
    c.ok("INSERT INTO ew VALUES ('2026-01-05 10:00:00+00')");
    c.ok("ALTER TABLE ew ADD COLUMN j JSONB");
    for t in ["ev", "ew"] {
        c.ok(&format!("INSERT INTO {t} VALUES ('2026-01-06 10:00:00+00', '{{\"n\": 1}}'), ('2026-02-06 10:00:00+00', '{{\"n\": 2}}')"));
        assert_eq!(kinds(&server, t), WHOLE, "{t}");
        let partitions = c.ok(&format!("SELECT inhrelid::regclass::text FROM pg_inherits WHERE inhparent = '{t}'::regclass")).rows;
        assert_eq!(partitions.len(), 2, "{t}");
        for p in partitions {
            let p = p[0].clone().expect("a name");
            assert_eq!(kinds(&server, p.trim_matches('"')), WHOLE, "{p}");
        }
        assert_eq!(one(&mut c, &format!("SELECT sum((j->>'n')::int) FROM {t}")), "3", "{t}");
    }

    // A plain partitioned table, and a partition of it, as the setting says.
    c.ok("CREATE TABLE pl (id INT NOT NULL, j JSONB) PARTITION BY RANGE (id)");
    c.ok("CREATE TABLE pl1 PARTITION OF pl FOR VALUES FROM (0) TO (10)");
    assert_eq!((kinds(&server, "pl"), kinds(&server, "pl1")), (APART, APART));

    drop(c);
    let server = server.restart();
    let mut c = server.connect();
    for t in ["made", "added", "ev", "ew"] {
        assert_eq!(kinds(&server, t), WHOLE, "{t}");
    }
    assert_eq!(one(&mut c, "SELECT j FROM added WHERE id = 1"), "{\"a\": [1, 2], \"b\": 1}");
    drop(c);
    server.stop();
}

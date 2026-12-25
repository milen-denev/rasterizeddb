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

/// The rows of `sql`, each cell as the JSON it is: a document taken apart is
/// not spaced as a stored one.
#[track_caller]
fn documents(c: &mut Client, sql: &str) -> Vec<Vec<serde_json::Value>> {
    let cell = |v: &Option<String>| v.as_deref().map_or(serde_json::Value::Null, |t| serde_json::from_str(t).expect("JSON"));
    c.ok(sql).rows.iter().map(|row| row.iter().map(cell).collect()).collect()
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
        // (`pg_inherits` lists no partition: docs/declarative-partitioning.md.)
        let partitions: Vec<String> = server.db.table_names().into_iter().filter(|n| n.starts_with(&format!("{t}_p"))).collect();
        assert_eq!(partitions.len(), 2, "{t}: {partitions:?}");
        for p in partitions {
            assert_eq!(kinds(&server, &p), WHOLE, "{p}");
        }
        assert_eq!(one(&mut c, &format!("SELECT sum((j->>'n')::int) FROM {t}")), "3", "{t}");
    }

    // A plain partitioned table, and a partition of it, as the setting says.
    c.ok("CREATE TABLE pl (id INT NOT NULL, j JSONB) PARTITION BY RANGE (id)");
    c.ok("CREATE TABLE pl1 PARTITION OF pl FOR VALUES FROM (0) TO (10)");
    assert_eq!((kinds(&server, "pl"), kinds(&server, "pl1")), (APART, APART));

    // A table of the older kind gets its documents back into its rows.
    c.ok("CREATE TABLE back (id INT, j JSONB DEFAULT '{\"d\": [true]}', k JSONB, n INT)");
    c.ok(
        "INSERT INTO back (id, j, k, n) VALUES (1, '{\"a\": {\"b\": {\"c\": 1.5}}, \"l\": [1, [2, 3], {\"x\": \"y\"}]}', '[]', 1), \
         (2, NULL, '\"it''s\"', 2), (3, '[{\"a\": 1}, {\"b\": \"z\"}]', NULL, 3)",
    );
    c.ok("INSERT INTO back (id, n) VALUES (4, 4)");
    // A key that is an object here and a string there.
    c.ok("INSERT INTO back (id, k) VALUES (5, '{\"m\": {\"deep\": 1}}')");
    c.ok("INSERT INTO back (id, k) VALUES (6, '{\"m\": \"text\"}')");
    c.ok("UPDATE back SET k = '{\"u\": 1}' WHERE id = 3");
    assert_eq!(kinds(&server, "back"), APART);
    let all = "SELECT id, j, k, n FROM back ORDER BY id";
    let before = documents(&mut c, all);
    assert_eq!(before.len(), 6);
    assert_eq!(before[0][1], serde_json::json!({"a": {"b": {"c": 1.5}}, "l": [1, [2, 3], {"x": "y"}]}));
    assert_eq!(before[3][1], serde_json::json!({"d": [true]}));
    assert_eq!(before[4][2], serde_json::json!({"m": {"deep": 1}}));
    assert_eq!(before[5][2], serde_json::json!({"m": "text"}));
    let apart_tables = || server.db.table_names().iter().filter(|n| n.starts_with("__json_") && n.contains("_back_")).count();
    assert!(apart_tables() > 2);
    for (sql, code) in [
        ("ALTER TABLE back SET (json_storage = apart)", "22023"),
        ("ALTER TABLE back RESET (json_storage)", "0A000"),
        ("ALTER TABLE back SET (json_storage = inline, fillfactor = 70)", "0A000"),
    ] {
        assert_eq!(c.simple(sql).unwrap_err().code, code, "{sql}");
    }
    // Rolled back, everything is as it was, the shadow tables too.
    c.ok("BEGIN");
    c.ok("ALTER TABLE back SET (json_storage = inline)");
    assert_eq!(kinds(&server, "back"), WHOLE);
    assert_eq!(documents(&mut c, all), before);
    c.ok("ROLLBACK");
    assert_eq!(kinds(&server, "back"), APART);
    assert_eq!(documents(&mut c, all), before);
    c.ok("BEGIN");
    c.ok("ALTER TABLE back SET (json_storage = inline)");
    c.ok("COMMIT");
    assert_eq!((kinds(&server, "back"), apart_tables()), (WHOLE, 0));
    assert_eq!(documents(&mut c, all), before);
    c.ok("INSERT INTO back (id, n) VALUES (7, 7)");
    assert_eq!(one(&mut c, "SELECT j FROM back WHERE id = 7"), "{\"d\": [true]}");
    assert_eq!(one(&mut c, "SELECT count(*) FROM back WHERE j IS NULL"), "1");
    // Once more changes nothing, and it can become column-only.
    c.ok("ALTER TABLE back SET (json_storage = inline)");
    c.ok("ALTER TABLE back SET ACCESS METHOD column_only");
    c.ok("ALTER TABLE back SET (json_storage = inline)");
    let after = documents(&mut c, all);
    assert_eq!(after[..6], before[..]);

    // Outside a block, both in one statement, of a columnar table.
    c.ok("CREATE TABLE cl (id INT, j JSONB) USING columnar");
    c.ok("INSERT INTO cl VALUES (1, '{\"a\": [1, 2]}'), (2, NULL)");
    assert_eq!(kinds(&server, "cl"), APART);
    let e = c.simple("ALTER TABLE cl SET ACCESS METHOD column_only").unwrap_err();
    assert!(e.message.contains("json_storage = inline"), "{e}");
    c.ok("ALTER TABLE cl SET (json_storage = inline), SET ACCESS METHOD column_only");
    assert_eq!(kinds(&server, "cl"), WHOLE);
    assert_eq!(one(&mut c, "SELECT j FROM cl WHERE id = 1"), "{\"a\": [1, 2]}");

    // A parent brings its partitions along, also those made later.
    c.ok("INSERT INTO pl VALUES (1, '{\"a\": {\"b\": 1}}'), (2, NULL)");
    c.ok("ALTER TABLE pl SET (json_storage = inline)");
    c.ok("CREATE TABLE pl2 PARTITION OF pl FOR VALUES FROM (10) TO (20)");
    c.ok("INSERT INTO pl VALUES (11, '{\"a\": {\"b\": 2}}')");
    for t in ["pl", "pl1", "pl2"] {
        assert_eq!(kinds(&server, t), WHOLE, "{t}");
    }
    assert_eq!(one(&mut c, "SELECT sum((j->'a'->>'b')::int) FROM pl"), "3");

    // A table renamed keeps its documents when the one made under its old
    // name goes, though both write to the same shadow table.
    c.ok("CREATE TABLE nm (id INT, j JSONB)");
    c.ok("INSERT INTO nm VALUES (1, '{\"a\": 1}')");
    c.ok("ALTER TABLE nm RENAME TO nm_old");
    c.ok("CREATE TABLE nm (id INT, j JSONB)");
    c.ok("INSERT INTO nm VALUES (1, '{\"a\": 2}')");
    c.ok("ALTER TABLE nm SET (json_storage = inline)");
    assert_eq!(documents(&mut c, "SELECT j FROM nm_old"), [[serde_json::json!({"a": 1})]]);
    c.ok("DROP TABLE nm");
    assert_eq!(documents(&mut c, "SELECT j FROM nm_old"), [[serde_json::json!({"a": 1})]]);

    // A dropped table takes every shadow table along, those of the objects
    // and arrays inside its documents too.
    let shadows = || server.db.table_names().iter().filter(|n| n.starts_with("__json_") && n.contains("_deep_")).count();
    c.ok("CREATE TABLE deep (id INT, j JSONB)");
    c.ok("INSERT INTO deep VALUES (1, '{\"a\": {\"b\": {\"c\": 1}}, \"l\": [1, 2]}')");
    assert!(shadows() > 1);
    c.ok("DROP TABLE deep");
    assert_eq!(shadows(), 0);

    drop(c);
    let server = server.restart();
    let mut c = server.connect();
    for t in ["made", "added", "ev", "ew", "back", "cl", "pl", "pl1", "pl2"] {
        assert_eq!(kinds(&server, t), WHOLE, "{t}");
    }
    assert_eq!(documents(&mut c, all), after);
    assert_eq!(one(&mut c, "SELECT j FROM added WHERE id = 1"), "{\"a\": [1, 2], \"b\": 1}");
    drop(c);
    server.stop();
}

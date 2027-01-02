//! `UPDATE … FROM` and `DELETE … USING` write their rows back a batch to a
//! statement (`JOIN_WRITE_BATCH`) rather than a statement per row, which paid
//! a log sync per row: about 3 ms a row, so a 9 600-row backfill from a
//! partitioned table took half a minute.
//!
//! Every test here compares a batched table with its twin written row by row
//! (`join_write_hooks::per_row_only`), the path these statements always took,
//! byte for byte: a batch chooses each row's value by a `CASE` cast to the
//! column's type, and a cast that assigned a value differently from the
//! row's own statement would be a silent wrong answer.

use rclite::Arc;

use super::tests::{close, exec, exec_ok, open, rows};
use crate::core::database::Database;
use crate::core::rql::executor::join_write_hooks;
use crate::core::rql::joined_values;

/// Rows spanning three batches, so a batch boundary and a short last batch
/// are both crossed.
const ROWS: i64 = 300;

/// Every column of every row of `table`, ordered by `order`, as each cell's
/// type and bytes.
async fn cells(db: &Arc<Database>, table: &str, order: &str) -> Vec<Vec<(String, Vec<u8>)>> {
    rows(db, &format!("SELECT * FROM {table} ORDER BY {order}"))
        .await
        .iter()
        .map(|r| r.columns.iter().map(|c| (format!("{:?}", c.column_type), c.data.into_slice().to_vec())).collect())
        .collect()
}

fn affected(out: &[u8], sql: &str) -> u64 {
    assert_eq!(out.first(), Some(&0u8), "{sql}: {}", String::from_utf8_lossy(out));
    u64::from_le_bytes(out[1..9].try_into().unwrap())
}

fn failure(out: &[u8], sql: &str) -> String {
    assert_eq!(out.first(), Some(&3u8), "{sql} succeeded");
    String::from_utf8_lossy(&out[1..]).into_owned()
}

fn quoted(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// The source's columns, every type a batch casts, NULLs scattered through
/// each so a `CASE` meets a NULL branch beside typed ones, and values of
/// several scales in the unconstrained and the wide `NUMERIC`.
const SOURCE: &str = "CREATE TABLE src (k INT PRIMARY KEY, g INT NOT NULL, i INT, n2 NUMERIC(10,2), nu NUMERIC, \
     n15 NUMERIC(30,15), f8 DOUBLE PRECISION, f4 REAL, t TEXT, b BOOLEAN, u UUID, ts TIMESTAMPTZ, tsl TIMESTAMP, \
     d DATE, j JSONB, by BYTEA, sm SMALLINT, big BIGINT)";

async fn fill_source(db: &Arc<Database>) {
    exec_ok(db, SOURCE).await;
    let mut values = Vec::new();
    for k in 1..=ROWS {
        let null = |offset: i64, v: String| if (k + offset) % 7 == 0 { "NULL".to_string() } else { v };
        let nu = match k % 3 {
            0 => format!("{k}"),
            1 => format!("{k}.5"),
            _ => format!("-{k}.125"),
        };
        let f8 = match k % 4 {
            0 => "0.30000000000000004".to_string(),
            1 => "1e20".to_string(),
            2 => format!("{:?}", k as f64 / 7.0),
            _ => format!("-{k}.25"),
        };
        let row = [
            k.to_string(),
            (k % 13).to_string(),
            null(0, (k * 3 - 100).to_string()),
            null(1, format!("{}.{:02}", k * 7 % 1000 - 500, k % 100)),
            null(2, nu),
            // Two values a rounding through the engine's nine places would
            // round twice: to 0.005 and then 0.01, where once gives 0.00.
            match k {
                1 => "0.004999999995".to_string(),
                2 => "-0.004999999995".to_string(),
                _ => null(3, format!("{}.{:015}", k % 11, k * 4_999_999_999 % 1_000_000_000_000_000)),
            },
            null(4, f8),
            null(5, format!("{:?}", k as f32 / 3.0)),
            null(6, quoted(&format!("it's #{k}{}", if k % 2 == 0 { " é" } else { "" }))),
            null(0, (k % 2 == 0).to_string()),
            null(1, format!("'00000000-0000-4000-8000-{k:012x}'")),
            null(2, format!("'2024-01-{:02} 03:04:{:02}+02'", 1 + k % 28, k % 60)),
            null(3, format!("'2024-01-{:02} 03:04:{:02}'", 1 + k % 28, k % 60)),
            null(4, format!("'2024-03-{:02}'", 1 + k % 28)),
            null(5, quoted(&format!("{{\"k\": {k}, \"a\": [1, 2.50], \"s\": \"x\"}}"))),
            null(6, format!("'\\x{:04x}ff'", k)),
            null(0, (k % 300 - 150).to_string()),
            null(1, (k * 10_000_000_000).to_string()),
        ];
        values.push(format!("({})", row.join(", ")));
    }
    exec_ok(
        db,
        &format!(
            "INSERT INTO src (k, g, i, n2, nu, n15, f8, f4, t, b, u, ts, tsl, d, j, by, sm, big) VALUES {}",
            values.join(", ")
        ),
    )
    .await;
}

/// A target holding every assigned type, the row's values all different from
/// the source's so every assignment shows.
fn target(name: &str, partitioned: bool) -> String {
    let columns = "k INT NOT NULL, g INT NOT NULL, i INT, n2 NUMERIC(10,2), nu NUMERIC, n2w NUMERIC(10,2), \
         f8 DOUBLE PRECISION, f4 REAL, t TEXT, vc VARCHAR(40), b BOOLEAN, u UUID, ts TIMESTAMPTZ, tsl TIMESTAMP, \
         d DATE, j JSONB, by BYTEA, sm SMALLINT, big BIGINT, tf TEXT, cnt INT";
    if partitioned {
        format!("CREATE TABLE {name} ({columns}, PRIMARY KEY (k, g)) PARTITION BY HASH (g)")
    } else {
        format!("CREATE TABLE {name} ({columns}, PRIMARY KEY (k))")
    }
}

async fn fill_target(db: &Arc<Database>, name: &str, partitioned: bool) {
    exec_ok(db, &target(name, partitioned)).await;
    // A row the source has no match for (k = 0), one past it (ROWS + 1).
    let values: Vec<String> = (0..=ROWS + 1).map(|k| format!("({k}, {}, {k}, 'x', 'y')", k % 13)).collect();
    exec_ok(db, &format!("INSERT INTO {name} (k, g, cnt, t, vc) VALUES {}", values.join(", "))).await;
}

fn backfill(name: &str) -> String {
    format!(
        "UPDATE {name} SET i = s.i, n2 = s.n2, nu = s.nu, n2w = s.n15, f8 = s.f8, f4 = s.f4, t = s.t, vc = s.t, \
         b = s.b, u = s.u, ts = s.ts, tsl = s.tsl, d = s.d, j = s.j, by = s.by, sm = s.sm, big = s.big, tf = s.f8, \
         cnt = {name}.cnt + s.k FROM src s WHERE {name}.k = s.k AND s.k % 10 <> 3"
    )
}

/// Every type the batch casts, a computed assignment, a join that leaves
/// rows out, NULLs beside values: the batched table ends byte for byte as the
/// one written row by row, on a plain target and on a partitioned one (whose
/// key is composite, each row named by both columns).
#[tokio::test(flavor = "multi_thread")]
async fn update_from_writes_a_batch_as_its_rows_one_by_one() {
    for partitioned in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        // Stamps held, so the row-by-row oracle costs what it did when the
        // batch was written: a sync per row. (Written ahead of its log
        // record, a stamp costs the statement no sync of its own.)
        crate::core::storage_providers::file_sync::held_stamps::hold_under(dir.path());
        let db = open(dir.path(), "joined_write_update").await;
        fill_source(&db).await;
        let (batched, oracle) = if partitioned { ("ufb_part", "ufo_part") } else { ("ufb_plain", "ufo_plain") };
        join_write_hooks::per_row_only(oracle);
        fill_target(&db, batched, partitioned).await;
        fill_target(&db, oracle, partitioned).await;

        let wal = crate::core::wal::wal_for(&dir.path().to_string_lossy()).expect("the database's log");
        let before = wal.sync_arrivals_for_tests();
        let by_batch = affected(&exec(&db, &backfill(batched)).await, batched);
        let batch_syncs = wal.sync_arrivals_for_tests() - before;
        let before = wal.sync_arrivals_for_tests();
        let by_row = affected(&exec(&db, &backfill(oracle)).await, oracle);
        let row_syncs = wal.sync_arrivals_for_tests() - before;

        assert_eq!(by_batch, by_row, "partitioned {partitioned}: the two counted differently");
        assert_eq!(by_batch, (ROWS - ROWS / 10) as u64, "partitioned {partitioned}");
        assert_eq!(
            cells(&db, batched, "k").await,
            cells(&db, oracle, "k").await,
            "partitioned {partitioned}: a batch wrote a value its row's own statement would not"
        );
        // The point of it: a sync per batch, not per row. Measured on the
        // plain target, whose statement's every write goes to one log.
        if !partitioned {
            assert!(row_syncs >= by_row, "row by row took {row_syncs} syncs for {by_row} rows");
            assert!(batch_syncs <= 10, "the batched statement took {batch_syncs} syncs for {by_batch} rows");
        }
        close(db, dir.path());
    }
}

/// The benchmark's shape: a plain target filled from a source partitioned by
/// a column the join does not name, so the join reads every partition, and a
/// recheck on the target's own column beside the key.
#[tokio::test(flavor = "multi_thread")]
async fn update_from_a_partitioned_source_writes_what_the_rows_would() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "joined_write_partitioned_source").await;
    exec_ok(&db, "CREATE TABLE step (id INT NOT NULL, case_id INT NOT NULL, title TEXT, PRIMARY KEY (id, case_id)) PARTITION BY HASH (case_id)").await;
    let steps: Vec<String> = (1..=40).map(|id| format!("({id}, {}, 'step {id}')", id % 9)).collect();
    exec_ok(&db, &format!("INSERT INTO step (id, case_id, title) VALUES {}", steps.join(", "))).await;
    for name in ["fb", "fo"] {
        exec_ok(&db, &format!("CREATE TABLE {name} (id INT PRIMARY KEY, step_id INT NOT NULL, case_id INT, note TEXT)")).await;
        let fields: Vec<String> = (1..=ROWS).map(|id| format!("({id}, {}, 'n')", 1 + id % 45)).collect();
        exec_ok(&db, &format!("INSERT INTO {name} (id, step_id, note) VALUES {}", fields.join(", "))).await;
    }
    join_write_hooks::per_row_only("fo");
    let sql = |name: &str| {
        format!(
            "UPDATE {name} SET case_id = s.case_id, note = s.title FROM step s WHERE {name}.step_id = s.id AND {name}.note = 'n'"
        )
    };
    let by_batch = affected(&exec(&db, &sql("fb")).await, "fb");
    let by_row = affected(&exec(&db, &sql("fo")).await, "fo");
    assert_eq!(by_batch, by_row);
    // Steps 41-45 do not exist: those fields stay unmatched.
    assert_eq!(by_batch, (1..=ROWS).filter(|id| 1 + id % 45 <= 40).count() as u64);
    assert_eq!(cells(&db, "fb", "id").await, cells(&db, "fo", "id").await);
    // Run again, the recheck (`note = 'n'`) now false for every row: nothing.
    assert_eq!(affected(&exec(&db, &sql("fb")).await, "fb"), 0);
    close(db, dir.path());
}

/// A join on the target's key alone, on its key and more, with the sides
/// either way round, a key of another type, a key the statement assigns, and a
/// source that names a row twice: the batch, whose recheck leaves the key out,
/// writes what the rows one by one do.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_on_the_key_writes_what_the_rows_would() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "joined_write_on_key").await;
    exec_ok(&db, "CREATE TABLE ks (k INT PRIMARY KEY, f DOUBLE PRECISION, c INT NOT NULL, v INT)").await;
    let values: Vec<String> = (1..=ROWS).map(|k| format!("({k}, {k}.0, {}, {})", k % 5, k * 3)).collect();
    exec_ok(&db, &format!("INSERT INTO ks (k, f, c, v) VALUES {}", values.join(", "))).await;
    for name in ["kb", "ko"] {
        exec_ok(&db, &format!("CREATE TABLE {name} (id INT PRIMARY KEY, c INT NOT NULL, v INT, t TEXT)")).await;
        let rows: Vec<String> = (1..=ROWS + 5).map(|k| format!("({k}, {}, {k}, 't')", k % 3)).collect();
        exec_ok(&db, &format!("INSERT INTO {name} (id, c, v, t) VALUES {}", rows.join(", "))).await;
    }
    join_write_hooks::per_row_only("ko");
    for (sql, changed) in [
        ("UPDATE @ SET v = @.v + s.v FROM ks s WHERE @.id = s.k", ROWS),
        ("UPDATE @ SET t = 'one' FROM ks s WHERE s.k = @.id AND s.c = 1", ROWS / 5),
        ("UPDATE @ SET v = s.v FROM ks s WHERE (@.id = s.k) AND @.c = s.c", ROWS / 5),
        ("UPDATE @ SET v = @.v - 1 FROM ks s WHERE @.id = s.f", ROWS),
        ("UPDATE @ SET v = 0 FROM ks s WHERE @.id = s.c AND s.c > 0", 4),
        ("UPDATE @ SET id = s.k + 1000 FROM ks s WHERE @.id = s.k AND s.c = 2", ROWS / 5),
        ("DELETE FROM @ USING ks s WHERE @.id = s.k AND s.c = 3", ROWS / 5),
        ("DELETE FROM @ USING ks s WHERE @.id = s.k AND @.v > s.v", -1),
    ] {
        let by_batch = affected(&exec(&db, &sql.replace('@', "kb")).await, sql);
        let by_row = affected(&exec(&db, &sql.replace('@', "ko")).await, sql);
        assert_eq!(by_batch, by_row, "{sql}");
        if changed >= 0 {
            assert_eq!(by_batch, changed as u64, "{sql}");
        }
        assert_eq!(cells(&db, "kb", "id").await, cells(&db, "ko", "id").await, "{sql}");
    }
    close(db, dir.path());
}

/// A batch that fails fails the statement with the error the rows one by one
/// give, and nothing of it is applied.
#[tokio::test(flavor = "multi_thread")]
async fn a_failing_batch_fails_as_its_row_would_and_applies_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "joined_write_failure").await;
    exec_ok(&db, "CREATE TABLE fsrc (k INT PRIMARY KEY, t TEXT)").await;
    let values: Vec<String> = (1..=ROWS)
        .map(|k| format!("({k}, '{}')", if k == 200 { "much too long" } else { "ok" }))
        .collect();
    exec_ok(&db, &format!("INSERT INTO fsrc (k, t) VALUES {}", values.join(", "))).await;
    for name in ["vb", "vo"] {
        exec_ok(&db, &format!("CREATE TABLE {name} (k INT PRIMARY KEY, t VARCHAR(5))")).await;
        let rows: Vec<String> = (1..=ROWS).map(|k| format!("({k}, 'old')")).collect();
        exec_ok(&db, &format!("INSERT INTO {name} (k, t) VALUES {}", rows.join(", "))).await;
    }
    join_write_hooks::per_row_only("vo");
    let before = cells(&db, "vb", "k").await;
    let sql = |name: &str| format!("UPDATE {name} SET t = s.t FROM fsrc s WHERE {name}.k = s.k");
    let batched = failure(&exec(&db, &sql("vb")).await, "vb");
    let by_row = failure(&exec(&db, &sql("vo")).await, "vo");
    assert_eq!(batched.replace("vb", "vo"), by_row);
    assert_eq!(cells(&db, "vb", "k").await, before, "the failed statement left rows written");
    assert_eq!(cells(&db, "vo", "k").await, before);

    // The same for a delete: a foreign key refuses one row of the batch.
    exec_ok(&db, "CREATE TABLE child (id INT PRIMARY KEY, k INT REFERENCES vb (k))").await;
    exec_ok(&db, "INSERT INTO child (id, k) VALUES (1, 150)").await;
    let delete = failure(&exec(&db, "DELETE FROM vb USING fsrc s WHERE vb.k = s.k").await, "delete");
    assert!(!delete.is_empty());
    assert_eq!(cells(&db, "vb", "k").await, before, "the failed delete removed rows");
    close(db, dir.path());
}

/// `DELETE … USING` removes in batches exactly the rows its rows one by one
/// remove, on a plain target and a partitioned one.
#[tokio::test(flavor = "multi_thread")]
async fn delete_using_removes_a_batch_as_its_rows_one_by_one() {
    for partitioned in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path(), "joined_write_delete").await;
        fill_source(&db).await;
        let (batched, oracle) = if partitioned { ("udb_part", "udo_part") } else { ("udb_plain", "udo_plain") };
        join_write_hooks::per_row_only(oracle);
        fill_target(&db, batched, partitioned).await;
        fill_target(&db, oracle, partitioned).await;
        let sql = |name: &str| format!("DELETE FROM {name} USING src s WHERE {name}.k = s.k AND s.i > 50 AND {name}.cnt % 4 <> 1");
        let by_batch = affected(&exec(&db, &sql(batched)).await, batched);
        let by_row = affected(&exec(&db, &sql(oracle)).await, oracle);
        assert_eq!(by_batch, by_row, "partitioned {partitioned}");
        assert!(by_batch > 100, "partitioned {partitioned}: {by_batch}");
        assert_eq!(cells(&db, batched, "k").await, cells(&db, oracle, "k").await, "partitioned {partitioned}");
        close(db, dir.path());
    }
}

fn chosen_by_key(table: &str) -> usize {
    joined_values::TAKEN.lock().unwrap().get(table).copied().unwrap_or(0)
}

/// What a statement answered, with the name of its table taken out of it.
fn answered(out: &[u8], table: &str) -> String {
    match out.first() {
        Some(&3u8) => String::from_utf8_lossy(&out[1..]).replace(table, "@"),
        _ => format!("{:?}", out),
    }
}

/// Runs each of `statements`, whose table is `@`, on three tables alike: one
/// whose batches find their values by key, one whose batches choose them by a
/// `CASE`, and one written row by row. Each answers the same and ends with
/// the same rows. The first is given at least one value by key by every
/// statement said to, and none by the others.
async fn three_ways(db: &Arc<Database>, name: &str, create: &[&str], order: &str, statements: &[(&str, bool)]) {
    let names = [format!("{name}_key"), format!("{name}_case"), format!("{name}_row")];
    joined_values::BY_CASE.lock().unwrap().push(names[1].clone());
    join_write_hooks::per_row_only(&names[2]);
    for sql in create {
        for table in &names {
            exec_ok(db, &sql.replace('@', table)).await;
        }
    }
    for (sql, by_key) in statements {
        let before = chosen_by_key(&names[0]);
        let mut answers = Vec::new();
        for table in &names {
            answers.push(answered(&exec(db, &sql.replace('@', table)).await, table));
        }
        assert_eq!(answers[0], answers[1], "{sql}: by key, and by a CASE");
        // (One row's own statement may refuse a value in other words.)
        let refused = |answer: &String| !answer.starts_with('[');
        if refused(&answers[0]) {
            assert!(refused(&answers[2]), "{sql}: {} by key, and none row by row", answers[0]);
        } else {
            assert_eq!(answers[0], answers[2], "{sql}: by key, and row by row");
        }
        assert_eq!(chosen_by_key(&names[0]) > before, *by_key, "{sql}: whether its values were found by key");
        let rows = cells(db, &names[0], order).await;
        assert!(rows == cells(db, &names[1], order).await, "{sql}: the rows differ from a CASE's");
        assert!(rows == cells(db, &names[2], order).await, "{sql}: the rows differ from those written one by one");
    }
    assert_eq!(chosen_by_key(&names[1]) + chosen_by_key(&names[2]), 0);
}

/// Every type a batch casts into its own column and into others, computed
/// values, NULLs, rechecks and refusals, over each kind of key.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_found_by_its_rows_key_is_the_one_its_statement_gives() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "joined_values_types").await;
    fill_source(&db).await;
    for (name, key, of_source) in [
        ("jvi", "id INT PRIMARY KEY", "k"),
        ("jvb", "id BIGINT PRIMARY KEY", "k"),
        ("jvs", "id SMALLINT PRIMARY KEY", "k"),
        ("jvt", "id TEXT PRIMARY KEY", "'it''s ' || k"),
        ("jvu", "id UUID PRIMARY KEY", "CAST('00000000-0000-4000-8000-' || lpad(CAST(k AS TEXT), 12, '0') AS UUID)"),
    ] {
        exec_ok(&db, &format!("CREATE TABLE {name}_src AS SELECT {of_source} AS kk, * FROM src")).await;
        let create = format!(
            "CREATE TABLE @ ({key}, k INT, i INT, big BIGINT, sm SMALLINT, n2 NUMERIC(10,2), nu NUMERIC, f8 DOUBLE PRECISION, \
             f4 REAL, t TEXT, vc VARCHAR(12), ch CHAR(12), u UUID, ts TIMESTAMPTZ, tsl TIMESTAMP, d DATE, by BYTEA, b BOOLEAN, \
             j JSONB, nn INT NOT NULL DEFAULT 0, CHECK (sm < 140))"
        );
        let fill = format!("INSERT INTO @ (id, k, i, t, n2, f8) SELECT kk, k, k, 't' || k, k + 0.25, k FROM {name}_src");
        let statements: Vec<(String, bool)> = [
            ("i = s.i, big = s.big, sm = CAST(s.i % 100 AS SMALLINT)", "", true),
            ("n2 = s.n15, nu = s.nu", "", true),
            ("f8 = s.f8, f4 = s.f4", "", true),
            ("t = s.t, u = s.u", "", true),
            ("ts = s.ts, tsl = s.tsl, d = s.d, by = s.by", "", true),
            ("ts = s.tsl, tsl = s.ts, d = s.ts", "", true),
            ("t = s.f8, vc = s.nu, ch = s.d", "", true),
            ("big = s.i, f8 = s.nu, nu = s.i, n2 = s.i", "", true),
            ("i = @.i + s.k, n2 = @.n2 * 1.5 + s.k, f8 = @.f8 / s.k", "", true),
            ("t = @.t || s.k, nn = COALESCE(@.i, 0) + s.k", "", true),
            ("nu = @.n2 / s.k", "", true),
            ("i = s.k", " AND @.i > 10", true),
            // A value for all of them, and types and columns left to the CASE.
            ("i = 5, t = 'same'", "", false),
            ("b = s.b, j = s.j", "", false),
            ("i = @.i + length(@.t) + s.k", "", false),
            // Refused, each for one row: NULL in a column that has none, a
            // CHECK, out of range; and too long, for all.
            ("vc = 'much longer ' || s.k", "", true),
            ("nn = s.i", " AND s.k BETWEEN 1 AND 13", true),
            ("sm = s.k", " AND s.k BETWEEN 100 AND 140", true),
            ("sm = s.i * 300", " AND s.k BETWEEN 61 AND 71", true),
        ]
        .iter()
        .map(|(sets, more, by_key)| (format!("UPDATE @ SET {sets} FROM {name}_src s WHERE @.id = s.kk{more}"), *by_key))
        .collect();
        let statements: Vec<(&str, bool)> = statements.iter().map(|(sql, by_key)| (sql.as_str(), *by_key)).collect();
        three_ways(&db, name, &[&create, &fill], "id", &statements).await;
    }
    close(db, dir.path());
}

/// Tables whose rows are found by several columns, are in partitions, have
/// indexes, or have what a batch leaves to its `CASE`.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_found_by_key_goes_into_the_tables_a_case_went_into() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "joined_values_tables").await;
    fill_source(&db).await;
    let fill = "INSERT INTO @ (k, g, i, t) SELECT k, g, k, 't' || k FROM src";
    let columns = "k INT NOT NULL, g INT NOT NULL, i INT, t TEXT";
    for (name, create, by_key) in [
        ("jtc", format!("CREATE TABLE @ ({columns}, PRIMARY KEY (g, k))"), true),
        ("jth", format!("CREATE TABLE @ ({columns}, PRIMARY KEY (k, g)) PARTITION BY HASH (g)"), true),
        ("jtg", format!("CREATE TABLE @ ({columns}, twice INT GENERATED ALWAYS AS (i * 2) STORED, PRIMARY KEY (k, g))"), false),
        ("jtn", format!("CREATE TABLE @ ({columns})"), false),
    ] {
        three_ways(
            &db,
            name,
            &[&create, fill],
            "k",
            &[
                ("UPDATE @ SET i = s.i, t = s.t FROM src s WHERE @.k = s.k AND @.g = s.g", by_key),
                ("UPDATE @ SET i = @.k + s.k * 2, t = @.t || '-' || s.k FROM src s WHERE @.k = s.k AND @.g = s.g AND s.k % 3 = 0", by_key),
            ],
        )
        .await;
    }
    // Rows that leave their partition, and a foreign key's own column.
    three_ways(
        &db,
        "jtm",
        &["CREATE TABLE @ (k INT NOT NULL, g INT NOT NULL, i INT, t TEXT, PRIMARY KEY (k, g)) PARTITION BY HASH (g)", fill],
        "k",
        &[("UPDATE @ SET g = s.k % 7, i = s.k + 1 FROM src s WHERE @.k = s.k AND @.g = s.g", true)],
    )
    .await;
    three_ways(
        &db,
        "jtf",
        &["CREATE TABLE @ (k INT PRIMARY KEY, p INT REFERENCES src (k), i INT)", "INSERT INTO @ (k, p, i) SELECT k, k, k FROM src"],
        "k",
        &[
            ("UPDATE @ SET i = s.k + 7 FROM src s WHERE @.k = s.k", true),
            ("UPDATE @ SET p = 301 - s.k FROM src s WHERE @.k = s.k", false),
            ("UPDATE @ SET p = 300 + s.k FROM src s WHERE @.k = s.k", false),
        ],
    )
    .await;
    // An index read after its column was given new values.
    three_ways(
        &db,
        "jtx",
        &["CREATE TABLE @ (k INT PRIMARY KEY, g INT, i INT, t TEXT)", "CREATE INDEX @_i ON @ (i)", fill],
        "k",
        &[("UPDATE @ SET i = s.k * 10 FROM src s WHERE @.k = s.k", true)],
    )
    .await;
    for table in ["jtx_key", "jtx_case"] {
        assert_eq!(rows(&db, &format!("SELECT k FROM {table} WHERE i = 420")).await.len(), 1, "{table}");
        assert_eq!(rows(&db, &format!("SELECT k FROM {table} WHERE i = 43")).await.len(), 0, "{table}");
    }
    close(db, dir.path());
}

/// The rows a multi-row `ON CONFLICT … DO UPDATE` meets, written together.
#[tokio::test(flavor = "multi_thread")]
async fn an_upserts_values_are_found_by_key_alike() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "joined_values_upsert").await;
    let proposed = |add: i64| {
        let rows: Vec<String> = (1..=ROWS).map(|k| format!("({k}, {}, 'new {k}', {k}.5)", k + add)).collect();
        rows.join(", ")
    };
    let statements: Vec<String> = [
        ("n = EXCLUDED.n, t = EXCLUDED.t, d = EXCLUDED.d", ""),
        ("n = @.n + EXCLUDED.n, t = @.t || EXCLUDED.t", ""),
        ("d = @.d + EXCLUDED.d", " WHERE @.n % 2 = 0"),
        ("n = EXCLUDED.n", " RETURNING k, n, t"),
        // (A constant for each row: worked out before the rows are met.)
        ("n = CASE WHEN EXCLUDED.n = 150 THEN NULL ELSE EXCLUDED.n END", ""),
        ("n = @.n + length(@.t) + EXCLUDED.n", ""),
    ]
    .iter()
    .enumerate()
    .map(|(at, (sets, more))| {
        format!("INSERT INTO @ (k, n, t, d) VALUES {} ON CONFLICT (k) DO UPDATE SET {sets}{more}", proposed(at as i64 * 100))
    })
    .collect();
    let by_key = [true, true, true, true, true, false];
    let statements: Vec<(&str, bool)> = statements.iter().map(String::as_str).zip(by_key).collect();
    three_ways(
        &db,
        "jvo",
        &[
            "CREATE TABLE @ (k INT PRIMARY KEY, n INT NOT NULL, t TEXT, d NUMERIC(12,2))",
            &format!("INSERT INTO @ (k, n, t, d) VALUES {}", proposed(1)),
        ],
        "k",
        &statements,
    )
    .await;
    close(db, dir.path());
}

async fn found(db: &Arc<Database>, sql: &str) -> usize {
    rows(db, sql).await.len()
}

/// A `NUMERIC` of the source in an expression is a `NUMERIC` there: whole, it
/// is no integer (`5 / 2` is 2.5), in the write's recheck too, and it has all
/// its places. The answers are PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread")]
async fn a_sources_numeric_is_one_in_the_write_too() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "joined_numeric").await;
    for sql in [
        "CREATE TABLE jns (id INT PRIMARY KEY, z NUMERIC(10,0), q NUMERIC, wide NUMERIC)",
        "INSERT INTO jns VALUES (1, 5, 0.33333333333333333333, 12345678901234567890123456789012345678901234567890), \
         (2, 7, 5.10, 1)",
        "CREATE TABLE jnt (id INT PRIMARY KEY, v INT, n NUMERIC, t TEXT)",
        "INSERT INTO jnt VALUES (1, 2, 1.1, NULL), (2, 3, 1.1, NULL)",
    ] {
        exec_ok(&db, sql).await;
    }
    exec_ok(&db, "UPDATE jnt SET n = jnt.n * s.q, t = jnt.id || s.z::text || '/' || s.q::text || '/' || s.wide::text FROM jns s WHERE s.id = jnt.id").await;
    assert_eq!(found(&db, "SELECT id FROM jnt WHERE n::text = '0.366666666666666666663' AND t LIKE '15/0.33333333333333333333/1234567890123456789012345678901234567890%'").await, 1);
    assert_eq!(found(&db, "SELECT id FROM jnt WHERE n::text = '5.610' AND t = '27/5.10/1'").await, 1);
    exec_ok(&db, "UPDATE jnt SET n = jnt.id + s.z / 2 FROM jns s WHERE s.id = jnt.id").await;
    assert_eq!(found(&db, "SELECT id FROM jnt WHERE n = id + 1.5 + id").await, 2);
    // Of 2.5 > 2 and 3.5 > 3.
    exec_ok(&db, "UPDATE jnt SET t = 'met' FROM jns s WHERE s.id = jnt.id AND s.z / 2 > jnt.v").await;
    assert_eq!(found(&db, "SELECT id FROM jnt WHERE t = 'met'").await, 2);
    // Beside each word that may follow it, and as the text it is.
    let met = "s.z IN (5, 7) AND s.z NOT IN (2, jnt.v) AND s.z IS NOT NULL AND s.z BETWEEN 5 AND 7 AND s.z::text IN ('5', '7') AND jnt.v - s.z < 0";
    exec_ok(&db, &format!("UPDATE jnt SET t = CASE WHEN s.z IN (5) THEN 'five' ELSE s.z::text END, n = jnt.v - s.z FROM jns s WHERE s.id = jnt.id AND {met}")).await;
    assert_eq!(found(&db, "SELECT id FROM jnt WHERE (t = 'five' AND n = -3) OR (t = '7' AND n = -4)").await, 2);
    exec_ok(&db, "DELETE FROM jnt USING jns s WHERE s.id = jnt.id AND s.z / 2 > jnt.v").await;
    assert_eq!(found(&db, "SELECT id FROM jnt").await, 0);
    close(db, dir.path());
}

/// A quotient of `NUMERIC`s stored in a float, or cast to one, is the float
/// nearest to it, not to its first nine places.
#[tokio::test(flavor = "multi_thread")]
async fn a_quotient_is_a_float_to_its_last_place() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "quotient_float").await;
    exec_ok(&db, "CREATE TABLE qf (a INT PRIMARY KEY, f DOUBLE PRECISION, g DOUBLE PRECISION)").await;
    exec_ok(&db, "INSERT INTO qf VALUES (1, 1 / 3.0, (1 / 3.0)::float8), (2, 2 / 3.0, (2 / 3.0)::float8)").await;
    let near = "SELECT a FROM qf WHERE f::text = CASE a WHEN 1 THEN '0.3333333333333333' ELSE '0.6666666666666666' END AND g = f";
    assert_eq!(rows(&db, near).await.len(), 2);
    exec_ok(&db, "UPDATE qf SET f = a / 3.0, g = (a / 3.0)::float8").await;
    assert_eq!(rows(&db, near).await.len(), 2);
    assert_eq!(rows(&db, "SELECT a FROM qf WHERE (a / 3.0)::float8 = f").await.len(), 2);
    close(db, dir.path());
}

/// `RETURNING` of a batch: the rows, in the order and with the values the
/// rows one by one return, the source's columns among them, on a plain
/// target and a partitioned one; and in batches, not a sync a row.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_returns_what_its_rows_would() {
    let returned = |out: Vec<u8>, sql: &str| -> Vec<Vec<(String, Vec<u8>)>> {
        assert_eq!(out.first(), Some(&2u8), "{sql}: {}", String::from_utf8_lossy(&out));
        crate::core::row::row::vec_into_rows(&out[1..])
            .unwrap()
            .iter()
            .map(|r| r.columns.iter().map(|c| (format!("{:?}", c.column_type), c.data.into_slice().to_vec())).collect())
            .collect()
    };
    for partitioned in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        crate::core::storage_providers::file_sync::held_stamps::hold_under(dir.path());
        let db = open(dir.path(), "joined_write_returning").await;
        fill_source(&db).await;
        let (batched, oracle) = if partitioned { ("rb_part", "ro_part") } else { ("rb_plain", "ro_plain") };
        join_write_hooks::per_row_only(oracle);
        fill_target(&db, batched, partitioned).await;
        fill_target(&db, oracle, partitioned).await;
        let wal = crate::core::wal::wal_for(&dir.path().to_string_lossy()).expect("the database's log");
        for (sql, batches) in [
            ("UPDATE @ SET i = s.i, t = s.t FROM src s WHERE @.k = s.k RETURNING @.k, @.i, @.t", true),
            ("UPDATE @ SET cnt = @.cnt + 1 FROM src s WHERE @.k = s.k AND s.k % 10 <> 3 RETURNING *", false),
            (
                "UPDATE @ SET cnt = 7 FROM src s WHERE @.k = s.k \
                 RETURNING s.t, s.i + @.cnt AS a, s.b, s.u, s.d, s.ts, s.tsl, s.f8, s.sm, s.big, @.g",
                true,
            ),
            // (Of a type no `CASE` chooses: a statement a row.)
            ("UPDATE @ SET cnt = 8 FROM src s WHERE @.k = s.k RETURNING @.k, s.n2, s.nu, s.by", false),
            // (The key itself is written.)
            ("UPDATE @ SET k = s.k + 1000 FROM src s WHERE @.k = s.k AND s.k > 290 RETURNING @.k, s.k AS was", false),
            ("DELETE FROM @ USING src s WHERE @.k = s.k AND s.k > 5 RETURNING @.k, @.t, s.t AS st, s.i", true),
        ] {
            let before = wal.sync_arrivals_for_tests();
            let by_batch = returned(exec(&db, &sql.replace('@', batched)).await, sql);
            let syncs = wal.sync_arrivals_for_tests() - before;
            let by_row = returned(exec(&db, &sql.replace('@', oracle)).await, sql);
            assert!(!by_batch.is_empty(), "{sql}");
            assert_eq!(by_batch, by_row, "partitioned {partitioned}: {sql}");
            assert_eq!(cells(&db, batched, "k").await, cells(&db, oracle, "k").await, "partitioned {partitioned}: {sql}");
            if batches && !partitioned {
                assert!(syncs <= 10, "{sql}: {syncs} syncs for {} rows", by_batch.len());
            }
        }
        close(db, dir.path());
    }
}

/// A row whose nullable `UNIQUE` column is NULL is written by a joined
/// statement, and by one with a correlated subquery, as any other is.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_with_a_null_key_is_written_by_a_join() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), "joined_null_key").await;
    for sql in [
        "CREATE TABLE nks (g INT, d INT)",
        "INSERT INTO nks VALUES (1, 10), (2, 20)",
        "CREATE TABLE nk (u INT UNIQUE, g INT, v INT)",
        "INSERT INTO nk VALUES (1, 1, 0), (NULL, 1, 0), (NULL, 2, 0), (4, 2, 0)",
    ] {
        exec_ok(&db, sql).await;
    }
    assert_eq!(affected(&exec(&db, "UPDATE nk SET v = nk.v + s.d FROM nks s WHERE s.g = nk.g").await, "update from"), 4);
    assert_eq!(found(&db, "SELECT g FROM nk WHERE v = g * 10").await, 4);
    let correlated = "UPDATE nk SET v = (SELECT d + 1 FROM nks s WHERE s.g = nk.g)";
    assert_eq!(affected(&exec(&db, correlated).await, correlated), 4);
    assert_eq!(found(&db, "SELECT g FROM nk WHERE v = g * 10 + 1").await, 4);
    let correlated = "UPDATE nk SET v = 5 WHERE g < (SELECT count(*) FROM nks s WHERE s.g <= nk.g + 1 AND s.d > nk.g)";
    assert_eq!(affected(&exec(&db, correlated).await, correlated), 2);
    assert_eq!(affected(&exec(&db, "DELETE FROM nk USING nks s WHERE s.g = nk.g AND s.g = 2").await, "delete using"), 2);
    assert_eq!(found(&db, "SELECT g FROM nk").await, 2);
    close(db, dir.path());
}

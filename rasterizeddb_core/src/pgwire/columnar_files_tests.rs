//! `.crdb` files beside what else keeps or carries rows: a dump, a change
//! stream, another node, and `COPY` with the statements' own options.

use super::columnar_settle_tests::{failed, one, tag};
use super::correlated_subquery_tests::pg_rows;
use super::owner_tests::{Session, ok, send, session};
use super::*;

/// What a statement is answered with.
struct Answer {
    /// Each notice, whole.
    notices: Vec<String>,
    /// The bytes of its `CopyData`.
    data: Vec<u8>,
    /// The tag, or the error.
    end: Result<String, String>,
}

/// Runs `sql`, sending `file` as the client's `COPY` data when there is one.
async fn answer(db: &Arc<Database>, s: &mut Session, sql: &str, file: Option<&[u8]>) -> Answer {
    if let Some(file) = file {
        // (What the client sends waits in the pipe until it is read.)
        s.client.write_u8(b'd').await.unwrap();
        s.client.write_i32(file.len() as i32 + 4).await.unwrap();
        s.client.write_all(file).await.unwrap();
        s.client.write_u8(b'c').await.unwrap();
        s.client.write_i32(4).await.unwrap();
    }
    Box::pin(execute_recorded(db, &mut s.state, &mut s.server, sql, &[], false, None)).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let (mut notices, mut data) = (Vec::new(), Vec::new());
    loop {
        let kind = s.client.read_u8().await.unwrap();
        let len = s.client.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        s.client.read_exact(&mut body).await.unwrap();
        let text = || String::from_utf8_lossy(&body).trim_end_matches('\0').to_string();
        match kind {
            b'd' => data.extend_from_slice(&body),
            b'N' => notices.push(text()),
            b'C' => return Answer { notices, data, end: Ok(text()) },
            b'E' => return Answer { notices, data, end: Err(text()) },
            _ => {}
        }
    }
}

async fn memory() -> Arc<Database> {
    crate::replication::test_support::in_memory_database().await
}

/// The names a dump's `COPY` of the list of imported files gives.
const LIST: &str = "id, tbl, file_id, row_count, sha256, taken_at";
/// The table it makes of them.
const LIST_DDL: &str = "CREATE TABLE public.rdb_imported_files (id text NOT NULL, tbl text NOT NULL, file_id text NOT NULL, \
                        row_count bigint NOT NULL, sha256 text NOT NULL, taken_at timestamp with time zone NOT NULL)";

/// The rows of the list a dump of `db` carries.
async fn dumped_list(db: &Arc<Database>) -> Vec<u8> {
    let mut s = session(db);
    ok(db, &mut s, "SET synchronize_seqscans TO off").await;
    let got = answer(db, &mut s, &format!("COPY public.rdb_imported_files ({LIST}) TO stdout"), None).await;
    got.end.unwrap();
    got.data
}

/// A database restored from a dump took every file again: the list of files
/// is a table of the server's, which no dump has.
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_database_knows_the_files_it_took() {
    let db = memory().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE src (id BIGINT NOT NULL) USING column_only",
        "INSERT INTO src SELECT i FROM generate_series(1, 5) i",
        "CREATE TABLE once (id BIGINT NOT NULL)",
        "CREATE TABLE plain (id BIGINT NOT NULL)",
        "CREATE TABLE old_name (id BIGINT NOT NULL)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let file = answer(&db, &mut s, "COPY src TO STDOUT (FORMAT crdb)", None).await.data;
    ok(&db, &mut s, "EXPORT CRDB FROM src INTO pieces").await;
    // Nothing taken: the dump has no such table.
    let mut dump = session(&db);
    ok(&db, &mut dump, "SET synchronize_seqscans TO off").await;
    let listed = "SELECT c.relname, c.relkind, c.relpersistence, c.reloptions FROM pg_class c WHERE c.relkind IN ('r', 'S', 'v')\nORDER BY c.oid";
    let is_listed = |rows: Vec<Vec<Option<String>>>| rows.iter().any(|r| r[0].as_deref() == Some("rdb_imported_files"));
    assert!(!is_listed(pg_rows(&db, &mut dump, listed).await));
    assert!(dumped_list(&db).await.is_empty());
    ok(&db, &mut s, "IMPORT CRDB INTO once FROM pieces ONCE").await;
    ok(&db, &mut s, "IMPORT CRDB INTO plain FROM pieces").await;
    ok(&db, &mut s, "IMPORT CRDB INTO old_name FROM pieces ONCE").await;
    ok(&db, &mut s, "ALTER TABLE old_name RENAME TO new_name").await;
    assert_eq!(answer(&db, &mut s, "COPY once FROM STDIN (FORMAT crdb)", Some(&file)).await.end.unwrap(), "COPY 5");
    assert!(is_listed(pg_rows(&db, &mut dump, listed).await));
    let list = String::from_utf8(dumped_list(&db).await).unwrap();
    for table in ["once", "plain", "new_name"] {
        assert!(list.lines().any(|l| l.split('\t').nth(1) == Some(table)), "{table}: {list}");
    }
    assert!(!list.contains("old_name"), "{list}");
    // A dump locks what it reads, and this is no table to lock.
    ok(&db, &mut dump, "BEGIN").await;
    ok(&db, &mut dump, "LOCK TABLE public.once, public.rdb_imported_files IN ACCESS SHARE MODE").await;
    assert_eq!(tag(&db, &mut dump, "LOCK TABLE public.rdb_imported_files IN ACCESS SHARE MODE").await, "LOCK TABLE");
    ok(&db, &mut dump, "COMMIT").await;
    // Nobody else sees one.
    assert!(send(&db, &mut s, "SELECT * FROM rdb_imported_files").await.is_err());

    // Restored: the file's own pieces go along, as any table's rows.
    let pieces = answer(&db, &mut s, "COPY pieces TO STDOUT", None).await.data;
    for with_rows in [true, false] {
        let new = memory().await;
        let mut t = session(&new);
        ok(&new, &mut t, "CREATE TABLE pieces (seq INTEGER PRIMARY KEY, piece BYTEA NOT NULL)").await;
        answer(&new, &mut t, "COPY pieces FROM STDIN", Some(&pieces)).await.end.unwrap();
        for table in ["once", "plain", "new_name", "fresh"] {
            ok(&new, &mut t, &format!("CREATE TABLE {table} (id BIGINT NOT NULL)")).await;
        }
        ok(&new, &mut t, LIST_DDL).await;
        if with_rows {
            let sql = format!("COPY public.rdb_imported_files ({LIST}) FROM stdin");
            answer(&new, &mut t, &sql, Some(list.as_bytes())).await.end.unwrap();
        }
        let again = if with_rows { "IMPORT 0" } else { "IMPORT 5" };
        for table in ["once", "plain", "new_name"] {
            assert_eq!(tag(&new, &mut t, &format!("IMPORT CRDB INTO {table} FROM pieces ONCE")).await, again, "{table}");
        }
        assert_eq!(tag(&new, &mut t, "IMPORT CRDB INTO fresh FROM pieces ONCE").await, "IMPORT 5");
        // The next dump has both lists as one, each file once.
        let next = String::from_utf8(dumped_list(&new).await).unwrap();
        let mut ids: Vec<&str> = next.lines().filter_map(|l| l.split('\t').next()).collect();
        let all = ids.len();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(all, ids.len(), "{next}");
        for table in ["once", "plain", "new_name", "fresh"] {
            assert!(ids.iter().any(|id| id.ends_with(&format!("/{table}"))), "{table}: {next}");
        }
        // What it says follows its table.
        ok(&new, &mut t, "ALTER TABLE once RENAME TO moved").await;
        assert_eq!(tag(&new, &mut t, "IMPORT CRDB INTO moved FROM pieces ONCE").await, "IMPORT 0");
        ok(&new, &mut t, "DROP TABLE moved").await;
        ok(&new, &mut t, "CREATE TABLE moved (id BIGINT NOT NULL)").await;
        assert_eq!(tag(&new, &mut t, "IMPORT CRDB INTO moved FROM pieces ONCE").await, "IMPORT 5");
    }
}

/// A role that may make a table could keep files out of others' tables by
/// making the list a dump makes.
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_list_counts_where_its_owner_may_say_so() {
    let db = memory().await;
    let mut s = session(&db);
    for sql in [
        "CREATE ROLE maker LOGIN PASSWORD 'pw'",
        "CREATE TABLE src (id BIGINT NOT NULL) USING column_only",
        "INSERT INTO src VALUES (1), (2)",
        "EXPORT CRDB FROM src INTO pieces FILE ID '000102030405060708090a0b0c0d0e0f'",
        "CREATE TABLE theirs (id BIGINT NOT NULL)",
        "CREATE TABLE ours (id BIGINT NOT NULL)",
        LIST_DDL,
        "INSERT INTO rdb_imported_files VALUES \
         ('000102030405060708090a0b0c0d0e0f/theirs', 'theirs', '000102030405060708090a0b0c0d0e0f', 2, 'x', now()), \
         ('000102030405060708090a0b0c0d0e0f/ours', 'ours', '000102030405060708090a0b0c0d0e0f', 2, 'x', now())",
        "ALTER TABLE theirs OWNER TO maker",
        "ALTER TABLE rdb_imported_files OWNER TO maker",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let got = answer(&db, &mut s, "IMPORT CRDB INTO theirs FROM pieces ONCE", None).await;
    assert_eq!(got.end.unwrap(), "IMPORT 0");
    let got = answer(&db, &mut s, "IMPORT CRDB INTO ours FROM pieces ONCE", None).await;
    assert_eq!(got.end.unwrap(), "IMPORT 2");
    assert!(got.notices.iter().any(|n| n.contains("WARNING") && n.contains("is not believed")), "{:?}", got.notices);
    // A table of that name with other columns is a user's own: it is read as
    // what it is, and says nothing of files.
    ok(&db, &mut s, "DROP TABLE rdb_imported_files").await;
    ok(&db, &mut s, "CREATE TABLE rdb_imported_files (id TEXT, note TEXT)").await;
    ok(&db, &mut s, "INSERT INTO rdb_imported_files VALUES ('a', 'mine')").await;
    assert_eq!(tag(&db, &mut s, "IMPORT CRDB INTO theirs FROM pieces ONCE").await, "IMPORT 2");
    let mut dump = session(&db);
    ok(&db, &mut dump, "SET synchronize_seqscans TO off").await;
    let got = answer(&db, &mut dump, "COPY public.rdb_imported_files (id, note) TO stdout", None).await;
    assert_eq!(got.data, b"a\tmine\n");
}

async fn on_disk(name: &str) -> (tempfile::TempDir, Arc<Database>) {
    crate::replication::test_support::init_globals();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::new_named(&dir.path().to_string_lossy(), false, name).await);
    (dir, db)
}

/// What the slot `name` has of table `table`, each as `test_decoding` writes
/// it. (A few hundred at a time: the test's pipe holds no more.)
async fn changes(db: &Arc<Database>, s: &mut Session, name: &str, table: &str) -> Vec<String> {
    let mut out = Vec::new();
    loop {
        let got = super::feature_round_tests::ok(db, s, &format!("SELECT * FROM pg_logical_slot_get_changes('{name}', NULL, 200)")).await;
        if got.is_empty() {
            return out;
        }
        out.extend(got.into_iter().filter_map(|mut r| r.remove(2)).filter(|d| d.contains(&format!("{table}: "))));
    }
}

/// The rows of `table` that are in no row group.
async fn outside(db: &Arc<Database>, s: &mut Session, table: &str) -> String {
    one(db, s, &format!("SELECT coalesce(sum(rows_outside), 0) FROM pg_rdb_columnar_partitions WHERE table_name = '{table}'")).await
}

/// A slot of any table made every load of column-only ones go by single rows:
/// 17 to 29 times the time. The rows go into row groups, and the stream is
/// told of each one.
#[cfg(feature = "logical_replication")]
#[tokio::test(flavor = "multi_thread")]
async fn a_load_beside_a_change_stream_goes_into_row_groups() {
    let (_dir, db) = on_disk("stream_load").await;
    let mut s = session(&db);
    let columns = "id BIGINT NOT NULL, v TEXT, n NUMERIC(10,2)";
    ok(&db, &mut s, &format!("CREATE TABLE src ({columns}) USING column_only")).await;
    ok(&db, &mut s, "INSERT INTO src SELECT i, CASE WHEN i % 3 = 0 THEN NULL ELSE 'v' || i END, i / 4.0 FROM generate_series(1, 700) i").await;
    let file = answer(&db, &mut s, "COPY src TO STDOUT (FORMAT crdb)", None).await.data;
    let text = answer(&db, &mut s, "COPY src TO STDOUT", None).await.data;
    // (As its tests do: this answer has a description of its own.)
    super::feature_round_tests::ok(&db, &mut s, "SELECT pg_create_logical_replication_slot('loads', 'test_decoding', true)").await;
    for (table, sql, data) in [("by_file", "COPY by_file FROM STDIN (FORMAT crdb)", &file), ("by_text", "COPY by_text FROM STDIN", &text)] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} ({columns}) USING column_only")).await;
        changes(&db, &mut s, "loads", table).await;
        // Undone, there is nothing to tell.
        ok(&db, &mut s, "BEGIN").await;
        assert_eq!(answer(&db, &mut s, sql, Some(data)).await.end.unwrap(), "COPY 700");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(changes(&db, &mut s, "loads", table).await, Vec::<String>::new());
        assert_eq!(answer(&db, &mut s, sql, Some(data)).await.end.unwrap(), "COPY 700");
        assert_eq!(outside(&db, &mut s, table).await, "0", "{table}");
        let told = changes(&db, &mut s, "loads", table).await;
        assert_eq!(told.len(), 700, "{table}");
        assert!(told.iter().all(|d| d.contains(": INSERT: ")), "{table}: {:?}", told.first());
        let row = |id: i64| told.iter().find(|d| d.contains(&format!("id[bigint]:{id} "))).unwrap_or_else(|| panic!("{table}: no row {id}"));
        assert!(row(3).contains("v[text]:null") && row(3).contains(":0.75"), "{}", row(3));
        assert!(row(4).contains("v[text]:'v4'") && row(4).contains(":1.00"), "{}", row(4));
        assert_eq!(told.iter().filter(|d| d.contains("v[text]:null")).count(), 233, "{table}");
        // A DELETE writes the rows that stay again, and tells of those that
        // went.
        ok(&db, &mut s, &format!("DELETE FROM {table} WHERE id <= 10")).await;
        let told = changes(&db, &mut s, "loads", table).await;
        assert_eq!(told.len(), 10, "{table}: {told:?}");
        assert!(told.iter().all(|d| d.contains(": DELETE: ")), "{table}: {told:?}");
        assert_eq!(one(&db, &mut s, &format!("SELECT count(*) FROM {table}")).await, "690");
    }
    // A drain is told as the rows that went, too.
    ok(&db, &mut s, "EXPORT CRDB FROM by_file INTO taken DRAIN").await;
    let told = changes(&db, &mut s, "loads", "by_file").await;
    assert_eq!(told.iter().filter(|d| d.contains(": DELETE: ")).count(), 690);
    assert_eq!(told.len(), 690);
    super::feature_round_tests::ok(&db, &mut s, "SELECT pg_drop_replication_slot('loads')").await;
}

/// On a node that replicates by statements a file went row by row through a
/// table of its own: its groups go in as they are, and the other node is sent
/// the statements of their rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_goes_into_row_groups_on_a_replicating_node() {
    let (first, second) = super::columnar_settle_tests::two_nodes().await;
    let mut s = session(&first);
    let mut t = session(&second);
    let columns = "id BIGINT NOT NULL, v TEXT, n NUMERIC(10,2), b BYTEA, at TIMESTAMPTZ, d DATE, ok BOOLEAN, f DOUBLE PRECISION, u UUID";
    ok(&first, &mut s, &format!("CREATE TABLE src ({columns}) USING column_only")).await;
    ok(
        &first,
        &mut s,
        "INSERT INTO src SELECT i, CASE WHEN i % 3 = 0 THEN NULL ELSE 'it''s \\ ' || i END, i / 4.0, decode(lpad(to_hex(i), 4, '0'), 'hex'), \
         '2026-01-02 03:04:05.678901+00'::timestamptz + i * interval '1 hour', '2026-01-02'::date + i, i % 2 = 0, i / 3.0::float8, \
         ('00000000-0000-0000-0000-' || lpad(i::text, 12, '0'))::uuid FROM generate_series(1, 1200) i",
    )
    .await;
    // (Its first groups were written before it had this column, which has a
    // default since: their rows have NULL in it on every node.)
    ok(&first, &mut s, "ALTER TABLE src ADD COLUMN late INT").await;
    let file = answer(&first, &mut s, "COPY src TO STDOUT (FORMAT crdb)", None).await.data;
    ok(&first, &mut s, &format!("CREATE TABLE got ({columns}, late INT DEFAULT 7) USING column_only")).await;
    ok(&first, &mut s, "BEGIN").await;
    assert_eq!(answer(&first, &mut s, "COPY got FROM STDIN (FORMAT crdb)", Some(&file)).await.end.unwrap(), "COPY 1200");
    ok(&first, &mut s, "ROLLBACK").await;
    assert_eq!(answer(&first, &mut s, "COPY got FROM STDIN (FORMAT crdb)", Some(&file)).await.end.unwrap(), "COPY 1200");
    assert_eq!(outside(&first, &mut s, "got").await, "0");
    ok(&first, &mut s, "CREATE TABLE done (id BIGINT PRIMARY KEY)").await;
    super::columnar_settle_tests::until(&second, &mut t, "SELECT count(*) FROM done", "0").await;
    for sql in [
        "SELECT count(*), count(v), count(late), sum(id), sum(n), min(at), max(at), min(d), max(d), sum(f)::numeric(20,6) FROM got",
        "SELECT * FROM got WHERE id IN (1, 2, 3, 600, 1200) ORDER BY id",
        "SELECT count(*) FROM (SELECT * FROM got EXCEPT SELECT * FROM src) x",
        "SELECT count(*) FROM (SELECT * FROM src EXCEPT SELECT * FROM got) x",
    ] {
        let want = pg_rows(&first, &mut s, sql).await;
        assert_eq!(pg_rows(&second, &mut t, sql).await, want, "{sql}");
        if sql.contains("EXCEPT") {
            assert_eq!(want[0][0].as_deref(), Some("0"), "{sql}");
        }
    }
    assert_eq!(one(&second, &mut t, "SELECT count(*) FROM got").await, "1200");
    assert_eq!(one(&second, &mut t, "SELECT count(*) FROM pg_class WHERE relname LIKE 'crdb_stage_%'").await, "0");
}

/// A row table's documents left it as text, and a column-only table that
/// took the file had to read each one again.
#[tokio::test(flavor = "multi_thread")]
async fn documents_travel_as_what_they_are_declared() {
    let db = memory().await;
    let mut s = session(&db);
    let columns = "id INT NOT NULL, b JSONB, t JSON";
    let kinds = [("heap", ""), ("both", " USING columnar"), ("only", " USING column_only")];
    let rows = "(1, '{\"b\": 1.50, \"a\": [1, null, \"it''s\"]}', '{\"b\":  1.50, \"b\": 2}'), (2, NULL, 'null'), (3, 'null', NULL), \
                (4, '[]', '[ ]'), (5, '\"\\u00e9\"', '\"\\u00e9\"'), (6, '{\"a\": \"x\"}', '{\"a\":\"x\"}')";
    for (kind, using) in kinds {
        ok(&db, &mut s, &format!("CREATE TABLE {kind} ({columns}){using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {kind} VALUES {rows}")).await;
    }
    let read = |table: &str| format!("SELECT id, b::text, t::text, b->>'a' FROM {table} ORDER BY id");
    let want = pg_rows(&db, &mut s, &read("heap")).await;
    // (PostgreSQL's.)
    assert_eq!(want[0][1].as_deref(), Some(r#"{"a": [1, null, "it's"], "b": 1.50}"#));
    assert_eq!(want[0][2].as_deref(), Some(r#"{"b":  1.50, "b": 2}"#));
    for grouped in [false, true] {
        if grouped {
            super::declared_partition_statements::analytics::move_waiting(&db, "only").await.unwrap();
        }
        for (from, _) in kinds {
            let file = answer(&db, &mut s, &format!("COPY {from} TO STDOUT (FORMAT crdb)"), None).await;
            assert_eq!(file.end.unwrap(), "COPY 6", "{from}");
            for (to, using) in kinds {
                let what = format!("{from} to {to}, in groups: {grouped}");
                ok(&db, &mut s, &format!("CREATE TABLE got ({columns}){using}")).await;
                assert_eq!(answer(&db, &mut s, "COPY got FROM STDIN (FORMAT crdb)", Some(&file.data)).await.end.unwrap(), "COPY 6", "{what}");
                assert_eq!(pg_rows(&db, &mut s, &read("got")).await, want, "{what}");
                ok(&db, &mut s, "DROP TABLE got").await;
            }
            // Into columns that keep them otherwise.
            for using in ["", " USING column_only"] {
                ok(&db, &mut s, &format!("CREATE TABLE got (id INT NOT NULL, b TEXT, t JSONB){using}")).await;
                assert_eq!(answer(&db, &mut s, "COPY got FROM STDIN (FORMAT crdb)", Some(&file.data)).await.end.unwrap(), "COPY 6", "{from}{using}");
                let got = pg_rows(&db, &mut s, "SELECT b, t::text FROM got WHERE id IN (1, 3) ORDER BY id").await;
                assert_eq!(got[0], [want[0][1].clone(), Some(r#"{"b": 2}"#.to_string())], "{from}{using}");
                assert_eq!(got[1], [Some("null".to_string()), None], "{from}{using}");
                ok(&db, &mut s, "DROP TABLE got").await;
            }
        }
    }
    // A file of 1.2.9 has a row table's documents as text.
    ok(&db, &mut s, "CREATE TABLE old (id INT NOT NULL, b TEXT, t TEXT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO old SELECT id, b::text, t::text FROM heap").await;
    let file = answer(&db, &mut s, "COPY old TO STDOUT (FORMAT crdb)", None).await.data;
    for (_, using) in kinds {
        ok(&db, &mut s, &format!("CREATE TABLE got ({columns}){using}")).await;
        assert_eq!(answer(&db, &mut s, "COPY got FROM STDIN (FORMAT crdb)", Some(&file)).await.end.unwrap(), "COPY 6", "{using}");
        assert_eq!(pg_rows(&db, &mut s, &read("got")).await, want, "{using}");
        ok(&db, &mut s, "DROP TABLE got").await;
    }
}

/// `COPY … (FORMAT crdb)` takes what `EXPORT` and `IMPORT` take, and the
/// columns to carry.
#[tokio::test(flavor = "multi_thread")]
async fn a_copied_file_takes_options_and_columns() {
    let db = memory().await;
    let mut s = session(&db);
    for (table, using) in [("heap", ""), ("only", " USING column_only")] {
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id INT NOT NULL, v TEXT, n INT){using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {table} VALUES (1, 'a', 10), (2, NULL, 20), (3, 'c', NULL)")).await;
    }
    for from in ["heap", "only"] {
        // Its columns, in the order they are asked for in.
        let some = answer(&db, &mut s, &format!("COPY {from} (n, id) TO STDOUT (FORMAT crdb)"), None).await;
        assert_eq!(some.end.unwrap(), "COPY 3");
        let all = answer(&db, &mut s, &format!("COPY {from} TO STDOUT (FORMAT crdb, META 'c0de', FILE_ID '000102030405060708090a0b0c0d0e0f')"), None).await;
        assert_eq!(all.end.unwrap(), "COPY 3");
        assert!(all.data.windows(2).any(|w| w == [0xc0, 0xde]));
        for using in ["", " USING column_only"] {
            ok(&db, &mut s, &format!("CREATE TABLE got (id INT, v TEXT, n INT){using}")).await;
            assert_eq!(answer(&db, &mut s, "COPY got FROM STDIN (FORMAT crdb)", Some(&some.data)).await.end.unwrap(), "COPY 3");
            let rows = pg_rows(&db, &mut s, "SELECT id, v, n FROM got ORDER BY id").await;
            let row = |id: &str, n: Option<&str>| vec![Some(id.to_string()), None, n.map(str::to_string)];
            assert_eq!(rows, [row("1", Some("10")), row("2", Some("20")), row("3", None)], "{from}{using}");
            // Those of the file that the statement names, and no other.
            assert_eq!(answer(&db, &mut s, "COPY got (v, id) FROM STDIN (FORMAT crdb, SET (n = 7), ONCE)", Some(&all.data)).await.end.unwrap(), "COPY 3");
            let rows = pg_rows(&db, &mut s, "SELECT v FROM got WHERE n = 7 ORDER BY id").await;
            assert_eq!(rows, [[Some("a".to_string())], [None], [Some("c".to_string())]], "{from}{using}");
            let again = answer(&db, &mut s, "COPY got FROM STDIN (FORMAT crdb, ONCE)", Some(&all.data)).await;
            assert_eq!(again.end.unwrap(), "COPY 0");
            assert!(again.notices.iter().any(|n| n.contains("was imported into \"got\" before")), "{:?}", again.notices);
            let e = answer(&db, &mut s, "COPY got (id, v) FROM STDIN (FORMAT crdb)", Some(&some.data)).await.end.unwrap_err();
            assert!(e.contains("42703") && e.contains("\"v\""), "{e}");
            assert_eq!(one(&db, &mut s, "SELECT count(*) FROM got").await, "6");
            ok(&db, &mut s, "DROP TABLE got").await;
        }
    }
    for (sql, code) in [
        ("COPY heap (nope) TO STDOUT (FORMAT crdb)", "42703"),
        ("COPY heap (id, id) TO STDOUT (FORMAT crdb)", "42701"),
        ("COPY nope TO STDOUT (FORMAT crdb)", "42P01"),
        ("COPY nope FROM STDIN (FORMAT crdb)", "42P01"),
        ("COPY heap TO STDOUT (FORMAT crdb, DRAIN)", "25P01"),
    ] {
        let got = answer(&db, &mut s, sql, None).await;
        assert!(got.end.as_ref().unwrap_err().contains(code), "{sql}: {:?}", got.end);
        assert!(got.data.is_empty(), "{sql}");
    }
}

/// A drain's rows go when the client commits, which it does with the file on
/// its disk; and not when it goes away half way.
#[tokio::test(flavor = "multi_thread")]
async fn a_copied_drain_takes_its_rows_at_the_commit() {
    let db = memory().await;
    for (table, using, grouped) in [("heap", "", false), ("waits", " USING column_only", false), ("only", " USING column_only", true)] {
        let mut s = session(&db);
        ok(&db, &mut s, &format!("CREATE TABLE {table} (id INT NOT NULL){using}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {table} SELECT i FROM generate_series(1, 300) i")).await;
        if grouped {
            super::declared_partition_statements::analytics::move_waiting(&db, table).await.unwrap();
        }
        let count = format!("SELECT count(*) FROM {table}");
        let drain = format!("COPY {table} TO STDOUT (FORMAT crdb, DRAIN)");
        ok(&db, &mut s, "BEGIN").await;
        assert_eq!(answer(&db, &mut s, &drain, None).await.end.unwrap(), "COPY 300", "{table}");
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(one(&db, &mut s, &count).await, "300", "{table}");
        // The client is gone: the statement ends with its connection.
        let mut gone = session(&db);
        ok(&db, &mut gone, "BEGIN").await;
        let (server, client) = tokio::io::duplex(64);
        drop(client);
        gone.server = server;
        let ended = Box::pin(execute_recorded(&db, &mut gone.state, &mut gone.server, &drain, &[], false, None)).await;
        assert!(ended.is_err(), "{table}");
        (gone.server, gone.client) = tokio::io::duplex(1 << 16);
        ok(&db, &mut gone, "ROLLBACK").await;
        assert_eq!(one(&db, &mut s, &count).await, "300", "{table}");
        ok(&db, &mut s, "BEGIN").await;
        let file = answer(&db, &mut s, &drain, None).await;
        assert_eq!(file.end.unwrap(), "COPY 300", "{table}");
        ok(&db, &mut s, "COMMIT").await;
        assert_eq!(one(&db, &mut s, &count).await, "0", "{table}");
        assert_eq!(answer(&db, &mut s, &format!("COPY {table} FROM STDIN (FORMAT crdb)"), Some(&file.data)).await.end.unwrap(), "COPY 300");
        assert_eq!(one(&db, &mut s, &count).await, "300", "{table}");
    }
}

/// The groups of a file go into the table as they arrive: one that ends
/// early, or is not what its hash says, leaves none of them. And nothing is
/// made beside a column-only table for one.
#[tokio::test(flavor = "multi_thread")]
async fn a_copied_file_that_is_not_whole_leaves_nothing() {
    let db = memory().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE src (id BIGINT NOT NULL, v TEXT) USING column_only").await;
    ok(&db, &mut s, "INSERT INTO src SELECT i, 'v' || i FROM generate_series(1, 2000) i").await;
    let file = answer(&db, &mut s, "COPY src TO STDOUT (FORMAT crdb)", None).await.data;
    let mut wrong = file.clone();
    *wrong.last_mut().unwrap() ^= 1;
    for using in ["", " USING column_only"] {
        ok(&db, &mut s, &format!("CREATE TABLE got (id BIGINT NOT NULL, v TEXT){using}")).await;
        for bad in [&file[..file.len() - 40], &file[..file.len() - 33], &file[..20], &wrong[..], &b"id,v\n1,a\n and more of it"[..]] {
            let e = answer(&db, &mut s, "COPY got FROM STDIN (FORMAT crdb)", Some(bad)).await.end.unwrap_err();
            assert!(e.contains("22P04"), "{using}: {e}");
            assert_eq!(one(&db, &mut s, "SELECT count(*) FROM got").await, "0", "{using}");
            assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pg_class WHERE relname LIKE 'crdb_stage_%'").await, "0", "{using}");
        }
        assert!(s.state.own_tables.is_empty());
        ok(&db, &mut s, "DROP TABLE got").await;
    }
    // In a block of the session's own, where a table made would be seen.
    ok(&db, &mut s, "CREATE TABLE got (id BIGINT NOT NULL, v TEXT) USING column_only").await;
    ok(&db, &mut s, "BEGIN").await;
    answer(&db, &mut s, "COPY src TO STDOUT (FORMAT crdb)", None).await.end.unwrap();
    assert_eq!(answer(&db, &mut s, "COPY got FROM STDIN (FORMAT crdb)", Some(&file)).await.end.unwrap(), "COPY 2000");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM pg_class WHERE relname LIKE 'crdb_stage_%'").await, "0");
    assert!(s.state.own_tables.is_empty());
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM (SELECT * FROM got EXCEPT SELECT * FROM src) x").await, "0");
    assert_eq!(one(&db, &mut s, "SELECT count(*) FROM got").await, "2000");
}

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
    assert!(failed(&db, &mut dump, &format!("COPY public.rdb_imported_files ({LIST}) TO stdout")).await.contains("rdb_imported_files"));
    ok(&db, &mut s, "IMPORT CRDB INTO once FROM pieces ONCE").await;
    ok(&db, &mut s, "IMPORT CRDB INTO plain FROM pieces").await;
    ok(&db, &mut s, "IMPORT CRDB INTO old_name FROM pieces ONCE").await;
    ok(&db, &mut s, "ALTER TABLE old_name RENAME TO new_name").await;
    assert_eq!(answer(&db, &mut s, "COPY once FROM STDIN (FORMAT crdb)", Some(&file)).await.end.unwrap(), "COPY 5");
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

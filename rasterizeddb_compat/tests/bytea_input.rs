//! `bytea` input must store exactly the bytes PostgreSQL's `byteain` stores.
//!
//! The old parser trimmed escape-format input (so `' ab '` stored two bytes,
//! not four), copied backslash escapes through literally (`'\001'` stored four
//! bytes, not one) and refused whitespace between hex pairs. Each was a silent
//! wrong value, never an error: the insert succeeded and the column held other
//! bytes. Every case here reads the stored value back through the binary
//! protocol, so the comparison is on bytes rather than on a rendering.

use rasterizeddb_compat::TestServer;
use sqlx::{AssertSqlSafe, Executor, Row};

async fn setup() -> (TestServer, sqlx::PgPool) {
    let server = TestServer::start().await.expect("server should start");
    let pool = server.connect_sqlx().await.expect("should connect");
    pool.execute("CREATE TABLE blobs (id INTEGER NOT NULL, b BYTEA NOT NULL)")
        .await
        .expect("create");
    (server, pool)
}

async fn stored(pool: &sqlx::PgPool, id: i32) -> Vec<u8> {
    sqlx::query("SELECT b FROM blobs WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap_or_else(|e| panic!("read back id {}: {}", id, e))
        .get::<Vec<u8>, _>(0)
}

/// `(sql literal, bytes PostgreSQL stores)`. Literals use standard-conforming
/// strings, so a backslash in `'…'` reaches `byteain` as a backslash.
const ACCEPTED: &[(&str, &[u8])] = &[
    // Escape format.
    (r"' ab '", b" ab "),
    (r"'abc'", b"abc"),
    (r"''", b""),
    (r"'\001'", &[1]),
    (r"'\000'", &[0]),
    (r"'\377'", &[0xff]),
    (r"'a\\b'", b"a\\b"),
    (r"'\\'", b"\\"),
    (r"'\101\102C'", b"ABC"),
    (r"'\0012'", &[1, b'2']),
    (r"'it''s'", b"it's"),
    (r"'''ab'''", b"'ab'"),
    ("'é'", "é".as_bytes()),
    // Hex format: whitespace between pairs, either case of digit.
    (r"'\x'", b""),
    (r"'\xdead'", &[0xde, 0xad]),
    (r"'\xDEAD'", &[0xde, 0xad]),
    (r"'\x de ad'", &[0xde, 0xad]),
    ("'\\x\tde\nad\r '", &[0xde, 0xad]),
    // An escape string: the lexer turns `\\` into one backslash first.
    (r"E'\\001'", &[1]),
    (r"E'\\x0102'", &[1, 2]),
    (r"E'\\\\'", b"\\"),
];

#[tokio::test(flavor = "multi_thread")]
async fn bytea_literals_store_what_postgres_stores() {
    let (_s, pool) = setup().await;
    let mut failures = Vec::new();
    for (i, (literal, expected)) in ACCEPTED.iter().enumerate() {
        let id = i as i32;
        let sql = format!("INSERT INTO blobs (id, b) VALUES ({}, {})", id, literal);
        if let Err(e) = pool.execute(sqlx::raw_sql(AssertSqlSafe(sql))).await {
            failures.push(format!("{}: insert failed: {}", literal, e));
            continue;
        }
        let got = stored(&pool, id).await;
        if got != *expected {
            failures.push(format!("{}: stored {:?}, expected {:?}", literal, got, expected));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// Inputs `byteain` refuses. Each must fail the statement rather than store
/// something.
const REFUSED: &[&str] = &[
    r"'\'",       // a lone backslash
    r"'a\b'",     // backslash followed by neither `\` nor three octal digits
    r"'\400'",    // first octal digit above 3
    r"'\01'",     // two digits only
    r"'\x0'",     // odd number of hex digits
    r"'\xd e'",   // whitespace inside a pair
    r"'\xzz'",    // not hex
    r"'\X00'",    // upper-case X is not the hex marker, and `\X` is no escape
];

#[tokio::test(flavor = "multi_thread")]
async fn malformed_bytea_is_refused_not_stored() {
    let (_s, pool) = setup().await;
    let mut failures = Vec::new();
    for (i, literal) in REFUSED.iter().enumerate() {
        let sql = format!("INSERT INTO blobs (id, b) VALUES ({}, {})", 1000 + i, literal);
        if pool.execute(sqlx::raw_sql(AssertSqlSafe(sql))).await.is_ok() {
            let got = stored(&pool, 1000 + i as i32).await;
            failures.push(format!("{}: accepted, stored {:?}", literal, got));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn bound_bytea_parameters_keep_every_byte() {
    let (_s, pool) = setup().await;
    // Binary protocol: sqlx sends `Vec<u8>` as bytea in binary format.
    let all: Vec<u8> = (0..=255u8).collect();
    for (id, value) in [
        (1, all.clone()),
        (2, Vec::new()),
        (3, b"\\".to_vec()),
        (4, b" \\x00 ".to_vec()),
        (5, b"'".to_vec()),
    ] {
        sqlx::query("INSERT INTO blobs (id, b) VALUES ($1, $2)")
            .bind(id)
            .bind(&value)
            .execute(&pool)
            .await
            .unwrap_or_else(|e| panic!("insert {}: {}", id, e));
        assert_eq!(stored(&pool, id).await, value, "id {}", id);
    }
    // A text-format parameter of type bytea is handed to `byteain` as is.
    sqlx::query("INSERT INTO blobs (id, b) VALUES ($1, $2::bytea)")
        .bind(10)
        .bind(r"\x de ad")
        .execute(&pool)
        .await
        .expect("text bytea param");
    assert_eq!(stored(&pool, 10).await, vec![0xde, 0xad]);
    sqlx::query("INSERT INTO blobs (id, b) VALUES ($1, $2::bytea)")
        .bind(11)
        .bind(r"\001 ")
        .execute(&pool)
        .await
        .expect("text bytea param");
    assert_eq!(stored(&pool, 11).await, vec![1, b' ']);
}

#[tokio::test(flavor = "multi_thread")]
async fn update_and_multirow_insert_read_bytea_the_same_way() {
    let (_s, pool) = setup().await;
    pool.execute(sqlx::raw_sql(AssertSqlSafe(
        r"INSERT INTO blobs (id, b) VALUES (1, ' a '), (2, '\001\\'), (3, '\x 01 02')".to_string(),
    )))
    .await
    .expect("multi-row insert");
    assert_eq!(stored(&pool, 1).await, b" a ");
    assert_eq!(stored(&pool, 2).await, vec![1, b'\\']);
    assert_eq!(stored(&pool, 3).await, vec![1, 2]);

    pool.execute(sqlx::raw_sql(AssertSqlSafe(
        r"UPDATE blobs SET b = '\377 ' WHERE id = 1".to_string(),
    )))
    .await
    .expect("update");
    assert_eq!(stored(&pool, 1).await, vec![0xff, b' ']);
    pool.execute(sqlx::raw_sql(AssertSqlSafe(
        r"UPDATE blobs SET b = E'\\x ab' WHERE id = 2".to_string(),
    )))
    .await
    .expect("update with an escape string");
    assert_eq!(stored(&pool, 2).await, vec![0xab]);

    let refused = pool
        .execute(sqlx::raw_sql(AssertSqlSafe(
            r"UPDATE blobs SET b = '\' WHERE id = 3".to_string(),
        )))
        .await;
    assert!(refused.is_err(), "a lone backslash must fail the update");
    assert_eq!(stored(&pool, 3).await, vec![1, 2], "a refused update changes nothing");
}

/// `bytea` compares by its bytes, as PostgreSQL does, and can be indexed.
/// Every comparison was refused ("invalid input syntax for type bytea",
/// though the literal was fine: the evaluator had no `bytea` order), so a
/// lookup by a binary key could not be written, and `CREATE INDEX` on one
/// failed Gitea's schema. Answers are checked against Rust's own byte order,
/// with and without each kind of index, and again after a restart.
#[tokio::test(flavor = "multi_thread")]
async fn bytea_compares_by_its_bytes_and_is_indexed() {
    let root = std::env::temp_dir().join(format!("bytea_order_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(root.clone());
    let root_text = root.to_string_lossy().into_owned();
    // Values with 0x00 and 0xFF, prefixes of one another, and the empty one.
    let mut values: Vec<Vec<u8>> = vec![vec![], vec![0], vec![0, 0], vec![0, 1], vec![1], vec![1, 2], vec![1, 2, 0], vec![0xff], vec![0xff, 0], vec![0x61, 0x00, 0x62]];
    let mut x: u64 = 0x9e37_79b9;
    for _ in 0..150 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let n = (x % 5) as usize;
        values.push((0..n).map(|k| [0u8, 1, 0x61, 0xfe, 0xff][((x >> (8 + 3 * k)) % 5) as usize]).collect());
    }
    let hex = |b: &[u8]| format!("'\\x{}'", b.iter().map(|x| format!("{x:02x}")).collect::<String>());
    let ids = |pick: &dyn Fn(&[u8]) -> bool| -> Vec<i32> { values.iter().enumerate().filter(|(_, v)| pick(v)).map(|(i, _)| i as i32).collect() };
    async fn query_ids(pool: &sqlx::PgPool, sql: String) -> Vec<i32> {
        sqlx::query_scalar::<_, i32>(AssertSqlSafe(sql.clone())).fetch_all(pool).await.unwrap_or_else(|e| panic!("{sql}: {e}"))
    }
    let probe = vec![1u8, 2];
    let low = vec![0u8, 1];
    let check = |pool: sqlx::PgPool, stage: &'static str| {
        let values = values.clone();
        let (probe, low) = (probe.clone(), low.clone());
        let want_eq = ids(&|v| v == probe.as_slice());
        let want_gt = ids(&|v| v > probe.as_slice());
        let want_range = ids(&|v| v >= low.as_slice() && v < probe.as_slice());
        let want_in = ids(&|v| v == [0xffu8].as_slice() || v.is_empty());
        let want_order: Vec<i32> = {
            let mut o: Vec<(Vec<u8>, i32)> = values.iter().enumerate().map(|(i, v)| (v.clone(), i as i32)).collect();
            o.sort();
            o.into_iter().map(|(_, i)| i).collect()
        };
        async move {
            assert_eq!(query_ids(&pool, format!("SELECT id FROM kb WHERE b = {} ORDER BY id", hex(&probe))).await, want_eq, "{stage}: =");
            assert_eq!(query_ids(&pool, format!("SELECT id FROM kb WHERE b > {} ORDER BY id", hex(&probe))).await, want_gt, "{stage}: >");
            assert_eq!(
                query_ids(&pool, format!("SELECT id FROM kb WHERE b >= {} AND b < {} ORDER BY id", hex(&low), hex(&probe))).await,
                want_range,
                "{stage}: a range"
            );
            assert_eq!(query_ids(&pool, "SELECT id FROM kb WHERE b IN ('\\xff', '\\x') ORDER BY id".to_string()).await, want_in, "{stage}: IN");
            let bound: Vec<i32> = sqlx::query_scalar("SELECT id FROM kb WHERE b = $1 ORDER BY id").bind(&probe).fetch_all(&pool).await.unwrap();
            assert_eq!(bound, want_eq, "{stage}: bound");
            assert_eq!(query_ids(&pool, "SELECT id FROM kb ORDER BY b, id".to_string()).await, want_order, "{stage}: ORDER BY");
        }
    };
    {
        let server = TestServer::start_file_backed(&root_text).await.expect("server");
        let pool = server.connect_sqlx().await.unwrap();
        pool.execute("CREATE TABLE kb (id INTEGER NOT NULL, b BYTEA NOT NULL)").await.unwrap();
        for (i, v) in values.iter().enumerate() {
            pool.execute(AssertSqlSafe(format!("INSERT INTO kb VALUES ({i}, {})", hex(v)))).await.unwrap();
        }
        check(pool.clone(), "no index").await;
        pool.execute("CREATE INDEX kb_b ON kb (b)").await.expect("a B-tree on bytea");
        check(pool.clone(), "B-tree").await;
        pool.execute("DROP INDEX kb_b").await.unwrap();
        pool.execute("CREATE INDEX kb_h ON kb USING hash (b)").await.expect("a hash index on bytea");
        check(pool.clone(), "hash").await;
        pool.execute("CREATE TABLE ku (k BYTEA NOT NULL)").await.unwrap();
        pool.execute("CREATE UNIQUE INDEX ku_k ON ku (k)").await.expect("a unique index on bytea");
        pool.execute("INSERT INTO ku VALUES ('\\x0102'), ('\\x01'), ('\\x010200')").await.unwrap();
        let dup = pool.execute("INSERT INTO ku VALUES ('\\x0102')").await.expect_err("a duplicate key");
        assert!(dup.to_string().contains("duplicate"), "{dup}");
        pool.execute("CREATE INDEX kb_b ON kb (b)").await.unwrap();
        pool.close().await;
    }
    let server = TestServer::start_file_backed(&root_text).await.expect("restart");
    let pool = server.connect_sqlx().await.unwrap();
    check(pool.clone(), "after a restart").await;
    let dup = pool.execute("INSERT INTO ku VALUES ('\\x01')").await.expect_err("still unique after a restart");
    assert!(dup.to_string().contains("duplicate"), "{dup}");
}

/// `substring` of a bytea cuts its bytes and is a bytea, as PostgreSQL's:
/// read as text it cut the `\x…` spelling (`substring('\x1e2f3a'::bytea
/// from 1 for 2)` was the text '\x').
#[tokio::test(flavor = "multi_thread")]
async fn substring_of_a_bytea_cuts_its_bytes() {
    let (_server, pool) = setup().await;
    pool.execute(r"INSERT INTO blobs VALUES (1, '\x1e2f3a4b')").await.expect("insert");
    for (sql, want) in [
        (r"SELECT substring(b from 2 for 2) FROM blobs WHERE id = 1", &[0x2f, 0x3a][..]),
        (r"SELECT substr(b, 3) FROM blobs WHERE id = 1", &[0x3a, 0x4b]),
        (r"SELECT substring('\x1e2f3a'::bytea from 1 for 2)", &[0x1e, 0x2f]),
        (r"SELECT substr('\x1e'::bytea || decode(repeat('00', 3), 'hex'), 1, 4)", &[0x1e, 0, 0, 0]),
        (r"SELECT substring(b from 9) FROM blobs WHERE id = 1", &[]),
    ] {
        let got: Vec<u8> = sqlx::query(AssertSqlSafe(sql)).fetch_one(&pool).await.unwrap_or_else(|e| panic!("{sql}: {e}")).get(0);
        assert_eq!(got, want, "{sql}");
    }
    let md5: String = sqlx::query_scalar(r"SELECT md5(substr('\x1e'::bytea || decode('000000', 'hex'), 1, 4))").fetch_one(&pool).await.unwrap();
    assert_eq!(md5, "8a4125781c9514d730499f0dc44b660c");
}

/// A computed bytea in a WHERE clause: `decode(...)`, a concatenation and a
/// cut compared with a column, a literal, a parameter and each other, as
/// PostgreSQL's `byteacmp` orders them (bytes, the shorter first). They were
/// refused: "yields a BYTEA value, which a WHERE clause cannot compare yet".
#[tokio::test(flavor = "multi_thread")]
async fn a_computed_bytea_is_compared_in_a_where_clause() {
    let (_server, pool) = setup().await;
    pool.execute(r"INSERT INTO blobs VALUES (1, '\x01'), (2, '\x0102'), (3, '\xff'), (4, ''), (5, '\x5c')").await.expect("insert");
    pool.execute("CREATE TABLE opt (id INT PRIMARY KEY, b BYTEA, h TEXT)").await.unwrap();
    pool.execute(r"INSERT INTO opt VALUES (1, '\x0102', '0102'), (2, NULL, '01'), (3, '\x', NULL)").await.unwrap();
    for (sql, want) in [
        ("SELECT id FROM blobs WHERE b = decode('01', 'hex') ORDER BY id", &[1][..]),
        ("SELECT id FROM blobs WHERE decode('0102', 'hex') = b ORDER BY id", &[2]),
        ("SELECT id FROM blobs WHERE b <> decode('01', 'hex') ORDER BY id", &[2, 3, 4, 5]),
        ("SELECT id FROM blobs WHERE b > decode('01', 'hex') ORDER BY id", &[2, 3, 5]),
        ("SELECT id FROM blobs WHERE b <= decode('0102', 'hex') ORDER BY id", &[1, 2, 4]),
        ("SELECT id FROM blobs WHERE b = decode('', 'hex')", &[4]),
        ("SELECT id FROM blobs WHERE b = decode('/w==', 'base64')", &[3]),
        (r"SELECT id FROM blobs WHERE b = '\x01'::bytea || '\x02'::bytea", &[2]),
        (r"SELECT id FROM blobs WHERE b || '\x02'::bytea = '\x0102'", &[1]),
        (r"SELECT id FROM blobs WHERE substring(b from 1 for 1) = '\x01' ORDER BY id", &[1, 2]),
        (r"SELECT id FROM blobs WHERE substring(b from 1 for 1) = substring('\x0199'::bytea from 1 for 1) ORDER BY id", &[1, 2]),
        ("SELECT id FROM blobs WHERE b IN (decode('01', 'hex'), decode('ff', 'hex')) ORDER BY id", &[1, 3]),
        ("SELECT id FROM blobs WHERE b NOT IN (decode('01', 'hex'), decode('ff', 'hex')) ORDER BY id", &[2, 4, 5]),
        ("SELECT id FROM blobs WHERE b BETWEEN decode('01', 'hex') AND decode('5c', 'hex') ORDER BY id", &[1, 2, 5]),
        (r"SELECT id FROM blobs WHERE CASE WHEN id < 3 THEN b ELSE '\x00'::bytea END = '\x01'", &[1]),
        ("SELECT id FROM opt WHERE b = decode(h, 'hex')", &[1]),
        ("SELECT id FROM opt WHERE coalesce(b, decode(h, 'hex')) = decode('01', 'hex')", &[2]),
        ("SELECT id FROM opt WHERE NOT (b = decode('01', 'hex')) ORDER BY id", &[1, 3]),
        ("SELECT id FROM opt WHERE decode(h, 'hex') IS NULL", &[3]),
        ("SELECT o.id FROM opt o JOIN blobs b ON b.b = decode(o.h, 'hex') ORDER BY 1", &[1, 2]),
    ] {
        let got: Vec<i32> = sqlx::query_scalar(AssertSqlSafe(sql)).fetch_all(&pool).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got, want, "{sql}");
    }
    let got: Vec<i32> = sqlx::query_scalar("SELECT id FROM blobs WHERE b = decode($1, 'hex')").bind("0102").fetch_all(&pool).await.expect("a bound hex text");
    assert_eq!(got, [2]);
    let got: Vec<i32> = sqlx::query_scalar("SELECT id FROM blobs WHERE substring(b from 1 for 1) = $1 ORDER BY id")
        .bind(&[1u8][..])
        .fetch_all(&pool)
        .await
        .expect("a bound bytea");
    assert_eq!(got, [1, 2]);
    assert_eq!(pool.execute("UPDATE blobs SET id = 9 WHERE b = decode('ff', 'hex')").await.unwrap().rows_affected(), 1);
    assert_eq!(pool.execute("DELETE FROM blobs WHERE b = decode('ff', 'hex')").await.unwrap().rows_affected(), 1);
    // No such operator, as in PostgreSQL: bytea with text.
    let sql = "SELECT id FROM opt WHERE substring(b from 1 for 1) = h";
    let e = pool.execute(sql).await.expect_err(sql);
    assert_eq!(e.as_database_error().and_then(|d| d.code()).as_deref(), Some("42883"), "{sql}: {e}");
}

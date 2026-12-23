//! What a write answers and leaves behind where PostgreSQL's rules are
//! easily missed: a DEFAULT in a joined write, a row met twice, a cursor's
//! row, and the order of what a statement does. Driven as a client drives it;
//! the expected answers are PostgreSQL 18's.

use rclite::Arc;

use super::feature_round_tests::{Rows, db, ok, q};
use super::owner_tests::{Session, session};
use crate::core::database::Database;

/// The kinds of table that take an UPDATE: a suffix for the names, and what
/// follows the column list. The last is partitioned by `id`.
#[cfg(feature = "columnar")]
const KINDS: [(&str, &str); 3] = [("h", ""), ("c", " USING columnar"), ("p", " PARTITION BY RANGE (id)")];
#[cfg(not(feature = "columnar"))]
const KINDS: [(&str, &str); 2] = [("h", ""), ("p", " PARTITION BY RANGE (id)")];

/// Makes `name (columns)` of a kind, its partitions with it: ids below 10,
/// and from 10 to 1000.
async fn make(db: &Arc<Database>, s: &mut Session, name: &str, columns: &str, kind: &str) {
    ok(db, s, &format!("CREATE TABLE {name} ({columns}){kind}")).await;
    if kind.contains("PARTITION") {
        ok(db, s, &format!("CREATE TABLE {name}_1 PARTITION OF {name} FOR VALUES FROM (-1000) TO (10)")).await;
        ok(db, s, &format!("CREATE TABLE {name}_2 PARTITION OF {name} FOR VALUES FROM (10) TO (1000)")).await;
    }
}

/// The rows of `sql`, each as its cells with commas between.
async fn cells(db: &Arc<Database>, s: &mut Session, sql: &str) -> Vec<String> {
    joined(ok(db, s, sql).await)
}

fn joined(rows: Rows) -> Vec<String> {
    rows.iter()
        .map(|r| r.iter().map(|c| c.clone().unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(","))
        .collect()
}

/// The code and the message `sql` fails with.
async fn refused(db: &Arc<Database>, s: &mut Session, sql: &str) -> (String, String) {
    let e = match q(db, s, sql).await {
        Err(e) => e,
        Ok(rows) => panic!("{sql}: answered {rows:?}"),
    };
    let field = |tag: char| e.split('\0').find_map(|f| f.strip_prefix(tag)).unwrap_or("").to_string();
    (field('C'), field('M'))
}

/// `SET c = DEFAULT` beside a FROM is the column's default, each row's own
/// where it is a sequence's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_default_in_an_update_from() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE src (id INT PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO src VALUES (1, 10), (2, 20), (30, 300)").await;
    for (k, kind) in KINDS {
        let t = format!("ud_{k}");
        ok(&db, &mut s, &format!("CREATE SEQUENCE sq_{k}")).await;
        let columns = format!("id INT PRIMARY KEY, a INT, b INT DEFAULT nextval('sq_{k}'), c TEXT DEFAULT 'dd', n INT");
        make(&db, &mut s, &t, &columns, kind).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 1, 100, 'x', 1), (2, 2, 200, 'y', 1), (30, 3, 300, 'z', 1), (4, 4, 400, 'k', 1)")).await;
        ok(&db, &mut s, &format!("UPDATE {t} SET c = DEFAULT, a = src.v, n = DEFAULT FROM src WHERE src.id = {t}.id")).await;
        assert_eq!(
            cells(&db, &mut s, &format!("SELECT id, a, b, c, n FROM {t} ORDER BY id")).await,
            ["1,10,100,dd,NULL", "2,20,200,dd,NULL", "4,4,400,k,1", "30,300,300,dd,NULL"],
            "{t}"
        );
        ok(&db, &mut s, &format!("UPDATE {t} SET b = DEFAULT, a = src.v + 1 FROM src WHERE src.id = {t}.id")).await;
        assert_eq!(cells(&db, &mut s, &format!("SELECT b FROM {t} ORDER BY b")).await, ["1", "2", "3", "400"], "{t}");
        let mut back = cells(&db, &mut s, &format!("UPDATE {t} x SET (c, a) = (DEFAULT, y.v) FROM src y WHERE y.id = x.id AND y.id > 1 RETURNING x.id, x.a, c, y.v")).await;
        back.sort();
        assert_eq!(back, ["2,20,dd,20", "30,300,dd,300"], "{t}");
    }
}

/// `ON CONFLICT DO UPDATE` that meets a row the statement itself wrote is
/// refused, whatever gave the row its key; one it did not write is updated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_meets_a_row_once() {
    let db = db().await;
    let mut s = session(&db);
    for (k, kind) in KINDS {
        ok(&db, &mut s, &format!("CREATE SEQUENCE us_{k}")).await;
        let t = format!("up_{k}");
        // The partition key has to be part of the key.
        let columns = format!("id INT DEFAULT abs(-3), k TEXT DEFAULT lower('ABC'), v INT, n INT DEFAULT nextval('us_{k}'), PRIMARY KEY (id, k)");
        make(&db, &mut s, &t, &columns, kind).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} (v) VALUES (1)")).await;
        let set = "ON CONFLICT (id, k) DO UPDATE SET v = excluded.v";
        for rows in [
            "(v) VALUES (3), (4)",
            "(v) SELECT g FROM generate_series(5, 6) g",
            "(id, k, v) VALUES (DEFAULT, DEFAULT, 9), (3, 'abc', 10)",
            // Neither is there yet.
            "(id, v) VALUES (4, 1), (4, 2)",
        ] {
            let (code, message) = refused(&db, &mut s, &format!("INSERT INTO {t} {rows} {set}")).await;
            assert_eq!(code, "21000", "{t} {rows}: {message}");
            assert!(message.starts_with("ON CONFLICT DO UPDATE command cannot affect row a second time"), "{message}");
        }
        assert_eq!(cells(&db, &mut s, &format!("SELECT id, k, v, n FROM {t}")).await, ["3,abc,1,1"], "{t}");
        // A row whose WHERE left it alone was not written.
        let twice = format!("INSERT INTO {t} (v) VALUES (7), (8) {set}");
        assert_eq!(cells(&db, &mut s, &format!("{twice} WHERE excluded.v = 8 RETURNING id, k, v")).await, ["3,abc,8"], "{t}");
        assert_eq!(refused(&db, &mut s, &format!("{twice} WHERE excluded.v = 7")).await.0, "21000", "{t}");
        // `excluded` is the value the row took.
        let row = cells(&db, &mut s, &format!("INSERT INTO {t} (v) VALUES (9) {set}, n = -excluded.n WHERE excluded.k = 'abc' RETURNING v, n < -1")).await;
        assert_eq!(row, ["9,t"], "{t}");
        assert!(cells(&db, &mut s, &format!("INSERT INTO {t} (v) VALUES (9), (10) ON CONFLICT DO NOTHING RETURNING v")).await.is_empty());
    }
    // A key the conflict itself moved, one named by its constraint, one a
    // sequence gives, a constant, and one of a case-insensitive collation.
    for sql in [
        "CREATE TABLE mv (id INT PRIMARY KEY, b TEXT)",
        "INSERT INTO mv VALUES (1, 'x'), (5, 'z')",
        "CREATE TABLE ident (id INT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, v INT)",
        "INSERT INTO ident VALUES (1, 1), (2, 2)",
        "INSERT INTO ident (v) VALUES (11), (12) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
        "CREATE TABLE cd (id INT DEFAULT 5 PRIMARY KEY, v INT)",
        "INSERT INTO cd (v) VALUES (1)",
        "INSERT INTO cd (v) VALUES (2) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
        "CREATE TABLE cc (a TEXT COLLATE rdb_ci PRIMARY KEY, b TEXT)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for sql in [
        "INSERT INTO mv VALUES (1, 'x'), (2, 'y') ON CONFLICT (id) DO UPDATE SET id = mv.id + 1",
        "INSERT INTO mv VALUES (5, 'q'), (5.0, 'w') ON CONFLICT ON CONSTRAINT mv_pkey DO UPDATE SET b = excluded.b",
        "INSERT INTO ident (id, v) VALUES (DEFAULT, 13), (3, 14) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
        "INSERT INTO cc VALUES ('A', 'x'), ('a', 'y') ON CONFLICT (a) DO UPDATE SET b = excluded.b",
    ] {
        assert_eq!(refused(&db, &mut s, sql).await.0, "21000", "{sql}");
    }
    assert_eq!(cells(&db, &mut s, "SELECT * FROM mv ORDER BY id").await, ["1,x", "5,z"]);
    assert_eq!(cells(&db, &mut s, "SELECT * FROM ident ORDER BY id").await, ["1,11", "2,12"]);
    assert_eq!(cells(&db, &mut s, "SELECT * FROM cd").await, ["5,2"]);
    // The key it left is free again.
    ok(&db, &mut s, "INSERT INTO mv VALUES (1, 'a'), (1, 'b') ON CONFLICT (id) DO UPDATE SET id = 7").await;
    assert_eq!(cells(&db, &mut s, "SELECT * FROM mv ORDER BY id").await, ["1,b", "5,z", "7,x"]);
}

/// A NULL for a column of a `NOT NULL` domain is refused as the domain's, and
/// for a column that is `NOT NULL` itself as the column's; the error's fields
/// name what was violated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_domains_not_null_is_the_domains() {
    let db = db().await;
    let mut s = session(&db);
    for sql in ["CREATE DOMAIN dn AS INT NOT NULL", "CREATE DOMAIN dp AS INT CHECK (VALUE > 0)", "CREATE DOMAIN \"Big D\" AS INT NOT NULL"] {
        ok(&db, &mut s, sql).await;
    }
    for (k, kind) in KINDS {
        let t = format!("dm_{k}");
        make(&db, &mut s, &t, "id INT PRIMARY KEY, a dn, b INT", kind).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 1, 1)")).await;
        for sql in [
            "INSERT INTO $t VALUES (2, NULL, 2)",
            "INSERT INTO $t (id) VALUES (2)",
            "INSERT INTO $t (id, a) VALUES (2, DEFAULT)",
            "INSERT INTO $t VALUES (2, 2, 2), (3, NULL, 3)",
            "INSERT INTO $t SELECT 5, NULLIF(b, 1), 5 FROM $t",
            "INSERT INTO $t VALUES (1, 7, 1) ON CONFLICT (id) DO UPDATE SET a = NULL",
            "UPDATE $t SET a = NULL",
            "UPDATE $t SET a = NULLIF(b, 1)",
            "UPDATE $t SET a = DEFAULT",
        ] {
            let sql = sql.replace("$t", &t);
            assert_eq!(refused(&db, &mut s, &sql).await, ("23502".into(), "domain dn does not allow null values".into()), "{sql}");
        }
        assert_eq!(cells(&db, &mut s, &format!("SELECT * FROM {t}")).await, ["1,1,1"], "{t}");
    }
    for sql in [
        "CREATE TABLE own (id INT, b dp NOT NULL, c INT NOT NULL, CONSTRAINT low CHECK (c < 100))",
        "INSERT INTO own VALUES (1, 1, 1)",
        "CREATE TABLE both_ (id INT, a dn NOT NULL, z \"Big D\")",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, fields) in [
        ("INSERT INTO own VALUES (1, NULL, 1)", "C23502|Mnull value in column \"b\" of relation \"own\" violates not-null constraint|spublic|town|cb"),
        ("UPDATE own SET c = NULL", "C23502|Mnull value in column \"c\" of relation \"own\" violates not-null constraint|spublic|town|cc"),
        ("INSERT INTO own VALUES (1, 1, 200)", "C23514|Mnew row for relation \"own\" violates check constraint \"low\"|spublic|town|nlow"),
        ("INSERT INTO own VALUES (1, -1, 1)", "C23514|Mvalue for domain dp violates check constraint \"dp_check\"|spublic|ddp|ndp_check"),
        ("INSERT INTO both_ VALUES (1, NULL, 1)", "C23502|Mdomain dn does not allow null values|spublic|ddn"),
        ("INSERT INTO both_ VALUES (1, 1, NULL)", "C23502|Mdomain \"Big D\" does not allow null values|spublic|dBig D"),
        ("ALTER TABLE own ADD COLUMN z dn", "C23502|Mdomain dn does not allow null values|spublic|ddn"),
    ] {
        let e = q(&db, &mut s, sql).await.expect_err(sql);
        let said: Vec<&str> = e.split('\0').filter(|f| f.starts_with(['C', 'M', 's', 't', 'c', 'd', 'n'])).collect();
        assert_eq!(said.join("|"), fields, "{sql}");
    }
}

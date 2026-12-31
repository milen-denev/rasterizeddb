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

/// A row outside a partial index's predicate conflicts with none, and none
/// with it, though it holds the same value.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_over_a_partial_index() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE sd (id INT PRIMARY KEY, email TEXT, gone BOOLEAN)",
        "CREATE UNIQUE INDEX sdu ON sd (email) WHERE NOT gone",
        "INSERT INTO sd VALUES (1, 'a', false)",
        "INSERT INTO sd VALUES (2, 'a', true), (3, 'a', false) ON CONFLICT (email) WHERE NOT gone DO UPDATE SET id = sd.id + 100",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(cells(&db, &mut s, "SELECT id, email FROM sd ORDER BY id").await, ["2,a", "101,a"]);
    let twice = "INSERT INTO sd VALUES (4, 'b', true), (5, 'b', false), (6, 'b', false) \
                 ON CONFLICT (email) WHERE NOT gone DO UPDATE SET id = sd.id + 100";
    assert_eq!(refused(&db, &mut s, twice).await.0, "21000");
}

/// A clause names the partial index whose predicate its own `WHERE` implies,
/// and no other over the same columns; one that implies none is refused, as
/// is one without a predicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_conflict_target_means_the_index_its_predicate_implies() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE FUNCTION pass() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$").await;
    for triggered in [false, true] {
        let t = if triggered { "tt" } else { "tw" };
        for sql in [
            "CREATE TABLE $t (id INT PRIMARY KEY, a INT, kind TEXT, n INT)",
            "CREATE UNIQUE INDEX $t1 ON $t (a) WHERE kind = 'x'",
            "CREATE UNIQUE INDEX $t2 ON $t (a) WHERE kind = 'y'",
            "CREATE UNIQUE INDEX $t3 ON $t (a) WHERE n < 0",
            "INSERT INTO $t VALUES (1, 1, 'x', 0), (2, 1, 'y', 0)",
        ] {
            ok(&db, &mut s, &sql.replace("$t", t)).await;
        }
        if triggered {
            ok(&db, &mut s, "CREATE TRIGGER g BEFORE INSERT OR UPDATE ON tt FOR EACH ROW EXECUTE FUNCTION pass()").await;
        }
        for (sql, answer) in [
            ("INSERT INTO $t VALUES (3, 1, 'y', 5) ON CONFLICT (a) WHERE kind = 'y' DO UPDATE SET n = excluded.n RETURNING *", "2,1,y,5"),
            ("INSERT INTO $t VALUES (3, 1, 'x', 6) ON CONFLICT (a) WHERE kind = 'x' DO UPDATE SET n = excluded.n RETURNING *", "1,1,x,6"),
            ("INSERT INTO $t VALUES (3, 1, 'z', 6) ON CONFLICT (a) WHERE kind = 'y' DO UPDATE SET n = 9 RETURNING *", "3,1,z,6"),
            ("INSERT INTO $t VALUES (4, 1, 'y', 7) ON CONFLICT (a) WHERE $t.kind = 'y' AND n < 100 DO NOTHING RETURNING *", ""),
            ("INSERT INTO $t VALUES (4, 1, 'x', 7) ON CONFLICT (a) WHERE kind = 'x' AND n < 0 DO NOTHING RETURNING *", ""),
            ("INSERT INTO $t VALUES (4, 1, 'y', 7) ON CONFLICT DO NOTHING RETURNING *", ""),
            ("INSERT INTO $t VALUES (1, 1, 'z', 7) ON CONFLICT (id) WHERE n > 5 DO NOTHING RETURNING *", ""),
        ] {
            let sql = sql.replace("$t", t);
            assert_eq!(cells(&db, &mut s, &sql).await.join(";"), answer, "{sql}");
        }
        for (sql, code) in [
            // The other index's clash is the statement's.
            ("INSERT INTO $t VALUES (4, 1, 'x', 6) ON CONFLICT (a) WHERE kind = 'y' DO NOTHING", "23505"),
            ("INSERT INTO $t VALUES (4, 1, 'x', 6) ON CONFLICT (a) WHERE kind = 'y' DO UPDATE SET n = 9", "23505"),
            // Two indexes at once, which PostgreSQL takes: refused.
            ("INSERT INTO $t VALUES (4, 1, 'x', 7) ON CONFLICT (a) WHERE kind = 'x' AND n < 0 DO UPDATE SET n = 9", "0A000"),
            ("INSERT INTO $t VALUES (4, 1, 'y', 7) ON CONFLICT (a) DO NOTHING", "42P10"),
            ("INSERT INTO $t VALUES (4, 1, 'y', 7) ON CONFLICT (a) DO UPDATE SET n = 9", "42P10"),
            ("INSERT INTO $t VALUES (4, 1, 'y', 7) ON CONFLICT (a) WHERE kind = 'z' DO NOTHING", "42P10"),
            ("INSERT INTO $t VALUES (4, 1, 'y', 7) ON CONFLICT (a) WHERE n = 7 DO NOTHING", "42P10"),
            ("INSERT INTO $t VALUES (4, 1, 'y', 7) ON CONFLICT (a) WHERE nosuch.kind = 'y' DO NOTHING", "42P01"),
            ("INSERT INTO $t VALUES (1, 1, 'z', 7) ON CONFLICT (id) WHERE nosuch > 5 DO NOTHING", "42703"),
        ] {
            let sql = sql.replace("$t", t);
            assert_eq!(refused(&db, &mut s, &sql).await.0, code, "{sql}");
        }
        let all = cells(&db, &mut s, &format!("SELECT * FROM {t} ORDER BY id")).await;
        assert_eq!(all, ["1,1,x,6", "2,1,y,5", "3,1,z,6"], "{t}");
    }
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

/// A key's actions go as deep as the rows do, and a cycle ends where its
/// rows do.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_key_actions_of_any_depth() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE tr (id INT PRIMARY KEY, up INT REFERENCES tr ON DELETE CASCADE ON UPDATE CASCADE)").await;
    ok(&db, &mut s, "CREATE INDEX tr_up ON tr (up)").await;
    ok(&db, &mut s, "INSERT INTO tr SELECT g, NULLIF(g - 1, 0) FROM generate_series(1, 1000) g").await;
    assert_eq!(cells(&db, &mut s, "DELETE FROM tr WHERE id = 1 RETURNING id, up").await, ["1,NULL"]);
    assert_eq!(cells(&db, &mut s, "SELECT count(*) FROM tr").await, ["0"]);

    // Two tables that reference each other, and rows that do.
    for sql in [
        "CREATE TABLE ca (id INT PRIMARY KEY, b INT)",
        "CREATE TABLE cb (id INT PRIMARY KEY, a INT REFERENCES ca ON DELETE CASCADE)",
        "ALTER TABLE ca ADD FOREIGN KEY (b) REFERENCES cb ON DELETE CASCADE",
        "INSERT INTO ca VALUES (1, NULL), (2, NULL), (3, NULL)",
        "INSERT INTO cb VALUES (1, 1), (2, 2)",
        "UPDATE ca SET b = 2 WHERE id = 1",
        "UPDATE ca SET b = 1 WHERE id = 2",
        "DELETE FROM ca WHERE id = 1",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(cells(&db, &mut s, "SELECT * FROM ca").await, ["3,NULL"]);
    assert_eq!(cells(&db, &mut s, "SELECT * FROM cb").await, Vec::<String>::new());

    // A key that refuses is asked when the actions before it have run.
    for sql in [
        "CREATE TABLE o (id INT PRIMARY KEY)",
        "CREATE TABLE e (id INT PRIMARY KEY, o INT REFERENCES o ON DELETE CASCADE, boss INT REFERENCES e)",
        "INSERT INTO o VALUES (1)",
        "INSERT INTO e VALUES (1, 1, NULL), (2, 1, 1)",
        "DELETE FROM o WHERE id = 1",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(cells(&db, &mut s, "SELECT * FROM e").await, Vec::<String>::new());

    for sql in [
        "CREATE TABLE l0 (id INT PRIMARY KEY)",
        "CREATE TABLE l1 (id INT PRIMARY KEY REFERENCES l0 ON DELETE CASCADE ON UPDATE CASCADE)",
        "CREATE TABLE l2 (id INT PRIMARY KEY REFERENCES l1 ON DELETE CASCADE ON UPDATE CASCADE)",
        "CREATE TABLE l3 (id INT REFERENCES l2 ON DELETE SET NULL ON UPDATE CASCADE, k INT REFERENCES l0)",
        "INSERT INTO l0 VALUES (1), (2), (9)",
        "INSERT INTO l1 VALUES (1), (2)",
        "INSERT INTO l2 VALUES (1), (2)",
        "INSERT INTO l3 VALUES (1, NULL), (2, 9), (2, 1)",
        "UPDATE l0 SET id = id + 1 WHERE id = 2",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(cells(&db, &mut s, "SELECT * FROM l3 ORDER BY id, k").await, ["1,NULL", "3,1", "3,9"]);
    for sql in ["UPDATE l0 SET id = id + 10 WHERE id < 5", "DELETE FROM l0 WHERE id = 1"] {
        assert_eq!(
            refused(&db, &mut s, sql).await,
            ("23503".into(), "update or delete on table \"l0\" violates foreign key constraint \"l3_k_fkey\" on table \"l3\"".into())
        );
    }
    ok(&db, &mut s, "DELETE FROM l0 WHERE id = 3").await;
    assert_eq!(cells(&db, &mut s, "SELECT * FROM l3 ORDER BY id, k").await, ["1,NULL", "NULL,1", "NULL,9"]);
}

/// The children of a key that moves follow it, also where another row of the
/// statement takes the key it had.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn children_follow_keys_that_shift() {
    let db = db().await;
    let mut s = session(&db);
    for (k, kind) in KINDS {
        let (p, c) = (format!("sp_{k}"), format!("sc_{k}"));
        ok(&db, &mut s, &format!("CREATE TABLE {p} (id INT PRIMARY KEY)")).await;
        make(&db, &mut s, &c, &format!("id INT PRIMARY KEY, r INT REFERENCES {p} ON UPDATE CASCADE ON DELETE SET NULL"), kind).await;
        ok(&db, &mut s, &format!("INSERT INTO {p} VALUES (2), (1)")).await;
        ok(&db, &mut s, &format!("INSERT INTO {c} VALUES (1, 1), (2, 2), (11, 2)")).await;
        ok(&db, &mut s, &format!("UPDATE {p} SET id = id + 1")).await;
        assert_eq!(cells(&db, &mut s, &format!("SELECT * FROM {c} ORDER BY id")).await, ["1,2", "2,3", "11,3"], "{c}");
        ok(&db, &mut s, &format!("DELETE FROM {p} WHERE id = 3")).await;
        assert_eq!(cells(&db, &mut s, &format!("SELECT * FROM {c} ORDER BY id")).await, ["1,2", "2,NULL", "11,NULL"], "{c}");
    }
    for sql in [
        "CREATE TABLE tp (a INT, b INT, PRIMARY KEY (a, b))",
        "CREATE TABLE tc (id INT, a INT, b INT, FOREIGN KEY (a, b) REFERENCES tp ON UPDATE CASCADE)",
        "INSERT INTO tp VALUES (1, 2), (1, 1)",
        "INSERT INTO tc VALUES (1, 1, 1), (2, 1, 2)",
        "UPDATE tp SET b = b + 1",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(cells(&db, &mut s, "SELECT * FROM tc ORDER BY id").await, ["1,1,2", "2,1,3"]);
}

/// The actions of a key over a column with a case-insensitive collation
/// write the column as the parent spells it, with and without triggers on
/// the child.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actions_of_a_case_insensitive_key() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$").await;
    for triggered in [false, true] {
        let k = if triggered { "t" } else { "n" };
        for sql in [
            "CREATE TABLE cp_$k (id INT PRIMARY KEY, a TEXT COLLATE rdb_ci UNIQUE)",
            "CREATE TABLE cc_$k (id INT PRIMARY KEY, a TEXT COLLATE rdb_ci REFERENCES cp_$k (a) ON UPDATE CASCADE ON DELETE SET NULL)",
            "CREATE TABLE cd_$k (id INT PRIMARY KEY, a TEXT COLLATE rdb_ci DEFAULT 'B')",
            "ALTER TABLE cd_$k ADD FOREIGN KEY (a) REFERENCES cp_$k (a) ON DELETE SET DEFAULT ON UPDATE CASCADE",
            "INSERT INTO cp_$k VALUES (2, 'b'), (1, 'A')",
            "INSERT INTO cc_$k VALUES (1, 'a'), (2, 'A'), (3, 'B')",
            "INSERT INTO cd_$k VALUES (1, 'a')",
        ] {
            ok(&db, &mut s, &sql.replace("$k", k)).await;
        }
        if triggered {
            ok(&db, &mut s, "CREATE TRIGGER t1 BEFORE UPDATE ON cc_t FOR EACH ROW EXECUTE FUNCTION same()").await;
            ok(&db, &mut s, "CREATE TRIGGER t1 BEFORE UPDATE ON cd_t FOR EACH ROW EXECUTE FUNCTION same()").await;
        }
        let children = format!("SELECT * FROM cc_{k} ORDER BY id");
        ok(&db, &mut s, &format!("UPDATE cp_{k} SET a = 'Qq' WHERE id = 1")).await;
        assert_eq!(cells(&db, &mut s, &children).await, ["1,Qq", "2,Qq", "3,B"], "{k}");
        // The case alone.
        ok(&db, &mut s, &format!("UPDATE cp_{k} SET a = upper(a)")).await;
        assert_eq!(cells(&db, &mut s, &children).await, ["1,QQ", "2,QQ", "3,B"], "{k}");
        // One key takes the place of another.
        ok(&db, &mut s, &format!("UPDATE cp_{k} SET a = CASE WHEN id = 2 THEN 'Zed' ELSE 'b' END")).await;
        assert_eq!(cells(&db, &mut s, &children).await, ["1,b", "2,b", "3,Zed"], "{k}");
        assert_eq!(cells(&db, &mut s, &format!("SELECT id FROM cc_{k} WHERE a = 'ZED'")).await, ["3"], "{k}");
        assert_eq!(cells(&db, &mut s, &format!("SELECT a FROM cd_{k}")).await, ["b"], "{k}");
        ok(&db, &mut s, &format!("INSERT INTO cd_{k} VALUES (2, 'zed')")).await;
        ok(&db, &mut s, &format!("DELETE FROM cp_{k} WHERE a = 'zED'")).await;
        assert_eq!(cells(&db, &mut s, &children).await, ["1,b", "2,b", "3,NULL"], "{k}");
        assert_eq!(cells(&db, &mut s, &format!("SELECT * FROM cd_{k} ORDER BY id")).await, ["1,b", "2,B"], "{k}");
    }
}

/// What follows `ON DELETE SET DEFAULT` in an `ALTER TABLE` was read as a
/// column's default. PostgreSQL 18's answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_added_with_set_default_and_more_after_it() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE sp (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO sp VALUES (1), (2), (3)").await;
    for (n, (made, key)) in [
        ("a INT DEFAULT 1", "ADD FOREIGN KEY (a) REFERENCES sp (id) ON DELETE SET DEFAULT ON UPDATE CASCADE"),
        ("a INT DEFAULT 1", "ADD CONSTRAINT q FOREIGN KEY (a) REFERENCES sp ON DELETE SET DEFAULT (a) ON UPDATE CASCADE"),
        ("a INT DEFAULT 1", "ADD CONSTRAINT q FOREIGN KEY (a) REFERENCES sp ON UPDATE CASCADE ON DELETE SET DEFAULT NOT VALID"),
        ("b INT", "ADD COLUMN a INT DEFAULT 1 REFERENCES sp ON DELETE SET DEFAULT ON UPDATE CASCADE"),
        ("b INT", "ADD COLUMN a INT REFERENCES sp ON DELETE SET DEFAULT ON UPDATE CASCADE"),
    ]
    .into_iter()
    .enumerate()
    {
        let t = format!("sc{n}");
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT PRIMARY KEY, {made})")).await;
        ok(&db, &mut s, &format!("ALTER TABLE {t} {key}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} (id, a) VALUES (1, 2), (2, 3)")).await;
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, "DELETE FROM sp WHERE id = 2").await;
        ok(&db, &mut s, "UPDATE sp SET id = 30 WHERE id = 3").await;
        let gone = if n == 4 { "1,NULL" } else { "1,1" };
        assert_eq!(cells(&db, &mut s, &format!("SELECT id, a FROM {t} ORDER BY id")).await, [gone, "2,30"], "{key}");
        ok(&db, &mut s, "ROLLBACK").await;
    }
}

/// A query inside a write of a partitioned table that reads nothing of the
/// row is worked out once, not once for each partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subquery_of_a_write_over_partitions_runs_once() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE wo (id INT PRIMARY KEY, a INT, r FLOAT8) PARTITION BY RANGE (id)").await;
    for (name, from, to) in [("wo1", 0, 10), ("wo2", 10, 20), ("wo3", 20, 30)] {
        ok(&db, &mut s, &format!("CREATE TABLE {name} PARTITION OF wo FOR VALUES FROM ({from}) TO ({to})")).await;
    }
    ok(&db, &mut s, "INSERT INTO wo SELECT g, g, 0 FROM generate_series(0, 29) g").await;
    ok(&db, &mut s, "CREATE TABLE wo_src (x INT)").await;
    ok(&db, &mut s, "INSERT INTO wo_src VALUES (1), (2)").await;
    ok(&db, &mut s, "CREATE SEQUENCE wo_seq").await;
    for (write, left) in [
        ("UPDATE wo SET r = (SELECT random())", "1"),
        ("UPDATE wo SET r = (SELECT random() + x FROM wo_src WHERE x = 1)", "1"),
        ("UPDATE wo SET r = s.v FROM (SELECT x, random() AS v FROM wo_src) s WHERE wo.id % 2 = s.x - 1", "2"),
        ("WITH q AS (SELECT x FROM wo_src WHERE x = 2) UPDATE wo SET r = (SELECT random() + x FROM q)", "1"),
        // One for each row, as before.
        ("UPDATE wo SET r = random()", "30"),
        ("UPDATE wo SET r = (SELECT random() + x FROM wo_src WHERE x = 1 AND a >= 0)", "30"),
    ] {
        ok(&db, &mut s, write).await;
        assert_eq!(joined(ok(&db, &mut s, "SELECT count(DISTINCT r) FROM wo").await), [left], "{write}");
    }
    ok(&db, &mut s, "UPDATE wo SET a = (SELECT nextval('wo_seq'))").await;
    assert_eq!(joined(ok(&db, &mut s, "SELECT count(DISTINCT a), max(a) FROM wo").await), ["1,1"]);
    assert_eq!(joined(ok(&db, &mut s, "SELECT nextval('wo_seq')").await), ["2"]);
    ok(&db, &mut s, "UPDATE wo SET a = -1 WHERE id IN (SELECT id FROM wo ORDER BY random() LIMIT 2)").await;
    assert_eq!(joined(ok(&db, &mut s, "SELECT count(*) FROM wo WHERE a = -1").await), ["2"]);
    ok(&db, &mut s, "DELETE FROM wo WHERE id = (SELECT floor(random() * 30)::int)").await;
    ok(&db, &mut s, "DELETE FROM wo WHERE EXISTS (SELECT 1 FROM wo_src WHERE random() > 2)").await;
    assert_eq!(joined(ok(&db, &mut s, "SELECT count(*) FROM wo").await), ["29"]);
}

/// A write whose condition says `COLLATE "C"` finds the rows that are equal
/// by their bytes, however it is spelled and whatever finds them: a scan, an
/// index, the primary key, a join, a prepared statement or a function.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_by_the_bytes_of_a_case_insensitive_column() {
    let db = db().await;
    let mut s = session(&db);
    let mut kinds = vec![("h", "id INT PRIMARY KEY, n TEXT COLLATE rdb_ci, m TEXT", ""), ("k", "id INT, n TEXT COLLATE rdb_ci, m TEXT", "")];
    if cfg!(feature = "columnar") {
        kinds.push(("c", "id INT PRIMARY KEY, n TEXT COLLATE rdb_ci, m TEXT", " USING columnar"));
    }
    for (k, columns, kind) in kinds {
        let t = format!("wb_{k}");
        ok(&db, &mut s, &format!("CREATE TABLE {t} ({columns}){kind}")).await;
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1,'x','x'), (2,'X','X'), (3,'y','y'), (4,'Y','Y')")).await;
        for indexed in [false, true] {
            if indexed {
                ok(&db, &mut s, &format!("CREATE INDEX {t}_n ON {t} (n)")).await;
            }
            for (clause, ids) in [
                ("n = 'X'", "1;2"),
                (r#"n COLLATE "C" = 'X'"#, "2"),
                (r#"'X' = n COLLATE "C""#, "2"),
                (r#"n = 'X' COLLATE "C" AND id < 100"#, "2"),
                (r#"n COLLATE "C" IN ('X', 'q')"#, "2"),
                (r#"n COLLATE "C" <> 'X'"#, "1;3;4"),
                (r#"n COLLATE "C" LIKE 'X%'"#, "2"),
                (r#"n > 'X' COLLATE "C""#, "1;3;4"),
                (r#"n COLLATE "C" BETWEEN 'X' AND 'Y'"#, "2;4"),
                (r#"n COLLATE "C" = ANY (ARRAY['X'])"#, "2"),
                (r#"n COLLATE "C" = upper(n)"#, "2;4"),
                (r#"'X' COLLATE "C" = n"#, "2"),
                (r#"n LIKE ('X%' COLLATE "C")"#, "2"),
                (r#"n NOT LIKE ('X%' COLLATE "C")"#, "1;3;4"),
                (r#"NOT (n = 'X' COLLATE "C")"#, "1;3;4"),
                (r#"m = 'X' COLLATE "C""#, "2"),
                (r#"m = 'x' COLLATE "C" OR n = 'Y' COLLATE "C""#, "1;4"),
                // Text made from the column, and text the collation is said
                // of inside.
                ("lower(n) = 'X'", "1;2"),
                (r#"lower(n) = 'X' COLLATE "C" OR id = 4"#, "4"),
                (r#"(n COLLATE "C") || 'a' = 'Xa'"#, "2"),
                (r#"coalesce(n COLLATE "C", 'q') = 'X'"#, "2"),
                (r#"n = 'X' || ('' COLLATE "C")"#, "2"),
            ] {
                for write in [format!("UPDATE {t} SET m = 'z' WHERE {clause}"), format!("DELETE FROM {t} WHERE {clause}")] {
                    ok(&db, &mut s, "BEGIN").await;
                    let found = cells(&db, &mut s, &format!("WITH w AS ({write} RETURNING id) SELECT id FROM w ORDER BY id")).await;
                    ok(&db, &mut s, "ROLLBACK").await;
                    assert_eq!(found.join(";"), ids, "{write}, indexed {indexed}");
                }
            }
        }
        ok(&db, &mut s, &format!(r#"PREPARE wd_{k}(text) AS DELETE FROM {t} WHERE n COLLATE "C" = $1"#)).await;
        ok(&db, &mut s, &format!("EXECUTE wd_{k}('X')")).await;
        assert_eq!(cells(&db, &mut s, &format!("SELECT id FROM {t} ORDER BY id")).await, ["1", "3", "4"], "{k}");
    }

    // Said of a parameter, of the outer row's column, and in a join.
    ok(&db, &mut s, "CREATE TABLE wo (id INT PRIMARY KEY, n TEXT COLLATE rdb_ci)").await;
    ok(&db, &mut s, "INSERT INTO wo VALUES (1,'x'), (2,'X'), (3,'y'), (4,'Y'), (5,NULL)").await;
    ok(&db, &mut s, r#"PREPARE wp(text) AS SELECT id FROM wo WHERE n = $1 COLLATE "C""#).await;
    for (query, ids) in [
        ("EXECUTE wp('X')", "2"),
        (r#"SELECT id FROM wo WHERE EXISTS (SELECT 1 FROM wo b WHERE b.id = 1 AND b.n = wo.n COLLATE "C") ORDER BY id"#, "1"),
        (r#"SELECT id FROM wo WHERE NOT EXISTS (SELECT 1 FROM wo b WHERE b.id = 1 AND b.n = wo.n COLLATE "C") ORDER BY id"#, "2;3;4;5"),
        (r#"SELECT id FROM wo WHERE (SELECT count(*) FROM wo b WHERE b.n = wo.n COLLATE "C") = 1 ORDER BY id"#, "1;2;3;4"),
        // Each row's own value, though two are equal as the column compares.
        ("SELECT id FROM wo WHERE (SELECT count(*) FROM wo b WHERE b.n = wo.n) = 2 ORDER BY id", "1;2;3;4"),
        ("SELECT (SELECT wo.n || b.id FROM wo b WHERE b.id = 1) FROM wo WHERE id < 5 ORDER BY id", "x1;X1;y1;Y1"),
        ("SELECT a.id FROM wo a JOIN wo b ON a.id = b.id WHERE (SELECT count(*) FROM wo c WHERE c.n = a.n AND c.id >= b.id) = 2 ORDER BY a.id", "1;3"),
        (
            "SELECT a.id || l.s FROM wo a LEFT JOIN wo b ON b.id = a.id LEFT JOIN LATERAL \
             (SELECT coalesce(b.n, '-') || count(*) AS s FROM wo c WHERE c.n = b.n) l ON true ORDER BY a.id",
            "1x2;2X2;3y2;4Y2;5-0",
        ),
        (
            "SELECT a.id || l.s FROM wo a LEFT JOIN wo b ON b.id = a.id LEFT JOIN LATERAL \
             (SELECT coalesce(b.n, '-') || a.id || count(*) AS s FROM wo c WHERE c.n = b.n AND c.id >= a.id) l ON true ORDER BY a.id",
            "1x12;2X21;3y32;4Y41;5-50",
        ),
        ("SELECT q.id FROM (SELECT * FROM wo) q WHERE (SELECT count(*) FROM wo b WHERE b.n = q.n) = 2 ORDER BY q.id", "1;2;3;4"),
        ("WITH q AS (SELECT * FROM wo) SELECT q.id FROM q WHERE (SELECT count(*) FROM wo b WHERE b.n = q.n) = 2 ORDER BY q.id", "1;2;3;4"),
        (r#"SELECT a.id FROM wo a JOIN wo b ON a.id = b.id AND a.n = 'X' COLLATE "C""#, "2"),
        (r#"SELECT a.id FROM wo a JOIN wo b ON a.id = b.id WHERE b.n = 'X' COLLATE "C""#, "2"),
        (r#"SELECT count(*) FROM wo WHERE n = 'X' COLLATE "C""#, "1"),
    ] {
        assert_eq!(cells(&db, &mut s, query).await.join(";"), ids, "{query}");
    }

    for (write, ids) in [
        (r#"UPDATE wo SET id = id + 10 WHERE EXISTS (SELECT 1 FROM wo b WHERE b.id = 1 AND b.n = wo.n COLLATE "C")"#, "11"),
        (r#"DELETE FROM wo WHERE NOT EXISTS (SELECT 1 FROM wo b WHERE b.id = 1 AND b.n = wo.n COLLATE "C")"#, "2;3;4;5"),
        ("DELETE FROM wo WHERE NOT EXISTS (SELECT 1 FROM wo b WHERE b.id = 1 AND b.n = wo.n)", "3;4;5"),
    ] {
        ok(&db, &mut s, "BEGIN").await;
        let found = cells(&db, &mut s, &format!("WITH w AS ({write} RETURNING id) SELECT id FROM w ORDER BY id")).await;
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(found.join(";"), ids, "{write}");
    }

    // The rows a function gives for each row, too.
    let body = "BEGIN RETURN NEXT a || '1'; RETURN NEXT a || '2'; END";
    ok(&db, &mut s, &format!("CREATE FUNCTION wo_f(a TEXT) RETURNS SETOF TEXT LANGUAGE plpgsql AS $${body}$$")).await;
    for query in [
        "SELECT wo.id || r FROM wo, wo_f(wo.n) r WHERE wo.id < 3 ORDER BY wo.id, r",
        "SELECT id || r FROM (SELECT id, wo_f(n) AS r FROM wo WHERE id < 3) q ORDER BY id, r",
    ] {
        assert_eq!(cells(&db, &mut s, query).await.join(";"), "1x1;1x2;2X1;2X2", "{query}");
    }

    // By the primary key, in a join and in a function's body.
    ok(&db, &mut s, "CREATE TABLE wk (n TEXT COLLATE rdb_ci PRIMARY KEY, v INT)").await;
    ok(&db, &mut s, "INSERT INTO wk VALUES ('x', 1), ('y', 2)").await;
    ok(&db, &mut s, r#"DELETE FROM wk WHERE n COLLATE "C" = 'X'"#).await;
    ok(&db, &mut s, r#"UPDATE wk SET v = 5 WHERE n = 'Y' COLLATE "C""#).await;
    assert_eq!(cells(&db, &mut s, "SELECT * FROM wk ORDER BY v").await, ["x,1", "y,2"]);
    ok(&db, &mut s, "INSERT INTO wb_h VALUES (2, 'X', 'X')").await;
    ok(&db, &mut s, r#"UPDATE wb_h SET m = 'q' FROM wk WHERE wb_h.n COLLATE "C" = wk.n"#).await;
    assert_eq!(cells(&db, &mut s, "SELECT id, m FROM wb_h ORDER BY id").await, ["1,q", "2,X", "3,q", "4,Y"]);
    ok(
        &db,
        &mut s,
        r#"CREATE FUNCTION wf() RETURNS void LANGUAGE plpgsql AS $$ BEGIN DELETE FROM wb_h WHERE n COLLATE "C" = 'Y'; END $$"#,
    )
    .await;
    ok(&db, &mut s, "SELECT wf()").await;
    assert_eq!(cells(&db, &mut s, "SELECT id FROM wb_h ORDER BY id").await, ["1", "2", "3"]);
}

/// A joined write of a table without a key names its rows by their values:
/// two that are equal as the column compares, and written otherwise, are two.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_joined_write_without_a_key_tells_rows_by_their_spelling() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE kf (n TEXT COLLATE rdb_ci, d NUMERIC, t TEXT)").await;
    ok(&db, &mut s, "INSERT INTO kf VALUES ('x', 1.0, ''), ('X', 1.0, ''), ('y', 2.0, ''), ('y', 2.00, '')").await;
    ok(&db, &mut s, "CREATE TABLE ks (n TEXT, v INT)").await;
    ok(&db, &mut s, "INSERT INTO ks VALUES ('x', 1), ('X', 2), ('y', 3)").await;
    for (write, left) in [
        ("UPDATE kf SET t = kf.n || kf.d || s.v FROM ks s WHERE s.v = 3", "X X1.03;x x1.03;y y2.003;y y2.03"),
        (r#"UPDATE kf SET t = s.v FROM ks s WHERE kf.n COLLATE "C" = s.n"#, "X 2;x 1;y 3;y 3"),
        (r#"DELETE FROM kf USING ks s WHERE kf.n COLLATE "C" = s.n AND s.v = 1"#, "X ;y ;y "),
        ("DELETE FROM kf USING ks s WHERE kf.d::text = '2.00' AND s.v = 1", "X ;x ;y "),
    ] {
        ok(&db, &mut s, "BEGIN").await;
        ok(&db, &mut s, write).await;
        let rows = cells(&db, &mut s, r#"SELECT n || ' ' || t FROM kf ORDER BY n COLLATE "C", t"#).await;
        ok(&db, &mut s, "ROLLBACK").await;
        assert_eq!(rows.join(";"), left, "{write}");
    }
}

/// `SET (a, b) = (SELECT …)` takes its columns from one run of the query for
/// a row, whatever it calls or picks; more than one row is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_assignment_runs_its_query_once() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE SEQUENCE sq",
        "CREATE FUNCTION nx() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN nextval('sq'); END $$",
        "CREATE FUNCTION n2() RETURNS int LANGUAGE plpgsql AS $$ DECLARE k int; BEGIN k := nextval('sq'); RETURN k; END $$",
        "CREATE FUNCTION pass() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
        "CREATE TABLE src (id INT PRIMARY KEY, p INT, q INT)",
        "INSERT INTO src SELECT g, g * 10, g * 100 FROM generate_series(1, 9) g",
        "CREATE TABLE k (id INT PRIMARY KEY, g INT, x INT, y INT)",
        "CREATE TABLE tr (id INT PRIMARY KEY, g INT, x INT, y INT)",
        "CREATE TRIGGER t BEFORE UPDATE ON tr FOR EACH ROW EXECUTE FUNCTION pass()",
        "CREATE TABLE n (id INT, g INT, x INT, y INT)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for t in ["k", "tr", "n"] {
        ok(&db, &mut s, &format!("INSERT INTO {t} VALUES (1, 1), (2, 1), (3, 2)")).await;
        let called = "SELECT last_value FROM sq";
        // Uncorrelated: once for the statement.
        for f in ["nx", "n2"] {
            ok(&db, &mut s, &format!("SELECT {f}()")).await;
            let before: i64 = cells(&db, &mut s, called).await[0].parse().unwrap();
            ok(&db, &mut s, &format!("UPDATE {t} SET (x, y) = (SELECT s.n, s.n FROM (SELECT {f}() AS n) s)")).await;
            let after = before + 1;
            assert_eq!(cells(&db, &mut s, &format!("SELECT DISTINCT x, y FROM {t}")).await, [format!("{after},{after}")], "{t} {f}");
            assert_eq!(cells(&db, &mut s, called).await, [after.to_string()], "{t} {f}");
        }
        for sql in [
            "UPDATE $t SET (x, y) = (SELECT p, q FROM src ORDER BY random() LIMIT 1)",
            "UPDATE $t SET (y, x) = (SELECT q, p FROM src WHERE id IN (SELECT id FROM src ORDER BY random() LIMIT 1))",
            "MERGE INTO $t USING src ON $t.id = src.id WHEN MATCHED THEN UPDATE SET (x, y) = (SELECT p, q FROM src s ORDER BY random() LIMIT 1)",
        ] {
            for _ in 0..4 {
                ok(&db, &mut s, &sql.replace("$t", t)).await;
                assert_eq!(cells(&db, &mut s, &format!("SELECT count(*) FROM {t} WHERE y = x * 10")).await, ["3"], "{t} {sql}");
            }
        }
        for (sql, answer) in [
            ("UPDATE $t SET (x, y) = (SELECT p AS a, q z FROM src ORDER BY z DESC LIMIT 1)", "90,900"),
            ("UPDATE $t SET (x, y) = (SELECT p, q FROM src ORDER BY 2 DESC LIMIT 1 OFFSET 1)", "80,800"),
            ("UPDATE $t SET (x, y) = (SELECT DISTINCT p, q FROM src WHERE id = 7)", "70,700"),
            ("UPDATE $t SET (x, y) = (SELECT p, q FROM src WHERE id = 6 UNION SELECT 60, 600)", "60,600"),
            ("UPDATE $t SET (x, y) = (SELECT DISTINCT ON (p > 50) p, q FROM src ORDER BY p > 50 DESC, q LIMIT 1)", "60,600"),
            ("UPDATE $t SET (x, y) = (SELECT p, q FROM src WHERE id > 7 UNION SELECT 60, 600 ORDER BY p LIMIT 1)", "60,600"),
            ("UPDATE $t SET (x, y) = (SELECT ALL p, q FROM src WHERE id > 7 ORDER BY p LIMIT 1)", "80,800"),
            ("UPDATE $t SET (x, y) = (SELECT p, q FROM src WHERE src.id > $t.g ORDER BY p DESC LIMIT 1)", "90,900"),
            ("UPDATE $t SET (x, y) = (SELECT p, q FROM src WHERE id = 60 LIMIT 1)", "NULL,NULL"),
        ] {
            ok(&db, &mut s, &sql.replace("$t", t)).await;
            assert_eq!(cells(&db, &mut s, &format!("SELECT DISTINCT x, y FROM {t}")).await, [answer], "{t} {sql}");
        }
        let two = format!("UPDATE {t} SET (x, y) = (SELECT nx(), p FROM src)");
        assert_eq!(refused(&db, &mut s, &two).await.0, "21000", "{two}");
    }
    // One that reads the row, for each row: two of them share `g`.
    ok(&db, &mut s, "UPDATE k SET (x, y) = (SELECT s.n, s.n FROM (SELECT nx() AS n) s WHERE k.g > 0)").await;
    assert_eq!(cells(&db, &mut s, "SELECT count(DISTINCT x), count(*) FROM k WHERE x = y").await, ["3,3"]);
    ok(&db, &mut s, "UPDATE k SET (x, y) = (SELECT p, q FROM src WHERE src.id > k.g ORDER BY random() LIMIT 1)").await;
    // The same on a table with a trigger, by its name and by an alias.
    ok(&db, &mut s, "UPDATE tr SET g = 1").await;
    for sql in [
        "UPDATE tr SET (x, y) = (SELECT nextval('sq'), src.p FROM src WHERE src.id = tr.g)",
        "UPDATE tr AS r SET (x, y) = (SELECT nextval('sq'), src.p FROM src WHERE src.id = r.g) WHERE r.id > 0",
    ] {
        ok(&db, &mut s, sql).await;
        assert_eq!(cells(&db, &mut s, "SELECT count(DISTINCT x), min(y), max(y) FROM tr").await, ["3,10,10"], "{sql}");
    }
    // So has each of the rows no key tells apart, two of them alike in all.
    ok(&db, &mut s, "INSERT INTO n SELECT * FROM n WHERE id = 3").await;
    let own = "UPDATE n SET (x, y) = (SELECT nextval('sq'), src.p FROM src WHERE src.id = n.g)";
    let answered = "SELECT max(x) - min(x), count(DISTINCT x), string_agg(y::text, ' ' ORDER BY y) FROM n";
    let bare = own.replace("n.g", "g");
    for (trigger, sql) in [(false, own), (true, own), (false, bare.as_str())] {
        if trigger {
            ok(&db, &mut s, "CREATE TRIGGER t BEFORE UPDATE ON n FOR EACH ROW EXECUTE FUNCTION pass()").await;
        }
        ok(&db, &mut s, "UPDATE n SET x = 0, y = 0").await;
        ok(&db, &mut s, sql).await;
        assert_eq!(cells(&db, &mut s, answered).await, ["3,4,10 10 20 20"], "{trigger} {sql}");
    }
    assert_eq!(cells(&db, &mut s, "SELECT count(*) FROM k WHERE y = x * 10").await, ["3"]);
    // Behind a WITH and in one.
    for (sql, answer) in [
        ("WITH a AS (SELECT id, p FROM src) UPDATE k SET (x, y) = (SELECT p, p * 10 FROM a WHERE a.id = k.id)", "10,100;20,200;30,300"),
        ("WITH a AS (UPDATE k SET (x, y) = (SELECT q, p FROM src WHERE src.id = k.id) RETURNING 1) SELECT count(*) FROM a", "100,10;200,20;300,30"),
    ] {
        ok(&db, &mut s, sql).await;
        assert_eq!(cells(&db, &mut s, "SELECT x, y FROM k ORDER BY id").await.join(";"), answer, "{sql}");
    }
    for sql in [
        "INSERT INTO k VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET (x, y) = (SELECT s.n, s.n FROM (SELECT nx() AS n) s) RETURNING x = y",
        "MERGE INTO k USING src ON k.id = src.id AND k.id = 1 WHEN MATCHED THEN UPDATE SET (x, y) = (SELECT s.n, s.n FROM (SELECT nx() AS n) s) RETURNING k.x = k.y",
    ] {
        assert_eq!(cells(&db, &mut s, sql).await, ["t"], "{sql}");
    }
}

/// Under a row trigger, a row of a table without a key is told from one with
/// equal values written otherwise.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_without_a_key_is_told_by_how_its_values_are_written() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE FUNCTION pass() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; RETURN NEW; END $$",
        "CREATE TABLE a (id INT, n NUMERIC, f FLOAT8, r REAL, s NUMERIC(10,3), t TEXT COLLATE rdb_ci, x INT)",
        "CREATE TRIGGER g BEFORE UPDATE OR DELETE ON a FOR EACH ROW EXECUTE FUNCTION pass()",
        "INSERT INTO a VALUES (1, 1.0, 1, 1, 1, 'x', 0), (1, 1.00, 1, 1, 1, 'x', 0), (2, 2, 0, 1, 1, 'x', 0), (2, 2, '-0', 1, 1, 'x', 0), \
         (3, 3, 1, 0, 1, 'x', 0), (3, 3, 1, '-0', 1, 'x', 0), (4, 4, 1, 1, 1, 'x', 0), (4, 4, 1, 1, 1, 'X', 0), \
         (5, 5, 1, 1, 1.5, 'x', 0), (5, 5, 1, 1, 1.5, 'x', 0)",
        "UPDATE a SET x = id",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(cells(&db, &mut s, "SELECT count(*) FROM a WHERE x = id").await, ["10"]);
    ok(&db, &mut s, r#"DELETE FROM a WHERE n::text = '1.0' OR f::text = '-0' OR r::text = '-0' OR t COLLATE "C" = 'X'"#).await;
    assert_eq!(
        cells(&db, &mut s, "SELECT * FROM a ORDER BY id").await,
        ["1,1.00,1,1,1.000,x,1", "2,2,0,1,1.000,x,2", "3,3,1,0,1.000,x,3", "4,4,1,1,1.000,x,4", "5,5,1,1,1.500,x,5", "5,5,1,1,1.500,x,5"]
    );
}

/// A row lock over a table without a key, alone, in a join or inside another
/// query, holds what it read: the table is locked whole. Beside it a table
/// with a key is locked by its rows, one with a key of two columns too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_lock_without_a_key_holds_the_table() {
    let db = db().await;
    let mut s = session(&db);
    let mut other = session(&db);
    for sql in [
        "CREATE TABLE k (id INT, v INT)",
        "CREATE TABLE h (id INT PRIMARY KEY, v INT)",
        "CREATE TABLE c (a INT, b INT, v INT, PRIMARY KEY (a, b))",
        "INSERT INTO k VALUES (1, 1), (1, 1), (NULL, 2)",
        "INSERT INTO h VALUES (1, 1), (2, 2)",
        "INSERT INTO c VALUES (1, 1, 1), (2, 1, 2)",
        "CREATE VIEW vk AS SELECT * FROM k",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let (of_k, of_h, of_c) = ("UPDATE k SET v = v", "SELECT id FROM h WHERE id = 1 FOR UPDATE NOWAIT", "SELECT a FROM c WHERE a = 1 FOR UPDATE NOWAIT");
    for (sql, answer, held) in [
        ("SELECT * FROM k ORDER BY v FOR UPDATE", "1,1;1,1;NULL,2", [true, false, false]),
        ("SELECT * FROM vk WHERE v = 2 FOR SHARE", "NULL,2", [true, false, false]),
        ("SELECT h.id FROM k JOIN h ON h.id = k.id FOR UPDATE", "1;1", [true, true, false]),
        ("SELECT h.id FROM k JOIN h ON h.id = k.id FOR UPDATE OF h", "1;1", [false, true, false]),
        ("SELECT h.id FROM k JOIN h ON h.id = k.id FOR UPDATE OF k", "1;1", [true, false, false]),
        ("SELECT * FROM (SELECT h.id FROM k JOIN h ON h.id = k.id FOR UPDATE) d", "1;1", [true, true, false]),
        ("SELECT * FROM (SELECT * FROM k WHERE v = 2 FOR UPDATE) d", "NULL,2", [true, false, false]),
        ("SELECT id FROM h WHERE id IN (SELECT id FROM k FOR UPDATE)", "1", [true, false, false]),
        ("SELECT c.a FROM h JOIN c ON c.a = h.id WHERE h.id = 1 FOR UPDATE", "1", [false, true, true]),
        ("SELECT c.a FROM h JOIN c ON c.a = h.id WHERE h.id = 1 FOR UPDATE SKIP LOCKED", "1", [false, true, true]),
        ("WITH x AS (SELECT c.a FROM h JOIN c ON c.a = h.id WHERE h.id = 1 FOR UPDATE) SELECT * FROM x", "1", [false, true, true]),
        ("UPDATE c SET v = 5 WHERE a = (SELECT h.id FROM h JOIN h h2 ON h2.id = h.id WHERE h.id = 1 FOR UPDATE) RETURNING a", "1", [false, true, true]),
    ] {
        ok(&db, &mut s, "BEGIN").await;
        assert_eq!(cells(&db, &mut s, sql).await.join(";"), answer, "{sql}");
        ok(&db, &mut other, "SET lock_timeout = 100").await;
        for (probe, held) in [of_k, of_h, of_c].into_iter().zip(held) {
            match q(&db, &mut other, probe).await {
                Err(e) => assert!(held && e.contains("55P03"), "{sql}: {probe}: {e}"),
                Ok(_) => assert!(!held, "{sql}: {probe} did not meet the lock"),
            }
        }
        ok(&db, &mut s, "ROLLBACK").await;
        ok(&db, &mut other, of_k).await;
    }
    // Two shared ones do not wait for each other.
    ok(&db, &mut s, "BEGIN").await;
    ok(&db, &mut s, "SELECT * FROM k, h FOR SHARE").await;
    ok(&db, &mut other, "SELECT * FROM k, h FOR KEY SHARE NOWAIT").await;
    assert_eq!(refused(&db, &mut other, "SELECT * FROM k FOR UPDATE NOWAIT").await.0, "55P03");
    ok(&db, &mut s, "ROLLBACK").await;
    // What such a lock cannot answer.
    assert_eq!(refused(&db, &mut s, "SELECT * FROM k FOR UPDATE SKIP LOCKED").await.0, "0A000");
    ok(&db, &mut s, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(refused(&db, &mut s, "SELECT * FROM k FOR UPDATE").await.0, "0A000");
    ok(&db, &mut s, "ROLLBACK").await;
}

/// A row lock over a UNION ALL the client wrote is refused, at any depth; a
/// view that is one is read and locked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_lock_over_a_union() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE a (id INT PRIMARY KEY)",
        "CREATE TABLE b (id INT PRIMARY KEY)",
        "INSERT INTO a VALUES (1)",
        "INSERT INTO b VALUES (2)",
        "CREATE VIEW v AS SELECT id FROM a UNION ALL SELECT id FROM b",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(cells(&db, &mut s, "SELECT * FROM v ORDER BY id FOR UPDATE").await, ["1", "2"]);
    assert_eq!(cells(&db, &mut s, "SELECT * FROM (SELECT * FROM v) d ORDER BY id FOR UPDATE").await, ["1", "2"]);
    for sql in [
        "SELECT * FROM (SELECT id FROM a UNION ALL SELECT id FROM b) d FOR UPDATE",
        "SELECT * FROM (SELECT * FROM (SELECT id FROM a UNION ALL SELECT id FROM b) d) e FOR SHARE",
    ] {
        let (code, message) = refused(&db, &mut s, sql).await;
        assert!(code == "0A000" && message.ends_with("is not allowed with UNION/INTERSECT/EXCEPT"), "{sql}: {message}");
    }
}

/// A query of a `WITH` that nothing reads is not run, nor what it calls; its
/// mistakes are told all the same, and a part that writes is always run.
/// Every answer is PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_with_query_nothing_reads_is_not_run() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
        "INSERT INTO t VALUES (1, 1), (2, 2)",
        "CREATE SEQUENCE sq",
        "CREATE TABLE told (n INT)",
        "CREATE FUNCTION tell() RETURNS int LANGUAGE plpgsql AS $$ BEGIN INSERT INTO told VALUES (1); RETURN 1; END $$",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        ("WITH a AS (SELECT 1/0) SELECT 1", "1"),
        ("WITH a AS (SELECT 1/(v-1) FROM t) SELECT id FROM t ORDER BY id", "1;2"),
        ("WITH a AS MATERIALIZED (SELECT 1/(v-1) FROM t) SELECT 2", "2"),
        ("WITH a AS (SELECT 1/(v-1) AS q FROM t), b AS (SELECT * FROM a) SELECT 3", "3"),
        ("WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r) SELECT 7", "7"),
        ("SELECT * FROM (WITH a AS (SELECT 1/(v-1) FROM t) SELECT 3 AS x) d", "3"),
        ("WITH a AS (SELECT nextval('sq')) SELECT 4", "4"),
        ("WITH a AS (SELECT tell()) SELECT 5", "5"),
        ("WITH a AS (SELECT nextval('sq')), w AS (UPDATE t SET v = v RETURNING id) SELECT count(*) FROM w", "2"),
        ("WITH w AS (UPDATE t SET v = v + 10 RETURNING id) SELECT 6", "6"),
        ("SELECT v FROM t ORDER BY id", "11;12"),
        // The first one that is read, and the first call of the sequence.
        ("WITH a AS (SELECT nextval('sq') AS n) SELECT n FROM a", "1"),
        ("SELECT count(*) FROM told", "0"),
    ] {
        assert_eq!(cells(&db, &mut s, sql).await.join(";"), answer, "{sql}");
    }
    for (sql, code) in [
        ("WITH a AS (SELECT 1/0 AS q) SELECT q FROM a", "22012"),
        ("WITH a AS (SELECT 1 FROM nosuch) SELECT 1", "42P01"),
        ("WITH a AS (SELECT 1 FROM t WHERE nosuch = 1) SELECT 1", "42703"),
    ] {
        assert_eq!(refused(&db, &mut s, sql).await.0, code, "{sql}");
    }
}

/// A plain table made under the name of a partitioned one that was dropped is
/// a plain one, also when both happen in one block, and the partitioned one
/// is still there after that block is rolled back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plain_table_after_a_partitioned_one() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE lg (id INT)").await;
    for block in [false, true] {
        make(&db, &mut s, "p", "id INT, v INT", " PARTITION BY RANGE (id)").await;
        ok(&db, &mut s, "INSERT INTO p VALUES (1, 1), (11, 1)").await;
        let again = "CREATE TABLE p (id INT PRIMARY KEY, v INT)";
        if block {
            for sql in ["BEGIN", "DROP TABLE p", again, "INSERT INTO p VALUES (50, 5)", "ROLLBACK"] {
                ok(&db, &mut s, sql).await;
            }
            assert_eq!(cells(&db, &mut s, "SELECT id FROM p ORDER BY id").await, ["1", "11"]);
            ok(&db, &mut s, "INSERT INTO p VALUES (12, 1)").await;
            assert_eq!(cells(&db, &mut s, "SELECT count(*) FROM p_2").await, ["2"]);
            assert_eq!(refused(&db, &mut s, "TRUNCATE ONLY p").await.0, "42809");
            for sql in ["BEGIN", "DROP TABLE p", again, "COMMIT"] {
                ok(&db, &mut s, sql).await;
            }
        } else {
            ok(&db, &mut s, "DROP TABLE p").await;
            ok(&db, &mut s, again).await;
        }
        ok(&db, &mut s, "INSERT INTO p VALUES (1, 1), (50, 2)").await;
        ok(&db, &mut s, "TRUNCATE ONLY p").await;
        ok(&db, &mut s, "INSERT INTO p VALUES (1, 1), (50, 2)").await;
        let sql = "WITH a AS (UPDATE p SET v = 9 WHERE id = 1 RETURNING id), b AS (INSERT INTO lg SELECT id FROM a RETURNING id) \
                   SELECT * FROM b";
        assert_eq!(cells(&db, &mut s, sql).await, ["1"]);
        ok(&db, &mut s, "DROP TABLE p").await;
    }
    // A parent the block itself made, back at a savepoint.
    ok(&db, &mut s, "BEGIN").await;
    make(&db, &mut s, "p", "id INT, v INT", " PARTITION BY RANGE (id)").await;
    for sql in ["SAVEPOINT a", "DROP TABLE p", "CREATE TABLE p (id INT, v INT)", "INSERT INTO p VALUES (50, 5)", "ROLLBACK TO a"] {
        ok(&db, &mut s, sql).await;
    }
    ok(&db, &mut s, "INSERT INTO p VALUES (1, 1), (11, 1)").await;
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(cells(&db, &mut s, "SELECT count(*) FROM p_2").await, ["1"]);
    assert_eq!(cells(&db, &mut s, "SELECT id FROM p ORDER BY id").await, ["1", "11"]);
}

/// A statement on a partitioned table takes the table's own defaults, one on
/// a partition the partition's; and a sequence numbers the rows in their
/// order, whatever partitions they go to. Every answer is PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parents_defaults_and_numbers() {
    let db = db().await;
    let mut s = session(&db);
    make(&db, &mut s, "d", "id INT PRIMARY KEY, v INT DEFAULT 1, w TEXT DEFAULT 'parent', x INT", " PARTITION BY RANGE (id)").await;
    for sql in [
        "ALTER TABLE d_1 ALTER v SET DEFAULT 11",
        "ALTER TABLE d_1 ALTER w DROP DEFAULT",
        "ALTER TABLE d_2 ALTER x SET DEFAULT 22",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        ("INSERT INTO d (id) VALUES (1), (11) RETURNING *", "1,1,parent,NULL;11,1,parent,NULL"),
        ("INSERT INTO d VALUES (2, DEFAULT, DEFAULT), (12, DEFAULT, 'x') RETURNING *", "2,1,parent,NULL;12,1,x,NULL"),
        ("INSERT INTO d VALUES (3) RETURNING *", "3,1,parent,NULL"),
        ("INSERT INTO d (id) SELECT 4 RETURNING *", "4,1,parent,NULL"),
        ("INSERT INTO d_1 (id) VALUES (5) RETURNING *", "5,11,NULL,NULL"),
        ("INSERT INTO d_2 (id) VALUES (15) RETURNING *", "15,1,parent,22"),
        ("UPDATE d SET v = DEFAULT, x = DEFAULT WHERE id IN (5, 15) RETURNING *", "5,1,NULL,NULL;15,1,parent,NULL"),
        ("UPDATE d_1 SET (v, w) = (DEFAULT, 'q') WHERE id = 5 RETURNING *", "5,11,q,NULL"),
        ("UPDATE d SET (w, v) = (DEFAULT, 0) WHERE id = 5 RETURNING *", "5,0,parent,NULL"),
        (
            "INSERT INTO d (id) VALUES (5), (15) ON CONFLICT (id) DO UPDATE SET v = DEFAULT, x = 7 RETURNING *",
            "5,1,parent,7;15,1,parent,7",
        ),
    ] {
        assert_eq!(cells(&db, &mut s, sql).await.join(";"), answer, "{sql}");
    }
    let columns = "id INT, n INT GENERATED ALWAYS AS IDENTITY, s SERIAL, v TEXT";
    make(&db, &mut s, "g", columns, " PARTITION BY RANGE (id)").await;
    for (sql, answer) in [
        ("INSERT INTO g (id, v) VALUES (11, 'a'), (1, 'b'), (12, 'c'), (2, 'd') RETURNING *", "11,1,1,a;1,2,2,b;12,3,3,c;2,4,4,d"),
        ("INSERT INTO g (id, v) SELECT x, 'e' FROM (VALUES (13), (3), (14)) q(x) RETURNING *", "13,5,5,e;3,6,6,e;14,7,7,e"),
        ("INSERT INTO g VALUES (15, DEFAULT, DEFAULT, 'f'), (5, DEFAULT, DEFAULT, 'g') RETURNING *", "15,8,8,f;5,9,9,g"),
        ("INSERT INTO g VALUES (16), (6) RETURNING *", "16,10,10,NULL;6,11,11,NULL"),
    ] {
        assert_eq!(cells(&db, &mut s, sql).await.join(";"), answer, "{sql}");
    }
    assert_eq!(refused(&db, &mut s, "INSERT INTO g VALUES (17, 5), (7, DEFAULT)").await.0, "428C9");
    // Of two such columns, one given a value.
    let two = "k INT, a INT GENERATED ALWAYS AS IDENTITY, b INT GENERATED ALWAYS AS IDENTITY";
    make(&db, &mut s, "g2", two, " PARTITION BY RANGE (k)").await;
    assert_eq!(refused(&db, &mut s, "INSERT INTO g2 (k, b) VALUES (1, 77), (11, 78)").await.0, "428C9");
    assert_eq!(cells(&db, &mut s, "INSERT INTO g2 (k) VALUES (11), (1) RETURNING *").await, ["11,1,1", "1,2,2"]);
}

/// One `INSERT … ON CONFLICT DO UPDATE` meets a row once, however many
/// statements its rows are written by, where partitions have triggers too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_of_partitions_with_triggers_meets_a_row_once() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := NEW.v + 1; RETURN NEW; END $$").await;
    // With a trigger on the first partition alone, then on both.
    for triggers in 1..=2 {
        make(&db, &mut s, "q", "id INT, k INT, v INT, PRIMARY KEY (id, k)", " PARTITION BY RANGE (k)").await;
        for n in 1..=triggers {
            ok(&db, &mut s, &format!("CREATE TRIGGER t BEFORE INSERT OR UPDATE ON q_{n} FOR EACH ROW EXECUTE FUNCTION tf()")).await;
        }
        // The same row first and last of 300 for one partition.
        let upsert = |at: i32, twice: bool| {
            format!(
                "INSERT INTO q SELECT CASE WHEN {twice} AND g IN ({at}, {at} + 598) THEN 7 ELSE g + 100 END, 1 + (g % 2) * 10, g \
                 FROM generate_series(1, 600) g ON CONFLICT (id, k) DO UPDATE SET v = excluded.v"
            )
        };
        for at in [1, 2] {
            assert_eq!(refused(&db, &mut s, &upsert(at, true)).await.0, "21000", "{triggers} {at}");
            assert_eq!(cells(&db, &mut s, "SELECT count(*) FROM q").await, ["0"]);
        }
        ok(&db, &mut s, &upsert(1, false)).await;
        ok(&db, &mut s, &upsert(1, false)).await;
        assert_eq!(cells(&db, &mut s, "SELECT count(*) FROM q").await, ["600"]);
        ok(&db, &mut s, "DROP TABLE q").await;
    }
}

/// A subquery in the WHERE or SET of a write that reads the row written, on a
/// table without a key, whose equal rows are each written, and in both on one
/// with a key. Every answer is PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_correlated_write_without_a_key() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE k (a INT, b INT, n NUMERIC, t TEXT)",
        "CREATE TABLE h (id INT PRIMARY KEY, v INT)",
        "INSERT INTO k VALUES (1, 1, 1.0, 'x'), (1, 1, 1.00, 'x'), (1, 1, 1.0, 'x'), (2, 2, NULL, NULL), (3, NULL, 5, '')",
        "INSERT INTO h VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    let rows = "SELECT * FROM k ORDER BY a, n::text";
    for (sql, answer) in [
        // Each of the rows that are alike.
        ("UPDATE k SET b = (SELECT v FROM h WHERE h.id = k.a) WHERE a < 3", "1,10,1.0,x;1,10,1.0,x;1,10,1.00,x;2,20,NULL,NULL;3,NULL,5,"),
        // The value is of the spelling, not of the number.
        (
            "UPDATE k SET b = (SELECT length(k.n::text) FROM h WHERE h.id = k.a) WHERE (SELECT v FROM h WHERE h.id = k.a) = 10",
            "1,3,1.0,x;1,3,1.0,x;1,4,1.00,x;2,20,NULL,NULL;3,NULL,5,",
        ),
        // Run for the rows the WHERE lets through alone.
        (
            "UPDATE k SET b = (SELECT 60 / (k.a - 3) FROM h WHERE h.id = k.a) WHERE (SELECT count(*) FROM h WHERE h.id < k.a) = 1",
            "1,3,1.0,x;1,3,1.0,x;1,4,1.00,x;2,-60,NULL,NULL;3,NULL,5,",
        ),
        ("DELETE FROM k WHERE (SELECT v FROM h WHERE h.id = k.a) = 10", "2,-60,NULL,NULL;3,NULL,5,"),
    ] {
        ok(&db, &mut s, sql).await;
        assert_eq!(cells(&db, &mut s, rows).await.join(";"), answer, "{sql}");
    }
    let sql = "UPDATE h SET v = (SELECT max(k.a) FROM k WHERE k.a = h.id) WHERE (SELECT count(*) FROM k WHERE k.a = h.id) > 0 AND id < 3 RETURNING id, v";
    assert_eq!(cells(&db, &mut s, sql).await, ["2,2"]);
    assert_eq!(cells(&db, &mut s, "SELECT * FROM h ORDER BY id").await, ["1,10", "2,2", "3,30", "4,40"]);
    // Each row has an answer of its own, those alike in every column too.
    let volatile = "UPDATE k SET b = (SELECT (random() * 0.4)::int + h.id FROM h WHERE h.id = k.a)";
    ok(&db, &mut s, volatile).await;
    assert_eq!(cells(&db, &mut s, "SELECT a, b FROM k ORDER BY a").await, ["2,2", "3,3"]);
    ok(&db, &mut s, "INSERT INTO k VALUES (4, 4, 4, 'y'), (4, 4, 4, 'y')").await;
    ok(&db, &mut s, volatile).await;
    assert_eq!(cells(&db, &mut s, "SELECT a, b FROM k ORDER BY a").await, ["2,2", "3,3", "4,4", "4,4"]);
}

/// A query a `MERGE` sets a value to is run once for the statement where it
/// reads no row, as an `UPDATE`'s is, and once for each row that it reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_of_a_merge_that_reads_no_row_is_run_once() {
    let db = db().await;
    let mut s = session(&db);
    all_answer(&db, &mut s, &[
        ("CREATE SEQUENCE sq", None),
        ("CREATE TABLE u (k INT, c INT)", None),
        ("INSERT INTO u VALUES (1, 5), (2, 6), (3, 7)", None),
    ])
    .await;
    for key in [" PRIMARY KEY", ""] {
        ok(&db, &mut s, "ALTER SEQUENCE sq RESTART").await;
        ok(&db, &mut s, "DROP TABLE IF EXISTS t").await;
        ok(&db, &mut s, &format!("CREATE TABLE t (id INT{key}, g INT, v INT)")).await;
        ok(&db, &mut s, "INSERT INTO t VALUES (1, 1, 0), (2, 1, 0)").await;
        for (sql, answer) in [
            ("MERGE INTO t USING u ON t.id = u.k WHEN MATCHED THEN UPDATE SET (v, g) = (SELECT nextval('sq'), max(c) FROM u)", "1,7,1;2,7,1"),
            ("MERGE INTO t USING u ON t.id = u.k WHEN MATCHED THEN UPDATE SET g = (SELECT nextval('sq')), v = (SELECT nextval('sq'))", "1,2,3;2,2,3"),
            ("MERGE INTO t USING u ON t.id = u.k WHEN MATCHED THEN UPDATE SET v = (SELECT nextval('sq') WHERE u.c > 0)", "1,2,4;2,2,5"),
            (
                "MERGE INTO t USING u ON t.id = u.k + 10 WHEN NOT MATCHED THEN INSERT VALUES (u.k + 10, 1, (SELECT nextval('sq')))",
                "1,2,4;2,2,5;11,1,6;12,1,6;13,1,6",
            ),
        ] {
            ok(&db, &mut s, sql).await;
            assert_eq!(cells(&db, &mut s, "SELECT id, g, v FROM t ORDER BY id").await.join(";"), answer, "{sql} {key}");
        }
    }
}

/// A query of `DO UPDATE` reads the proposed row, in a table with row
/// triggers and beside a `RETURNING` of the row as it was too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_of_do_update_reads_the_proposed_row() {
    let db = db().await;
    let mut s = session(&db);
    all_answer(&db, &mut s, &[
        ("CREATE TABLE u (k INT, c INT)", None),
        ("INSERT INTO u VALUES (1, 5), (2, 6), (3, 7)", None),
        ("CREATE TABLE t (id INT PRIMARY KEY, g INT, v INT)", None),
        ("INSERT INTO t VALUES (1, 1, 0), (2, 1, 0)", None),
        (
            "INSERT INTO t VALUES (1, 2, 3) ON CONFLICT (id) DO UPDATE SET v = (SELECT c FROM u WHERE u.k = excluded.g) RETURNING old.v, new.v",
            Some(&["0,6"]),
        ),
        ("CREATE FUNCTION pass() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN new; END'", None),
        ("CREATE TRIGGER x BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION pass()", None),
        (
            "INSERT INTO t VALUES (1, 3, 1), (2, 3, 1) ON CONFLICT (id) DO UPDATE SET v = (SELECT c FROM u WHERE k = excluded.g) + t.id \
             WHERE EXISTS (SELECT 1 FROM u WHERE k = excluded.id) RETURNING *",
            Some(&["1,1,8", "2,1,9"]),
        ),
        (
            "INSERT INTO t VALUES (1, 1, 1), (2, 1, 1) ON CONFLICT (id) DO UPDATE SET (v, g) = (SELECT c, k FROM u WHERE k = excluded.id ORDER BY c LIMIT 1) RETURNING *",
            Some(&["1,1,5", "2,2,6"]),
        ),
    ])
    .await;
}

/// The partitions of a table are written as its one table is: a row query is
/// run once for all of them, or for each row it reads, and a `STABLE` function
/// sees none of them written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_of_a_write_over_partitions_is_run_as_over_one_table() {
    let db = db().await;
    let mut s = session(&db);
    let rows = "SELECT id, g, v FROM p ORDER BY id";
    all_answer(&db, &mut s, &[
        ("CREATE SEQUENCE sq", None),
        ("CREATE FUNCTION nx() RETURNS int LANGUAGE plpgsql AS 'BEGIN RETURN nextval(''sq''); END'", None),
        ("CREATE TABLE p (id INT, g INT, v INT) PARTITION BY RANGE (id)", None),
        ("CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (3)", None),
        ("CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (3) TO (100)", None),
        ("CREATE TABLE u (k INT, c INT)", None),
        ("INSERT INTO u VALUES (1, 5), (2, 6), (3, 7)", None),
        ("INSERT INTO p VALUES (1, 1, 0), (2, 1, 0), (3, 2, 0), (4, 3, 0)", None),
        ("UPDATE p SET (v, g) = (SELECT s.n, s.n FROM (SELECT nx() AS n) s)", None),
        (rows, Some(&["1,1,1", "2,1,1", "3,1,1", "4,1,1"])),
        ("UPDATE p SET (v, g) = (SELECT s.n, s.n FROM (SELECT nx() AS n) s WHERE p.id > 0)", None),
        (rows, Some(&["1,2,2", "2,3,3", "3,4,4", "4,5,5"])),
        ("UPDATE p SET v = (SELECT s.n FROM (SELECT nx() AS n) s WHERE p.id > 0), g = 2", None),
        (rows, Some(&["1,2,6", "2,2,7", "3,2,8", "4,2,9"])),
        ("WITH a AS (SELECT k, c FROM u) UPDATE p SET v = (SELECT c + (random() * 0)::int FROM a WHERE k = g)", None),
        (rows, Some(&["1,2,6", "2,2,6", "3,2,6", "4,2,6"])),
        ("UPDATE p SET (v, g) = (SELECT nx(), c FROM u WHERE false)", None),
        (rows, Some(&["1,NULL,NULL", "2,NULL,NULL", "3,NULL,NULL", "4,NULL,NULL"])),
        ("CREATE FUNCTION sst() RETURNS bigint LANGUAGE sql STABLE AS 'SELECT sum(id) FROM p'", None),
        ("DELETE FROM p WHERE id < sst() - 6", None),
        ("SELECT id FROM p", Some(&["4"])),
        ("INSERT INTO p VALUES (1), (2), (3)", None),
        ("UPDATE p SET v = sst(), id = id + 10 RETURNING v", Some(&["10", "10", "10", "10"])),
    ])
    .await;
    assert_eq!(refused(&db, &mut s, "UPDATE p SET (v, g) = (SELECT nx(), c FROM u)").await.0, "21000");
}

/// So has each row where the query moves a sequence or stands in a condition
/// or an expression, whatever the row's columns are called by there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_that_answers_anew_is_run_for_each_row_without_a_key() {
    let db = db().await;
    let mut s = session(&db);
    all_answer(&db, &mut s, &[
        ("CREATE TABLE u (k INT, c INT)", None),
        ("INSERT INTO u VALUES (1, 5), (2, 6), (3, 7)", None),
    ])
    .await;
    for (k, kind) in KINDS.into_iter().filter(|(k, _)| *k != "p") {
        let t = format!("n{k}");
        ok(&db, &mut s, &format!("CREATE TABLE {t} (id INT, g INT, v INT){kind}")).await;
        ok(&db, &mut s, &format!("CREATE SEQUENCE s{k}")).await;
        // Different rows first, then two alike.
        for rows in ["(1, 1, 0), (2, 1, 0), (3, 2, 0)", "(1, 1, 0), (1, 1, 0), (3, 2, 0)"] {
            ok(&db, &mut s, &format!("DELETE FROM {t}")).await;
            ok(&db, &mut s, &format!("INSERT INTO {t} VALUES {rows}")).await;
            for set in [
                "v = (SELECT nextval('$s') FROM u WHERE u.k = $t.g)",
                "v = (SELECT nextval('$s') FROM u WHERE k = g)",
                "v = 0 + (SELECT nextval('$s') FROM u WHERE k = g)",
                "v = (SELECT nextval('$s') FROM u WHERE k = g) WHERE (SELECT c + (random() * 0)::int FROM u WHERE k = g) > 4",
            ] {
                ok(&db, &mut s, &format!("ALTER SEQUENCE s{k} RESTART")).await;
                let sql = format!("UPDATE {t} SET {set}").replace("$s", &format!("s{k}")).replace("$t", &t);
                ok(&db, &mut s, &sql).await;
                let answer = cells(&db, &mut s, &format!("SELECT min(v), max(v), count(DISTINCT v) FROM {t}")).await;
                assert_eq!(answer, ["1,3,3"], "{sql} over {rows}");
            }
            let sql = format!("DELETE FROM {t} WHERE (SELECT c + (random() * 0)::int FROM u WHERE k = g) = 5 RETURNING g");
            assert_eq!(cells(&db, &mut s, &sql).await, ["1", "1"], "{sql}");
        }
    }
    // What a RETURNING calls sees each of the rows alike written.
    all_answer(&db, &mut s, &[
        ("CREATE TABLE a (x INT)", None),
        ("INSERT INTO a VALUES (1), (1), (1)", None),
        ("CREATE FUNCTION ca() RETURNS bigint LANGUAGE sql AS 'SELECT sum(x) FROM a'", None),
        ("UPDATE a SET x = x + 1 RETURNING ca()", Some(&["4", "5", "6"])),
        ("DELETE FROM a RETURNING ca()", Some(&["4", "2", "NULL"])),
    ])
    .await;
}

/// The rows of one partition that a foreign key's action on another's takes
/// or changes, where the partitions have row triggers: the statement counts
/// and writes them all first, and a key that refuses is asked after them.
/// Every answer is PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_action_on_another_partition_waits_for_its_rows() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE told (what TEXT)").await;
    let tell = "CREATE FUNCTION tell() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO told VALUES (TG_OP || OLD.id); RETURN NULL; END $$";
    ok(&db, &mut s, tell).await;
    let both = "DELETE FROM q WHERE id IN (1, 11) RETURNING id";
    let gone = "2,NULL,6;12,2,0";
    let cascade = "(up) REFERENCES q1 (id) ON DELETE CASCADE";
    for (key, sql, answer, left, told) in [
        (cascade, both, Some("1;11"), gone, "DELETE1,DELETE11"),
        // One the statement does not name is taken, and not counted.
        (cascade, "DELETE FROM q WHERE id = 1 RETURNING id", Some("1"), gone, "DELETE1,DELETE11"),
        ("(up) REFERENCES q1 (id)", both, Some("1;11"), gone, "DELETE1,DELETE11"),
        ("(up) REFERENCES q1 (id)", "DELETE FROM q WHERE id = 2 RETURNING id", None, "1,NULL,5;2,NULL,6;11,1,0;12,2,0", "NULL"),
        (
            "(up) REFERENCES q1 (v) ON UPDATE SET NULL",
            "UPDATE q SET v = v + 100 WHERE v = 5 OR up = 5 RETURNING id",
            Some("1;11"),
            "1,NULL,105;2,NULL,6;11,NULL,100;12,6,0",
            "UPDATE1,UPDATE11,UPDATE11",
        ),
    ] {
        let children = if key.contains("(v)") { "(11, 5, 0), (12, 6, 0)" } else { "(11, 1, 0), (12, 2, 0)" };
        for made in [
            "CREATE TABLE q (id INT PRIMARY KEY, up INT, v INT) PARTITION BY RANGE (id)",
            "CREATE TABLE q1 PARTITION OF q FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE q2 PARTITION OF q FOR VALUES FROM (10) TO (20)",
            "ALTER TABLE q1 ADD UNIQUE (v)",
            &format!("INSERT INTO q VALUES (1, NULL, 5), (2, NULL, 6), {children}"),
            &format!("ALTER TABLE q2 ADD FOREIGN KEY {key}"),
            "CREATE TRIGGER t AFTER UPDATE OR DELETE ON q1 FOR EACH ROW EXECUTE FUNCTION tell()",
            "CREATE TRIGGER t AFTER UPDATE OR DELETE ON q2 FOR EACH ROW EXECUTE FUNCTION tell()",
        ] {
            ok(&db, &mut s, made).await;
        }
        match answer {
            Some(answer) => assert_eq!(cells(&db, &mut s, sql).await.join(";"), answer, "{key}: {sql}"),
            None => assert_eq!(refused(&db, &mut s, sql).await.0, "23503", "{key}: {sql}"),
        }
        assert_eq!(cells(&db, &mut s, "SELECT * FROM q ORDER BY id").await.join(";"), left, "{key}: {sql}");
        assert_eq!(cells(&db, &mut s, "SELECT string_agg(what, ',') FROM told").await, [told], "{key}: {sql}");
        ok(&db, &mut s, "DROP TABLE q").await;
        ok(&db, &mut s, "TRUNCATE told").await;
    }
}

/// `RETURNING *` of a write joined to two relations by `USING` or `NATURAL`,
/// on a table with triggers: a merged column comes once, and first. Every
/// answer is PostgreSQL 18's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merged_column_is_returned_once() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; RETURN NEW; END $$",
        "CREATE TABLE t (id int PRIMARY KEY, v int)",
        "CREATE TABLE a (n text, x int, y int)",
        "CREATE TABLE b (y int, x int, m text)",
        "CREATE TABLE d (x bigint, w int)",
        "CREATE TRIGGER g BEFORE UPDATE OR DELETE ON t FOR EACH ROW EXECUTE FUNCTION tf()",
        "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)",
        "INSERT INTO a VALUES ('a1', 1, 7), ('a2', 2, 8), ('a3', 3, NULL)",
        "INSERT INTO b VALUES (7, 1, 'b1'), (9, 2, 'b2')",
        "INSERT INTO d VALUES (1, 5)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer) in [
        ("UPDATE t SET v = v + 10 FROM a JOIN b USING (x) WHERE t.id = a.x AND t.id = 1 RETURNING *", "1,11,1,a1,7,7,b1"),
        ("UPDATE t SET v = v + 10 FROM a LEFT JOIN b USING (x) WHERE t.id = a.x AND t.id = 3 RETURNING t.v, *", "13,3,13,3,a3,NULL,NULL,NULL"),
        ("UPDATE t SET v = v + 10 FROM a NATURAL JOIN b WHERE t.id = a.x RETURNING *", "1,21,1,7,a1,b1"),
        ("UPDATE t SET v = v + 10 FROM a JOIN b USING (y, x) WHERE t.id = a.x RETURNING *", "1,31,7,1,a1,b1"),
        ("DELETE FROM t USING a JOIN b USING (x) WHERE t.id = a.x AND t.id = 2 RETURNING *", "2,2,2,a2,8,9,b2"),
    ] {
        assert_eq!(cells(&db, &mut s, sql).await, [answer], "{sql}");
    }
    // A merged column of two types.
    for (from, answers) in [
        ("a JOIN d USING (x)", &["1,0,1,a1,7,5"][..]),
        ("a FULL JOIN d USING (x)", &["1,0,1,a1,7,5", "3,0,3,a3,NULL,NULL"][..]),
        ("a JOIN b USING (x) JOIN d USING (x)", &["1,0,1,a1,7,7,b1,5"][..]),
    ] {
        let sql = format!("UPDATE t SET v = 0 FROM {from} WHERE t.id = a.x RETURNING *");
        ok(&db, &mut s, "BEGIN").await;
        let mut got = cells(&db, &mut s, &sql).await;
        got.sort();
        assert_eq!(got, answers, "{sql}");
        ok(&db, &mut s, "ROLLBACK").await;
    }
    assert_eq!(cells(&db, &mut s, "SELECT * FROM t ORDER BY id").await, ["1,31", "3,13"]);
    for (from, returning, answer) in [
        ("a FULL JOIN b USING (x) WHERE t.id = a.x AND t.id = 3", "*", "3,14,3,a3,NULL,NULL,NULL"),
        ("b RIGHT JOIN a USING (x) WHERE t.id = a.x AND t.id = 3", "*, a.n AS again", "3,15,3,NULL,NULL,a3,NULL,a3"),
        ("a JOIN b USING (x) JOIN a e USING (x) WHERE t.id = a.x", "*", "1,32,1,a1,7,7,b1,a1,7"),
        ("a NATURAL FULL JOIN b WHERE t.id = a.x AND t.id = 1", "v, *", "33,1,33,1,7,a1,b1"),
    ] {
        let sql = format!("UPDATE t SET v = v + 1 FROM {from} RETURNING {returning}");
        assert_eq!(cells(&db, &mut s, &sql).await, [answer], "{sql}");
    }
}

/// A query in the `RETURNING` of a write of plain and of partitioned tables:
/// it reads the row beside it, and every table as it was before the
/// statement's first row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_in_returning_reads_what_was_there_before() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE s (id INT, b TEXT)",
        "INSERT INTO s VALUES (1, 'x'), (2, 'y')",
        "CREATE TABLE t (id INT PRIMARY KEY, a INT)",
        "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)",
        "CREATE TABLE nk (a INT, b INT)",
        "INSERT INTO nk VALUES (1, 1), (1, 1), (2, 2)",
        "CREATE TABLE p (id INT, a INT) PARTITION BY RANGE (id)",
        "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)",
        "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, rows) in [
        (
            "UPDATE t SET a = a + 1 RETURNING a, (SELECT sum(a) FROM t), (SELECT b FROM s WHERE s.id = t.id) AS b, \
             EXISTS (SELECT 1 FROM s WHERE s.id = t.id), id IN (SELECT id FROM s)",
            &["2,6,x,t,t", "3,6,y,t,t", "4,6,NULL,f,f"][..],
        ),
        (
            "UPDATE t SET a = a + 1 FROM s WHERE s.id = t.id RETURNING a, s.b, (SELECT max(b) FROM s z WHERE z.id = s.id), (SELECT sum(a) FROM t)",
            &["3,x,x,9", "4,y,y,9"],
        ),
        (
            "INSERT INTO t VALUES (1, 9), (7, 7) ON CONFLICT (id) DO UPDATE SET a = excluded.a \
             RETURNING a, (SELECT sum(a) FROM t), (SELECT b FROM s WHERE s.id = t.id)",
            &["9,11,x", "7,11,NULL"],
        ),
        ("INSERT INTO t VALUES (2 + 18, 5), (21, 6) RETURNING id, (SELECT b FROM s WHERE s.id = t.id - 19), (SELECT count(*) FROM t)", &["20,x,4", "21,y,4"]),
        ("INSERT INTO t VALUES (22, 5) RETURNING id, (SELECT count(*) FROM t)", &["22,6"]),
        ("DELETE FROM t WHERE id < 3 RETURNING id, (SELECT sum(a) FROM t), (SELECT b FROM s WHERE s.id = t.id)", &["1,40,x", "2,40,y"]),
        ("DELETE FROM t WHERE false RETURNING id, (SELECT sum(a) FROM t)", &[]),
        ("UPDATE nk SET b = b + 1 RETURNING b, (SELECT sum(b) FROM nk)", &["2,4", "2,4", "3,4"]),
        ("DELETE FROM nk RETURNING b, (SELECT sum(b) FROM nk)", &["2,7", "2,7", "3,7"]),
        ("INSERT INTO p VALUES (1, 1), (2, 2), (11, 3), (12, 4) RETURNING id, (SELECT count(*) FROM p)", &["1,0", "2,0", "11,0", "12,0"]),
        (
            "UPDATE p SET a = a + 1 RETURNING id, (SELECT sum(a) FROM p), (SELECT sum(x.a) FROM p x WHERE x.id <= p.id)",
            &["1,10,1", "2,10,3", "11,10,6", "12,10,10"],
        ),
        ("UPDATE p SET id = id + 9 WHERE id = 2 RETURNING id, (SELECT sum(id) FROM p)", &["11,26"]),
        ("INSERT INTO p VALUES (5, 1), (15, 1) RETURNING id, (SELECT sum(a) FROM p x WHERE x.id < p.id)", &["5,2", "15,14"]),
        (
            "WITH d AS (UPDATE s SET b = b || '!' RETURNING id, (SELECT string_agg(b, ',' ORDER BY id) FROM s) q) SELECT * FROM d ORDER BY id",
            &["1,x,y", "2,x,y"],
        ),
        // A name of the row, and one of the same table's in a query beside it
        // or within.
        ("INSERT INTO t VALUES (30, 1), (31, 2) RETURNING id, (SELECT count(*) FROM t x WHERE x.id > t.id) - (SELECT count(*) FROM t)", &["30,-5", "31,-5"]),
        ("INSERT INTO t VALUES (32, 1) RETURNING (SELECT max(id) FROM (SELECT id FROM t) q WHERE q.id < t.id)", &["31"]),
    ] {
        // (The rows an UPDATE or a DELETE gives have no order of their own.)
        let mut told = cells(&db, &mut s, sql).await;
        told.sort();
        let mut rows = rows.to_vec();
        rows.sort();
        assert_eq!(told, rows, "{sql}");
    }
    assert_eq!(cells(&db, &mut s, "DELETE FROM p RETURNING (SELECT count(*) FROM p)").await, ["6"; 6]);
}

/// A `VOLATILE` function in the `VALUES` or the `RETURNING` of a write sees
/// the rows it has written by then, a `STABLE` one and a query none of them;
/// one in an `UPDATE` of a table without a key is run for each row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_volatile_function_sees_the_rows_written_before() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, n BIGINT)",
        "CREATE FUNCTION cv() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM t'",
        "CREATE FUNCTION cs() RETURNS bigint LANGUAGE sql STABLE AS 'SELECT count(*) FROM t'",
        "CREATE FUNCTION cp(k int) RETURNS bigint LANGUAGE plpgsql AS 'BEGIN RETURN (SELECT count(*) FROM t WHERE id <= k); END'",
        "CREATE TABLE s (id INT, v INT)",
        "INSERT INTO s VALUES (1, 10), (2, 20)",
        "CREATE TABLE k (id INT, a FLOAT8)",
        "INSERT INTO k VALUES (1, 0), (2, 0)",
        "CREATE FUNCTION fv(k int) RETURNS float8 LANGUAGE sql AS 'SELECT v + random() FROM s WHERE s.id = k'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, rows) in [
        ("INSERT INTO t VALUES (1, cv()), (2, cv()), (3, 2) RETURNING id, n, cv()", &["1,0,1", "2,1,2", "3,2,3"][..]),
        ("INSERT INTO t (id) VALUES (4), (5) RETURNING cv(), cp(4)", &["4,4", "5,4"]),
        ("INSERT INTO t (n, id) VALUES (cv(), 6), (cp(6), 7) RETURNING n", &["5", "6"]),
        ("INSERT INTO t (id, n) VALUES (8, cs()), (9, cs()) RETURNING n, cs()", &["7,7", "7,7"]),
        ("UPDATE t SET n = 0 WHERE id > 6 RETURNING id, cv()", &["7,9", "8,9", "9,9"]),
        ("DELETE FROM t WHERE id > 7 RETURNING id, cs()", &["8,9", "9,9"]),
        ("DELETE FROM t WHERE id > 5 RETURNING id, cv()", &["6,6", "7,5"]),
        ("INSERT INTO t VALUES (1, cv()), (9, cv()) ON CONFLICT (id) DO UPDATE SET n = excluded.n RETURNING id, n", &["1,5", "9,5"]),
    ] {
        assert_eq!(cells(&db, &mut s, sql).await, rows, "{sql}");
    }
    ok(&db, &mut s, "UPDATE k SET a = fv(id)").await;
    assert_eq!(cells(&db, &mut s, "SELECT id, floor(a) FROM k ORDER BY id").await, ["1,10", "2,20"]);
    // Two rows alike, which are to have values of their own.
    ok(&db, &mut s, "INSERT INTO s VALUES (3, 30)").await;
    ok(&db, &mut s, "INSERT INTO k VALUES (3, 0), (3, 0)").await;
    ok(&db, &mut s, "UPDATE k SET a = fv(id)").await;
    assert_eq!(cells(&db, &mut s, "SELECT id, floor(a) FROM k ORDER BY id").await, ["1,10", "2,20", "3,30", "3,30"]);
    assert_eq!(cells(&db, &mut s, "SELECT count(DISTINCT a) FROM k").await, ["4"]);
    // A key that may be NULL names the rows for as long as none is.
    ok(&db, &mut s, "CREATE TABLE ku (id INT UNIQUE, a FLOAT8)").await;
    ok(&db, &mut s, "INSERT INTO ku VALUES (1, 0), (2, 0)").await;
    ok(&db, &mut s, "UPDATE ku SET a = fv(id)").await;
    assert_eq!(cells(&db, &mut s, "SELECT id, floor(a) FROM ku ORDER BY id").await, ["1,10", "2,20"]);
    ok(&db, &mut s, "INSERT INTO ku VALUES (NULL, 0), (NULL, 0)").await;
    ok(&db, &mut s, "UPDATE ku SET a = fv(coalesce(id, 3))").await;
    assert_eq!(cells(&db, &mut s, "SELECT floor(a) FROM ku ORDER BY 1").await, ["10", "20", "30", "30"]);
    assert_eq!(cells(&db, &mut s, "SELECT count(DISTINCT a) FROM ku").await, ["4"]);
}

/// Runs each of `cases`: a statement and its rows, or none for one whose rows
/// are not looked at. The rows are PostgreSQL 18's.
async fn all_answer(db: &Arc<Database>, s: &mut Session, cases: &[(&str, Option<&[&str]>)]) {
    for (sql, rows) in cases {
        match rows {
            Some(rows) => assert_eq!(cells(db, s, sql).await, *rows, "{sql}"),
            None => {
                ok(db, s, sql).await;
            }
        }
    }
}

/// Rows that are alike, of a table without a key, are not given one value of a
/// sequence between them by a `MERGE`; where a trigger is run for them, it says
/// that it cannot tell them apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_does_not_give_equal_rows_one_value_of_a_sequence() {
    let db = db().await;
    let mut s = session(&db);
    all_answer(&db, &mut s, &[
        ("CREATE TABLE k (a INT, v INT)", None),
        ("CREATE TABLE src (a INT, c INT)", None),
        ("CREATE SEQUENCE sq", None),
        ("INSERT INTO k VALUES (1, 0), (1, 0), (2, 0)", None),
        ("INSERT INTO src VALUES (1, 7)", None),
    ])
    .await;
    let merge = |set: &str| format!("MERGE INTO k USING src ON k.a = src.a WHEN MATCHED THEN UPDATE SET v = {set}");
    ok(&db, &mut s, "CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$").await;
    ok(&db, &mut s, "CREATE TRIGGER same BEFORE UPDATE ON k FOR EACH ROW EXECUTE FUNCTION same()").await;
    let refused = q(&db, &mut s, &merge("nextval('sq')")).await.unwrap_err();
    assert!(refused.contains("0A000") && refused.contains("primary key"), "{refused}");
    ok(&db, &mut s, "DROP TRIGGER same ON k").await;
    assert_eq!(cells(&db, &mut s, "SELECT a, v FROM k ORDER BY a, v").await, ["1,0", "1,0", "2,0"]);
    ok(&db, &mut s, &merge("nextval('sq')")).await;
    assert_eq!(cells(&db, &mut s, "SELECT a, v FROM k ORDER BY a, v").await, ["1,1", "1,2", "2,0"]);
    ok(&db, &mut s, "UPDATE k SET v = 0").await;
    // One value for the statement, and one that is the same for both.
    ok(&db, &mut s, &merge("(SELECT nextval('sq') + 100)")).await;
    let given = cells(&db, &mut s, "SELECT count(DISTINCT v), min(v) > 100 FROM k WHERE a = 1").await;
    assert_eq!(given, ["1,t"]);
    ok(&db, &mut s, &merge("src.c + abs(k.a)")).await;
    assert_eq!(cells(&db, &mut s, "SELECT a, v FROM k ORDER BY a, v").await, ["1,8", "1,8", "2,0"]);
    // Rows that differ have a value each.
    ok(&db, &mut s, "UPDATE k SET v = nextval('sq')").await;
    ok(&db, &mut s, &merge("nextval('sq')")).await;
    assert_eq!(cells(&db, &mut s, "SELECT count(DISTINCT v) FROM k").await, ["3"]);
}

/// So does one in the list of an `INSERT … SELECT` and in a `SET`, run or put
/// into the statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_volatile_function_in_a_select_list_and_a_set_sees_the_rows_written_before() {
    let db = db().await;
    let mut s = session(&db);
    all_answer(&db, &mut s, &[
        ("CREATE TABLE t (id INT PRIMARY KEY, n INT)", None),
        ("CREATE FUNCTION fs() RETURNS bigint LANGUAGE sql AS 'SELECT coalesce(sum(n), 0) FROM t'", None),
        ("CREATE FUNCTION fg() RETURNS bigint LANGUAGE sql STABLE AS 'SELECT coalesce(sum(n), 0) FROM t'", None),
        (
            "CREATE FUNCTION fpl() RETURNS bigint LANGUAGE plpgsql AS 'DECLARE r bigint; BEGIN SELECT count(*) INTO r FROM t; RETURN r; END'",
            None,
        ),
        ("CREATE FUNCTION fk(i int) RETURNS int LANGUAGE sql AS 'SELECT n FROM t WHERE id = i'", None),
        ("CREATE TABLE src (id INT PRIMARY KEY, k INT)", None),
        ("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)", None),
        ("INSERT INTO src VALUES (4, 3), (5, 4), (6, 5)", None),
        ("INSERT INTO t SELECT id, fs() FROM src ORDER BY id RETURNING id, n", Some(&["4,60", "5,120", "6,240"])),
        ("INSERT INTO t SELECT s.id + 10 AS id, fk(s.k) + 1 FROM src s WHERE s.id > 4 ORDER BY 1 RETURNING id, n", Some(&["15,61", "16,121"])),
        ("INSERT INTO t SELECT g, fpl() FROM generate_series(20, 22) g RETURNING id, n", Some(&["20,8", "21,9", "22,10"])),
        ("INSERT INTO t VALUES (23, fpl()), (24, fpl()) RETURNING n", Some(&["11", "12"])),
        ("INSERT INTO t SELECT id + 30, fg() FROM src ORDER BY id RETURNING n", Some(&["712", "712", "712"])),
        ("DELETE FROM t WHERE id > 4", None),
        ("UPDATE t SET n = fs()", None),
        ("SELECT id, n FROM t ORDER BY id", Some(&["1,120", "2,230", "3,440", "4,850"])),
        ("UPDATE t SET n = fg()", None),
        ("SELECT id, n FROM t ORDER BY id", Some(&["1,1640", "2,1640", "3,1640", "4,1640"])),
        ("UPDATE t x SET n = fk(x.id - 1) + 1, id = x.id WHERE x.id > 1", None),
        ("SELECT id, n FROM t ORDER BY id", Some(&["1,1640", "2,1641", "3,1642", "4,1643"])),
        ("UPDATE t SET n = fpl() + id", None),
        ("SELECT id, n FROM t ORDER BY id", Some(&["1,5", "2,6", "3,7", "4,8"])),
    ])
    .await;
}

/// And over the partitions of a table and in the parts of a `WITH`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_volatile_function_sees_the_rows_of_other_partitions_and_parts() {
    let db = db().await;
    let mut s = session(&db);
    all_answer(&db, &mut s, &[
        ("CREATE TABLE p (id INT, n INT) PARTITION BY RANGE (id)", None),
        ("CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)", None),
        ("CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (20)", None),
        ("CREATE FUNCTION fp() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM p'", None),
        ("CREATE FUNCTION fps() RETURNS bigint LANGUAGE sql AS 'SELECT sum(n) FROM p'", None),
        ("INSERT INTO p VALUES (1, fp()), (11, fp()), (2, fp()), (12, fp()) RETURNING id, n", Some(&["1,0", "11,1", "2,2", "12,3"])),
        ("INSERT INTO p SELECT g, fp() FROM unnest(ARRAY[3, 13, 4, 14]) g RETURNING id, n", Some(&["3,4", "13,5", "4,6", "14,7"])),
        ("UPDATE p SET n = fps() + 1", None),
        (
            "SELECT id, n FROM p ORDER BY id",
            Some(&["1,29", "2,58", "3,114", "4,224", "11,442", "12,883", "13,1763", "14,3521"]),
        ),
        ("DELETE FROM p WHERE id IN (3, 13, 14) RETURNING id, fp()", Some(&["3,7", "13,6", "14,5"])),
        ("INSERT INTO p VALUES (5, 1), (15, 1), (6, 1) RETURNING id, fp()", Some(&["5,6", "15,7", "6,8"])),
        ("DELETE FROM p WHERE id = 5 RETURNING id, fp()", Some(&["5,7"])),
        ("DELETE FROM p WHERE id IN (6, 15) RETURNING id, (SELECT count(*) FROM p)", Some(&["6,7", "15,7"])),
        ("CREATE TABLE w (id INT PRIMARY KEY, n INT)", None),
        ("CREATE FUNCTION fw() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM w'", None),
        (
            "WITH a AS (INSERT INTO w VALUES (1, fw()), (2, fw()) RETURNING n), b AS (INSERT INTO w VALUES (3, fw()) RETURNING n) \
             SELECT (SELECT string_agg(n::text, ' ') FROM a), (SELECT n FROM b)",
            Some(&["0 1,2"]),
        ),
        ("WITH a AS (INSERT INTO w VALUES (4, (SELECT count(*) FROM w)), (5, 7) RETURNING n) SELECT * FROM a", Some(&["3", "7"])),
        ("WITH a AS (UPDATE w SET n = 1 RETURNING id, fw()) SELECT * FROM a ORDER BY id", Some(&["1,5", "2,5", "3,5", "4,5", "5,5"])),
        ("WITH a AS (INSERT INTO w SELECT g, fw() FROM generate_series(6, 8) g RETURNING n) SELECT * FROM a", Some(&["5", "6", "7"])),
        ("WITH a AS (DELETE FROM w WHERE id > 6 RETURNING id) INSERT INTO w SELECT id + 10, fw() FROM a RETURNING id, n", None),
        // A part that writes a partitioned table.
        ("DELETE FROM p", None),
        ("WITH a AS (INSERT INTO p VALUES (1, fp()), (11, fp()), (12, fp()) RETURNING id, n) SELECT * FROM a", Some(&["1,0", "11,1", "12,2"])),
        ("WITH a AS (DELETE FROM p WHERE id > 1 RETURNING id, fp()) SELECT * FROM a", Some(&["11,2", "12,1"])),
    ])
    .await;
}

/// So does one that has more to its body than what it returns, which is run
/// for each row and not put into the statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_that_is_run_sees_the_rows_of_other_partitions_and_parts() {
    let db = db().await;
    let mut s = session(&db);
    all_answer(&db, &mut s, &[
        ("CREATE TABLE p (id INT, g INT, n INT) PARTITION BY RANGE (id)", None),
        ("CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)", None),
        ("CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (10) TO (100)", None),
        (
            "CREATE FUNCTION rp(k int) RETURNS bigint LANGUAGE plpgsql AS 'DECLARE r bigint; BEGIN SELECT count(*) INTO r FROM p; RETURN r + k; END'",
            None,
        ),
        (
            "CREATE FUNCTION rs() RETURNS bigint LANGUAGE plpgsql AS \
             'DECLARE r bigint; BEGIN SELECT coalesce(sum(n), 0) INTO r FROM p; RETURN r; END'",
            None,
        ),
        (
            "INSERT INTO p VALUES (1, 1, rp(0)), (11, 1, rp(0)), (2, 1, rp(0)), (12, 1, rp(0)) RETURNING id, n",
            Some(&["1,0", "11,1", "2,2", "12,3"]),
        ),
        ("INSERT INTO p (id, n) SELECT g, rp(g) FROM unnest(ARRAY[3, 13, 4]) g RETURNING id, n", Some(&["3,7", "13,18", "4,10"])),
        ("INSERT INTO p (n, id) SELECT rp(0), g FROM generate_series(14, 14) g RETURNING id, n", Some(&["14,7"])),
        ("INSERT INTO p (n, id) SELECT rp(0), 15 RETURNING id, n", Some(&["15,8"])),
        ("INSERT INTO p VALUES (5, 1, 0), (16, 1, 0), (6, 1, 0) RETURNING id, rp(id)", Some(&["5,15", "16,27", "6,18"])),
        ("UPDATE p SET n = 1", None),
        ("UPDATE p SET n = rs() + 1 WHERE id IN (1, 2, 11)", None),
        ("SELECT id, n FROM p WHERE id IN (1, 2, 11) ORDER BY id", Some(&["1,13", "2,25", "11,49"])),
        ("UPDATE p SET n = p.n + rs(), g = 2 WHERE id = 12 RETURNING id, n", Some(&["12,97"])),
        ("UPDATE p SET n = 1", None),
        ("UPDATE p AS x SET n = 2 WHERE x.id < 3 OR x.id = 11 RETURNING x.id, rs()", Some(&["1,13", "2,14", "11,15"])),
        ("DELETE FROM p WHERE id IN (3, 4, 13) RETURNING p.id, rp(0)", Some(&["3,11", "4,10", "13,9"])),
        // The key is set beside it, and the rows move.
        ("UPDATE p SET id = id + 20, n = rs() WHERE id < 3", None),
        ("SELECT id, n FROM p WHERE id > 20 ORDER BY id", Some(&["21,12", "22,22"])),
        // A partition written by its own name.
        ("INSERT INTO p2 VALUES (41, 1, rp(0)), (42, 1, rp(0)) RETURNING n", Some(&["9", "10"])),
        ("INSERT INTO p SELECT 50, 1, rp(0) FROM p WHERE false", None),
        ("SELECT count(*), count(n) FROM p", Some(&["11,11"])),
        ("CREATE TABLE w (id INT PRIMARY KEY, n INT)", None),
        (
            "CREATE FUNCTION rw() RETURNS bigint LANGUAGE plpgsql AS \
             'DECLARE r bigint; BEGIN SELECT coalesce(sum(n), 0) INTO r FROM w; RETURN r; END'",
            None,
        ),
        ("WITH a AS (INSERT INTO w VALUES (1, rw() + 1), (2, rw() + 1) RETURNING n) SELECT * FROM a", Some(&["1", "2"])),
        (
            "WITH a AS (INSERT INTO w VALUES (3, 5) RETURNING id), b AS (INSERT INTO w VALUES (4, rw()) RETURNING n) SELECT a.id, b.n FROM a, b",
            Some(&["3,8"]),
        ),
        ("WITH a AS (INSERT INTO w SELECT g, rw() FROM generate_series(5, 6) g RETURNING id, n) SELECT * FROM a", Some(&["5,16", "6,32"])),
        (
            "WITH a AS (UPDATE w SET n = rw() RETURNING id, n) SELECT * FROM a ORDER BY id",
            Some(&["1,64", "2,127", "3,252", "4,499", "5,990", "6,1964"]),
        ),
        (
            "WITH a AS (SELECT g FROM generate_series(1, 2) g) UPDATE w SET n = rw() WHERE id IN (SELECT g FROM a) RETURNING id, n",
            Some(&["1,3896", "2,7728"]),
        ),
        // Ordered, so that the DELETE has ended before the first row is
        // written. Without it PostgreSQL deletes and inserts in turns.
        (
            "WITH a AS (DELETE FROM w WHERE id > 4 RETURNING id) INSERT INTO w SELECT id + 10, rw() FROM a ORDER BY id RETURNING id, n",
            Some(&["15,12375", "16,24750"]),
        ),
    ])
    .await;
}

/// Rows of a table without a key that hold the same values are given different
/// ones by a query, a function or a trigger, and may exchange theirs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn equal_rows_are_written_one_by_one() {
    let db = db().await;
    let mut s = session(&db);
    all_answer(&db, &mut s, &[
        ("CREATE TABLE nk (a INT, b INT)", None),
        ("INSERT INTO nk VALUES (1, 0), (1, 0), (2, 0), (3, 0)", None),
        ("CREATE TABLE u (k INT, c INT)", None),
        ("INSERT INTO u VALUES (1, 5), (2, 6), (3, 7)", None),
        ("CREATE FUNCTION cnt() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM nk WHERE b > 0'", None),
        ("UPDATE nk SET b = (SELECT c + (random() * 0)::int FROM u WHERE k = a)", None),
        ("SELECT * FROM nk ORDER BY 1, 2", Some(&["1,5", "1,5", "2,6", "3,7"])),
        ("UPDATE nk SET b = b + 1 WHERE (SELECT c + (random() * 0)::int FROM u WHERE k = a) = 5", None),
        ("SELECT * FROM nk ORDER BY 1, 2", Some(&["1,6", "1,6", "2,6", "3,7"])),
        ("UPDATE nk SET b = 0", None),
        ("UPDATE nk SET b = cnt() + 1", None),
        ("SELECT b FROM nk ORDER BY 1", Some(&["1", "2", "3", "4"])),
        ("DELETE FROM nk WHERE (SELECT c + (random() * 0)::int FROM u WHERE k = a) = 7 RETURNING a", Some(&["3"])),
        ("UPDATE nk SET b = 0", None),
        ("CREATE SEQUENCE sq", None),
        ("CREATE FUNCTION trg() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN new.b := nextval(''sq''); RETURN new; END'", None),
        ("CREATE TRIGGER tg BEFORE UPDATE ON nk FOR EACH ROW EXECUTE FUNCTION trg()", None),
        ("UPDATE nk SET b = 9 RETURNING b", Some(&["1", "2", "3"])),
        ("SELECT a, count(DISTINCT b) FROM nk GROUP BY a ORDER BY a", Some(&["1,2", "2,1"])),
        ("CREATE TABLE ex (a INT, b INT)", None),
        ("INSERT INTO ex VALUES (1, 2), (2, 1), (2, 1)", None),
        ("CREATE FUNCTION same() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN new; END'", None),
        ("CREATE TRIGGER tg BEFORE UPDATE ON ex FOR EACH ROW EXECUTE FUNCTION same()", None),
        ("UPDATE ex SET a = b, b = a", None),
        ("SELECT * FROM ex ORDER BY 1, 2", Some(&["1,2", "1,2", "2,1"])),
    ])
    .await;
}

/// A function that writes is run for each row in a `SET` list and in a
/// `RETURNING` list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_that_writes_is_run_for_each_row_of_a_write() {
    let db = db().await;
    let mut s = session(&db);
    all_answer(&db, &mut s, &[
        ("CREATE TABLE lg (id SERIAL, x INT)", None),
        ("CREATE FUNCTION wr(i int) RETURNS int LANGUAGE plpgsql AS 'BEGIN INSERT INTO lg (x) VALUES (i); RETURN i * 2; END'", None),
        ("CREATE FUNCTION ws(i int) RETURNS int LANGUAGE sql AS 'INSERT INTO lg (x) VALUES (i) RETURNING x * 3'", None),
        ("CREATE TABLE z (id INT PRIMARY KEY, v INT)", None),
        ("INSERT INTO z VALUES (1, 1), (2, 2), (3, 3)", None),
        ("UPDATE z SET v = wr(id)", None),
        ("SELECT * FROM z ORDER BY id", Some(&["1,2", "2,4", "3,6"])),
        ("UPDATE z SET v = ws(id) + 1 WHERE id < 3 RETURNING id, v", Some(&["1,4", "2,7"])),
        ("SELECT string_agg(x::text, ' ' ORDER BY id) FROM lg", Some(&["1 2 3 1 2"])),
        ("UPDATE z SET v = v + 1 WHERE id = 3 RETURNING wr(id) + 1 AS x, v", Some(&["7,7"])),
        ("INSERT INTO z VALUES (4, 4), (5, 5) RETURNING ws(id)", Some(&["12", "15"])),
        ("INSERT INTO z SELECT 6, wr(6) RETURNING ws(id), v", Some(&["18,12"])),
        ("DELETE FROM z WHERE id > 4 RETURNING wr(id), id", Some(&["10,5", "12,6"])),
        ("INSERT INTO z VALUES (7, wr(7)), (8, wr(8)) RETURNING id, v", Some(&["7,14", "8,16"])),
        ("UPDATE z SET v = wr(id) WHERE id > 90 RETURNING wr(id)", Some(&[])),
        ("SELECT string_agg(x::text, ' ' ORDER BY id) FROM lg", Some(&["1 2 3 1 2 3 4 5 6 6 5 6 7 8"])),
        ("CREATE TABLE znk (a INT, v INT)", None),
        ("INSERT INTO znk VALUES (1, 1), (1, 1), (2, 2)", None),
        ("UPDATE znk SET v = wr(a) RETURNING v, ws(a)", Some(&["2,3", "2,3", "4,6"])),
        ("SELECT count(*) FROM lg", Some(&["20"])),
    ])
    .await;
}

/// `ON CONFLICT DO NOTHING` that meets a row its block's snapshot does not
/// show is 40001; one that is shown, or is the statement's own, is passed over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn do_nothing_beside_a_row_the_snapshot_does_not_show() {
    do_nothing_beside("").await;
}

/// As above, on a table that has its columns alone.
#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn do_nothing_on_a_column_only_table_beside_a_row_not_shown() {
    do_nothing_beside(" USING column_only").await;
}

async fn do_nothing_beside(using: &str) {
    let db = db().await;
    let (mut s, mut other) = (session(&db), session(&db));
    ok(&db, &mut s, &format!("CREATE TABLE g (id INT PRIMARY KEY, k INT UNIQUE, v INT){using}")).await;
    ok(&db, &mut s, "INSERT INTO g VALUES (1, 1, 1)").await;
    for (level, refuses) in [("REPEATABLE READ", true), ("SERIALIZABLE", true), ("READ COMMITTED", false)] {
        for (sql, unseen) in [
            ("INSERT INTO g VALUES (5, 5, 5) ON CONFLICT DO NOTHING", true),
            ("INSERT INTO g VALUES (5, 50, 5) ON CONFLICT (id) DO NOTHING", true),
            ("INSERT INTO g SELECT 50 + x, 5, 1 FROM generate_series(1, 2) x ON CONFLICT (k) DO NOTHING", true),
            ("INSERT INTO g VALUES (5, 5, 5), (1, 1, 1) ON CONFLICT DO NOTHING RETURNING id", true),
            ("INSERT INTO g VALUES (1, 1, 1) ON CONFLICT DO NOTHING", false),
            ("INSERT INTO g VALUES (7, 7, 1), (7, 7, 2) ON CONFLICT DO NOTHING", false),
        ] {
            ok(&db, &mut other, "DELETE FROM g WHERE id <> 1").await;
            ok(&db, &mut s, &format!("BEGIN ISOLATION LEVEL {level}")).await;
            ok(&db, &mut s, "SELECT count(*) FROM g").await;
            ok(&db, &mut other, "INSERT INTO g VALUES (5, 5, 0)").await;
            if refuses && unseen {
                assert_eq!(refused(&db, &mut s, sql).await.0, "40001", "{level}: {sql}");
            } else {
                ok(&db, &mut s, sql).await;
            }
            ok(&db, &mut s, "ROLLBACK").await;
        }
    }
}

/// A value its column cannot hold is told before a row's missing partition,
/// and a query's fraction is rounded into an integer column.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_is_refused_before_the_partition_is_looked_for() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE rp (id INT, a SMALLINT, d DATE, n NUMERIC(4,1), c VARCHAR(3), t TEXT) PARTITION BY RANGE (id)").await;
    ok(&db, &mut s, "CREATE TABLE rp1 PARTITION OF rp FOR VALUES FROM (0) TO (10)").await;
    ok(&db, &mut s, "CREATE TABLE rp2 PARTITION OF rp FOR VALUES FROM (10) TO (20)").await;
    for (sql, code) in [
        ("INSERT INTO rp VALUES (50, 99999)", "22003"),
        ("INSERT INTO rp VALUES (50, 'x')", "22P02"),
        ("INSERT INTO rp VALUES (50, 1, 'zz')", "22007"),
        ("INSERT INTO rp VALUES (50, 1, NULL, 99999)", "22003"),
        ("INSERT INTO rp VALUES (50, 1, NULL, 1, 'abcd')", "22001"),
        ("INSERT INTO rp VALUES (99999999999, 1)", "22003"),
        ("INSERT INTO rp (a) VALUES (99999)", "22003"),
        ("INSERT INTO rp VALUES (50, 40000 + 0)", "22003"),
        ("INSERT INTO rp VALUES (1, 1), (50, 1), (2, 'x')", "22P02"),
        ("INSERT INTO rp SELECT 50, 99999", "22003"),
        ("INSERT INTO rp SELECT g, 99999 FROM generate_series(5, 51) g", "22003"),
        ("INSERT INTO rp SELECT 50, 1, NULL, NULL, 'abcde'", "22001"),
        ("INSERT INTO rp SELECT g * 30, 1, NULL, NULL, repeat('a', g::int) FROM generate_series(1, 5) g", "23514"),
        ("INSERT INTO rp VALUES (50, 1, '2020-01-01', 1.25, 'abc  ', 'x')", "23514"),
        ("INSERT INTO rp DEFAULT VALUES", "23514"),
    ] {
        assert_eq!(refused(&db, &mut s, sql).await.0, code, "{sql}");
    }
    ok(&db, &mut s, "INSERT INTO rp SELECT g, 2.5::float8, NULL, NULL, NULL, true FROM generate_series(5, 15, 10) g").await;
    ok(&db, &mut s, "INSERT INTO rp SELECT 1.7, 2.5").await;
    assert_eq!(cells(&db, &mut s, "SELECT id, a, t FROM rp ORDER BY id").await, ["2,3,NULL", "5,2,true", "15,2,true"]);
}

/// The rows a `MERGE` updates and deletes by a key are written some to a
/// statement, each with its own values and as its columns hold them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_writes_its_rows_together() {
    let db = db().await;
    let mut s = session(&db);
    for (t, key) in [("mi", "INT"), ("mu", "UUID")] {
        let id = |of: &str| match key {
            "UUID" => format!("lpad(({of})::text, 32, '0')::uuid"),
            _ => format!("({of})::int"),
        };
        for sql in [
            format!("CREATE TABLE {t} (id {key} PRIMARY KEY, no INT, n NUMERIC, c CHAR(3), q INT UNIQUE, z TEXT DEFAULT 'none')"),
            format!("INSERT INTO {t} SELECT {}, g, g, 'a', g, 'was' FROM generate_series(1, 700) g", id("g")),
            format!("CREATE TABLE {t}_s (id {key} PRIMARY KEY, v INT, w NUMERIC, c TEXT)"),
            format!("INSERT INTO {t}_s SELECT {}, g, g + 0.50, CASE WHEN g % 2 = 0 THEN 'b' END FROM generate_series(101, 800) g", id("g")),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        let of = format!("FROM {t}");
        ok(&db, &mut s, &format!(
            "MERGE INTO {t} t USING {t}_s s ON t.id = s.id WHEN MATCHED AND s.v > 600 THEN DELETE \
             WHEN MATCHED THEN UPDATE SET n = t.n + s.w, c = s.c, z = DEFAULT \
             WHEN NOT MATCHED THEN INSERT (id, no, z) VALUES (s.id, s.v, 'new')"
        )).await;
        assert_eq!(
            cells(&db, &mut s, &format!("SELECT z, count(*), sum(n), count(c), min(no), max(no) {of} GROUP BY z ORDER BY z")).await,
            ["new,100,NULL,0,701,800", "none,500,350750.00,250,101,600", "was,100,5050,100,1,100"],
            "{t}"
        );
        assert_eq!(cells(&db, &mut s, &format!("SELECT n, c {of} WHERE no IN (102, 103) ORDER BY no")).await, ["204.50,b  ", "206.50,NULL"]);
        // A unique value goes from one row to another; a call is each row's.
        ok(&db, &mut s, &format!("MERGE INTO {t} t USING {t}_s s ON t.id = s.id AND t.no <= 600 WHEN MATCHED THEN UPDATE SET q = 5000 - s.v, n = random()")).await;
        assert_eq!(
            cells(&db, &mut s, &format!("SELECT count(DISTINCT q), count(DISTINCT n) > 400 {of} WHERE no BETWEEN 101 AND 600")).await,
            ["500,t"]
        );
    }
}

/// A `WITH` whose own commit is refused tells its client, which goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_commit_is_an_error_of_the_statement() {
    use crate::replication::config::{PeerConfig, ReplicationConfig, SyncMode};
    let wait = std::time::Duration::from_millis(200);
    let (socket, port) = crate::replication::test_support::listener();
    let db = crate::replication::test_support::in_memory_database().await;
    let config = ReplicationConfig {
        node_id: 1,
        listen_port: port,
        listen_addr: "127.0.0.1".to_string(),
        sync_mode: SyncMode::Quorum(1),
        ack_timeout: wait,
        connect_timeout: wait,
        peers: vec![PeerConfig::new("ghost", "127.0.0.1:1".to_string())],
        ..Default::default()
    };
    db.replication.set_config(config.clone()).unwrap();
    db.replication.serve_on(socket);
    Database::start_replication(db.clone()).unwrap();
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE st (id INT PRIMARY KEY, n INT)").await;
    ok(&db, &mut s, "INSERT INTO st VALUES (1, 1)").await;
    db.replication.set_config(ReplicationConfig { strict: true, ..config }).unwrap();
    for sql in [
        "WITH w AS (SELECT 2 AS id) INSERT INTO st SELECT id, 0 FROM w",
        "WITH w AS (INSERT INTO st VALUES (3, 3) RETURNING id) SELECT * FROM w",
        "UPDATE st SET n = 5 RETURNING id",
        "INSERT INTO st VALUES (4, 4)",
    ] {
        assert_eq!(refused(&db, &mut s, sql).await.0, "25006", "{sql}");
        assert_eq!(cells(&db, &mut s, "SELECT id, n FROM st").await, ["1,1"], "{sql}");
    }
}

/// A numeric column that is added gives the rows there are its default as it
/// is declared, however wide; one it cannot hold is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_added_wide_numeric_holds_its_default_as_declared() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ac (id INT PRIMARY KEY)").await;
    ok(&db, &mut s, "INSERT INTO ac VALUES (1), (2)").await;
    for column in ["d NUMERIC(40,5) DEFAULT 1.5", "e NUMERIC(10,2) DEFAULT 1.23456", "f NUMERIC(40,3) DEFAULT 1.23456"] {
        ok(&db, &mut s, &format!("ALTER TABLE ac ADD COLUMN {column}")).await;
    }
    ok(&db, &mut s, "INSERT INTO ac (id) VALUES (3)").await;
    assert_eq!(
        cells(&db, &mut s, "SELECT * FROM ac ORDER BY id").await,
        ["1,1.50000,1.23,1.235", "2,1.50000,1.23,1.235", "3,1.50000,1.23,1.235"]
    );
    for column in ["h NUMERIC(3,1) DEFAULT 1234", "h NUMERIC(40,39) DEFAULT 12"] {
        let (code, message) = refused(&db, &mut s, &format!("ALTER TABLE ac ADD COLUMN {column}")).await;
        assert_eq!((code.as_str(), message.as_str()), ("22003", "numeric field overflow"), "{column}");
    }
}

/// `"K"` in a query of RETURNING is the row's, beside a relation with a `k`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quoted_column_is_the_rows_in_a_query_of_returning() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        r#"CREATE TABLE q ("K" INT PRIMARY KEY, v INT)"#,
        "CREATE TABLE uq (k INT, c INT)",
        "INSERT INTO uq VALUES (1, 11), (2, 22)",
        "INSERT INTO q VALUES (1, 1), (2, 2)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, rows) in [
        (r#"UPDATE q SET v = v + 1 RETURNING (SELECT c FROM uq WHERE k = "K")"#, &["11", "22"][..]),
        (r#"INSERT INTO q VALUES (3, 3) RETURNING (SELECT c FROM uq WHERE k = "K"), "K""#, &["NULL,3"]),
        (r#"DELETE FROM q RETURNING (SELECT c FROM uq WHERE k = "K"), "K""#, &["11,1", "22,2", "NULL,3"]),
    ] {
        let mut got = cells(&db, &mut s, sql).await;
        got.sort();
        assert_eq!(got, rows, "{sql}");
    }
}

/// A value of a type its column has no assignment from is 42804, listed or selected.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_of_another_type_is_refused_by_its_type() {
    let db = db().await;
    let mut s = session(&db);
    ok(&db, &mut s, "CREATE TABLE ty (i INT, d DATE, t TEXT, n NUMERIC, b BOOLEAN, u UUID)").await;
    for (sql, to, from) in [
        ("INSERT INTO ty (i) VALUES ('a' || 'b')", "integer", "text"),
        ("INSERT INTO ty (i) VALUES ('5'::text)", "integer", "text"),
        ("INSERT INTO ty (t, i) VALUES ('x', 1), ('y', '5'::text)", "integer", "text"),
        ("INSERT INTO ty (i) SELECT '5'::text", "integer", "text"),
        ("INSERT INTO ty (d) VALUES (5)", "date", "integer"),
        ("INSERT INTO ty (d) SELECT 5", "date", "integer"),
        ("INSERT INTO ty (i) VALUES (true)", "integer", "boolean"),
        ("INSERT INTO ty (b) VALUES (1)", "boolean", "integer"),
        ("INSERT INTO ty (i) VALUES (current_date)", "integer", "date"),
        ("INSERT INTO ty (i) SELECT current_date", "integer", "date"),
        ("INSERT INTO ty (u) VALUES ('t'::text)", "uuid", "text"),
        ("UPDATE ty SET d = 5", "date", "integer"),
        ("UPDATE ty SET i = 'x'::text", "integer", "text"),
    ] {
        let (code, message) = refused(&db, &mut s, sql).await;
        assert_eq!(code, "42804", "{sql}: {message}");
        assert!(message.ends_with(&format!("is of type {to} but expression is of type {from}")), "{sql}: {message}");
    }
    for sql in [
        "INSERT INTO ty (i, d, t) VALUES ('5', '2020-01-01', 5)",
        "INSERT INTO ty (i, d) VALUES (5.6, now())",
        "INSERT INTO ty (t, n) VALUES (current_date, 5::int)",
        "INSERT INTO ty (t, i) VALUES ('a' || 'b', length('abc'))",
        "INSERT INTO ty (i) SELECT '6'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(cells(&db, &mut s, "SELECT i, t FROM ty WHERE t IS DISTINCT FROM current_date::text ORDER BY i").await, [
        "3,ab", "5,5", "6,NULL", "6,NULL"
    ]);
}

/// A correlated write of a table without a key finds its rows by a hash of
/// each, not by looking through all of them for each.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_correlated_write_without_a_key_takes_no_square_of_its_rows() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE cu (k INT PRIMARY KEY, c INT)",
        "INSERT INTO cu SELECT g, g * 2 FROM generate_series(1, 4000) g",
        "CREATE TABLE c1 (a INT, b INT, t TEXT)",
        "INSERT INTO c1 SELECT g, NULL, 'x' || g FROM generate_series(1, 4000) g",
        "INSERT INTO c1 VALUES (1, NULL, 'x1'), (NULL, NULL, NULL)",
        "CREATE TABLE cn (a INT UNIQUE, b INT)",
        "INSERT INTO cn SELECT g, 0 FROM generate_series(1, 4000) g",
        "INSERT INTO cn VALUES (NULL, 0), (NULL, 0)",
        // (Pair by pair it took minutes in a debug build.)
        "SET statement_timeout = '60s'",
        "UPDATE c1 SET b = (SELECT c FROM cu WHERE k = c1.a)",
        "UPDATE cn SET b = (SELECT count(*) FROM cu WHERE k = cn.a)",
        "DELETE FROM c1 WHERE (SELECT c FROM cu WHERE k = c1.a) > 4000",
    ] {
        ok(&db, &mut s, sql).await;
    }
    assert_eq!(cells(&db, &mut s, "SELECT count(*), sum(b), count(b), max(a) FROM c1").await, ["2002,4002002,2001,2000"]);
    assert_eq!(cells(&db, &mut s, "SELECT count(*), sum(b) FROM cn").await, ["4002,4000"]);
}

/// Relations met by an equality of two expressions give the pairs that
/// comparing each with each does, a row for a NULL or for no partner with them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relations_are_joined_by_expressions() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE ja (a INT, t TEXT)",
        "CREATE TABLE jb (b INT, u TEXT)",
        "INSERT INTO ja SELECT g, 'x' || (g % 20) FROM generate_series(1, 60) g",
        "INSERT INTO jb SELECT g, 'X' || (g % 30) FROM generate_series(1, 60) g",
        "INSERT INTO ja VALUES (NULL, NULL), (100, 'none')",
        "INSERT INTO jb VALUES (NULL, NULL), (200, 'NONE ')",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, rows) in [
        ("SELECT count(*), sum(a), sum(b) FROM ja, jb WHERE upper(t) = u", "120,3660,3120"),
        ("SELECT count(*), sum(a), sum(b) FROM ja JOIN jb ON upper(t) = u AND a < b", "41,840,1670"),
        ("SELECT count(*), sum(a), sum(b) FROM ja LEFT JOIN jb ON upper(t) = u", "122,3760,3120"),
        ("SELECT count(*), sum(a), sum(b) FROM ja FULL JOIN jb ON upper(t) = u", "144,3760,4110"),
        ("SELECT count(*), sum(a), sum(b) FROM ja, jb WHERE a + 1 = b * 2", "30,900,465"),
        ("SELECT count(*) FROM ja, jb WHERE coalesce(t, 'q') || 'z' = coalesce(u, 'q') || 'z'", "1"),
    ] {
        assert_eq!(cells(&db, &mut s, sql).await, [rows], "{sql}");
    }
}

/// `UPDATE … FROM` gives back what the rows of a table without a key were
/// joined to, where they take the values of one another too; and rows whose
/// key is NULL are locked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_without_a_key_give_back_what_they_were_joined_to() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE u (k INT, c INT)",
        "INSERT INTO u VALUES (1, 2), (2, 1), (3, 7)",
        "CREATE TABLE nk (a INT)",
        "INSERT INTO nk VALUES (1), (1), (2)",
        "CREATE TABLE nu (k INT UNIQUE, v INT)",
        "INSERT INTO nu VALUES (NULL, 1), (NULL, 2), (3, 1)",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, rows) in [
        ("UPDATE nk SET a = u.c FROM u WHERE u.k = nk.a RETURNING nk.a, u.k, u.c", &["1,2,1", "2,1,2", "2,1,2"][..]),
        ("UPDATE nk SET a = c FROM u WHERE k = a RETURNING a, c + 1 AS more", &["1,2", "1,2", "2,3"]),
        ("UPDATE nu SET v = u.c FROM u WHERE u.k = nu.v RETURNING nu.*, u.k", &["3,2,1", "NULL,1,2", "NULL,2,1"]),
    ] {
        let mut got = cells(&db, &mut s, sql).await;
        got.sort();
        assert_eq!(got, rows, "{sql}");
    }
    let mut other = session(&db);
    ok(&db, &mut s, "BEGIN").await;
    assert_eq!(cells(&db, &mut s, "SELECT v FROM nu WHERE k IS NULL ORDER BY v FOR UPDATE").await, ["1", "2"]);
    ok(&db, &mut other, "SET lock_timeout = '200ms'").await;
    assert_eq!(refused(&db, &mut other, "SELECT * FROM nu WHERE v = 1 AND k IS NULL FOR UPDATE NOWAIT").await.0, "55P03");
    assert_eq!(refused(&db, &mut other, "UPDATE nu SET v = 9 WHERE k IS NULL").await.0, "55P03");
    assert_eq!(cells(&db, &mut other, "SELECT k FROM nu FOR UPDATE SKIP LOCKED").await, ["3"]);
    ok(&db, &mut s, "UPDATE nu SET v = v + 10 WHERE k IS NULL").await;
    ok(&db, &mut s, "COMMIT").await;
    assert_eq!(cells(&db, &mut s, "SELECT v FROM nu ORDER BY v").await, ["2", "11", "12"]);
}

/// A `MERGE` writes the rows of a text key and of one of several columns
/// together, each with its own values.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_writes_text_and_composite_keys_together() {
    let db = db().await;
    let mut s = session(&db);
    for (t, key, met) in [("mt", "PRIMARY KEY (k)", "t.k = s.k"), ("mc", "PRIMARY KEY (a, k)", "t.a = s.a AND t.k = s.k"), ("mp", "PRIMARY KEY (p)", "t.p = s.p")] {
        for sql in [
            format!("CREATE TABLE {t} (a INT, k VARCHAR(20), p CHAR(8), n INT, {key})"),
            format!("INSERT INTO {t} SELECT g % 7, 'it''s ' || g, 'p' || g, g FROM generate_series(1, 400) g"),
            format!("CREATE TABLE {t}_s (a INT, k TEXT, p CHAR(8), v INT)"),
            format!("INSERT INTO {t}_s SELECT g % 7, 'it''s ' || g, 'p' || g, g FROM generate_series(101, 500) g"),
            format!(
                "MERGE INTO {t} t USING {t}_s s ON {met} WHEN MATCHED AND s.v > 300 THEN DELETE \
                 WHEN MATCHED AND s.v > 200 THEN UPDATE SET n = 0 WHEN MATCHED THEN UPDATE SET n = t.n + s.v \
                 WHEN NOT MATCHED THEN INSERT (a, k, p, n) VALUES (s.a, s.k, s.p, -1)"
            ),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        assert_eq!(
            cells(&db, &mut s, &format!("SELECT count(*), sum(n), count(*) FILTER (WHERE n = 0), min(n) FROM {t}")).await,
            ["400,35050,100,-1"],
            "{t}"
        );
        assert_eq!(cells(&db, &mut s, &format!("SELECT n FROM {t} WHERE k IN ('it''s 101', 'it''s 200') ORDER BY n")).await, ["202", "400"]);
    }
}

/// A function that has to be run in the list of `INSERT ... SELECT`, or of
/// `VALUES`, beside what is read as of the statement's start, and in a query
/// whose rows are not worked out one by one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_run_for_each_row_stands_beside_other_values() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, n INT, z INT)",
        "CREATE TABLE src (id INT PRIMARY KEY, k INT)",
        "INSERT INTO src VALUES (1, 5), (2, 6), (3, 7)",
        "CREATE FUNCTION fpl() RETURNS bigint LANGUAGE plpgsql AS 'DECLARE r bigint; BEGIN SELECT count(*) INTO r FROM t; RETURN r; END'",
        "CREATE FUNCTION fg() RETURNS bigint LANGUAGE sql STABLE AS 'SELECT count(*) FROM t'",
        "CREATE FUNCTION fs() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM t'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, rows) in [
        ("SELECT *, fpl() FROM src", &["1,5,0", "2,6,1", "3,7,2"][..]),
        ("SELECT id, fpl(), (SELECT count(*) FROM t) FROM src", &["1,0,0", "2,1,0", "3,2,0"]),
        ("SELECT id, fpl(), fg() FROM src", &["1,0,0", "2,1,0", "3,2,0"]),
        ("SELECT id, fpl(), fs() FROM src", &["1,0,0", "2,1,1", "3,2,2"]),
        ("SELECT id, fpl() AS v FROM src ORDER BY v, id", &["1,0,NULL", "2,0,NULL", "3,0,NULL"]),
        ("SELECT 10 - id AS d, fpl() FROM src ORDER BY d", &["7,0,NULL", "8,1,NULL", "9,2,NULL"]),
        ("SELECT a.id, fpl() FROM src a NATURAL JOIN src b ORDER BY a.id", &["1,0,NULL", "2,1,NULL", "3,2,NULL"]),
        ("SELECT row_number() OVER (ORDER BY id DESC), fpl() FROM src ORDER BY id DESC", &["1,0,NULL", "2,1,NULL", "3,2,NULL"]),
        ("SELECT max(id), fpl() FROM src", &["3,0,NULL"]),
        ("VALUES (1, fpl(), fg()), (2, fpl(), DEFAULT), (3, 5, fpl())", &["1,0,0", "2,1,NULL", "3,5,2"]),
        ("VALUES (1, fpl(), (SELECT count(*) FROM t)), (2, fpl(), (SELECT count(*) FROM t))", &["1,0,0", "2,1,0"]),
    ] {
        ok(&db, &mut s, &format!("INSERT INTO t {sql}")).await;
        assert_eq!(cells(&db, &mut s, "SELECT * FROM t ORDER BY id").await, rows, "{sql}");
        ok(&db, &mut s, "DELETE FROM t").await;
    }
}

/// A part of a `WITH` whose function reads the table it writes, outside a
/// block as in one: the `BEGIN` of the statement's own block took the calls.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_part_that_calls_a_reader_outside_a_block() {
    let db = db().await;
    let mut s = session(&db);
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
        "CREATE TABLE other (id INT, n INT) PARTITION BY RANGE (id)",
        "CREATE TABLE other_1 PARTITION OF other FOR VALUES FROM (0) TO (10)",
        "CREATE FUNCTION cp() RETURNS bigint LANGUAGE plpgsql AS 'DECLARE x bigint; BEGIN SELECT count(*) INTO x FROM t; RETURN x; END'",
    ] {
        ok(&db, &mut s, sql).await;
    }
    for (sql, answer, rows) in [
        ("WITH a AS (UPDATE t SET v = cp() RETURNING id, v) SELECT count(*), sum(v) FROM a", &["2,4"][..], &["1,2", "2,2"][..]),
        ("WITH a AS (UPDATE t SET v = cp() + 5 WHERE id = 1) SELECT 1", &["1"], &["1,7", "2,20"]),
        ("WITH a AS (INSERT INTO t VALUES (3, cp()), (4, cp()) RETURNING id, v) SELECT * FROM a", &["3,2", "4,3"], &["1,10", "2,20", "3,2", "4,3"]),
        ("WITH a AS (INSERT INTO t VALUES (5, cp()) RETURNING id) SELECT id FROM a", &["5"], &["1,10", "2,20", "5,2"]),
        ("WITH a AS (SELECT 1 AS k) UPDATE t SET v = cp() WHERE id IN (SELECT k FROM a) RETURNING id, v", &["1,2"], &["1,2", "2,20"]),
        ("WITH a AS (DELETE FROM t WHERE id = 2 RETURNING id) INSERT INTO t SELECT id + 5, cp() FROM a RETURNING id", &["7"], &["1,10", "7,1"]),
    ] {
        for block in [false, true] {
            ok(&db, &mut s, "DELETE FROM t").await;
            ok(&db, &mut s, "INSERT INTO t VALUES (1, 10), (2, 20)").await;
            if block {
                ok(&db, &mut s, "BEGIN").await;
            }
            assert_eq!(cells(&db, &mut s, sql).await, answer, "{sql}, in a block: {block}");
            if block {
                ok(&db, &mut s, "COMMIT").await;
            }
            assert_eq!(cells(&db, &mut s, "SELECT * FROM t ORDER BY id").await, rows, "{sql}, in a block: {block}");
        }
    }
}

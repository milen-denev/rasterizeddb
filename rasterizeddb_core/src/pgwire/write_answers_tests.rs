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

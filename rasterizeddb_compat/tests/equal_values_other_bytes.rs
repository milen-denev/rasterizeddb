//! Values `=` calls equal and stores as different bytes: `1 mon` and
//! `30 days`, `{1.0}` and `{1}`, 1.0 and 1.00, 0 and -0, `{"a":1}` and
//! `{"a":1.0}`. Whatever matches, groups or tells rows apart goes by the
//! value. Every expected answer is PostgreSQL 18's on the same rows.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, SimpleQueryMessage};

async fn client(server: &TestServer) -> Client {
    let (client, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    client
}

async fn run(c: &Client, sql: &str) {
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

/// The rows, `|` between values and a blank between rows; an error's text
/// when the statement is refused.
async fn answer(c: &Client, sql: &str) -> String {
    let messages = match c.simple_query(sql).await {
        Ok(messages) => messages,
        Err(e) => return format!("{e:?}"),
    };
    let rows: Vec<String> = messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL")).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect();
    rows.join(" ")
}

/// Asks every question and names each wrong answer at once.
async fn ask(c: &Client, questions: impl IntoIterator<Item = (String, &'static str)>) {
    let mut wrong = Vec::new();
    for (sql, expected) in questions {
        let got = answer(c, &sql).await;
        if got != expected {
            wrong.push(format!("{sql}\n  expected {expected}\n  got      {got}"));
        }
    }
    assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong.join("\n"));
}

async fn refused(c: &Client, sql: &str, code: &str) {
    let e = c.simple_query(sql).await.expect_err(sql);
    let db = e.as_db_error().unwrap_or_else(|| panic!("{sql}: not a server error: {e}"));
    assert_eq!(db.code().code(), code, "{sql}: {}", db.message());
}

/// The types, each with seven rows of an `id` and a value.
static VALUES: [(&str, &str, &str); 8] = [
    ("iv", "interval", "(1,'1 mon'), (2,'30 days'), (3,'720 hours'), (4,'1 day'), (5,'24:00:00'), (6,'0'), (7,NULL)"),
    ("nr", "numrange", "(1,'[1.0,2)'), (2,'[1,2.00)'), (3,'[1,2]'), (4,'empty'), (5,'[3,3)'), (6,'[5,)'), (7,NULL)"),
    ("na", "numeric[]", "(1,'{1.0}'), (2,'{1}'), (3,'{1.00,2}'), (4,'{1,2.0}'), (5,'{}'), (6,'{3}'), (7,NULL)"),
    ("fa", "float8[]", "(1,'{0}'), (2,'{-0}'), (3,'{NaN}'), (4,'{NaN,1}'), (5,'{}'), (6,'{3}'), (7,NULL)"),
    ("nu", "numeric", "(1,1.0), (2,1.00), (3,1), (4,2), (5,2.50), (6,2.5), (7,NULL)"),
    ("f8", "float8", "(1,0), (2,'-0'), (3,'NaN'), (4,'NaN'), (5,1), (6,2), (7,NULL)"),
    ("jb", "jsonb", "(1,'{\"a\":1}'), (2,'{\"a\":1.0}'), (3,'[1]'), (4,'[1.00]'), (5,'2'), (6,'3'), (7,NULL)"),
    ("tz", "timetz", "(1,'10:00+02'), (2,'08:00+00'), (3,'10:00+02'), (4,'09:00+00'), (5,'11:00+03'), (6,'12:00+00'), (7,NULL)"),
];

/// `$a` and `$b` are a type's two tables; an answer a type, in the order of
/// [`VALUES`], its rows apart by a blank.
static QUESTIONS: [(&str, [&str; 8]); 31] = [
    (
        "SELECT a.id,b.id FROM $a a JOIN $b b ON a.v=b.v ORDER BY 1,2",
        [
            "1|1 1|2 1|3 2|1 2|2 2|3 3|1 3|2 3|3 4|4 4|5 5|4 5|5 6|6",
            "1|1 1|2 2|1 2|2 3|3 4|4 4|5 5|4 5|5 6|6",
            "1|1 1|2 2|1 2|2 3|3 3|4 4|3 4|4 5|5 6|6",
            "1|1 1|2 2|1 2|2 3|3 4|4 5|5 6|6",
            "1|1 1|2 1|3 2|1 2|2 2|3 3|1 3|2 3|3 4|4 5|5 5|6 6|5 6|6",
            "1|1 1|2 2|1 2|2 3|3 3|4 4|3 4|4 5|5 6|6",
            "1|1 1|2 2|1 2|2 3|3 3|4 4|3 4|4 5|5 6|6",
            "1|1 1|3 2|2 3|1 3|3 4|4 5|5 6|6",
        ],
    ),
    (
        "SELECT a.id,b.id FROM $a a LEFT JOIN $b b ON a.v=b.v AND b.id=2 ORDER BY 1,2",
        [
            "1|2 2|2 3|2 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|2 2|2 3|NULL 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|2 2|2 3|NULL 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|2 2|2 3|NULL 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|2 2|2 3|2 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|2 2|2 3|NULL 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|2 2|2 3|NULL 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|NULL 2|2 3|NULL 4|NULL 5|NULL 6|NULL 7|NULL",
        ],
    ),
    (
        "SELECT a.id,b.id FROM $a a FULL JOIN (SELECT * FROM $b WHERE id<3) b ON a.v=b.v ORDER BY 1,2",
        [
            "1|1 1|2 2|1 2|2 3|1 3|2 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|1 1|2 2|1 2|2 3|NULL 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|1 1|2 2|1 2|2 3|NULL 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|1 1|2 2|1 2|2 3|NULL 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|1 1|2 2|1 2|2 3|1 3|2 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|1 1|2 2|1 2|2 3|NULL 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|1 1|2 2|1 2|2 3|NULL 4|NULL 5|NULL 6|NULL 7|NULL",
            "1|1 2|2 3|1 4|NULL 5|NULL 6|NULL 7|NULL",
        ],
    ),
    (
        "SELECT a.id,b.id FROM $a a JOIN $b b ON a.v=b.v AND a.id<b.id ORDER BY 1,2",
        [
            "1|2 1|3 2|3 4|5",
            "1|2 4|5",
            "1|2 3|4",
            "1|2",
            "1|2 1|3 2|3 5|6",
            "1|2 3|4",
            "1|2 3|4",
            "1|3",
        ],
    ),
    (
        "SELECT a.id,b.id FROM $a a JOIN $b b ON a.v=b.v AND a.id%2=b.id%2 ORDER BY 1,2",
        [
            "1|1 1|3 2|2 3|1 3|3 4|4 5|5 6|6",
            "1|1 2|2 3|3 4|4 5|5 6|6",
            "1|1 2|2 3|3 4|4 5|5 6|6",
            "1|1 2|2 3|3 4|4 5|5 6|6",
            "1|1 1|3 2|2 3|1 3|3 4|4 5|5 6|6",
            "1|1 2|2 3|3 4|4 5|5 6|6",
            "1|1 2|2 3|3 4|4 5|5 6|6",
            "1|1 1|3 2|2 3|1 3|3 4|4 5|5 6|6",
        ],
    ),
    (
        "SELECT count(*) FROM $a JOIN $b USING (v)",
        [
            "14",
            "10",
            "10",
            "8",
            "14",
            "10",
            "10",
            "8",
        ],
    ),
    (
        "SELECT count(*) FROM (SELECT v FROM $a) x NATURAL JOIN (SELECT v FROM $b) y",
        [
            "14",
            "10",
            "10",
            "8",
            "14",
            "10",
            "10",
            "8",
        ],
    ),
    (
        "SELECT count(*) FROM $a a, $b b WHERE a.v=b.v",
        [
            "14",
            "10",
            "10",
            "8",
            "14",
            "10",
            "10",
            "8",
        ],
    ),
    (
        "WITH x AS (SELECT * FROM $a) SELECT count(*) FROM x JOIN $b b ON x.v=b.v",
        [
            "14",
            "10",
            "10",
            "8",
            "14",
            "10",
            "10",
            "8",
        ],
    ),
    (
        "SELECT a.id,c.n FROM $a a, LATERAL (SELECT count(*) n FROM $b b WHERE b.v=a.v) c ORDER BY 1",
        [
            "1|3 2|3 3|3 4|2 5|2 6|1 7|0",
            "1|2 2|2 3|1 4|2 5|2 6|1 7|0",
            "1|2 2|2 3|2 4|2 5|1 6|1 7|0",
            "1|2 2|2 3|1 4|1 5|1 6|1 7|0",
            "1|3 2|3 3|3 4|1 5|2 6|2 7|0",
            "1|2 2|2 3|2 4|2 5|1 6|1 7|0",
            "1|2 2|2 3|2 4|2 5|1 6|1 7|0",
            "1|2 2|1 3|2 4|1 5|1 6|1 7|0",
        ],
    ),
    (
        "SELECT count(*) FROM $a a JOIN $b b ON a.v=b.v JOIN $a c ON c.v=b.v",
        [
            "36",
            "18",
            "18",
            "12",
            "36",
            "18",
            "18",
            "12",
        ],
    ),
    (
        "SELECT id FROM $a WHERE v IN (SELECT v FROM $b WHERE id=2) ORDER BY 1",
        [
            "1 2 3",
            "1 2",
            "1 2",
            "1 2",
            "1 2 3",
            "1 2",
            "1 2",
            "2",
        ],
    ),
    (
        "SELECT id FROM $a WHERE v NOT IN (SELECT v FROM $b WHERE id=2) ORDER BY 1",
        [
            "4 5 6",
            "3 4 5 6",
            "3 4 5 6",
            "3 4 5 6",
            "4 5 6",
            "3 4 5 6",
            "3 4 5 6",
            "1 3 4 5 6",
        ],
    ),
    (
        "SELECT id FROM $a a WHERE EXISTS (SELECT 1 FROM $b b WHERE b.v=a.v AND b.id=2) ORDER BY 1",
        [
            "1 2 3",
            "1 2",
            "1 2",
            "1 2",
            "1 2 3",
            "1 2",
            "1 2",
            "2",
        ],
    ),
    (
        "SELECT id FROM $a a WHERE NOT EXISTS (SELECT 1 FROM $b b WHERE b.v=a.v AND b.id=2) ORDER BY 1",
        [
            "4 5 6 7",
            "3 4 5 6 7",
            "3 4 5 6 7",
            "3 4 5 6 7",
            "4 5 6 7",
            "3 4 5 6 7",
            "3 4 5 6 7",
            "1 3 4 5 6 7",
        ],
    ),
    (
        "SELECT id FROM $a WHERE v <> ANY (SELECT v FROM $b WHERE id<3) ORDER BY 1",
        [
            "4 5 6",
            "3 4 5 6",
            "3 4 5 6",
            "3 4 5 6",
            "4 5 6",
            "3 4 5 6",
            "3 4 5 6",
            "1 2 3 4 5 6",
        ],
    ),
    (
        "SELECT id FROM $a WHERE v = ALL (SELECT v FROM $b WHERE id<3) ORDER BY 1",
        [
            "1 2 3",
            "1 2",
            "1 2",
            "1 2",
            "1 2 3",
            "1 2",
            "1 2",
            "",
        ],
    ),
    (
        "SELECT id FROM $a WHERE v = (SELECT v FROM $b WHERE id=2) ORDER BY 1",
        [
            "1 2 3",
            "1 2",
            "1 2",
            "1 2",
            "1 2 3",
            "1 2",
            "1 2",
            "2",
        ],
    ),
    (
        "SELECT id FROM $a WHERE (v,1) IN (SELECT v,1 FROM $b WHERE id=2) ORDER BY 1",
        [
            "1 2 3",
            "1 2",
            "1 2",
            "1 2",
            "1 2 3",
            "1 2",
            "1 2",
            "2",
        ],
    ),
    (
        "SELECT id,count(*) OVER (PARTITION BY v) FROM $a ORDER BY 1",
        [
            "1|3 2|3 3|3 4|2 5|2 6|1 7|1",
            "1|2 2|2 3|1 4|2 5|2 6|1 7|1",
            "1|2 2|2 3|2 4|2 5|1 6|1 7|1",
            "1|2 2|2 3|1 4|1 5|1 6|1 7|1",
            "1|3 2|3 3|3 4|1 5|2 6|2 7|1",
            "1|2 2|2 3|2 4|2 5|1 6|1 7|1",
            "1|2 2|2 3|2 4|2 5|1 6|1 7|1",
            "1|2 2|1 3|2 4|1 5|1 6|1 7|1",
        ],
    ),
    (
        "SELECT id,dense_rank() OVER (ORDER BY v) FROM $a ORDER BY 1",
        [
            "1|3 2|3 3|3 4|2 5|2 6|1 7|4",
            "1|2 2|2 3|3 4|1 5|1 6|4 7|5",
            "1|2 2|2 3|3 4|3 5|1 6|4 7|5",
            "1|2 2|2 3|4 4|5 5|1 6|3 7|6",
            "1|1 2|1 3|1 4|2 5|3 6|3 7|4",
            "1|1 2|1 3|4 4|4 5|2 6|3 7|5",
            "1|4 2|4 3|3 4|3 5|1 6|2 7|5",
            "1|2 2|3 3|2 4|4 5|1 6|5 7|6",
        ],
    ),
    (
        "SELECT id,count(*) OVER (ORDER BY v) FROM $a ORDER BY 1",
        [
            "1|6 2|6 3|6 4|3 5|3 6|1 7|7",
            "1|4 2|4 3|5 4|2 5|2 6|6 7|7",
            "1|3 2|3 3|5 4|5 5|1 6|6 7|7",
            "1|3 2|3 3|5 4|6 5|1 6|4 7|7",
            "1|3 2|3 3|3 4|4 5|6 6|6 7|7",
            "1|2 2|2 3|6 4|6 5|3 6|4 7|7",
            "1|6 2|6 3|4 4|4 5|1 6|2 7|7",
            "1|3 2|4 3|3 4|5 5|1 6|6 7|7",
        ],
    ),
    (
        "SELECT a.id,b.id,count(*) OVER (PARTITION BY a.v) FROM $a a JOIN $b b ON a.id=b.id ORDER BY 1",
        [
            "1|1|3 2|2|3 3|3|3 4|4|2 5|5|2 6|6|1 7|7|1",
            "1|1|2 2|2|2 3|3|1 4|4|2 5|5|2 6|6|1 7|7|1",
            "1|1|2 2|2|2 3|3|2 4|4|2 5|5|1 6|6|1 7|7|1",
            "1|1|2 2|2|2 3|3|1 4|4|1 5|5|1 6|6|1 7|7|1",
            "1|1|3 2|2|3 3|3|3 4|4|1 5|5|2 6|6|2 7|7|1",
            "1|1|2 2|2|2 3|3|2 4|4|2 5|5|1 6|6|1 7|7|1",
            "1|1|2 2|2|2 3|3|2 4|4|2 5|5|1 6|6|1 7|7|1",
            "1|1|2 2|2|1 3|3|2 4|4|1 5|5|1 6|6|1 7|7|1",
        ],
    ),
    (
        "SELECT count(*) FROM $a GROUP BY v ORDER BY 1",
        [
            "1 1 2 3",
            "1 1 1 2 2",
            "1 1 1 2 2",
            "1 1 1 1 1 2",
            "1 1 2 3",
            "1 1 1 2 2",
            "1 1 1 2 2",
            "1 1 1 1 1 2",
        ],
    ),
    (
        "SELECT count(*) FROM $a a JOIN $b b ON a.id=b.id GROUP BY a.v ORDER BY 1",
        [
            "1 1 2 3",
            "1 1 1 2 2",
            "1 1 1 2 2",
            "1 1 1 1 1 2",
            "1 1 2 3",
            "1 1 1 2 2",
            "1 1 1 2 2",
            "1 1 1 1 1 2",
        ],
    ),
    (
        "SELECT count(*) FROM (SELECT DISTINCT a.v FROM $a a JOIN $b b ON a.id=b.id) q",
        [
            "4",
            "5",
            "5",
            "6",
            "4",
            "5",
            "5",
            "6",
        ],
    ),
    (
        "SELECT count(DISTINCT a.v) FROM $a a JOIN $b b ON a.id=b.id",
        [
            "3",
            "4",
            "4",
            "5",
            "3",
            "4",
            "4",
            "5",
        ],
    ),
    (
        "SELECT count(*) FROM (SELECT DISTINCT v FROM $a) q",
        [
            "4",
            "5",
            "5",
            "6",
            "4",
            "5",
            "5",
            "6",
        ],
    ),
    (
        "SELECT count(*) FROM (SELECT DISTINCT ON (v) id FROM $a ORDER BY v,id) q",
        [
            "4",
            "5",
            "5",
            "6",
            "4",
            "5",
            "5",
            "6",
        ],
    ),
    (
        "WITH u AS (UPDATE $a SET id=$a.id FROM $b b WHERE $a.v=b.v AND b.id=2 RETURNING $a.id) SELECT count(*) FROM u",
        [
            "3",
            "2",
            "2",
            "2",
            "3",
            "2",
            "2",
            "1",
        ],
    ),
    (
        "SELECT id FROM $a WHERE v = (SELECT v FROM $b WHERE id=4) ORDER BY 1",
        [
            "4 5",
            "4 5",
            "3 4",
            "4",
            "4",
            "3 4",
            "3 4",
            "4",
        ],
    ),
];

/// The question of the type at `at`.
fn of_type(sql: &str, at: usize) -> String {
    let name = VALUES[at].0;
    sql.replace("$a", &format!("{name}_a")).replace("$b", &format!("{name}_b"))
}

async fn tables(c: &Client) {
    for (name, ty, values) in VALUES {
        for side in ["a", "b"] {
            run(c, &format!("CREATE TABLE {name}_{side} (id INT PRIMARY KEY, v {ty})")).await;
            run(c, &format!("INSERT INTO {name}_{side} VALUES {values}")).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn equal_values_meet_whatever_their_bytes() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    tables(&c).await;
    let questions = QUESTIONS
        .iter()
        .flat_map(|(sql, answers)| answers.iter().enumerate().map(move |(at, a)| (of_type(sql, at), *a)));
    ask(&c, questions).await;
}

/// The same answers where the joined column has an index to be probed by.
#[tokio::test(flavor = "multi_thread")]
async fn equal_values_meet_through_an_index() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    tables(&c).await;
    let indexed: Vec<usize> = (0..VALUES.len()).filter(|at| ["nu", "f8", "jb"].contains(&VALUES[*at].0)).collect();
    for at in &indexed {
        run(&c, &of_type("CREATE INDEX $b_v ON $b (v)", *at)).await;
    }
    let questions = QUESTIONS
        .iter()
        .flat_map(|(sql, answers)| indexed.iter().map(move |at| (of_type(sql, *at), answers[*at])));
    ask(&c, questions).await;
}

static OTHERS: [(&str, &str); 37] = [
    (
        "WITH RECURSIVE r(v) AS (SELECT 1e20::float8 UNION SELECT 100000000000000000000.0 FROM r) SELECT count(*) FROM r",
        "1",
    ),
    (
        "WITH RECURSIVE r(v) AS (SELECT 0.1::float8 UNION SELECT 0.10 FROM r) SELECT count(*) FROM r",
        "1",
    ),
    (
        "SELECT id FROM l WHERE ia @> '{02}' ORDER BY 1",
        "1",
    ),
    (
        "SELECT id FROM l WHERE ba @> '{on}' ORDER BY 1",
        "1",
    ),
    (
        "SELECT id FROM l WHERE ba && '{off}' ORDER BY 1",
        "2",
    ),
    (
        "SELECT id FROM l WHERE ba <@ '{1,yes}' ORDER BY 1",
        "1",
    ),
    (
        "SELECT id FROM l WHERE da @> '{2024-1-1}' ORDER BY 1",
        "1",
    ),
    (
        "SELECT id FROM l WHERE na @> '{1e1}' ORDER BY 1",
        "1",
    ),
    (
        "SELECT id FROM l WHERE na && '{+1,7}' ORDER BY 1",
        "2",
    ),
    (
        "SELECT id FROM l WHERE ua @> '{550E8400-E29B-41D4-A716-446655440000}' ORDER BY 1",
        "1",
    ),
    (
        "SELECT id FROM l WHERE ts && '{2024-01-01}' ORDER BY 1",
        "1",
    ),
    (
        "SELECT sum(DISTINCT n), max(DISTINCT n), count(DISTINCT n), count(DISTINCT f) FROM d",
        "3.50|2.50|2|2",
    ),
    (
        "SELECT array_agg(DISTINCT n), array_agg(DISTINCT f) FROM d",
        "{1.0,2.50}|{-0,1}",
    ),
    (
        "WITH RECURSIVE r(v) AS (SELECT i FROM m WHERE v=1 UNION SELECT '24:00:00'::interval FROM r) SELECT count(*) FROM r",
        "1",
    ),
    (
        "WITH RECURSIVE r(v) AS (SELECT v FROM m WHERE v=1 UNION SELECT 1.000 FROM r) SELECT count(*) FROM r",
        "1",
    ),
    (
        "WITH RECURSIVE r(v) AS (SELECT f FROM m WHERE v=1 UNION SELECT -v FROM r) SELECT count(*) FROM r",
        "1",
    ),
    (
        "WITH RECURSIVE r(v) AS (SELECT a FROM m WHERE v=1 UNION SELECT '{1.000}'::numeric[] FROM r) SELECT count(*) FROM r",
        "1",
    ),
    (
        "WITH RECURSIVE r(v) AS (SELECT j FROM m WHERE v=1 UNION SELECT '1.000'::jsonb FROM r) SELECT count(*) FROM r",
        "1",
    ),
    (
        "SELECT id FROM e WHERE na @> '{1}' ORDER BY 1",
        "1 2",
    ),
    (
        "SELECT id FROM e WHERE na && '{1.000,9}' ORDER BY 1",
        "1 2",
    ),
    (
        "SELECT id FROM e WHERE na <@ '{1,2.0,7}' ORDER BY 1",
        "1 2",
    ),
    (
        "SELECT id FROM e WHERE fa @> '{0}' ORDER BY 1",
        "1 2",
    ),
    (
        "SELECT id FROM e WHERE iv @> array['1 day'::interval] ORDER BY 1",
        "1 2",
    ),
    (
        "SELECT id FROM e WHERE ta @> '{NULL}' ORDER BY 1",
        "",
    ),
    (
        "SELECT id FROM e WHERE ta && '{NULL,b}' ORDER BY 1",
        "1 2",
    ),
    (
        "SELECT id FROM e WHERE ia @> '{2}' ORDER BY 1",
        "1 2",
    ),
    (
        "SELECT id FROM e WHERE ia @> '{}' ORDER BY 1",
        "1 2 3",
    ),
    (
        "SELECT mode() WITHIN GROUP (ORDER BY v) = 1, mode() WITHIN GROUP (ORDER BY f) = 0, mode() WITHIN GROUP (ORDER BY i) = '1 day' FROM m",
        "t|t|t",
    ),
    (
        "SELECT count(*) FROM (SELECT DISTINCT a.v*1 FROM m a JOIN m b ON a.v=b.v) q",
        "2",
    ),
    (
        "SELECT count(*) FROM (SELECT DISTINCT a.f, a.i, a.v FROM m a JOIN m b ON a.v=b.v) q",
        "2",
    ),
    (
        "SELECT count(*) FROM (SELECT DISTINCT ON (v*1) v FROM m) q",
        "2",
    ),
    (
        "SELECT count(*) FROM (SELECT DISTINCT ON (f+0) v FROM m) q",
        "2",
    ),
    (
        "SELECT count(*) FROM (SELECT DISTINCT ON (r,i) v FROM m) q",
        "2",
    ),
    (
        "SELECT count(*) OVER (PARTITION BY i + interval '0') FROM m ORDER BY 1",
        "2 2 3 3 3",
    ),
    (
        "SELECT count(DISTINCT a.i), count(DISTINCT a.a), count(DISTINCT a.j), count(DISTINCT a.r), count(DISTINCT a.f) FROM m a JOIN m b ON a.v=b.v",
        "2|2|2|2|2",
    ),
    (
        "SELECT count(*) FROM (SELECT i, v, count(*) FROM m GROUP BY GROUPING SETS ((i),(v),())) q",
        "5",
    ),
    (
        "SELECT id, s.c FROM t LEFT JOIN (SELECT i, count(*) c FROM m GROUP BY i) s ON s.i=t.i ORDER BY 1",
        "1|3 2|2 3|NULL",
    ),
];

/// Recursion's `UNION`, the array operators, `mode()`, computed keys and
/// grouping sets.
#[tokio::test(flavor = "multi_thread")]
async fn other_places_compare_by_value() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    for sql in [
        "CREATE TABLE m(v numeric, f float8, i interval, a numeric[], j jsonb, r numrange)",
        "INSERT INTO m VALUES (3,3,'3 days','{3}','3','[3,4)'), (3,3,'3 days','{3}','3','[3,4)'), (1.0,0,'1 day','{1.0}','1.0','[1.0,2)'), (1.00,'-0','24:00:00','{1}','1','[1,2)'), (1,0,'1 day','{1.00}','1.00','[1,2.0)')",
        "CREATE TABLE e(id int, na numeric[], fa float8[], iv interval[], ta text[], ia int[])",
        "INSERT INTO e VALUES (1,'{1.0,2}','{0,1}','{1 day}','{a,b}','{1,2}'), (2,'{1.00}','{-0}','{24:00:00}','{b}','{2}'), (3,'{NULL,3}','{NaN}','{NULL}','{NULL}','{NULL,3}')",
        "CREATE TABLE l(id int, ia int[], ba bool[], da date[], na numeric[], ua uuid[], ts timestamp[])",
        "INSERT INTO l VALUES (1,'{1,2}','{t}','{2024-01-01}','{10}','{550e8400-e29b-41d4-a716-446655440000}','{2024-01-01}'), (2,'{3}','{f}','{2025-01-01}','{1}','{00000000-0000-0000-0000-000000000000}','{2025-01-01}')",
        "CREATE TABLE d(n numeric, f float8)",
        "INSERT INTO d VALUES (1.0,'-0'), (1.00,0), (1,0), (2.50,1)",
        "CREATE TABLE t(id int primary key, i interval, v numeric, n int)",
        "INSERT INTO t VALUES (1,'24:00:00',1.00,0), (2,'72:00:00',3.0,0), (3,'9 days',9,0)",
    ] {
        run(&c, sql).await;
    }
    ask(&c, OTHERS.iter().map(|(sql, a)| (sql.to_string(), *a))).await;

    run(
        &c,
        "MERGE INTO t USING (SELECT DISTINCT i FROM m) s ON t.i=s.i \
         WHEN MATCHED THEN UPDATE SET n=t.n+1 WHEN NOT MATCHED THEN INSERT VALUES (10, s.i, 1, 1)",
    )
    .await;
    assert_eq!(answer(&c, "SELECT id, n FROM t ORDER BY 1").await, "1|1 2|1 3|0");
    run(&c, "DELETE FROM t USING m WHERE t.i=m.i AND m.v=3").await;
    assert_eq!(answer(&c, "SELECT id, n FROM t ORDER BY 1").await, "1|1 3|0");
}

/// A referenced key set to an equal value written otherwise is still there
/// for its children; `CASCADE` carries the new spelling to them, and
/// `RESTRICT` refuses even that.
#[tokio::test(flavor = "multi_thread")]
async fn a_referenced_key_respelled_is_still_referenced() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE TABLE p (k NUMERIC PRIMARY KEY)").await;
    run(&c, "CREATE TABLE c (id INT, k NUMERIC REFERENCES p (k))").await;
    run(&c, "INSERT INTO p VALUES (1.0), (2.50)").await;
    run(&c, "INSERT INTO c VALUES (1, 1.00), (2, 2.5)").await;
    run(&c, "UPDATE p SET k = 1.000 WHERE k = 1").await;
    assert_eq!(answer(&c, "SELECT k FROM p ORDER BY 1").await, "1.000 2.50");
    refused(&c, "UPDATE p SET k = 3 WHERE k = 2.5", "23503").await;

    run(&c, "DROP TABLE c").await;
    run(&c, "CREATE TABLE c (id INT, k NUMERIC REFERENCES p (k) ON UPDATE CASCADE)").await;
    run(&c, "INSERT INTO c VALUES (1, 1.0), (2, 2.5)").await;
    run(&c, "UPDATE p SET k = 1.0000 WHERE k = 1").await;
    assert_eq!(answer(&c, "SELECT id, k FROM c ORDER BY 1").await, "1|1.0000 2|2.5");

    run(&c, "DROP TABLE c").await;
    run(&c, "CREATE TABLE c (id INT, k NUMERIC REFERENCES p (k) ON UPDATE RESTRICT)").await;
    run(&c, "INSERT INTO c VALUES (1, 1.0)").await;
    // (PostgreSQL 18 gives this one 23001, 17 and before 23503.)
    refused(&c, "UPDATE p SET k = 1.0 WHERE k = 1", "23503").await;

    run(&c, "CREATE TABLE pp (a INT, k NUMERIC, PRIMARY KEY (a, k))").await;
    run(&c, "CREATE TABLE cc (id INT, a INT, k NUMERIC, FOREIGN KEY (a, k) REFERENCES pp (a, k))").await;
    run(&c, "INSERT INTO pp VALUES (1, 1.0), (1, 2.0)").await;
    run(&c, "INSERT INTO cc VALUES (1, 1, 1.00)").await;
    run(&c, "UPDATE pp SET k = 1.000 WHERE k = 1").await;
    assert_eq!(answer(&c, "SELECT a, k FROM pp ORDER BY 2").await, "1|1.000 1|2.0");
    refused(&c, "UPDATE pp SET k = 5 WHERE k = 1", "23503").await;
}

/// One `INSERT … ON CONFLICT DO UPDATE` may not touch a row twice, nor a key
/// written two ways.
#[tokio::test(flavor = "multi_thread")]
async fn one_insert_may_not_write_an_equal_key_twice() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    for (name, ty, values) in [
        ("uf", "FLOAT8", "(0, 1), ('-0', 2)"),
        ("uj", "JSONB", "('2', 1), ('2.0', 2)"),
        ("ui", "INTERVAL", "('2 days', 1), ('48:00:00', 2)"),
        ("un", "NUMERIC", "(5.0, 1), (5.00, 2)"),
        ("ue", "NUMERIC", "(1.50 + 0, 1), (1.5, 2)"),
        (
            "uw",
            "NUMERIC",
            "(12345678901234567890123456789012345678901.0, 1), (12345678901234567890123456789012345678901.00, 2)",
        ),
    ] {
        run(&c, &format!("CREATE TABLE {name} (k {ty} PRIMARY KEY, n INT)")).await;
        let sql = format!("INSERT INTO {name} VALUES {values} ON CONFLICT (k) DO UPDATE SET n = 9");
        refused(&c, &sql, "21000").await;
    }
}

/// Different keys of one `INSERT … ON CONFLICT DO UPDATE` are different
/// rows, and a second one finds the rows of the first.
#[tokio::test(flavor = "multi_thread")]
async fn one_insert_writes_each_different_key() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    for (name, ty, values) in [
        ("di", "INTERVAL", ["1 mon", "1 day", "1 year", "31 days", "1 microsecond", "0", "-1 day", "30 years"]),
        ("dj", "JSONB", ["1", "\"1\"", "[1]", "{\"a\": 1}", "{\"a\": 2}", "null", "true", "[]"]),
        ("dr", "NUMRANGE", ["[1,2]", "[1,2)", "(1,2]", "(1,2)", "[1,)", "(,2]", "empty", "(,)"]),
        ("da", "INT[]", ["{1}", "{2}", "{1,2}", "{2,1}", "{}", "{NULL}", "{{1,2}}", "{256}"]),
        ("df", "FLOAT8", ["0", "1", "-1", "1e300", "1e-300", "NaN", "Infinity", "-Infinity"]),
    ] {
        run(&c, &format!("CREATE TABLE {name} (k {ty} UNIQUE, n INT)")).await;
        let rows: Vec<String> = values.iter().enumerate().map(|(i, v)| format!("('{v}', {i})")).collect();
        let sql = format!("INSERT INTO {name} VALUES {} ON CONFLICT (k) DO UPDATE SET n = {name}.n + 10", rows.join(", "));
        run(&c, &sql).await;
        assert_eq!(answer(&c, &format!("SELECT count(*), sum(n) FROM {name}")).await, "8|28", "{ty}");
        run(&c, &sql).await;
        assert_eq!(answer(&c, &format!("SELECT count(*), sum(n) FROM {name}")).await, "8|108", "{ty}");
    }
}

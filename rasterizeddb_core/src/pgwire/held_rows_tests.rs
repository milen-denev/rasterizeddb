//! What a role held by a policy asks of a table, through every place a
//! condition or a value can stand: the rows it is not shown take no part in
//! it, so a value of theirs that cannot be divided by or cast fails nothing.
//! Twelve policies that show the same rows, each written another way, have to
//! give one answer. The answers are PostgreSQL 18's.

use super::owner_tests::{ok, session};
use super::view_write_tests::{act_as, said};
use super::*;

/// The policies: each shows the rows of team a.
const POLICIES: &[&str] = &[
    "team = 'a'",
    "team = current_setting('app.t', true)",
    "EXISTS (SELECT 1 FROM mem m WHERE m.team = {t}.team AND m.who = current_user)",
    "team IN (SELECT team FROM mem WHERE who = current_user)",
    "(SELECT m.ok FROM mem m WHERE m.team = {t}.team)",
    "f_ok(team)",
    "v <> 0 AND v <> 4",
    "EXISTS (SELECT 1 FROM mem m WHERE m.lvl > {t}.lvl)",
    "team = 'a' OR lvl > (SELECT max(lvl) + 100 FROM mem)",
    "lower(team) LIKE 'a%'",
    "CASE WHEN team = 'a' THEN true ELSE false END",
    "f_pl(team)",
];

const MADE: &[&str] = &[
    "CREATE ROLE held LOGIN PASSWORD 'pw'",
    "CREATE TABLE mem (id int primary key, team text, who text, ok boolean, lvl int)",
    "INSERT INTO mem VALUES (1,'a','held',true,5),(2,'b','other',false,1),(3,'c','other',false,0)",
    "CREATE TABLE aux (k int primary key, w int, z int)",
    "INSERT INTO aux VALUES (1,10,1),(2,20,1),(3,30,0),(4,40,1),(5,50,1),(6,60,1)",
    "CREATE FUNCTION f_ok(x text) RETURNS boolean LANGUAGE sql STABLE AS $$ SELECT x = 'a' $$",
    "CREATE FUNCTION f_pl(x text) RETURNS boolean LANGUAGE plpgsql STABLE AS $$ BEGIN RETURN x = 'a'; END $$",
    "CREATE FUNCTION f_div(x int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 10 / x; END $$",
    "GRANT ALL ON mem, aux TO held",
];

/// How far a statement may be refused instead of answered.
#[derive(Clone, Copy, PartialEq)]
enum May {
    Never,
    /// Beside a policy that compares by `>` in a subquery of its own.
    Beside,
    Always,
}
use May::*;

/// The statements, `{t}` for the table, with what they are answered.
const ASKED: &[(&str, &str, May)] = &[
    ("SELECT id FROM {t} WHERE 10 / v > 0 ORDER BY id", "1; 2; 5; SELECT 3", Never),
    ("SELECT id FROM {t} WHERE note::int > 0 ORDER BY id", "1; 2; 5; SELECT 3", Never),
    ("SELECT id FROM {t} WHERE f_div(v) > 0 ORDER BY id", "1; 2; 5; SELECT 3", Never),
    ("SELECT id FROM {t} WHERE v IN (10 / v, 1, 2) ORDER BY id", "1; 2; SELECT 2", Never),
    ("SELECT id FROM {t} WHERE CASE WHEN 10 / v > 4 THEN true ELSE false END ORDER BY id", "1; 2; SELECT 2", Never),
    ("SELECT id FROM {t} WHERE (SELECT w / {t}.v FROM aux WHERE k = {t}.id) > 0 ORDER BY id", "1; 2; 5; SELECT 3", Never),
    ("SELECT id FROM {t} WHERE (SELECT count(*) FROM aux WHERE w > 10 / {t}.v) > 0 ORDER BY id", "1; 2; 5; SELECT 3", Never),
    (
        "SELECT id FROM {t} WHERE EXISTS (SELECT 1 FROM aux WHERE k = {t}.id AND w / {t}.v > 0) ORDER BY id",
        "1; 2; 5; SELECT 3",
        Never,
    ),
    ("SELECT id FROM {t} WHERE EXISTS (SELECT 1 FROM aux WHERE w > 10 / {t}.v) ORDER BY id", "1; 2; 5; SELECT 3", Never),
    ("SELECT id FROM {t} WHERE NOT EXISTS (SELECT 1 FROM aux WHERE w / {t}.v < 0) ORDER BY id", "1; 2; 5; SELECT 3", Never),
    ("SELECT id FROM {t} WHERE id IN (SELECT k FROM aux WHERE w / {t}.v > 0) ORDER BY id", "1; 2; 5; SELECT 3", Never),
    ("SELECT id, (SELECT w / {t}.v FROM aux WHERE k = {t}.id) FROM {t} ORDER BY id", "1|10; 2|10; 5|10; SELECT 3", Never),
    ("SELECT id, 10 / v FROM {t} ORDER BY 10 / v, id LIMIT 2", "5|2; 2|5; SELECT 2", Never),
    ("SELECT id FROM {t} ORDER BY 10 / v, id LIMIT 1", "5; SELECT 1", Never),
    ("SELECT id FROM {t} ORDER BY note::int DESC LIMIT 1", "5; SELECT 1", Never),
    ("SELECT count(*) FILTER (WHERE 10 / v > 4) FROM {t}", "2; SELECT 1", Never),
    ("SELECT sum(10 / v), max(note::int) FROM {t}", "17|50; SELECT 1", Never),
    ("SELECT 10 / v AS d, count(*) FROM {t} GROUP BY 10 / v ORDER BY 1", "2|1; 5|1; 10|1; SELECT 3", Never),
    ("SELECT team, sum(10 / v) FROM {t} GROUP BY team HAVING min(10 / v) > 0", "a|17; SELECT 1", Never),
    ("SELECT id, sum(10 / v) OVER (ORDER BY id) FROM {t} ORDER BY id", "1|10; 2|15; 5|17; SELECT 3", Never),
    ("SELECT id, k FROM {t} JOIN aux ON k = id AND w / v > 0 ORDER BY id", "1|1; 2|2; 5|5; SELECT 3", Never),
    ("SELECT id, k FROM aux JOIN {t} ON k = id AND w / v > 0 ORDER BY id", "1|1; 2|2; 5|5; SELECT 3", Never),
    ("SELECT id, k FROM aux JOIN {t} ON k = id WHERE w / v > 0 ORDER BY id", "1|1; 2|2; 5|5; SELECT 3", Never),
    ("SELECT id, k FROM {t} JOIN aux ON k = 10 / v ORDER BY id", "2|5; 5|2; SELECT 2", Never),
    (
        "SELECT id, k FROM aux LEFT JOIN {t} ON k = id AND 10 / v > 0 ORDER BY k",
        "1|1; 2|2; NULL|3; NULL|4; 5|5; NULL|6; SELECT 6",
        Never,
    ),
    ("SELECT id, k FROM {t} LEFT JOIN aux ON k = id AND 10 / v > 0 ORDER BY id", "1|1; 2|2; 5|5; SELECT 3", Never),
    (
        "SELECT id, d FROM {t}, LATERAL (SELECT w / {t}.v AS d FROM aux WHERE k = {t}.id) x ORDER BY id",
        "1|10; 2|10; 5|10; SELECT 3",
        Always,
    ),
    ("SELECT * FROM (SELECT id, 10 / v AS d FROM {t}) s WHERE d > 2 ORDER BY id", "1|10; 2|5; SELECT 2", Never),
    ("WITH s AS (SELECT id, 10 / v AS d FROM {t}) SELECT * FROM s WHERE d > 2 ORDER BY id", "1|10; 2|5; SELECT 2", Never),
    ("SELECT id FROM {t} WHERE 10 / v > 5 UNION SELECT id FROM {t} WHERE note::int > 30 ORDER BY 1", "1; 5; SELECT 2", Never),
    ("SELECT DISTINCT 10 / v FROM {t} ORDER BY 1", "2; 5; 10; SELECT 3", Never),
    ("SELECT k FROM aux WHERE k IN (SELECT 10 / v FROM {t}) ORDER BY k", "2; 5; SELECT 2", Never),
    ("SELECT k FROM aux WHERE EXISTS (SELECT 1 FROM {t} WHERE id = k AND 10 / v > 0) ORDER BY k", "1; 2; 5; SELECT 3", Always),
    (
        "SELECT k, (SELECT sum(10 / v) FROM {t} WHERE id = k) FROM aux ORDER BY k",
        "1|10; 2|5; 3|NULL; 4|NULL; 5|2; 6|NULL; SELECT 6",
        Always,
    ),
    ("SELECT id FROM {t} WHERE v >= 0 AND 10 / v > 0 ORDER BY id", "1; 2; 5; SELECT 3", Never),
    ("SELECT id FROM {t} WHERE v = 0 AND 10 / v > 0", "SELECT 0", Never),
    ("SELECT id FROM {t} WHERE id = 3 AND 10 / v > 0", "SELECT 0", Never),
    ("SELECT id FROM {t} WHERE id = 3 AND note::int > 0", "SELECT 0", Never),
    ("SELECT id FROM {t} WHERE id IN (3, 4) AND 10 / v > 0", "SELECT 0", Never),
    ("SELECT id FROM {t} WHERE id = 3 AND (SELECT w / {t}.v FROM aux WHERE k = {t}.id) > 0", "SELECT 0", Never),
    ("SELECT id FROM {t} WHERE 10 / v > 0 ORDER BY id FOR UPDATE", "1; 2; 5; SELECT 3", Beside),
    ("SELECT id FROM {t} WHERE id = 3 AND 10 / v > 0 FOR UPDATE", "SELECT 0", Beside),
    (
        "SELECT id FROM {t} WHERE (SELECT w / {t}.v FROM aux WHERE k = {t}.id) > 0 ORDER BY id FOR UPDATE",
        "1; 2; 5; SELECT 3",
        Always,
    ),
    ("UPDATE {t} SET note = '7' WHERE 10 / v > 0", "UPDATE 3", Never),
    ("UPDATE {t} SET note = '7' WHERE id = 3 AND 10 / v > 0", "UPDATE 0", Never),
    ("UPDATE {t} SET note = '7' WHERE f_div(v) > 0", "UPDATE 3", Never),
    ("UPDATE {t} SET lvl = 10 / v - 9", "UPDATE 3", Never),
    ("UPDATE {t} SET note = '7' WHERE (SELECT w / {t}.v FROM aux WHERE k = {t}.id) > 0", "UPDATE 3", Never),
    ("UPDATE {t} SET note = '7' WHERE id = 3 AND (SELECT w / {t}.v FROM aux WHERE k = {t}.id) > 0", "UPDATE 0", Never),
    ("UPDATE {t} SET lvl = (SELECT w / {t}.v - 9 FROM aux WHERE k = {t}.id)", "UPDATE 3", Never),
    (
        "UPDATE {t} SET lvl = (SELECT w / {t}.v - 9 FROM aux WHERE k = {t}.id) WHERE id > 0 RETURNING id, lvl",
        "1|1; 2|1; 5|1; UPDATE 3",
        Never,
    ),
    (
        "UPDATE {t} SET lvl = (SELECT w / {t}.v - 9 FROM aux WHERE k = {t}.id) WHERE (SELECT z / {t}.v FROM aux WHERE k = {t}.id) >= 0",
        "UPDATE 3",
        Never,
    ),
    ("UPDATE {t} SET note = '7' WHERE EXISTS (SELECT 1 FROM aux WHERE k = {t}.id AND w / {t}.v > 0)", "UPDATE 3", Never),
    ("UPDATE {t} SET note = '7' WHERE EXISTS (SELECT 1 FROM aux WHERE w > 10 / {t}.v)", "UPDATE 3", Never),
    ("UPDATE {t} SET note = w::text FROM aux WHERE k = id AND w / v > 0", "UPDATE 3", Beside),
    ("UPDATE {t} SET lvl = w / v - 9 FROM aux WHERE k = id", "UPDATE 3", Beside),
    ("UPDATE {t} SET note = w::text FROM aux WHERE k = 10 / v", "UPDATE 2", Beside),
    ("UPDATE {t} SET lvl = 3 WHERE id > 0 RETURNING id, 10 / v", "1|10; 2|5; 5|2; UPDATE 3", Never),
    ("DELETE FROM {t} WHERE 10 / v > 0", "DELETE 3", Never),
    ("DELETE FROM {t} WHERE (SELECT w / {t}.v FROM aux WHERE k = {t}.id) > 0", "DELETE 3", Never),
    ("DELETE FROM {t} WHERE EXISTS (SELECT 1 FROM aux WHERE w > 10 / {t}.v)", "DELETE 3", Never),
    ("DELETE FROM {t} USING aux WHERE k = id AND w / v > 0", "DELETE 3", Beside),
    ("DELETE FROM {t} WHERE id > 0 RETURNING id, 10 / v", "1|10; 2|5; 5|2; DELETE 3", Never),
    ("MERGE INTO {t} USING aux ON k = id AND w / v > 0 WHEN MATCHED THEN UPDATE SET note = 'm'", "MERGE 3", Beside),
    ("MERGE INTO {t} USING aux ON k = id WHEN MATCHED AND w / v > 0 THEN UPDATE SET note = 'm'", "MERGE 3", Beside),
    ("MERGE INTO {t} USING aux ON k = id WHEN MATCHED THEN UPDATE SET lvl = w / v - 9", "MERGE 3", Beside),
    ("MERGE INTO {t} USING aux ON k = id WHEN MATCHED AND w / v > 0 THEN DELETE", "MERGE 3", Beside),
    ("MERGE INTO aux USING {t} ON k = id AND 10 / v > 0 WHEN MATCHED THEN UPDATE SET w = 10 / v", "MERGE 3", Never),
    ("INSERT INTO aux SELECT id + 10, 10 / v, 1 FROM {t} WHERE 10 / v > 0", "INSERT 0 3", Never),
    (
        "SELECT id FROM {t} WHERE EXISTS (SELECT 1 FROM {t} o WHERE o.id = {t}.id AND 10 / o.v > 0) ORDER BY id",
        "1; 2; 5; SELECT 3",
        Always,
    ),
    ("SELECT a.id, b.id FROM {t} a JOIN {t} b ON a.v = 10 / b.v ORDER BY 1, 2", "2|5; 5|2; SELECT 2", Never),
    ("SELECT id FROM {t} WHERE coalesce(nullif(10 / v, 0), 1) > 0 ORDER BY id", "1; 2; 5; SELECT 3", Never),
    ("SELECT id FROM {t} WHERE v > 0 OR 10 / v > 0 ORDER BY id", "1; 2; 5; SELECT 3", Never),
    ("SELECT string_agg((10 / v)::text, ',' ORDER BY 10 / v) FROM {t}", "2,5,10; SELECT 1", Never),
    ("SELECT id FROM {t} WHERE note::int BETWEEN 1 AND 100 ORDER BY id", "1; 2; 5; SELECT 3", Never),
    ("SELECT id FROM {t} WHERE ('{\"a\":' || note || '}')::jsonb ->> 'a' = '10'", "1; SELECT 1", Never),
    ("SELECT id FROM {t} WHERE (note || '-01-01')::date IS NOT NULL AND false", "SELECT 0", Never),
    (
        "UPDATE {t} SET note = 'x' FROM aux WHERE k = id AND (SELECT a.w / {t}.v FROM aux a WHERE a.k = {t}.id) > 0",
        "UPDATE 3",
        Beside,
    ),
    ("UPDATE {t} SET lvl = (SELECT a.w / {t}.v - 9 FROM aux a WHERE a.k = {t}.id) FROM aux WHERE k = id", "UPDATE 3", Beside),
    ("DELETE FROM {t} USING aux WHERE k = id AND (SELECT a.w / {t}.v FROM aux a WHERE a.k = {t}.id) > 0", "DELETE 3", Beside),
    (
        "UPDATE {t} AS u SET (lvl, note) = (SELECT a.w / u.v - 9, 'z' FROM aux a WHERE a.k = u.id) RETURNING u.id, lvl, note",
        "1|1|z; 2|1|z; 5|1|z; UPDATE 3",
        Never,
    ),
    (
        "DELETE FROM {t} WHERE id > 0 RETURNING id, (SELECT w / {t}.v FROM aux WHERE k = {t}.id) AS q",
        "1|10; 2|10; 5|10; DELETE 3",
        Always,
    ),
    (
        "WITH u AS (UPDATE {t} SET note = 'x' WHERE (SELECT a.w / {t}.v FROM aux a WHERE a.k = {t}.id) > 0 RETURNING id) SELECT * FROM u ORDER BY id",
        "1; 2; 5; SELECT 3",
        Never,
    ),
    (
        "WITH u AS (DELETE FROM {t} WHERE (SELECT a.w / {t}.v FROM aux a WHERE a.k = {t}.id) > 0 RETURNING id) SELECT * FROM u ORDER BY id",
        "1; 2; 5; SELECT 3",
        Never,
    ),
    (
        "MERGE INTO {t} USING aux ON k = id AND (SELECT a.w / {t}.v FROM aux a WHERE a.k = {t}.id) > 0 WHEN MATCHED THEN UPDATE SET note = 'm'",
        "MERGE 3",
        Always,
    ),
    (
        "MERGE INTO {t} USING aux ON k = id WHEN MATCHED AND (SELECT a.w / {t}.v FROM aux a WHERE a.k = {t}.id) > 0 THEN UPDATE SET note = 'm'",
        "MERGE 3",
        Beside,
    ),
    (
        "MERGE INTO {t} USING aux ON k = id WHEN MATCHED THEN UPDATE SET lvl = (SELECT a.w / {t}.v - 9 FROM aux a WHERE a.k = {t}.id)",
        "MERGE 3",
        Beside,
    ),
    ("MERGE INTO {t} USING aux ON k = id AND id < 3 WHEN NOT MATCHED BY SOURCE AND 10 / v > 0 THEN DELETE", "MERGE 1", Beside),
    (
        "INSERT INTO {t} VALUES (3, 'a', 1, 'n', 1) ON CONFLICT (id) DO UPDATE SET lvl = 10 / {t}.v",
        "42501 new row violates row-level security policy (USING expression) for table \"{t}\"",
        Never,
    ),
    (
        "INSERT INTO {t} VALUES (1, 'a', 1, 'n', 1) ON CONFLICT (id) DO UPDATE SET lvl = 10 / {t}.v - 9 WHERE 10 / {t}.v > 0",
        "INSERT 0 1",
        Never,
    ),
    ("SELECT id FROM {t} WHERE v = ANY (ARRAY[10 / v, 1, 2]) ORDER BY id", "1; 2; SELECT 2", Never),
    ("SELECT id FROM {t} WHERE 10 / v > 0 AND note LIKE '%0' ORDER BY v DESC LIMIT 2", "5; 2; SELECT 2", Never),
    ("SELECT id FROM {t} WHERE v < 3 AND 10 / v > 0 ORDER BY v", "1; 2; SELECT 2", Never),
    ("SELECT id FROM {t} WHERE length(repeat('x', 10 / v)) > 0 ORDER BY id", "1; 2; 5; SELECT 3", Never),
    ("SELECT max(id) FILTER (WHERE note::int > 10), count(DISTINCT 10 / v) FROM {t}", "5|3; SELECT 1", Never),
    ("SELECT id FROM {t} WHERE note::numeric > 10 ORDER BY note::numeric LIMIT 1", "2; SELECT 1", Never),
    ("SELECT id, lag(10 / v) OVER (ORDER BY note::int) FROM {t} ORDER BY id", "1|NULL; 2|10; 5|5; SELECT 3", Never),
    ("SELECT id, CASE WHEN v > 0 THEN 10 / v ELSE note::int END FROM {t} ORDER BY id", "1|10; 2|5; 5|2; SELECT 3", Never),
];

/// Asks everything of a table for each policy, made with `kind` after its
/// columns; `keyed` is whether it has a primary key. Without one `ON CONFLICT
/// (id)` names no key, in PostgreSQL too. The rows of a column-only table
/// without one are named by their values: a `FOR UPDATE` that has to name the
/// rows a policy with a subquery shows is refused there.
async fn ask(kind: &str, keyed: bool) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in MADE {
        ok(&db, &mut s, sql).await;
    }
    let key = if keyed { " primary key" } else { "" };
    let column_only = kind.contains("column_only");
    for (n, policy) in POLICIES.iter().enumerate() {
        let t = format!("t{}", n + 1);
        for sql in [
            format!("CREATE TABLE {t} (id int{key}, team text, v int, note text, lvl int){kind}"),
            format!("INSERT INTO {t} VALUES (1,'a',1,'10',1),(2,'a',2,'20',2),(3,'b',0,'x3',5),(4,'b',4,'40',6),(5,'a',5,'50',3)"),
            format!("ALTER TABLE {t} ENABLE ROW LEVEL SECURITY"),
            format!("CREATE POLICY p ON {t} USING ({})", policy.replace("{t}", &t)),
            format!("GRANT ALL ON {t} TO held"),
        ] {
            ok(&db, &mut s, &sql).await;
        }
        if keyed && !column_only {
            ok(&db, &mut s, &format!("CREATE INDEX {t}_v ON {t} (v)")).await;
        }
    }
    act_as(&mut s, Some("held"));
    said(&db, &mut s, "SELECT set_config('app.t', 'a', false)").await;
    let mut wrong = Vec::new();
    for (n, policy) in POLICIES.iter().enumerate() {
        let t = format!("t{}", n + 1);
        for (sql, wanted, may) in ASKED {
            let (sql, wanted) = (sql.replace("{t}", &t), wanted.replace("{t}", &t));
            let writes = ["UPDATE ", "DELETE ", "INSERT ", "MERGE ", "WITH u "].iter().any(|w| sql.starts_with(w));
            if writes {
                said(&db, &mut s, "BEGIN").await;
            }
            let got = said(&db, &mut s, &sql).await;
            if writes {
                said(&db, &mut s, "ROLLBACK").await;
            }
            let refused = match may {
                Always => ["0A000", "42703", "42601", "42P01", "XX000"].iter().any(|code| got.starts_with(code)),
                Beside => policy.contains("m.lvl > ") && got.starts_with("0A000"),
                Never => false,
            } || (column_only && !keyed && sql.ends_with(" FOR UPDATE") && got.starts_with("0A000") && got.contains("needs a primary key"));
            let answered = if !keyed && sql.contains(" ON CONFLICT (id) ") {
                got.starts_with("42P10 there is no unique or exclusion constraint matching the ON CONFLICT specification")
            } else {
                got == wanted
            };
            if !answered && !refused {
                wrong.push(format!("[{policy}] {sql}\n   got    {got}\n   wanted {wanted}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_table_is_asked_only_of_the_rows_a_policy_shows() {
    ask("", true).await;
}

#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_columnar_table_is_asked_only_of_the_rows_a_policy_shows() {
    ask(" USING columnar", true).await;
}

#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_only_table_is_asked_only_of_the_rows_a_policy_shows() {
    ask(" USING column_only", false).await;
}

#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_only_table_with_a_key_is_asked_only_of_the_rows_a_policy_shows() {
    ask(" USING column_only", true).await;
}

#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_only_table_with_a_key_is_asked_only_of_the_rows_a_policy_shows() {
    ask(" USING column_only", true).await;
}

/// The same of a view with `security_barrier` that has the policy's condition
/// for its own, `{v}`.
const ASKED_OF_VIEWS: &[(&str, &str, May)] = &[
    ("SELECT n FROM {v} s WHERE 10 / x > 0 ORDER BY n", "1; 2; 5; SELECT 3", Never),
    ("SELECT n FROM {v} s WHERE 10 / y > 0 ORDER BY n", "1; 2; 5; SELECT 3", Never),
    ("SELECT n FROM {v} s WHERE nt::int > 0 ORDER BY n", "1; 2; 5; SELECT 3", Never),
    ("SELECT n FROM {v} s WHERE f_div(x) > 0 ORDER BY n", "1; 2; 5; SELECT 3", Never),
    ("SELECT n, k FROM {v} s JOIN aux ON k = n AND w / x > 0 ORDER BY n", "1|1; 2|2; 5|5; SELECT 3", Never),
    ("SELECT n, k FROM aux JOIN {v} s ON k = 10 / x ORDER BY n", "2|5; 5|2; SELECT 2", Never),
    (
        "SELECT k, n FROM aux LEFT JOIN {v} s ON k = n AND 10 / y > 0 ORDER BY k",
        "1|1; 2|2; 3|NULL; 4|NULL; 5|5; 6|NULL; SELECT 6",
        Never,
    ),
    ("SELECT n FROM {v} s WHERE (SELECT w / s.x FROM aux WHERE k = s.n) > 0 ORDER BY n", "1; 2; 5; SELECT 3", Never),
    ("SELECT n FROM {v} s WHERE EXISTS (SELECT 1 FROM aux WHERE w > 10 / s.x) ORDER BY n", "1; 2; 5; SELECT 3", Never),
    ("SELECT n FROM {v} s WHERE x IN (10 / x, 2) ORDER BY n", "2; SELECT 1", Never),
    ("SELECT n FROM {v} s ORDER BY 10 / x, n LIMIT 1", "5; SELECT 1", Never),
    ("SELECT count(*) FILTER (WHERE 10 / x > 4), sum(10 / y) FROM {v} s", "2|17; SELECT 1", Never),
    ("SELECT tm, max(nt::int) FROM {v} s GROUP BY tm", "a|50; SELECT 1", Never),
    ("SELECT n FROM (SELECT * FROM {v} s WHERE 10 / x > 0) z WHERE nt::int > 10 ORDER BY n", "2; 5; SELECT 2", Never),
    ("SELECT k FROM aux WHERE k IN (SELECT 10 / x FROM {v} s) ORDER BY k", "2; 5; SELECT 2", Never),
    ("SELECT n FROM {v} s WHERE n = 3 AND 10 / x > 0", "SELECT 0", Never),
    ("SELECT n FROM {v} s WHERE n > 2 AND nt::int > 0 ORDER BY n", "5; SELECT 1", Never),
    ("SELECT n, k FROM {v} s, aux WHERE k = n AND w / x > 0 AND 10 / y > 1 ORDER BY n", "1|1; 2|2; 5|5; SELECT 3", Never),
    ("UPDATE {v} SET x = 3 WHERE 10 / x > 0", "UPDATE 3", Beside),
    ("UPDATE {v} SET x = (SELECT w / {v}.x FROM aux WHERE k = {v}.n) RETURNING n, x", "1|10; 2|10; 5|10; UPDATE 3", Beside),
    ("UPDATE {v} SET nt = 'q' FROM aux WHERE k = n AND w / x > 0", "UPDATE 3", Beside),
    ("DELETE FROM {v} WHERE (SELECT w / {v}.x FROM aux WHERE k = {v}.n) > 0", "DELETE 3", Beside),
    ("DELETE FROM {v} USING aux WHERE k = n AND w / x > 0", "DELETE 3", Beside),
    ("MERGE INTO {v} USING aux ON k = n AND w / x > 0 WHEN MATCHED THEN UPDATE SET nt = 'm'", "MERGE 3", Beside),
    ("MERGE INTO {v} USING aux ON k = n WHEN MATCHED AND w / x > 0 THEN DELETE", "MERGE 3", Beside),
];

async fn ask_views(kind: &str) {
    let db = crate::replication::test_support::in_memory_database().await;
    let mut s = session(&db);
    for sql in MADE {
        ok(&db, &mut s, sql).await;
    }
    for sql in [
        format!("CREATE TABLE t (id int primary key, team text, v int, note text, lvl int){kind}"),
        "INSERT INTO t VALUES (1,'a',1,'10',1),(2,'a',2,'20',2),(3,'b',0,'x3',5),(4,'b',4,'40',6),(5,'a',5,'50',3)".to_string(),
    ] {
        ok(&db, &mut s, &sql).await;
    }
    for (n, policy) in POLICIES.iter().enumerate() {
        let shown = policy.replace("{t}", "t");
        let view = format!(
            "CREATE VIEW v{n} WITH (security_barrier = true) AS SELECT id AS n, v AS x, v + 0 AS y, note AS nt, team AS tm FROM t WHERE {shown}"
        );
        ok(&db, &mut s, &view).await;
        ok(&db, &mut s, &format!("GRANT ALL ON v{n} TO held")).await;
    }
    act_as(&mut s, Some("held"));
    said(&db, &mut s, "SELECT set_config('app.t', 'a', false)").await;
    let mut wrong = Vec::new();
    for (n, policy) in POLICIES.iter().enumerate() {
        for (sql, wanted, may) in ASKED_OF_VIEWS {
            let sql = sql.replace("{v}", &format!("v{n}"));
            let writes = !sql.starts_with("SELECT");
            if writes {
                said(&db, &mut s, "BEGIN").await;
            }
            let got = said(&db, &mut s, &sql).await;
            if writes {
                said(&db, &mut s, "ROLLBACK").await;
            }
            let refused = *may == Beside && policy.contains("m.lvl > ") && got.starts_with("0A000");
            if got != *wanted && !refused {
                wrong.push(format!("[{policy}] {sql}\n   got    {got}\n   wanted {wanted}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_barrier_view_is_asked_only_of_the_rows_it_shows() {
    ask_views("").await;
}

#[cfg(feature = "columnar")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_barrier_view_of_a_columnar_table_is_asked_only_of_the_rows_it_shows() {
    ask_views(" USING columnar").await;
}

//! Row-level security over a real connection: a parent's policies on its
//! partitions, a policy reading `current_setting`, writes from several
//! sessions at once; `set_config` with bound parameters; and a table
//! function's column aliases inside a counted derived table. The expected
//! values are PostgreSQL 18's.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, SimpleQueryMessage};

async fn client(server: &TestServer) -> Client {
    let (client, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(conn);
    client
}

async fn run(c: &Client, sql: &str) {
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e} {:?}", e.as_db_error()));
}

async fn rows(c: &Client, sql: &str) -> String {
    let rows: Vec<String> = c
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e} {:?}", e.as_db_error()))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("-").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect();
    rows.join(" ")
}

async fn refused(c: &Client, sql: &str) -> String {
    let e = c.simple_query(sql).await.expect_err(sql);
    e.as_db_error().unwrap_or_else(|| panic!("{sql}: not a server error: {e}")).code().code().to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn set_config_takes_parameters_and_expressions() {
    let server = TestServer::start().await.expect("server");
    let mut c = client(&server).await;
    let one = |r: tokio_postgres::Row| r.get::<_, Option<String>>(0);
    assert_eq!(one(c.query_one("SELECT set_config('app.org', $1, false)", &[&"o'1"]).await.expect("bound")).as_deref(), Some("o'1"));
    assert_eq!(rows(&c, "SELECT current_setting('app.org')").await, "o'1");
    let r = c.query_one("SELECT set_config($1, $2, $3)", &[&"app.b", &"2", &false]).await.expect("all bound");
    assert_eq!((r.columns()[0].name(), one(r.clone()).as_deref()), ("set_config", Some("2")));
    assert_eq!(rows(&c, "SELECT set_config('app.c', (1 + 2)::text, false) AS x, current_setting('app.c'), 7").await, "3|3|7");
    // Local to the transaction, by a prepared statement run twice.
    let prepared = c.prepare("SELECT set_config('app.org', $1, true)").await.expect("prepare");
    for org in ["4", "5"] {
        let t = c.transaction().await.expect("begin");
        t.query_one(&prepared, &[&org]).await.expect("local");
        assert_eq!(one(t.query_one("SELECT current_setting('app.org', true)", &[]).await.unwrap()).as_deref(), Some(org));
        t.commit().await.expect("commit");
        assert_eq!(rows(&c, "SELECT current_setting('app.org')").await, "o'1");
    }
    // Outside a block, one that is kept and one that is not (`TimeZone`)
    // both answer what was set.
    assert_eq!(rows(&c, "SELECT set_config('timezone', 'Europe/Sofia', true)").await, "Europe/Sofia");
    assert_eq!(one(c.query_one("SELECT set_config('timezone', $1, true)", &[&"Europe/Sofia"]).await.expect("zone")).as_deref(), Some("Europe/Sofia"));
    assert_eq!(rows(&c, "SELECT set_config('app.org', '9', true), current_setting('app.org')").await, "9|9");
    assert_eq!(rows(&c, "SELECT set_config('statement_timeout', '5000', true)").await, "5s");
    assert_eq!(rows(&c, "SELECT set_config('app.org', NULL, false)").await, "");
    assert_eq!(rows(&c, "SELECT set_config('timezone', NULL, true)").await, "UTC");
    assert_eq!(refused(&c, "SELECT set_config(NULL, 'x', false)").await, "22004");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parents_policies_hold_its_partitions() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    for sql in [
        "CREATE ROLE portal",
        "CREATE TABLE hist (id int, org int, at timestamptz NOT NULL, note text) PARTITION BY RANGE (at)",
        "CREATE TABLE hist_25 PARTITION OF hist FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')",
        "INSERT INTO hist VALUES (1, 1, '2025-03-01', 'a'), (2, 2, '2025-03-02', 'b')",
        "ALTER TABLE hist ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY org ON hist TO portal USING (org = current_setting('app.org', true)::int)",
        "CREATE TABLE hist_26 PARTITION OF hist FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
        "INSERT INTO hist VALUES (3, 1, '2026-03-01', 'c'), (4, 2, '2026-03-02', 'd')",
        "GRANT SELECT, INSERT, UPDATE, DELETE ON hist TO portal",
        "SET ROLE portal",
    ] {
        run(&c, sql).await;
    }
    assert_eq!(rows(&c, "SELECT count(*) FROM hist").await, "0", "no organisation set");
    c.query_one("SELECT set_config('app.org', $1, false)", &[&"1"]).await.expect("set");
    for (sql, expected) in [
        ("SELECT id FROM hist ORDER BY id", "1 3"),
        ("SELECT count(*) FROM hist", "2"),
        ("SELECT count(*), min(id), max(id), max(at) < '2026-03-02' FROM hist", "2|1|3|t"),
        ("SELECT org, count(*) FROM hist GROUP BY org ORDER BY org", "1|2"),
        ("SELECT id FROM hist ORDER BY at DESC LIMIT 1", "3"),
        ("SELECT id FROM hist WHERE at >= '2026-01-01'", "3"),
        ("WITH h AS (SELECT * FROM hist) SELECT count(*) FROM h", "2"),
    ] {
        assert_eq!(rows(&c, sql).await, expected, "{sql}");
    }
    // A prepared read sees the setting of each run.
    let prepared = c.prepare("SELECT count(*) FROM hist WHERE id > $1").await.expect("prepare");
    for (org, expected) in [("1", 2i64), ("2", 2), ("3", 0), ("1", 2)] {
        c.query_one("SELECT set_config('app.org', $1, false)", &[&org]).await.expect("set");
        assert_eq!(c.query_one(&prepared, &[&0i32]).await.expect("read").get::<_, i64>(0), expected, "org {org}");
    }
    run(&c, "INSERT INTO hist SELECT 5, 1, '2026-04-01', 'e'").await;
    assert_eq!(refused(&c, "INSERT INTO hist SELECT 6, 2, '2026-04-01', 'f'").await, "42501");
    assert_eq!(refused(&c, "INSERT INTO hist VALUES (7, 1, '2026-04-01', 'g'), (8, 2, '2025-04-01', 'h')").await, "42501");
    assert_eq!(rows(&c, "SELECT id FROM hist ORDER BY id").await, "1 3 5");
    run(&c, "RESET ROLE").await;
    assert_eq!(rows(&c, "SELECT id FROM hist ORDER BY id").await, "1 2 3 4 5");
    run(&c, "DROP POLICY org ON hist").await;
    run(&c, "ALTER TABLE hist DISABLE ROW LEVEL SECURITY").await;
    run(&c, "SET ROLE portal").await;
    assert_eq!(rows(&c, "SELECT count(*) FROM hist").await, "5", "off again");
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_updates_under_row_security_lose_nothing() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    for sql in [
        "CREATE ROLE w",
        "CREATE TABLE n (id int PRIMARY KEY, v int, w int)",
        "INSERT INTO n VALUES (1, 0, 0)",
        "CREATE TABLE step (id int PRIMARY KEY, by_ int)",
        "INSERT INTO step VALUES (1, 1)",
        "ALTER TABLE n ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY p ON n TO w USING (id > 0)",
        "GRANT SELECT, UPDATE ON n, step TO w",
    ] {
        run(&c, sql).await;
    }
    let mut tasks = Vec::new();
    for _ in 0..6 {
        let c = client(&server).await;
        tasks.push(tokio::spawn(async move {
            run(&c, "SET ROLE w").await;
            for _ in 0..25 {
                run(&c, "UPDATE n SET v = v + 1 WHERE id = 1").await;
                run(&c, "UPDATE n SET w = n.w + s.by_ FROM step s WHERE s.id = n.id").await;
            }
        }));
    }
    for t in tasks {
        t.await.expect("writer");
    }
    assert_eq!(rows(&c, "SELECT v, w FROM n").await, "150|150");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_functions_aliases_reach_a_counted_derived_table() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE TABLE q1 (id int PRIMARY KEY, a int)").await;
    run(&c, "INSERT INTO q1 VALUES (1, 10), (2, 20)").await;
    for (sql, expected) in [
        ("SELECT count(*) FROM (SELECT q1.id, v.n FROM q1 JOIN unnest(array[1,2], array[5,6]) AS v(id, n) ON v.id = q1.id) x", "2"),
        ("SELECT sum(x.n) FROM (SELECT q1.id, v.n FROM q1 JOIN unnest(array[1,2], array[5,6]) AS v(id, n) ON v.id = q1.id) x", "11"),
        ("SELECT count(*) FROM (SELECT q1.id FROM q1 JOIN (VALUES (1, 5)) AS v(id, n) ON v.id = q1.id) x", "1"),
        ("SELECT count(*) FROM (SELECT q1.id FROM q1 JOIN generate_series(2, 3) AS g(k) ON g.k = q1.id) x", "1"),
        ("SELECT count(*) FROM (SELECT * FROM generate_series(1, 5) AS g(k) WHERE k > 2) x", "3"),
    ] {
        assert_eq!(rows(&c, sql).await, expected, "{sql}");
    }
}

/// A read, then a guarded write, in one transaction: a write reported as
/// done is one the counter shows, for a role under row security and for one
/// exempt from it.
#[tokio::test(flavor = "multi_thread")]
async fn a_version_guard_counts_only_writes_that_stand() {
    guarded("BEGIN", true).await;
}

/// A transaction's advisory lock is held until its commit is seen by all:
/// the next holder reads what this one wrote.
#[tokio::test(flavor = "multi_thread")]
async fn a_transactions_advisory_lock_outlives_its_commit() {
    guarded("BEGIN; SELECT pg_advisory_xact_lock(7712)", false).await;
    guarded("BEGIN; SELECT pg_advisory_xact_lock(hashtextextended('lu', 0))", false).await;
}

/// `won` writes counted by the sessions against the counter they raised.
/// Without the guard every write must win.
async fn guarded(open: &str, guard: bool) {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    for sql in [
        "CREATE ROLE cmp_x",
        "CREATE TABLE lu (id int PRIMARY KEY, n bigint)",
        "INSERT INTO lu VALUES (1, 0)",
        "ALTER TABLE lu ENABLE ROW LEVEL SECURITY",
        "CREATE POLICY lu_all ON lu USING (true) WITH CHECK (true)",
        "GRANT SELECT, UPDATE ON lu TO cmp_x",
    ] {
        run(&c, sql).await;
    }
    for role in ["SET ROLE cmp_x", "RESET ROLE"] {
        run(&c, "UPDATE lu SET n = 0").await;
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let c = client(&server).await;
            let open = open.to_string();
            tasks.push(tokio::spawn(async move {
                run(&c, role).await;
                let mut won = 0;
                for _ in 0..20 {
                    run(&c, &open).await;
                    let v = rows(&c, "SELECT n FROM lu WHERE id = 1").await;
                    let v: i64 = v.parse().expect("a count");
                    let also = if guard { format!(" AND n = {v}") } else { String::new() };
                    let got = rows(&c, &format!("UPDATE lu SET n = {v} + 1 WHERE id = 1{also} RETURNING id")).await;
                    run(&c, "COMMIT").await;
                    won += i64::from(got == "1");
                }
                won
            }));
        }
        let mut won = 0;
        for t in tasks {
            won += t.await.expect("writer");
        }
        assert_eq!(rows(&c, "SELECT n FROM lu").await, won.to_string(), "{role}: {open}");
        assert!(if guard { won > 0 } else { won == 160 }, "{role}: {won}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn advisory_keys_are_any_expression_and_come_from_rows() {
    let server = TestServer::start().await.expect("server");
    let (a, b) = (client(&server).await, client(&server).await);
    assert_eq!(rows(&a, "SELECT hashtextextended('x', 0), hashtext('abc'), hashtextextended(NULL, 0)").await, "-474845166489675639|-785388649|-");
    // Both signs and every bit of the 64: PostgreSQL 18's own answers.
    assert_eq!(
        rows(&a, "SELECT hashtextextended('job', 0), hashtextextended('job', 7), hashtextextended('', 0), hashtext('x'), hashtext('job')").await,
        "2037922322055876030|-2340715670963258817|-6939563903564495251|1074944137|-168112706"
    );
    run(&a, "BEGIN").await;
    assert_eq!(rows(&a, "SELECT pg_advisory_xact_lock(k) FROM unnest(array[1,2]::bigint[]) AS v(k)").await, " ");
    a.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", &[&"job"]).await.expect("a bound name");
    assert_eq!(rows(&b, "SELECT pg_try_advisory_lock(k) AS ok FROM generate_series(1, 3) AS v(k) ORDER BY k").await, "f f t");
    assert_eq!(rows(&b, "SELECT pg_try_advisory_lock(hashtextextended('job', 0))").await, "f");
    // The key itself is the name's whole hash, as a client that computed it holds it.
    assert_eq!(rows(&b, "SELECT pg_try_advisory_lock(2037922322055876030)").await, "f");
    run(&a, "COMMIT").await;
    assert_eq!(rows(&b, "SELECT pg_try_advisory_lock(k) FROM generate_series(1, 2) AS v(k)").await, "t t");
    assert_eq!(rows(&b, "SELECT pg_try_advisory_lock(hashtextextended('job', 0))").await, "t");
    assert_eq!(rows(&b, "SELECT pg_try_advisory_lock(k) FROM generate_series(1, 0) AS v(k)").await, "");
}

/// A write under row security, or of a table with a row trigger, locks its
/// rows by their key first, whatever the key's type: several rows keyed by a
/// uuid, a time, an interval, a jsonb or an array were refused ("yields a
/// UUID value, which a WHERE clause cannot compare yet").
#[tokio::test(flavor = "multi_thread")]
async fn rows_of_any_key_type_are_written_under_row_security() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    let keys = [
        ("uuid", "'01a29cb2-2774-7d82-bb9a-6c64601f34fe'", "'01a29cb2-2774-7d82-bb9a-6c64601f34ff'"),
        ("time", "'10:00:01'", "'11:00'"),
        ("interval", "'1 day'", "'2 hours'"),
        ("bytea", r"'\x01ff'", r"'\x02'"),
        ("text", "'x''1'", "'y '"),
        ("numeric(10,2)", "1.50", "2"),
        ("float8", "0.1", "1.5"),
        ("date", "'2026-01-01'", "'2026-01-02'"),
        ("timestamp", "'2026-01-01 10:00:00.5'", "'2026-01-02'"),
        ("timestamptz", "'2026-01-01 10:00:00.5+02'", "'2026-01-02 00:00+00'"),
        ("boolean", "true", "false"),
        ("inet", "'10.0.0.1'", "'10.0.0.2'"),
        ("char(5)", "'p'", "'q'"),
        ("jsonb", "'{\"a\": 1}'", "'[2]'"),
        ("text[]", "'{a,b}'", "'{c}'"),
        ("int4range", "'[1,3)'", "'[5,6)'"),
        ("bit(3)", "'101'", "'111'"),
    ];
    run(&c, "CREATE ROLE rk LOGIN; CREATE FUNCTION nothing() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$").await;
    for (i, (ty, a, b)) in keys.iter().enumerate() {
        for (t, key) in [("k", "id"), ("m", "id, z"), ("g", "id")] {
            run(&c, &format!("CREATE TABLE {t}{i} (id {ty}, z int DEFAULT 1, s text, n int, PRIMARY KEY ({key}))")).await;
            run(&c, &format!("INSERT INTO {t}{i} (id, s, n) VALUES ({a}, 'a', 1), ({b}, 'a', 1); GRANT SELECT, UPDATE, DELETE ON {t}{i} TO rk")).await;
            if t == "g" {
                run(&c, &format!("CREATE TRIGGER gt AFTER UPDATE OR DELETE ON g{i} FOR EACH ROW EXECUTE FUNCTION nothing()")).await;
            } else {
                run(&c, &format!("ALTER TABLE {t}{i} ENABLE ROW LEVEL SECURITY; CREATE POLICY p ON {t}{i} USING (s = 'a') WITH CHECK (s = 'a')")).await;
            }
        }
    }
    run(&c, "SET ROLE rk").await;
    for (i, (ty, ..)) in keys.iter().enumerate() {
        assert_eq!(rows(&c, &format!("UPDATE k{i} SET n = n + 1 RETURNING n")).await, "2 2", "{ty}");
        assert_eq!(rows(&c, &format!("UPDATE k{i} SET n = n + o.one FROM (SELECT 1 AS one) o WHERE o.one = 1 RETURNING n")).await, "3 3", "{ty}");
        // Beside a second key column, and by a DELETE that joins.
        assert_eq!(rows(&c, &format!("UPDATE m{i} SET n = n + o.one FROM (SELECT 1 AS one) o WHERE o.one = 1 RETURNING n")).await, "2 2", "{ty}");
        for t in ["k", "m"] {
            assert_eq!(rows(&c, &format!("DELETE FROM {t}{i} USING (SELECT 1 AS one) o WHERE o.one = 1 RETURNING s")).await, "a a", "{ty}");
            assert_eq!(rows(&c, &format!("SELECT count(*) FROM {t}{i}")).await, "0", "{ty}");
        }
        // The same path serves a row trigger, for any login.
        assert_eq!(rows(&c, &format!("UPDATE g{i} SET n = n + 1 RETURNING n")).await, "2 2", "{ty}");
        assert_eq!(rows(&c, &format!("DELETE FROM g{i} RETURNING s")).await, "a a", "{ty}");
    }
    let id = "01a29cb2-2774-7d82-bb9a-6c64601f34fe";
    run(&c, "RESET ROLE").await;
    run(&c, &format!("INSERT INTO k0 (id, s, n) VALUES ('{id}', 'a', 1); SET ROLE rk")).await;
    let list = vec![id.parse::<uuid::Uuid>().unwrap()];
    let row = c.query_one("UPDATE k0 SET n = n + 1 WHERE id = ANY($1::uuid[]) RETURNING n", &[&list]).await.expect("a bound list");
    assert_eq!(row.get::<_, i32>(0), 2);
}

/// A joined write asks a policy once for a batch, not once for every row of
/// it: more rows than a statement may hold subqueries, by a key of one
/// column or two; and a policy that reads the relation joined to.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_write_of_many_rows_is_held_to_its_policy() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE ROLE joiner LOGIN").await;
    run(&c, "CREATE TABLE o (id INT PRIMARY KEY, j INT); INSERT INTO o VALUES (1, 7), (2, 8)").await;
    for (table, key) in [("two", "a, b"), ("one", "a")] {
        run(&c, &format!("CREATE TABLE {table} (a INT, b INT, oid INT, n INT, PRIMARY KEY ({key}))")).await;
        run(&c, &format!("INSERT INTO {table} SELECT i, i, 1 + i % 2, 0 FROM generate_series(1, 400) AS i")).await;
        run(&c, &format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")).await;
        run(&c, &format!("CREATE POLICY p ON {table} USING (oid = 1)")).await;
        run(&c, &format!("GRANT ALL ON {table}, o TO joiner")).await;
        run(&c, "SET ROLE joiner").await;
        run(&c, &format!("UPDATE {table} SET n = o.j FROM o WHERE o.id = {table}.oid")).await;
        run(&c, &format!("DELETE FROM {table} AS x USING o WHERE o.id = x.oid AND x.a <= 300")).await;
        run(&c, "RESET ROLE").await;
        // The rows of the other owner are as they were.
        assert_eq!(rows(&c, &format!("SELECT oid, n, count(*) FROM {table} GROUP BY 1, 2 ORDER BY 1")).await, "1|7|50 2|0|200", "{table}");
    }

    // The policy's `o` is its own, not the row of `o` joined to.
    run(&c, "CREATE TABLE d (id INT PRIMARY KEY, g INT, j INT); INSERT INTO d VALUES (1, 1, 8), (2, 5, 8), (3, 2, 8)").await;
    run(&c, "ALTER TABLE d ENABLE ROW LEVEL SECURITY; GRANT ALL ON d TO joiner").await;
    run(&c, "CREATE POLICY p ON d USING (EXISTS (SELECT 1 FROM o WHERE o.id = g))").await;
    run(&c, "SET ROLE joiner").await;
    run(&c, "DELETE FROM d USING o WHERE o.j = d.j").await;
    run(&c, "RESET ROLE").await;
    assert_eq!(rows(&c, "SELECT id FROM d").await, "2");
}

/// A table with a trigger for another event is written under its policies as
/// one with no trigger is: the statement was held to them twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_trigger_for_another_event_changes_no_policy() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE ROLE other LOGIN; CREATE TABLE ks (k INT); INSERT INTO ks VALUES (1)").await;
    run(&c, "CREATE TABLE z (id INT PRIMARY KEY, g INT); INSERT INTO z VALUES (1, 1), (2, 2)").await;
    run(&c, "GRANT ALL ON z, ks TO other; ALTER TABLE z ENABLE ROW LEVEL SECURITY").await;
    run(&c, "CREATE POLICY s ON z FOR SELECT USING (true)").await;
    run(&c, "CREATE POLICY d ON z FOR DELETE USING (EXISTS (SELECT 1 FROM ks WHERE ks.k = g))").await;
    run(&c, "CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN OLD; END $$").await;
    let delete = "DELETE FROM z USING ks WHERE ks.k = z.g RETURNING z.id";
    for step in ["CREATE TRIGGER t BEFORE UPDATE ON z FOR EACH ROW EXECUTE FUNCTION f()", "DROP TRIGGER t ON z"] {
        run(&c, step).await;
        run(&c, "BEGIN").await;
        run(&c, "SET ROLE other").await;
        assert_eq!(rows(&c, delete).await, "1", "{step}");
        run(&c, "ROLLBACK").await;
        run(&c, "RESET ROLE").await;
    }
    // And one that does fire.
    run(&c, "CREATE TRIGGER t BEFORE DELETE ON z FOR EACH ROW EXECUTE FUNCTION f()").await;
    run(&c, "SET ROLE other").await;
    assert_eq!(rows(&c, delete).await, "1");
    run(&c, "RESET ROLE").await;
    assert_eq!(rows(&c, "SELECT id FROM z").await, "2");
}

/// Two relations under policies in a comma join, which was refused (42P01),
/// and a boolean column a policy reads that the new row leaves NULL.
#[tokio::test(flavor = "multi_thread")]
async fn a_comma_join_and_a_null_boolean_under_policies() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(&c, "CREATE ROLE comma LOGIN; CREATE TABLE free (id INT PRIMARY KEY); INSERT INTO free VALUES (1), (2)").await;
    for t in ["ta", "tb"] {
        run(&c, &format!("CREATE TABLE {t} (id INT PRIMARY KEY, x INT); INSERT INTO {t} VALUES (1, 1), (2, 2), (3, 1)")).await;
        run(&c, &format!("ALTER TABLE {t} ENABLE ROW LEVEL SECURITY; CREATE POLICY p ON {t} USING (x = 1)")).await;
    }
    run(&c, "CREATE TABLE r2 (id INT PRIMARY KEY, x INT, b BOOLEAN); INSERT INTO r2 VALUES (1, 1, NULL), (2, 2, NULL)").await;
    run(&c, "ALTER TABLE r2 ENABLE ROW LEVEL SECURITY; CREATE POLICY p ON r2 USING (x = 1 OR b) WITH CHECK (true)").await;
    run(&c, "GRANT ALL ON ta, tb, free, r2 TO comma; SET ROLE comma").await;
    for (sql, expected) in [
        ("SELECT a.id * 10 + b.id FROM ta a, tb b ORDER BY 1", "11 13 31 33"),
        ("SELECT a.id * 10 + b.id FROM ta a, tb b WHERE a.id = b.id ORDER BY 1", "11 33"),
        ("SELECT a.id * 10 + b.id FROM ta a, tb b WHERE b.id > 1 OR a.id = 1 ORDER BY 1", "11 13 33"),
        ("SELECT a.id * 10 + b.id FROM ta a, ta b WHERE b.id > 1 ORDER BY 1", "13 33"),
        ("SELECT a.id * 100 + b.id * 10 + f.id FROM ta a, tb b, free f WHERE f.id = a.id ORDER BY 1", "111 131"),
        ("SELECT f.id * 10 + b.id FROM free f, tb b WHERE f.id = 2 ORDER BY 1", "21 23"),
        ("SELECT count(*) FROM ta, tb", "4"),
        ("SELECT count(*) FROM ta WHERE EXISTS (SELECT 1 FROM tb, free WHERE tb.id = free.id AND tb.id = ta.id)", "1"),
        ("SELECT count(*) FROM ta WHERE NOT EXISTS (SELECT 1 FROM tb, free WHERE tb.id = free.id AND tb.id = ta.id)", "1"),
        ("SELECT id FROM ta WHERE id IN (SELECT tb.id FROM tb, free WHERE tb.id = free.id)", "1"),
        ("SELECT f.id * 10 + b.id FROM free f LEFT JOIN ta a ON a.id = f.id, tb b ORDER BY 1", "11 13 21 23"),
        ("WITH q AS (SELECT a.id * 10 + b.id AS n FROM ta a, tb b) SELECT n FROM q ORDER BY 1", "11 13 31 33"),
        ("SELECT f.id * 10 + a.id FROM free f, ta a JOIN tb b ON a.id = b.id ORDER BY 1", "11 13 21 23"),
        // An outer join before the first comma, and a list no policy is in.
        ("SELECT coalesce(g.id, 0) * 100 + a.id * 10 + f.id FROM free g RIGHT JOIN ta a ON a.id = g.id, free f ORDER BY 1", "31 32 111 112"),
        ("SELECT coalesce(g.id, 0) * 100 + coalesce(a.id, 0) * 10 + f.id FROM free g FULL JOIN ta a ON a.id = g.id, free f ORDER BY 1", "31 32 111 112 201 202"),
        ("SELECT q.id * 100 + g.id * 10 + h.id FROM (SELECT id FROM free) q, free g FULL JOIN free h ON h.id = g.id WHERE EXISTS (SELECT 1 FROM ta WHERE ta.id = q.id) ORDER BY 1", "111 122"),
        ("UPDATE r2 SET x = 1 WHERE id = 1 RETURNING id", "1"),
        ("INSERT INTO r2 VALUES (9, 1, NULL) RETURNING id", "9"),
        ("SELECT id FROM r2 ORDER BY 1", "1 9"),
    ] {
        assert_eq!(rows(&c, sql).await, expected, "{sql}");
    }
    // Not `(ta x tb) RIGHT JOIN free`, as it would be read.
    let refused = c.simple_query("SELECT a.id FROM ta a, tb b RIGHT JOIN free f ON f.id = b.id").await.expect_err("RIGHT JOIN");
    assert_eq!(refused.code().map(|code| code.code()), Some("0A000"));
}

/// An `UPDATE` whose value a subquery reads through the row it writes, and
/// one with `FROM`, by a login under row rules: 1.2.8 refused both ("missing
/// FROM-clause entry").
#[tokio::test(flavor = "multi_thread")]
async fn an_update_under_row_security_reads_its_row_in_a_subquery() {
    let server = TestServer::start().await.expect("server");
    let c = client(&server).await;
    run(
        &c,
        "CREATE ROLE rep_portal LOGIN;
         CREATE TABLE rep_parent (id bigint PRIMARY KEY, key text, tenant text);
         CREATE TABLE rep_child (id bigint PRIMARY KEY, parent text, tenant text);
         INSERT INTO rep_parent VALUES (1, 'p1', 'a');
         INSERT INTO rep_child VALUES (1, 'p1', NULL);
         GRANT SELECT, INSERT, UPDATE ON rep_parent, rep_child TO rep_portal;
         ALTER TABLE rep_parent ENABLE ROW LEVEL SECURITY;
         ALTER TABLE rep_child ENABLE ROW LEVEL SECURITY;
         CREATE POLICY pp ON rep_parent TO rep_portal USING (true) WITH CHECK (true);
         CREATE POLICY pc ON rep_child TO rep_portal USING (true) WITH CHECK (true);
         SET ROLE rep_portal",
    )
    .await;
    for update in [
        "UPDATE rep_child SET tenant = (SELECT p.tenant FROM rep_parent p WHERE p.key = rep_child.parent LIMIT 1) WHERE tenant IS NULL",
        "UPDATE rep_child c SET tenant = (SELECT p.tenant FROM rep_parent p WHERE p.key = c.parent LIMIT 1) WHERE c.tenant IS NULL",
        "UPDATE rep_child SET tenant = (SELECT p.tenant FROM rep_parent p WHERE p.key = 'p1' LIMIT 1) WHERE tenant IS NULL",
        "UPDATE rep_child c SET tenant = p.tenant FROM rep_parent p WHERE p.key = c.parent AND c.tenant IS NULL",
    ] {
        run(&c, "BEGIN").await;
        run(&c, update).await;
        assert_eq!(rows(&c, "SELECT * FROM rep_child").await, "1|p1|a", "{update}");
        run(&c, "ROLLBACK").await;
    }
}

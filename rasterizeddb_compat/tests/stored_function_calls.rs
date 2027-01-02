//! The calls of `CREATE FUNCTION` functions a table keeps: in a DEFAULT, a
//! CHECK, a generated column, an expression index.
//!
//! The function's body was put into the stored expression when the table was
//! declared. `CREATE OR REPLACE FUNCTION` then changed nothing for it, the
//! catalogue printed `__rdb_js('…', '<hex>')`, and after a restart a replaced
//! JavaScript body was refused and the table took no more writes. A DEFAULT
//! that failed stored 0 or '' and said nothing, and an ADD COLUMN whose
//! generated value failed for a row left the column behind.

use rasterizeddb_compat::TestServer;
use sqlx::{AssertSqlSafe, Executor, Row};

async fn rows(pool: &sqlx::PgPool, sql: &str) -> Vec<String> {
    let rows = sqlx::raw_sql(AssertSqlSafe(sql.to_string()))
        .fetch_all(pool)
        .await
        .unwrap_or_else(|e| panic!("`{sql}` should succeed: {e}"));
    rows.iter()
        .map(|row| {
            (0..row.len())
                .map(|i| row.try_get_unchecked::<Option<String>, _>(i).expect("text").unwrap_or_else(|| "NULL".into()))
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

async fn run(pool: &sqlx::PgPool, sql: &str) {
    pool.execute(sqlx::raw_sql(AssertSqlSafe(sql.to_string()))).await.unwrap_or_else(|e| panic!("`{sql}` should succeed: {e}"));
}

/// The SQLSTATE and message `sql` fails with.
async fn refused(pool: &sqlx::PgPool, sql: &str) -> (String, String) {
    let e = sqlx::raw_sql(AssertSqlSafe(sql.to_string())).fetch_all(pool).await.expect_err(sql);
    let db = e.as_database_error().unwrap_or_else(|| panic!("{sql}: not a server error: {e}"));
    // What depends on something is told in the DETAIL.
    let detail = db.try_downcast_ref::<sqlx::postgres::PgDatabaseError>().and_then(|e| e.detail());
    let message = detail.map_or_else(|| db.message().to_string(), |detail| format!("{}: {detail}", db.message()));
    (db.code().map(|c| c.to_string()).unwrap_or_default(), message)
}

/// This test binary as a worker: what the server inside it starts, as there
/// is no server executable here.
#[test]
fn js_worker_process() {
    rasterizeddb_core::core::js::worker_of_a_test();
}

/// Turns JavaScript on, its workers this binary ([`js_worker_process`]).
async fn enable_javascript(pool: &sqlx::PgPool) {
    rasterizeddb_core::core::js::use_program(
        std::env::current_exe().expect("this test binary"),
        ["js_worker_process", "--exact", "--nocapture", "--test-threads=1"].map(Into::into).to_vec(),
    );
    run(pool, "SET CONFIG js.enabled = on").await;
}

/// `js.enabled` is the process's: the tests that set it take turns.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const TABLE: &str = "CREATE TABLE s (id INT PRIMARY KEY, b INT, d INT DEFAULT base(), \
     g INT GENERATED ALWAYS AS (twice(b)) STORED, CONSTRAINT small CHECK (fits(b)))";

/// What the catalogue says of `s`: no body, and nothing internal.
async fn is_printed_as_written(pool: &sqlx::PgPool) {
    let printed = rows(
        pool,
        "SELECT pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d WHERE d.adrelid = 's'::regclass ORDER BY d.adnum",
    )
    .await
    .join(" ");
    assert!(printed.contains("base()") && printed.contains("twice(b)"), "{printed}");
    let check = rows(pool, "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'small'").await.join(" ");
    assert!(check.contains("fits(b)"), "{check}");
    let listed = rows(
        pool,
        "SELECT column_default, generation_expression FROM information_schema.columns WHERE table_name = 's' ORDER BY ordinal_position",
    )
    .await
    .join(" ");
    assert!(listed.contains("base()") && listed.contains("twice(b)"), "{listed}");
    for text in [printed, check, listed] {
        assert!(!text.contains("__rdb_"), "{text}");
    }
}

/// The three functions in `language`, their values `n` times what they were.
fn functions(language: &str, n: i32) -> String {
    let (base, twice, fits) = match language {
        "sql" => (format!("SELECT {}", 10 * n), format!("SELECT x * {}", 2 * n), format!("SELECT x < {}", 100 * n)),
        _ => (format!("return {}", 10 * n), format!("return x * {}", 2 * n), format!("return x < {}", 100 * n)),
    };
    format!(
        "CREATE OR REPLACE FUNCTION base() RETURNS int LANGUAGE {language} AS '{base}'; \
         CREATE OR REPLACE FUNCTION twice(x int) RETURNS int LANGUAGE {language} IMMUTABLE AS '{twice}'; \
         CREATE OR REPLACE FUNCTION fits(x int) RETURNS boolean LANGUAGE {language} AS '{fits}'"
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_function_is_the_one_a_table_calls() {
    let _turn = ONE_AT_A_TIME.lock().await;
    for language in ["sql", "javascript"] {
        let root = std::env::temp_dir().join(format!("stored_function_calls_{language}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let path = root.to_string_lossy().to_string();
        let server = TestServer::start_file_backed(&path).await.expect("server");
        let pool = server.connect_sqlx().await.expect("connect");
        enable_javascript(&pool).await;
        run(&pool, &functions(language, 1)).await;
        run(&pool, TABLE).await;
        run(&pool, "INSERT INTO s (id, b) VALUES (1, 50)").await;
        assert_eq!(rows(&pool, "SELECT d::text, g::text FROM s").await, ["10|100"], "{language}");
        assert_eq!(refused(&pool, "INSERT INTO s (id, b) VALUES (2, 150)").await.0, "23514");
        is_printed_as_written(&pool).await;

        run(&pool, &functions(language, 2)).await;
        run(&pool, "INSERT INTO s (id, b) VALUES (2, 150)").await;
        assert_eq!(rows(&pool, "SELECT d::text, g::text FROM s WHERE id = 2").await, ["20|600"], "{language}");
        // Replaced in a block, it is the block's own until it commits.
        run(
            &pool,
            &format!("BEGIN; {}; INSERT INTO s (id, b) VALUES (3, 250); ROLLBACK", functions(language, 3)),
        )
        .await;
        assert_eq!(refused(&pool, "INSERT INTO s (id, b) VALUES (3, 250)").await.0, "23514");
        run(&pool, &functions(language, 3)).await;

        pool.close().await;
        drop(server);
        let server = TestServer::start_file_backed(&path).await.expect("server again");
        let pool = server.connect_sqlx().await.expect("connect again");
        enable_javascript(&pool).await;
        run(&pool, "INSERT INTO s (id, b) VALUES (3, 250)").await;
        assert_eq!(rows(&pool, "SELECT d::text, g::text FROM s WHERE id = 3").await, ["30|1500"], "{language}");
        run(&pool, "UPDATE s SET b = 1 WHERE id = 3").await;
        assert_eq!(rows(&pool, "SELECT g::text FROM s WHERE id = 3").await, ["6"], "{language}");
        is_printed_as_written(&pool).await;

        // A table made like it, and a renamed column, follow.
        run(&pool, "CREATE TABLE s2 (LIKE s INCLUDING ALL); INSERT INTO s2 (id, b) VALUES (1, 2)").await;
        assert_eq!(rows(&pool, "SELECT d::text, g::text FROM s2").await, ["30|12"], "{language}");
        run(&pool, "ALTER TABLE s RENAME COLUMN b TO c").await;
        run(&pool, &functions(language, 1)).await;
        run(&pool, "INSERT INTO s (id, c) VALUES (4, 3)").await;
        assert_eq!(rows(&pool, "SELECT d::text, g::text FROM s WHERE id = 4").await, ["10|6"], "{language}");
        pool.close().await;
        drop(server);
        let _ = std::fs::remove_dir_all(&root);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_function_a_table_calls_is_not_dropped_or_renamed() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("connect");
    run(&pool, &functions("sql", 1)).await;
    run(&pool, TABLE).await;
    for function in ["base()", "twice(int)", "fits(int)"] {
        let (code, message) = refused(&pool, &format!("DROP FUNCTION {function}")).await;
        assert!(code == "2BP01" && message.contains("table s"), "{code}: {message}");
    }
    assert_eq!(refused(&pool, "ALTER FUNCTION base() RENAME TO base2").await.0, "0A000");
    // With the table gone first, in one block too.
    run(&pool, "BEGIN; DROP TABLE s; DROP FUNCTION base(); COMMIT").await;
    run(&pool, "DROP FUNCTION twice(int), fits(int)").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_default_that_fails_fails_the_statement() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("connect");
    enable_javascript(&pool).await;
    run(
        &pool,
        "CREATE FUNCTION boom() RETURNS int LANGUAGE javascript AS 'throw new Error(\"no value\")'; \
         CREATE FUNCTION nothing() RETURNS int LANGUAGE javascript AS 'return null'; \
         CREATE FUNCTION zero() RETURNS int LANGUAGE sql AS 'SELECT 0'; \
         CREATE TABLE src (id INT); INSERT INTO src VALUES (1), (2); \
         CREATE TABLE dj (id INT, a INT); CREATE TABLE ds (id INT, a INT); \
         CREATE TABLE dn (id INT, a INT DEFAULT nothing(), n INT NOT NULL DEFAULT 4)",
    )
    .await;
    // Declared, as in PostgreSQL, without being evaluated.
    run(&pool, "ALTER TABLE dj ALTER COLUMN a SET DEFAULT boom(); ALTER TABLE ds ALTER COLUMN a SET DEFAULT 1 / zero()").await;
    for (table, code) in [("dj", "38000"), ("ds", "22012")] {
        for sql in [
            format!("INSERT INTO {table} (id) VALUES (1)"),
            format!("INSERT INTO {table} (id) VALUES (1), (2)"),
            format!("INSERT INTO {table} VALUES (1, DEFAULT)"),
            format!("INSERT INTO {table} (id) SELECT id FROM src"),
        ] {
            let (found, message) = refused(&pool, &sql).await;
            assert_eq!(found, code, "{sql}: {message}");
        }
        let mut conn = pool.acquire().await.expect("connection");
        let mut copy = conn.copy_in_raw(&format!("COPY {table} (id) FROM STDIN")).await.expect("copy");
        let sent = copy.send("1\n2\n".as_bytes()).await.map(|_| ());
        let ended = match sent {
            Ok(()) => copy.finish().await.map(|_| ()),
            Err(e) => {
                drop(copy);
                Err(e)
            },
        };
        assert!(ended.is_err(), "COPY {table}");
        drop(conn);
        assert_eq!(rows(&pool, &format!("SELECT count(*)::text FROM {table}")).await, ["0"]);
        // A value given is taken.
        run(&pool, &format!("INSERT INTO {table} VALUES (3, 5)")).await;
    }
    // One that gives NULL stores NULL, not 0, and is refused where the
    // column takes none.
    run(&pool, "INSERT INTO dn (id) VALUES (1)").await;
    assert_eq!(rows(&pool, "SELECT a::text, n::text FROM dn").await, ["NULL|4"]);
    run(&pool, "ALTER TABLE dn ALTER COLUMN n SET DEFAULT nothing()").await;
    assert_eq!(refused(&pool, "INSERT INTO dn (id) VALUES (2)").await.0, "23502");
    // A column added with one leaves the table as it was.
    let (code, message) = refused(&pool, "ALTER TABLE src ADD COLUMN v INT DEFAULT boom()").await;
    assert_eq!(code, "38000", "{message}");
    assert_eq!(rows(&pool, "SELECT * FROM src ORDER BY 1").await.len(), 2);
    assert_eq!(refused(&pool, "SELECT v FROM src").await.0, "42703");
    run(&pool, "ALTER TABLE src ADD COLUMN w INT DEFAULT nothing()").await;
    assert_eq!(rows(&pool, "SELECT w::text FROM src").await, ["NULL", "NULL"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_generated_column_that_fails_is_not_added() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("connect");
    enable_javascript(&pool).await;
    run(
        &pool,
        "CREATE FUNCTION picky(x int) RETURNS int LANGUAGE javascript IMMUTABLE AS \
           'if (x === 13) throw new Error(\"no 13\"); return x * 2'; \
         CREATE TABLE tx (id INT PRIMARY KEY, b INT); INSERT INTO tx VALUES (1, 5), (2, 13), (3, NULL)",
    )
    .await;
    for expression in ["picky(b)", "100 / (b - 13)"] {
        let (_, message) = refused(&pool, &format!("ALTER TABLE tx ADD COLUMN g INT GENERATED ALWAYS AS ({expression}) STORED")).await;
        assert!(message.contains("\"g\""), "{message}");
        assert_eq!(refused(&pool, "SELECT g FROM tx").await.0, "42703", "{expression}");
        assert_eq!(rows(&pool, "SELECT id::text, b::text FROM tx ORDER BY id").await, ["1|5", "2|13", "3|NULL"]);
    }
    // And one that does not is there at once, for every row.
    run(&pool, "UPDATE tx SET b = 14 WHERE id = 2").await;
    run(&pool, "ALTER TABLE tx ADD COLUMN g INT GENERATED ALWAYS AS (100 / (b - 13)) STORED").await;
    assert_eq!(rows(&pool, "SELECT g::text FROM tx ORDER BY id").await, ["-12", "100", "NULL"]);
    run(
        &pool,
        "ALTER TABLE tx ADD COLUMN n NUMERIC(6,2) GENERATED ALWAYS AS (b / 3.0) STORED; \
         ALTER TABLE tx ADD COLUMN s TEXT GENERATED ALWAYS AS ('v' || b::text) STORED; \
         UPDATE tx SET b = 7 WHERE id = 3",
    )
    .await;
    assert_eq!(rows(&pool, "SELECT n::text, s FROM tx ORDER BY id").await, ["1.67|v5", "4.67|v14", "2.33|v7"]);
    let (code, _) =
        refused(&pool, "ALTER TABLE tx ADD COLUMN z INT GENERATED ALWAYS AS (NULLIF(b, 7)) STORED NOT NULL").await;
    assert_eq!(code, "23502");
    assert_eq!(refused(&pool, "SELECT z FROM tx").await.0, "42703");
}

/// The unique index on an expression that calls a function.
#[tokio::test(flavor = "multi_thread")]
async fn an_expression_index_calls_its_function() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("connect");
    run(
        &pool,
        "CREATE FUNCTION fold(x text) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT lower(x)'; \
         CREATE TABLE ix (id INT PRIMARY KEY, name TEXT); INSERT INTO ix VALUES (1, 'Ada'); \
         CREATE UNIQUE INDEX ix_fold ON ix (fold(name))",
    )
    .await;
    assert_eq!(refused(&pool, "INSERT INTO ix VALUES (2, 'ADA')").await.0, "23505");
    let printed = rows(&pool, "SELECT indexdef FROM pg_indexes WHERE indexname = 'ix_fold'").await.join("");
    assert!(printed.contains("fold(name)") && !printed.contains("lower("), "{printed}");
    assert_eq!(refused(&pool, "DROP FUNCTION fold(text)").await.0, "2BP01");
}

/// The internal call in a client's text: refused, and in a declaration, as a
/// dump of 1.2.9 writes it, the call of the function by its name.
#[tokio::test(flavor = "multi_thread")]
async fn the_internal_call_is_not_a_clients_to_write() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("connect");
    enable_javascript(&pool).await;
    run(&pool, "CREATE FUNCTION dbl(x int) RETURNS int LANGUAGE javascript AS 'return x * 2'").await;
    assert_eq!(rows(&pool, "SELECT dbl(2)::text").await, ["4"]);
    // The source of `dbl`, as the rewrite writes it: its name, its
    // parameters and its body.
    let hex: String = "dbl\nx\nreturn x * 2".bytes().map(|b| format!("{b:02x}")).collect();
    let call = format!("CAST((__rdb_js('ii:-', '{hex}', CAST((3) AS int))) AS int)");
    for sql in [
        format!("SELECT {call}"),
        format!("SELECT \"__rdb_js\"('ii:-', '{hex}', 3)"),
        format!("DO $$ BEGIN PERFORM {call}; END $$"),
        format!("DO $$ BEGIN EXECUTE 'SELECT __rdb' || '_js(''ii:-'', ''{hex}'', 3)'; END $$"),
        format!("CREATE FUNCTION sly() RETURNS int LANGUAGE sql AS $$ SELECT {call} $$"),
    ] {
        let (code, message) = refused(&pool, &sql).await;
        assert!(code == "42883" && message.contains("internal"), "{sql}: {code}: {message}");
    }
    run(&pool, &format!("CREATE TABLE od (id INT, v INT DEFAULT {call})")).await;
    run(&pool, "CREATE OR REPLACE FUNCTION dbl(x int) RETURNS int LANGUAGE javascript AS 'return x * 3'").await;
    run(&pool, "INSERT INTO od (id) VALUES (1)").await;
    assert_eq!(rows(&pool, "SELECT v::text FROM od").await, ["9"]);
}

/// Another session calls the old function until the new one is whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_function_is_there_while_it_is_replaced() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("connect");
    run(&pool, "CREATE FUNCTION v() RETURNS int LANGUAGE sql AS 'SELECT 1'").await;
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader = {
        let (pool, stop) = (server.connect_sqlx().await.expect("connect"), stop.clone());
        tokio::spawn(async move {
            let mut calls = 0;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let found = rows(&pool, "SELECT v()::text").await;
                assert!(found == ["1"] || found == ["2"], "{found:?}");
                calls += 1;
            }
            calls
        })
    };
    for n in 0..100 {
        run(&pool, &format!("CREATE OR REPLACE FUNCTION v() RETURNS int LANGUAGE sql AS 'SELECT {}'", 1 + n % 2)).await;
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(reader.await.expect("every call found the function") > 0);
}

/// A PL/pgSQL body that cannot be evaluated for each row is refused where a
/// table would keep its call, and the error says where and what to do.
/// PostgreSQL takes it; 1.2.9 kept the value it had when it was declared.
#[tokio::test(flavor = "multi_thread")]
async fn a_body_no_row_can_evaluate_is_refused_by_name() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("connect");
    let body = "DECLARE x int := 0; BEGIN FOR i IN 1..3 LOOP x := x + i; END LOOP; RETURN x; END";
    run(&pool, &format!("CREATE FUNCTION many() RETURNS int LANGUAGE plpgsql AS $$ {body} $$")).await;
    run(&pool, "CREATE TABLE here (id INT)").await;
    for (sql, place) in [
        ("CREATE TABLE m (id INT, \"V\" INT DEFAULT many())", "column \"V\""),
        ("CREATE TABLE m (id INT, CONSTRAINT big CHECK (id > many()))", "constraint \"big\""),
        ("ALTER TABLE here ADD COLUMN w INT DEFAULT many()", "column \"w\""),
    ] {
        let (code, message) = refused(&pool, sql).await;
        assert_eq!(code, "0A000", "{sql}: {message}");
        assert!(message.starts_with(&format!("{place} calls function many")), "{sql}: {message}");
        assert!(message.contains("LANGUAGE sql") && message.contains("BEFORE INSERT trigger"), "{sql}: {message}");
    }
}

/// A column only the call names, as an argument the body did not use when the
/// table was declared: the next body may use it. PostgreSQL 18's answers.
#[tokio::test(flavor = "multi_thread")]
async fn an_argument_the_body_did_not_use_counts() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("connect");
    run(
        &pool,
        "CREATE FUNCTION f(x int, y int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT x'; \
         CREATE FUNCTION fine(x int, y int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT x > 0'",
    )
    .await;
    run(
        &pool,
        "CREATE TABLE g (id INT PRIMARY KEY, a INT, b INT DEFAULT 7, c INT, \
         g INT GENERATED ALWAYS AS (f(a, b)) STORED, CONSTRAINT ok CHECK (fine(a, c)))",
    )
    .await;
    run(&pool, "INSERT INTO g (id, a, b) VALUES (1, 1, 1)").await;
    run(&pool, "CREATE OR REPLACE FUNCTION f(x int, y int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT x + y'").await;
    run(&pool, "UPDATE g SET b = 5 WHERE id = 1").await;
    run(&pool, "INSERT INTO g (id, a) VALUES (2, 1)").await;
    assert_eq!(rows(&pool, "SELECT id::text, g::text FROM g ORDER BY id").await, ["1|6", "2|8"]);

    let (code, message) = refused(&pool, "ALTER TABLE g DROP COLUMN b").await;
    assert_eq!(code, "2BP01", "{message}");
    assert!(message.contains("column g of table g depends on column b"), "{message}");
    assert_eq!(refused(&pool, "ALTER TABLE g ALTER COLUMN b TYPE BIGINT").await.0, "0A000");
    // A CHECK goes with a column it names, as every CHECK does.
    run(&pool, "ALTER TABLE g DROP COLUMN c").await;
    run(&pool, "CREATE OR REPLACE FUNCTION fine(x int, y int) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT y > 0'").await;
    run(&pool, "INSERT INTO g (id, a) VALUES (3, -1)").await;
    run(&pool, "ALTER TABLE g DROP COLUMN b CASCADE").await;
    run(&pool, "INSERT INTO g (id, a) VALUES (4, 4)").await;
    assert_eq!(rows(&pool, "SELECT * FROM g WHERE id = 4").await.len(), 1);
    assert_eq!(
        rows(&pool, "SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_name = 'g'").await,
        ["id,a"]
    );
}

/// An index over an expression goes with the column it reads; its hidden key
/// stayed, and the table took no more rows.
#[tokio::test(flavor = "multi_thread")]
async fn an_expression_index_goes_with_its_column() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("connect");
    run(&pool, "CREATE TABLE e (id INT PRIMARY KEY, v TEXT); CREATE UNIQUE INDEX e_v ON e (lower(v))").await;
    run(&pool, "INSERT INTO e VALUES (1, 'A')").await;
    assert_eq!(refused(&pool, "INSERT INTO e VALUES (2, 'a')").await.0, "23505");
    run(&pool, "ALTER TABLE e DROP COLUMN v").await;
    run(&pool, "INSERT INTO e VALUES (2)").await;
    assert_eq!(rows(&pool, "SELECT count(*)::text FROM e").await, ["2"]);

    // A DROP COLUMN that is refused leaves the index as it was; with CASCADE
    // an index over the column and the generated one goes once.
    run(&pool, "CREATE TABLE gx (id INT PRIMARY KEY, b TEXT, g TEXT GENERATED ALWAYS AS (b || 'x') STORED)").await;
    run(&pool, "CREATE UNIQUE INDEX gx_b ON gx (lower(b))").await;
    run(&pool, "CREATE INDEX gx_bg ON gx ((b || g))").await;
    run(&pool, "INSERT INTO gx (id, b) VALUES (1, 'a')").await;
    assert_eq!(refused(&pool, "ALTER TABLE gx DROP COLUMN b").await.0, "2BP01");
    assert_eq!(refused(&pool, "INSERT INTO gx (id, b) VALUES (2, 'A')").await.0, "23505");
    run(&pool, "ALTER TABLE gx DROP COLUMN b CASCADE").await;
    run(&pool, "INSERT INTO gx VALUES (2)").await;
    assert_eq!(rows(&pool, "SELECT id::text FROM gx ORDER BY id").await, ["1", "2"]);
}

/// `DROP FUNCTION` of the one of several that a table calls is refused, and
/// of one it does not call is not.
#[tokio::test(flavor = "multi_thread")]
async fn the_overload_a_table_calls_is_not_dropped() {
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("connect");
    run(
        &pool,
        "CREATE FUNCTION d(x int) RETURNS int LANGUAGE sql AS 'SELECT x'; \
         CREATE FUNCTION d(x int, y int) RETURNS int LANGUAGE sql AS 'SELECT x + y'; \
         CREATE TABLE o (id INT PRIMARY KEY, v INT DEFAULT d(1))",
    )
    .await;
    assert_eq!(refused(&pool, "DROP FUNCTION d(int)").await.0, "2BP01");
    run(&pool, "DROP FUNCTION d(int, int)").await;
    assert_eq!(refused(&pool, "DROP FUNCTION d(int)").await.0, "2BP01");
    run(&pool, "INSERT INTO o (id) VALUES (1)").await;
    assert_eq!(rows(&pool, "SELECT v::text FROM o").await, ["1"]);
}

/// `SET v = DEFAULT` asks a volatile default once for each row, as an
/// `INSERT` does.
#[tokio::test(flavor = "multi_thread")]
async fn an_update_to_a_volatile_default_draws_for_each_row() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let server = TestServer::start().await.expect("server");
    let pool = server.connect_sqlx().await.expect("connect");
    enable_javascript(&pool).await;
    run(&pool, "CREATE FUNCTION rnd() RETURNS double precision LANGUAGE javascript AS 'return Math.random()'").await;
    run(&pool, "CREATE TABLE r (id INT PRIMARY KEY, j DOUBLE PRECISION DEFAULT rnd(), s DOUBLE PRECISION DEFAULT random())").await;
    run(&pool, "INSERT INTO r VALUES (1, 0, 0), (2, 0, 0), (3, 0, 0)").await;
    run(&pool, "UPDATE r SET j = DEFAULT, s = DEFAULT").await;
    assert_eq!(rows(&pool, "SELECT count(DISTINCT j)::text, count(DISTINCT s)::text FROM r").await, ["3|3"]);
}

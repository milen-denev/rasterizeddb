//! Utility statements in PL/pgSQL bodies: `SET`, `LOCK TABLE`, `ANALYZE` and
//! the like were a syntax error there, and written in an `EXECUTE` some ran
//! that no function may hold (`VACUUM`, `SAVEPOINT`). Every answer here is
//! PostgreSQL 18's.

use rasterizeddb_compat::TestServer;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn joined(server: &TestServer) -> Client {
    let (client, conn) = tokio_postgres::connect(&server.url(), NoTls).await.expect("connect");
    tokio::spawn(conn);
    client
}

async fn started() -> (TestServer, Client) {
    let server = TestServer::start().await.expect("server");
    let client = joined(&server).await;
    for sql in [
        "CREATE TABLE s (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO s VALUES (1, 'one')",
        "CREATE TABLE said (what TEXT)",
        "CREATE MATERIALIZED VIEW mv AS SELECT id FROM s",
    ] {
        client.batch_execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    (server, client)
}

/// The rows of `sql`, or its error's code and message.
async fn ask(client: &Client, sql: &str) -> Vec<String> {
    match client.simple_query(sql).await {
        Ok(messages) => messages
            .iter()
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).unwrap_or("")).collect::<Vec<_>>().join("|")),
                _ => None,
            })
            .collect(),
        Err(e) => vec![e.as_db_error().map_or_else(|| format!("ERROR {e}"), |d| format!("{} {}", d.code().code(), d.message()))],
    }
}

/// The code alone.
async fn code(client: &Client, sql: &str) -> String {
    ask(client, sql).await.first().map_or("", String::as_str).split(' ').next().unwrap_or("").to_string()
}

async fn org(client: &Client) -> String {
    ask(client, "SELECT current_setting('app.org', true)").await.join(",")
}

fn block(statement: &str) -> String {
    format!("DO $$ BEGIN {statement}; END $$")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bodys_setting_is_its_transactions() {
    let (_server, client) = started().await;
    client.batch_execute("SET app.org = 'first'").await.expect("a setting");
    // Local to the transaction, not to the block.
    client.batch_execute("BEGIN").await.expect("begin");
    assert!(ask(&client, &block("SET LOCAL app.org = 'local'")).await.is_empty());
    assert_eq!(org(&client).await, "local");
    client.batch_execute("COMMIT").await.expect("commit");
    assert_eq!(org(&client).await, "first");
    // For the session, unless what set it fails.
    assert!(ask(&client, &block("SET app.org = 'kept'")).await.is_empty());
    assert_eq!(org(&client).await, "kept");
    assert_eq!(code(&client, &block("SET app.org = 'lost'; RAISE EXCEPTION 'x'")).await, "P0001");
    assert_eq!(org(&client).await, "kept");
    client
        .batch_execute("CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN SET app.org = 'lost'; RAISE EXCEPTION 'x'; END $$")
        .await
        .expect("a function");
    assert_eq!(code(&client, "SELECT f()").await, "P0001");
    assert_eq!(org(&client).await, "kept");
    let handled = "BEGIN SET app.org = 'lost'; RAISE EXCEPTION 'x'; EXCEPTION WHEN OTHERS THEN NULL; END";
    assert!(ask(&client, &block(handled)).await.is_empty());
    assert_eq!(org(&client).await, "kept");
    // A COMMIT in the block ends what was local, and makes the rest last.
    let commits = "SET LOCAL app.org = 'local'; COMMIT; INSERT INTO said VALUES (current_setting('app.org')); \
                   SET app.org = 'committed'; COMMIT; SET app.org = 'lost'; RAISE EXCEPTION 'x'";
    assert_eq!(code(&client, &block(commits)).await, "P0001");
    assert_eq!(ask(&client, "SELECT what FROM said").await, ["kept"]);
    assert_eq!(org(&client).await, "committed");
    // It reads no variables, and `RESET` and `EXECUTE` are the same.
    assert!(ask(&client, "DO $$ DECLARE v TEXT := 'a'; BEGIN SET app.org = v; END $$").await.is_empty());
    assert_eq!(org(&client).await, "v");
    assert!(ask(&client, &block("EXECUTE 'SET app.org = ''dynamic'''")).await.is_empty());
    assert_eq!(org(&client).await, "dynamic");
    let shown = "DO $$ DECLARE v TEXT; BEGIN SET LOCAL lock_timeout = '7s'; SHOW lock_timeout INTO v; INSERT INTO said VALUES (v); END $$";
    assert!(ask(&client, shown).await.is_empty());
    assert_eq!(ask(&client, "SELECT what FROM said WHERE what <> 'kept'").await, ["7s"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bodys_lock_is_held_to_the_transactions_end() {
    let (server, client) = started().await;
    let other = joined(&server).await;
    let probe = "BEGIN; LOCK TABLE s IN ACCESS SHARE MODE NOWAIT";
    for (begin, lock) in [
        ("BEGIN", "LOCK TABLE s IN ACCESS EXCLUSIVE MODE"),
        ("BEGIN", "EXECUTE 'LOCK TABLE s'"),
        ("BEGIN READ ONLY", "LOCK s"),
    ] {
        client.batch_execute(begin).await.expect("begin");
        assert!(ask(&client, &block(lock)).await.is_empty(), "{lock}");
        assert_eq!(code(&other, probe).await, "55P03", "{lock}");
        other.batch_execute("ROLLBACK").await.expect("rollback");
        client.batch_execute("COMMIT").await.expect("commit");
        assert!(ask(&other, probe).await.is_empty(), "{lock}");
        other.batch_execute("ROLLBACK").await.expect("rollback");
    }
    // A block of its own: to its end.
    assert!(ask(&client, &block("LOCK TABLE s; INSERT INTO s VALUES (2, 'two')")).await.is_empty());
    assert!(ask(&other, probe).await.is_empty());
    other.batch_execute("ROLLBACK").await.expect("rollback");
}

#[tokio::test(flavor = "multi_thread")]
async fn what_a_body_may_run() {
    let (_server, client) = started().await;
    for statement in [
        "RESET app.org", "RESET ALL", "SET search_path TO public", "ANALYZE s", "ANALYSE s", "REINDEX TABLE s", "DISCARD PLANS",
        "LISTEN c", "UNLISTEN c", "PREPARE q AS SELECT 1", "DEALLOCATE q", "SET TRANSACTION READ ONLY",
        "INSERT INTO s VALUES (5, 'five'); REFRESH MATERIALIZED VIEW mv",
    ] {
        assert_eq!(ask(&client, &block(statement)).await, Vec::<String>::new(), "{statement}");
    }
    assert_eq!(ask(&client, "SELECT count(*) FROM mv").await, ["2"]);
    // A trigger's body too.
    client
        .batch_execute(
            "CREATE FUNCTION tr() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN LOCK TABLE said IN SHARE MODE; SET LOCAL app.org = 't'; \
             NEW.v := current_setting('app.org'); RETURN NEW; END $$; \
             CREATE TRIGGER t BEFORE INSERT ON s FOR EACH ROW EXECUTE FUNCTION tr()",
        )
        .await
        .expect("a trigger");
    assert_eq!(ask(&client, "INSERT INTO s VALUES (6, 'six') RETURNING v").await, ["t"]);
    // Named as a statement is, a variable is still assigned.
    let assigned = "DO $$ DECLARE set INT; lock INT; reset INT; comment TEXT; BEGIN set := 1; lock = 2; reset:=3; comment := 'c'; \
                    INSERT INTO said VALUES (set || '-' || lock || '-' || reset || comment); END $$";
    assert!(ask(&client, assigned).await.is_empty());
    assert_eq!(ask(&client, "SELECT what FROM said").await, ["1-2-3c"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_a_body_may_not_run() {
    let (_server, client) = started().await;
    let function = |tag: &str| format!("25001 {tag} cannot be executed from a function");
    let unsupported = "0A000 unsupported transaction command in PL/pgSQL".to_string();
    let dynamic = "0A000 EXECUTE of transaction commands is not implemented".to_string();
    let copied = "0A000 cannot COPY to/from client in PL/pgSQL".to_string();
    let nowhere = "42601 query has no destination for result data".to_string();
    for (statement, answer) in [
        ("VACUUM s", function("VACUUM")),
        ("VACUUM (ANALYZE) s", function("VACUUM")),
        ("EXECUTE 'VACUUM s'", function("VACUUM")),
        ("REINDEX TABLE CONCURRENTLY s", function("REINDEX CONCURRENTLY")),
        ("REINDEX (CONCURRENTLY) TABLE s", function("REINDEX CONCURRENTLY")),
        ("REINDEX SCHEMA public", function("REINDEX SCHEMA")),
        ("DISCARD ALL", function("DISCARD ALL")),
        ("CLUSTER", function("CLUSTER")),
        ("EXECUTE 'DISCARD /*x*/ ALL'", function("DISCARD ALL")),
        ("CREATE DATABASE made", function("CREATE DATABASE")),
        ("EXECUTE 'DROP DATABASE made'", function("DROP DATABASE")),
        ("EXECUTE 'COPY /*x*/ s TO STDOUT'", copied.clone()),
        ("SAVEPOINT a", unsupported.clone()),
        ("RELEASE a", unsupported.clone()),
        ("START TRANSACTION", unsupported.clone()),
        ("ABORT", unsupported.clone()),
        ("EXECUTE 'SAVEPOINT a'", dynamic.clone()),
        ("EXECUTE 'BEGIN'", dynamic.clone()),
        ("EXECUTE 'COMMIT'", dynamic.clone()),
        ("EXECUTE 'ROLLBACK'", dynamic.clone()),
        ("COPY s TO STDOUT", copied.clone()),
        ("COPY s FROM STDIN", copied.clone()),
        ("EXECUTE 'COPY s FROM STDIN'", copied.clone()),
        ("SHOW lock_timeout", nowhere.clone()),
        ("EXPLAIN SELECT 1", nowhere.clone()),
        (
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "25001 SET TRANSACTION ISOLATION LEVEL must be called before any query".to_string(),
        ),
        ("SET TRANSACTION READ ONLY; INSERT INTO s VALUES (9, 'x')", "25006 cannot execute INSERT in a read-only transaction".to_string()),
    ] {
        // All or nothing: what came before the refusal goes with it.
        let whole = block(&format!("INSERT INTO said VALUES ('x'); {statement}"));
        assert_eq!(ask(&client, &whole).await, [answer], "{statement}");
        assert_eq!(ask(&client, "SELECT count(*) FROM said").await, ["0"], "{statement}");
    }
    // In a client's block that is what is said.
    client.batch_execute("BEGIN").await.expect("begin");
    assert_eq!(ask(&client, &block("VACUUM s")).await, ["25001 VACUUM cannot run inside a transaction block"]);
    client.batch_execute("ROLLBACK").await.expect("rollback");
    // A handler takes it by its code.
    let taken = "DO $$ BEGIN BEGIN VACUUM s; EXCEPTION WHEN active_sql_transaction THEN INSERT INTO said VALUES (SQLSTATE); END; END $$";
    assert!(ask(&client, taken).await.is_empty());
    assert_eq!(ask(&client, "SELECT what FROM said").await, ["25001"]);
    // Other conditions by name, and a class by its own.
    for (raised, name) in [("25006", "invalid_transaction_state"), ("54001", "statement_too_complex"), ("0A000", "feature_not_supported"), ("42702", "ambiguous_column")] {
        let caught = format!(
            "DO $$ BEGIN BEGIN RAISE EXCEPTION 'x' USING ERRCODE = '{raised}'; EXCEPTION WHEN {name} THEN NULL; END; END $$"
        );
        assert!(ask(&client, &caught).await.is_empty(), "{raised} {name}");
    }
    // A STABLE function runs none of them.
    for (n, (statement, tag)) in
        [("SET app.org = 'x'", "SET"), ("LOCK TABLE s", "LOCK TABLE"), ("ANALYZE s", "ANALYZE"), ("LISTEN c", "LISTEN")].into_iter().enumerate()
    {
        client
            .batch_execute(&format!("CREATE FUNCTION st{n}() RETURNS INT STABLE LANGUAGE plpgsql AS $$ BEGIN {statement}; RETURN 1; END $$"))
            .await
            .expect("a function");
        assert_eq!(
            ask(&client, &format!("SELECT st{n}()")).await,
            [format!("0A000 {tag} is not allowed in a non-volatile function")],
            "{statement}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_transaction_stays_read_only() {
    let (_server, client) = started().await;
    let query = "25001 transaction read-write mode must be set before any query";
    for writes in ["SET TRANSACTION READ WRITE", "SET transaction_read_only = off"] {
        client.batch_execute("BEGIN READ ONLY").await.expect("begin");
        assert_eq!(ask(&client, &block(writes)).await, [query], "{writes}");
        client.batch_execute("ROLLBACK; BEGIN READ ONLY; SELECT id FROM s").await.expect("begin");
        assert_eq!(ask(&client, writes).await, [query], "{writes}");
        // Before a query it may be.
        client.batch_execute("ROLLBACK; BEGIN READ ONLY").await.expect("begin");
        assert!(ask(&client, writes).await.is_empty(), "{writes}");
        client.batch_execute("ROLLBACK").await.expect("rollback");
    }
    client.batch_execute("BEGIN READ ONLY").await.expect("begin");
    assert_eq!(code(&client, &block("REFRESH MATERIALIZED VIEW mv")).await, "25006");
    client.batch_execute("ROLLBACK").await.expect("rollback");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_definers_body_keeps_its_role_and_its_caller_theirs() {
    let (_server, client) = started().await;
    for sql in [
        "CREATE ROLE alice",
        "CREATE ROLE bob",
        "GRANT bob TO alice",
        "CREATE FUNCTION sets() RETURNS TEXT SECURITY DEFINER LANGUAGE plpgsql AS $$ BEGIN SET app.org = 'd'; RETURN current_user; END $$",
        "CREATE FUNCTION takes() RETURNS INT SECURITY DEFINER LANGUAGE plpgsql AS $$ BEGIN SET ROLE bob; RETURN 1; END $$",
        "CREATE FUNCTION leaves() RETURNS INT SECURITY DEFINER LANGUAGE plpgsql AS $$ BEGIN EXECUTE 'RESET ROLE'; RETURN 1; END $$",
        "CREATE FUNCTION logs_in() RETURNS INT SECURITY DEFINER LANGUAGE plpgsql AS $$ BEGIN SET SESSION AUTHORIZATION bob; RETURN 1; END $$",
        "CREATE FUNCTION becomes() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN SET ROLE bob; RETURN 1; END $$",
        "SET ROLE alice",
    ] {
        client.batch_execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // The setting is kept, and the caller is who it was: it stayed the
    // function's owner.
    assert_ne!(ask(&client, "SELECT sets()").await, ["alice"]);
    assert_eq!(ask(&client, "SELECT current_user, current_setting('app.org')").await, ["alice|d"]);
    let refused = |name: &str| format!("42501 cannot set parameter \"{name}\" within security-definer function");
    assert_eq!(ask(&client, "SELECT takes()").await, [refused("role")]);
    assert_eq!(ask(&client, "SELECT leaves()").await, [refused("role")]);
    assert_eq!(ask(&client, "SELECT logs_in()").await, [refused("session_authorization")]);
    assert_eq!(ask(&client, "SELECT current_user").await, ["alice"]);
    // In an ordinary function the role is the caller's to change.
    assert_eq!(ask(&client, "SELECT becomes()").await, ["1"]);
    assert_eq!(ask(&client, "SELECT current_user").await, ["bob"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lock_needs_a_privilege_on_its_table() {
    let (_server, client) = started().await;
    for sql in ["CREATE ROLE alice", "CREATE TABLE reads (a INT)", "CREATE TABLE adds (a INT)", "CREATE TABLE writes (a INT)", "CREATE TABLE keeps (a INT)"] {
        client.batch_execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for sql in ["GRANT SELECT ON reads TO alice", "GRANT INSERT ON adds TO alice", "GRANT UPDATE ON writes TO alice", "GRANT MAINTAIN ON keeps TO alice", "SET ROLE alice"] {
        client.batch_execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let modes = ["ACCESS SHARE", "ROW SHARE", "ROW EXCLUSIVE", "SHARE", "ACCESS EXCLUSIVE"];
    for (table, may) in [("s", 0), ("reads", 1), ("adds", 3), ("writes", 5), ("keeps", 5)] {
        for (n, mode) in modes.into_iter().enumerate() {
            let lock = format!("LOCK TABLE {table} IN {mode} MODE");
            for sql in [lock.clone(), block(&lock), block(&format!("EXECUTE '{lock}'"))] {
                client.batch_execute("BEGIN").await.expect("begin");
                let expected = if n < may { Vec::new() } else { vec![format!("42501 permission denied for table {table}")] };
                assert_eq!(ask(&client, &sql).await, expected, "{sql}");
                client.batch_execute("ROLLBACK").await.expect("rollback");
            }
        }
    }
}

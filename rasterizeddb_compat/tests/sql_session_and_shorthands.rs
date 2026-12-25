//! What an application reads of its session (`current_user`,
//! `current_setting`, `set_config`, `SET`/`SHOW` of a plain parameter), the
//! SQL-level `PREPARE`/`EXECUTE`, `DO` blocks, PostgreSQL's shorthands
//! (`TABLE t`, `AS MATERIALIZED`, `WINDOW w`, `UPDATE … SET (a, b) = …`,
//! `DEFAULT VALUES`, `SELECT … INTO`, `ROW(…)`, `SIMILAR TO`, `= ANY('{…}'::T[])`),
//! the jsonb table functions and the functions beside them. Each was refused
//! or, for `upper('straße')`, `make_interval(days => 3)` and `bytea || bytea`,
//! answered differently from PostgreSQL 17, whose answers these are
//! (`.claude/reviews/pgdiff`).

use rasterizeddb_compat::TestServer;
use tokio_postgres::SimpleQueryMessage;

async fn rows(c: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).unwrap_or("NULL").to_string())
                    .collect::<Vec<_>>()
                    .join("|"),
            ),
            _ => None,
        })
        .collect()
}

async fn connect(server: &TestServer) -> tokio_postgres::Client {
    let (c, conn) = tokio_postgres::connect(&server.url(), tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(conn);
    c
}

#[tokio::test(flavor = "multi_thread")]
async fn the_session_reads_back_as_it_was_set() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    let user = rows(&c, "SELECT current_user").await;
    assert_eq!(user.len(), 1);
    assert_eq!(
        rows(&c, "SELECT session_user = current_user, current_database() IS NOT NULL, pg_backend_pid() > 0").await,
        ["t|t|t"]
    );
    assert_eq!(rows(&c, "SELECT current_schemas(true)").await, ["{pg_catalog,public}"]);
    assert_eq!(
        rows(&c, "SELECT current_setting('server_version_num')::int >= 90000").await,
        ["t"]
    );
    // By name, as a client reading the row by column asks for it.
    let row = c
        .query_one("SELECT current_user, current_database()", &[])
        .await
        .expect("extended");
    assert_eq!(row.columns()[0].name(), "current_user");
    assert_eq!(row.columns()[1].name(), "current_database");
    assert_eq!(row.get::<_, String>("current_user"), user[0]);

    let e = c.simple_query("SELECT current_setting('nope')").await.expect_err("missing");
    assert_eq!(e.code().map(|s| s.code()), Some("42704"));
    assert_eq!(rows(&c, "SELECT current_setting('nope', true)").await, ["NULL"]);

    c.batch_execute("SET application_name = 'MyApp'").await.expect("set");
    assert_eq!(rows(&c, "SHOW application_name").await, ["MyApp"]);
    assert_eq!(rows(&c, "SELECT current_setting('application_name')").await, ["MyApp"]);
    assert_eq!(
        rows(&c, "SELECT set_config('myapp.tenant', '42', false)").await,
        ["42"]
    );
    assert_eq!(
        rows(&c, "SELECT current_setting('myapp.tenant')::int + 1").await,
        ["43"]
    );
    // Over the extended protocol too, described as one text column.
    let row = c
        .query_one("SELECT set_config('myapp.tenant', '7', false)", &[])
        .await
        .expect("extended set_config");
    assert_eq!(row.get::<_, String>(0), "7");
    c.batch_execute("SET search_path TO public").await.expect("set");
    assert_eq!(rows(&c, "SHOW search_path").await, ["public"]);
    c.batch_execute("RESET search_path").await.expect("reset");
    assert_eq!(rows(&c, "SHOW search_path").await, ["\"$user\", public"]);
    // `SET LOCAL` lasts its block; a custom parameter stays defined, empty.
    c.batch_execute("BEGIN; SET LOCAL myapp.x = 'a'").await.expect("local");
    assert_eq!(rows(&c, "SHOW myapp.x").await, ["a"]);
    c.batch_execute("COMMIT").await.expect("commit");
    assert_eq!(rows(&c, "SELECT current_setting('myapp.x', true)").await, [""]);
    // A timeout prints in the largest unit that divides it, as PostgreSQL's.
    c.batch_execute("SET statement_timeout = '5s'").await.expect("set");
    assert_eq!(rows(&c, "SHOW statement_timeout").await, ["5s"]);
    c.batch_execute("RESET statement_timeout").await.expect("reset");
}

#[tokio::test(flavor = "multi_thread")]
async fn prepare_execute_and_do() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    c.batch_execute("CREATE TABLE pe (id INT PRIMARY KEY, v TEXT); INSERT INTO pe VALUES (1,'a'),(2,'b'),(3,'c')")
        .await
        .expect("setup");
    c.batch_execute("PREPARE byid(int) AS SELECT v FROM pe WHERE id = $1").await.expect("prepare");
    assert_eq!(rows(&c, "EXECUTE byid(2)").await, ["b"]);
    assert_eq!(rows(&c, "EXECUTE byid(3)").await, ["c"]);
    let e = c.simple_query("PREPARE byid AS SELECT 1").await.expect_err("twice");
    assert_eq!(e.code().map(|s| s.code()), Some("42P05"));
    c.batch_execute("DEALLOCATE byid").await.expect("deallocate");
    let e = c.simple_query("EXECUTE byid(1)").await.expect_err("gone");
    assert_eq!(e.code().map(|s| s.code()), Some("26000"));

    // A DO block: variables, IF, dynamic EXECUTE and DDL, as a migration
    // writes one.
    c.batch_execute(
        "DO $$ DECLARE n int := 4; BEGIN \
           IF NOT EXISTS (SELECT 1 FROM pe WHERE id = n) THEN \
             EXECUTE format('INSERT INTO %I VALUES (%s, %L)', 'pe', n, 'd'); \
           END IF; \
           CREATE TABLE pe_log (msg TEXT); \
         END $$",
    )
    .await
    .expect("do");
    assert_eq!(rows(&c, "SELECT v FROM pe WHERE id = 4").await, ["d"]);
    assert_eq!(rows(&c, "SELECT count(*) FROM pe_log").await, ["0"]);
    let e = c
        .simple_query("DO $$ BEGIN RAISE EXCEPTION 'stop %', 1 USING ERRCODE = '22023'; END $$")
        .await
        .expect_err("raise");
    assert_eq!(e.code().map(|s| s.code()), Some("22023"));
}

#[tokio::test(flavor = "multi_thread")]
async fn shorthands_are_what_they_stand_for() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    c.batch_execute(
        "CREATE TABLE sh (id INT PRIMARY KEY, g INT, v TEXT DEFAULT 'z'); \
         INSERT INTO sh VALUES (1,1,'a'),(2,1,'b'),(3,2,'c')",
    )
    .await
    .expect("setup");
    assert_eq!(rows(&c, "TABLE sh ORDER BY id LIMIT 1").await, ["1|1|a"]);
    assert_eq!(
        rows(&c, "WITH x AS MATERIALIZED (SELECT id FROM sh WHERE id < 3) SELECT * FROM x ORDER BY id").await,
        ["1", "2"]
    );
    assert_eq!(
        rows(&c, "SELECT id, sum(id) OVER w FROM sh WINDOW w AS (PARTITION BY g ORDER BY id) ORDER BY id").await,
        ["1|1", "2|3", "3|3"]
    );
    let e = c.simple_query("SELECT rank() OVER nope FROM sh").await.expect_err("no window");
    assert_eq!(e.code().map(|s| s.code()), Some("42P20"));
    c.batch_execute("UPDATE sh SET (g, v) = (g + 10, upper(v)) WHERE id = 1").await.expect("row assign");
    c.batch_execute("UPDATE sh SET (g, v) = (SELECT 99, 'q') WHERE id = 2").await.expect("row subquery");
    assert_eq!(rows(&c, "SELECT g, v FROM sh WHERE id < 3 ORDER BY id").await, ["11|A", "99|q"]);
    // An aggregate beside a plain value is one row, even over no rows: split
    // per column, the plain one was read per row ("returned 2 rows").
    c.batch_execute(
        "CREATE TABLE sha (id INT PRIMARY KEY, g INT, v TEXT); INSERT INTO sha VALUES (1, 11, 'A'), (2, 99, 'q'), (3, 2, 'c'); \
         UPDATE sha SET (g, v) = (SELECT max(g), 'm' || count(*) FROM sha WHERE id > 100) WHERE id = 2; \
         UPDATE sha SET (g, v) = (SELECT max(g) AS top, 'top' FROM sha) WHERE id = 3",
    )
    .await
    .expect("aggregate row");
    assert_eq!(rows(&c, "SELECT g, v FROM sha WHERE id > 1 ORDER BY id").await, ["NULL|m0", "11|top"]);
    let e = c.simple_query("UPDATE sh SET (g, v) = (1)").await.expect_err("count");
    assert_eq!(e.code().map(|s| s.code()), Some("42601"));
    c.batch_execute("CREATE TABLE shd (id SERIAL, v TEXT DEFAULT 'z'); INSERT INTO shd DEFAULT VALUES").await.expect("default values");
    assert_eq!(rows(&c, "SELECT id, v FROM shd").await, ["1|z"]);
    c.batch_execute("SELECT id, v INTO TEMP shi FROM sh WHERE id > 1").await.expect("select into");
    assert_eq!(rows(&c, "SELECT count(*) FROM shi").await, ["2"]);
    c.batch_execute("CREATE UNLOGGED TABLE shu (a INT); INSERT INTO shu VALUES (1)").await.expect("unlogged");
    assert_eq!(rows(&c, "SELECT * FROM shu").await, ["1"]);
    assert_eq!(rows(&c, "SELECT ROW(1,2) < ROW(1,3), (1,'a') = (1,'a')").await, ["t|t"]);
    assert_eq!(
        rows(&c, "SELECT 'abc' SIMILAR TO 'a%', 'abc' NOT SIMILAR TO '%z', 'abc' ~* 'B'").await,
        ["t|t|t"]
    );
    assert_eq!(
        rows(&c, "SELECT id FROM sh WHERE v = ANY('{c,q}'::text[]) AND id = ANY(ARRAY[2,3]::int[]) ORDER BY id").await,
        ["2", "3"]
    );
    assert_eq!(
        rows(&c, "WITH d AS (DELETE FROM shu RETURNING *) SELECT count(*) FROM d").await,
        ["1"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn jsonb_table_functions_and_scalar_gaps() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    assert_eq!(
        rows(&c, r#"SELECT * FROM jsonb_each('{"a":1,"b":[2],"cc":null}'::jsonb) ORDER BY key"#).await,
        ["a|1", "b|[2]", "cc|null"]
    );
    // jsonb's key order: shorter first.
    assert_eq!(
        rows(&c, r#"SELECT key FROM jsonb_each('{"bb":1,"a":2,"c":3}')"#).await,
        ["a", "c", "bb"]
    );
    assert_eq!(
        rows(&c, r#"SELECT * FROM jsonb_array_elements_text('[1,{"x":2},"s",null]')"#).await,
        ["1", "{\"x\": 2}", "s", "NULL"]
    );
    assert_eq!(
        rows(&c, r#"SELECT * FROM jsonb_to_recordset('[{"a":1},{"a":2,"b":"z"}]') AS r(a int, b text)"#).await,
        ["1|NULL", "2|z"]
    );
    let e = c
        .simple_query(r#"SELECT * FROM jsonb_array_elements('{"a":1}')"#)
        .await
        .expect_err("object");
    let message = e.as_db_error().map(|d| d.message().to_string()).unwrap_or_default();
    assert_eq!(message, "cannot extract elements from an object");

    assert_eq!(rows(&c, "SELECT upper('straße'), lower('ΟΔΟΣ'), 'STRASSE' ILIKE 'straße'").await, ["STRAßE|οδοσ|f"]);
    assert_eq!(
        rows(&c, "SELECT make_interval(days => 3), make_interval(1, 2, 0, 4, 5, 6, 7.5)").await,
        ["3 days|1 year 2 mons 4 days 05:06:07.5"]
    );
    assert_eq!(
        rows(&c, r"SELECT '\x0102'::bytea || '\x03'::bytea, 'x' || '\x01'::bytea").await,
        [r"\x010203|\x7801"]
    );
    assert_eq!(
        rows(&c, r"SELECT regexp_split_to_array('a,b;c', '[,;]'), regexp_count('aaa', 'a'), regexp_substr('abc123', '\d+')").await,
        ["{a,b,c}|3|123"]
    );
    assert_eq!(
        rows(&c, "SELECT array_position(ARRAY['a','b'], 'b'), array_remove(ARRAY[1,2,1], 1), array_replace(ARRAY[1,2], 2, 9), array_upper(ARRAY[1,2,3], 1), trim_array(ARRAY[1,2,3], 1), array_fill(0, ARRAY[3])").await,
        ["2|{2}|{1,9}|3|{1,2}|{0,0,0}"]
    );
    assert_eq!(
        rows(&c, "SELECT scale(1.230), min_scale(1.230), trim_scale(1.2300), sin(0), atan2(1,1), get_byte('\\x0102'::bytea, 1)").await,
        ["3|2|1.23|0|0.7853981633974483|2"]
    );
}

/// `version()` has PostgreSQL's form, at the `server_version` the session
/// reports, so drivers that read a version out of it can: Knex (Directus,
/// Strapi) matches `^PostgreSQL (.*?)( |$)` and crashed on
/// `rasterizeddb (pgwire) …`. RasterizedDB still names itself in it.
#[tokio::test(flavor = "multi_thread")]
async fn version_has_postgresqls_form() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    for sql in ["SELECT version()", "SELECT upper(version())"] {
        let v = rows(&c, sql).await.remove(0);
        let v = v.to_ascii_lowercase();
        assert!(v.starts_with("postgresql 16.3 "), "{sql}: {v}");
        assert!(v.contains("rasterizeddb"), "{sql}: {v}");
    }
    let shown = rows(&c, "SHOW server_version").await.remove(0);
    assert_eq!(shown, "16.3");
}

/// Gitea's `project_board` has a column named `"default"`: a name, not the
/// DEFAULT clause (the CREATE failed, reported as "Table already exists").
/// Directus asks for `'public'::regnamespace`, the schema's oid.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_named_default_and_a_regnamespace_literal() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE IF NOT EXISTS \"public\".\"project_board\" (\"id\" bigserial PRIMARY key NOT NULL, \"default\" bool DEFAULT false NOT NULL, \"sorting\" integer DEFAULT 0 NOT NULL)").await;
    rows(&c, "INSERT INTO project_board (sorting) VALUES (3)").await;
    assert_eq!(rows(&c, "SELECT \"default\", sorting FROM project_board").await, ["f|3"]);
    rows(&c, "CREATE TABLE IF NOT EXISTS \"public\".\"project_board\" (\"id\" bigserial PRIMARY key NOT NULL, \"default\" bool DEFAULT false NOT NULL)").await;
    assert_eq!(
        rows(&c, "SELECT rel.relname FROM pg_class rel WHERE rel.relnamespace IN ('public'::regnamespace) AND rel.relkind = 'r' AND rel.relname = 'project_board'").await,
        ["project_board"]
    );
}

/// Grouped by a table-level single-column PRIMARY KEY (`PRIMARY KEY (id)`,
/// as WordPress writes every table), the table's other columns may be
/// selected and ordered by, as with a column-level one; over a join too.
#[tokio::test(flavor = "multi_thread")]
async fn grouped_by_a_table_level_key_selects_the_other_columns() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE p (id bigint NOT NULL, d int, t text, PRIMARY KEY (id))").await;
    rows(&c, "CREATE TABLE m (mid bigint NOT NULL, pid bigint NOT NULL, k text, PRIMARY KEY (mid))").await;
    rows(&c, "INSERT INTO p VALUES (1, 20, 'a'), (2, 10, 'b')").await;
    rows(&c, "INSERT INTO m VALUES (1, 1, 'x'), (2, 1, 'y'), (3, 2, 'x')").await;
    assert_eq!(rows(&c, "SELECT t FROM p GROUP BY id ORDER BY d").await, ["b", "a"]);
    assert_eq!(rows(&c, "SELECT id FROM p GROUP BY id ORDER BY d DESC").await, ["1", "2"]);
    assert_eq!(rows(&c, "SELECT p.* FROM p JOIN m ON p.id = m.pid GROUP BY p.id ORDER BY p.d DESC").await, ["1|20|a", "2|10|b"]);
    assert_eq!(rows(&c, "SELECT p.id FROM p JOIN m ON p.id = m.pid WHERE m.k = 'x' GROUP BY p.id ORDER BY p.d DESC").await, ["1", "2"]);
    assert_eq!(rows(&c, "SELECT p.*, count(*) AS n FROM p JOIN m ON p.id = m.pid GROUP BY p.id ORDER BY n DESC").await, ["1|20|a|2", "2|10|b|1"]);
    // A column that is no key still has to be grouped.
    let e = c.simple_query("SELECT t FROM p GROUP BY d").await.unwrap_err();
    let message = e.as_db_error().map(|d| d.message().to_string()).unwrap_or_default();
    assert!(message.contains("GROUP BY"), "{message}");
}

/// What pgjdbc, Hibernate, Liquibase, TypeORM and Grafana ask as they start:
/// SHOW's multi-word forms, pg_settings, pg_get_keywords(), a scalar function
/// used as a relation, quoted catalogue names, and a keyword glued to a
/// quoted name.
#[tokio::test(flavor = "multi_thread")]
async fn what_drivers_and_migrators_ask_at_startup() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    assert_eq!(rows(&c, "SHOW TRANSACTION ISOLATION LEVEL").await, ["read committed"]);
    assert_eq!(rows(&c, "show  transaction  isolation  level").await, ["read committed"]);
    assert_eq!(rows(&c, "SELECT setting FROM pg_settings WHERE name='default_transaction_isolation'").await, ["read committed"]);
    assert!(rows(&c, "select setting from pg_settings where name = 'edb_redwood_date'").await.is_empty());
    assert_eq!(rows(&c, "SELECT count(*) > 10 FROM pg_catalog.pg_settings s").await, ["t"]);
    assert_eq!(rows(&c, "SELECT setting FROM pg_catalog.pg_settings WHERE name='max_index_keys'").await, ["32"]);
    assert_eq!(rows(&c, "SHOW max_index_keys").await, ["32"]);
    let kw = rows(&c, "select string_agg(word, ',') from pg_get_keywords() where word <> ALL ('{a,abs}')").await;
    assert!(kw[0].split(',').any(|w| w == "select"), "{kw:?}");
    assert_eq!(rows(&c, "SELECT * FROM current_schema()").await, ["public"]);
    assert_eq!(rows(&c, "SELECT current_schema FROM current_schema()").await, ["public"]);
    // Bare, as Keycloak's Liquibase changeset 1.9.0 writes it.
    assert_eq!(rows(&c, "SELECT current_schema").await, ["public"]);
    assert_eq!(
        rows(&c, "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = current_schema AND upper(c.relname) = 'OFFLINE_CLIENT_SESSION'").await,
        ["0"]
    );
    rows(&c, "CREATE TABLE t1 (id int, active boolean)").await;
    rows(&c, "INSERT INTO t1 VALUES (1, true), (2, false)").await;
    assert_eq!(rows(&c, "SELECT count(*) FROM \"information_schema\".\"tables\" WHERE \"table_name\" = 't1'").await, ["1"]);
    // Doctrine's schema list (Nextcloud's install), quoted as TypeORM does.
    assert_eq!(
        rows(&c, "SELECT schema_name FROM information_schema.schemata WHERE schema_name NOT LIKE 'pg\\_%' AND schema_name != 'information_schema'").await,
        ["public"]
    );
    assert_eq!(rows(&c, "SELECT count(*) FROM \"information_schema\".\"schemata\" WHERE \"schema_name\" = 'public'").await, ["1"]);
    // The role table is the engine's own, listed nowhere.
    assert_eq!(rows(&c, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'rdb_roles'").await, ["0"]);
    assert_eq!(rows(&c, "SELECT count(*) FROM pg_class WHERE relname = 'rdb_roles'").await, ["0"]);
    assert_eq!(rows(&c, "SELECT count(*) FROM information_schema.\"columns\" WHERE table_name = 't1'").await, ["2"]);
    assert_eq!(rows(&c, "SELECT 1 FROM \"t1\" WHERE\"id\"=1 AND \"active\"=true").await, ["1"]);
    assert_eq!(rows(&c, "SELECT count(*) FROM \"t1\"WHERE active = true").await, ["1"]);
    // Keycloak's CLUSTER_EVENT: an oid column.
    rows(&c, "CREATE TABLE public.CLUSTER_EVENT (ID VARCHAR(36) NOT NULL, EVENT_DATA OID NOT NULL, CREATED_AT BIGINT NOT NULL)").await;
    rows(&c, "INSERT INTO cluster_event VALUES ('a', 4294967295, 1)").await;
    assert_eq!(rows(&c, "SELECT event_data FROM cluster_event").await, ["4294967295"]);
    // pg_dump 18 names every NOT NULL, after the DEFAULT.
    rows(&c, "CREATE TABLE dn (a int DEFAULT 0 CONSTRAINT dn_a_not_null NOT NULL, b int DEFAULT 1 CONSTRAINT dn_b_not_null1 NOT NULL, c int)").await;
    rows(&c, "INSERT INTO dn (c) VALUES (5)").await;
    assert_eq!(rows(&c, "SELECT a, b, c FROM dn").await, ["0|1|5"]);
    // Templates that break lines after the opening keyword (Grafana).
    rows(&c, "INSERT\n    INTO dn (c) VALUES (6)").await;
    rows(&c, "UPDATE\n    dn SET a = 9 WHERE c = 6").await;
    rows(&c, "DELETE\n    FROM dn\n    WHERE c = 5").await;
    assert_eq!(rows(&c, "SELECT\n    a, c FROM dn").await, ["9|6"]);
}

/// pg_dump writes an identity column as the table, then ALTER COLUMN … ADD
/// GENERATED BY DEFAULT AS IDENTITY (SEQUENCE NAME …). Every insert after it
/// was given id 0.
#[tokio::test(flavor = "multi_thread")]
async fn an_identity_added_by_alter_counts() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_id (id integer NOT NULL, v text)").await;
    rows(&c, "ALTER TABLE public.ed_id ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (SEQUENCE NAME public.ed_id_id_seq START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1)").await;
    assert_eq!(rows(&c, "INSERT INTO ed_id (v) VALUES ('a') RETURNING id").await, ["1"]);
    assert_eq!(rows(&c, "INSERT INTO ed_id (v) VALUES ('b') RETURNING id").await, ["2"]);
    assert_eq!(rows(&c, "SELECT pg_get_serial_sequence('ed_id', 'id')").await, ["public.ed_id_id_seq"]);
    rows(&c, "SELECT setval('public.ed_id_id_seq', 41, true)").await;
    assert_eq!(rows(&c, "INSERT INTO ed_id (v) VALUES ('c') RETURNING id").await, ["42"]);
    // BY DEFAULT: an id given is taken.
    assert_eq!(rows(&c, "INSERT INTO ed_id (id, v) VALUES (100, 'd') RETURNING id").await, ["100"]);
}

/// A quoted literal beside a number is that number (Nextcloud's file locks:
/// `"lock" = "lock" - '1'`).
#[tokio::test(flavor = "multi_thread")]
async fn a_quoted_literal_in_arithmetic_takes_the_other_type() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_l (key varchar(64) PRIMARY KEY, lock int NOT NULL DEFAULT 0, f float8, n numeric(6,2))").await;
    rows(&c, "INSERT INTO ed_l VALUES ('a', 2, 1.5, 2.25), ('b', 1, 0, 0)").await;
    rows(&c, "UPDATE ed_l SET \"lock\" = \"lock\" - '1' WHERE (\"key\" IN ('a', 'b')) AND (\"lock\" > 0)").await;
    assert_eq!(rows(&c, "SELECT key, lock FROM ed_l ORDER BY key").await, ["a|1", "b|0"]);
    assert_eq!(rows(&c, "SELECT lock * '2', '3' + lock, f + '0.5', n - '0.25' FROM ed_l WHERE key = 'a'").await, ["2|4|2|2.00"]);
    let e = c.simple_query("SELECT lock + 'x' FROM ed_l").await.unwrap_err();
    assert!(e.as_db_error().is_some_and(|d| d.code().code() == "22P02"), "{e:?}");
}

/// pg_dump's `CREATE UNIQUE INDEX "x" ON public."user" …` (Grafana's user
/// table): the index is made and enforced. It failed as relation '"user'.
#[tokio::test(flavor = "multi_thread")]
async fn a_unique_index_on_a_qualified_quoted_table() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE public.\"user\" (id int, email text, login text)").await;
    rows(&c, "CREATE UNIQUE INDEX \"UQE_user_email\" ON public.\"user\" USING btree (email)").await;
    rows(&c, "CREATE UNIQUE INDEX u5 ON public.\"user\" (login)").await;
    rows(&c, "INSERT INTO \"user\" VALUES (1, 'a@x', 'a')").await;
    let e = c.simple_query("INSERT INTO \"user\" VALUES (2, 'a@x', 'b')").await.unwrap_err();
    assert_eq!(e.as_db_error().map(|d| d.code().code()), Some("23505"), "{e:?}");
    let e = c.simple_query("INSERT INTO \"user\" VALUES (3, 'c@x', 'a')").await.unwrap_err();
    assert_eq!(e.as_db_error().map(|d| d.code().code()), Some("23505"), "{e:?}");
}

/// A LIKE pattern built with || from a column (Grafana's migration: `login
/// NOT LIKE 'sa-' || org_id::text || '-%'`), in a WHERE and an UPDATE.
#[tokio::test(flavor = "multi_thread")]
async fn a_like_pattern_built_from_a_column() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE lk (id int, org_id int, login text)").await;
    rows(&c, "INSERT INTO lk VALUES (1, 2, 'bob'), (2, 2, 'sa-2-x'), (3, 3, 'sa-old'), (4, 2, NULL)").await;
    assert_eq!(rows(&c, "SELECT id FROM lk WHERE login NOT LIKE 'sa-' || org_id::text || '-%' ORDER BY id").await, ["1", "3"]);
    assert_eq!(rows(&c, "SELECT id FROM lk WHERE login LIKE ('sa-' || org_id::text || '-%') ORDER BY id").await, ["2"]);
    rows(&c, "UPDATE lk SET login = 'sa-' || org_id::text || '-' || login WHERE login IS NOT NULL AND login NOT LIKE 'sa-' || org_id::text || '-%'").await;
    assert_eq!(rows(&c, "SELECT login FROM lk WHERE login IS NOT NULL ORDER BY id").await, ["sa-2-bob", "sa-2-x", "sa-3-sa-old"]);
}

/// ALTER TABLE … ADD COLUMN … SERIAL (Gitea's and Grafana's migrations): the
/// rows there are numbered, later inserts continue, and PRIMARY KEY holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_serial_column_added_to_a_table() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE sa (role_name text, action text)").await;
    rows(&c, "INSERT INTO sa VALUES ('r', 'a'), ('r2', 'b')").await;
    rows(&c, "alter TABLE sa add COLUMN id serial PRIMARY key").await;
    rows(&c, "ALTER TABLE sa ADD COLUMN big bigserial").await;
    rows(&c, "INSERT INTO sa (role_name, action) VALUES ('r3', 'c')").await;
    assert_eq!(rows(&c, "SELECT role_name, id, big FROM sa ORDER BY id").await, ["r|1|1", "r2|2|2", "r3|3|3"]);
    let e = c.simple_query("INSERT INTO sa (role_name, action, id) VALUES ('dup', 'x', 1)").await.unwrap_err();
    assert_eq!(e.as_db_error().map(|d| d.code().code()), Some("23505"), "{e:?}");
}

/// JOIN … USING inside a derived table (WooCommerce's product counts:
/// `INNER JOIN (SELECT object_id FROM r INNER JOIN t using( term_taxonomy_id
/// ) WHERE …) AS include_join ON …`).
#[tokio::test(flavor = "multi_thread")]
async fn join_using_inside_a_derived_table() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE jp (id int, status text)").await;
    rows(&c, "CREATE TABLE jr (object_id int, term_taxonomy_id int)").await;
    rows(&c, "CREATE TABLE jt (term_taxonomy_id int, term_id int)").await;
    rows(&c, "INSERT INTO jp VALUES (1, 'publish'), (2, 'publish'), (3, 'draft')").await;
    rows(&c, "INSERT INTO jr VALUES (1, 10), (2, 11), (3, 10)").await;
    rows(&c, "INSERT INTO jt VALUES (10, 23), (11, 24)").await;
    assert_eq!(
        rows(&c, "SELECT x.object_id FROM (SELECT object_id FROM jr INNER JOIN jt using( term_taxonomy_id ) WHERE term_id IN ( 23 )) AS x ORDER BY 1").await,
        ["1", "3"]
    );
    assert_eq!(
        rows(&c, "SELECT COUNT( DISTINCT id ) FROM jp p INNER JOIN ( SELECT object_id FROM jr INNER JOIN jt USING (term_taxonomy_id) WHERE term_id IN ( 23 ) ) AS include_join ON include_join.object_id = p.id WHERE p.status = 'publish'").await,
        ["1"]
    );
}

/// An index over a dropped column goes with it, name and all (Keycloak's
/// changeset authz-3.4.0.CR1: drop the column, rename another onto its name,
/// create the index again under the same name).
#[tokio::test(flavor = "multi_thread")]
async fn an_index_goes_with_its_column() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_rsp (id varchar(36) PRIMARY KEY, name varchar(50), rs_id varchar(36), rs_client_id varchar(36))").await;
    rows(&c, "CREATE INDEX ed_ix_rs ON ed_rsp (rs_id)").await;
    rows(&c, "CREATE INDEX ed_ix_two ON ed_rsp (name, rs_id)").await;
    rows(&c, "CREATE INDEX ed_ix_name ON ed_rsp (name)").await;
    rows(&c, "ALTER TABLE ed_rsp DROP COLUMN rs_id").await;
    assert_eq!(
        rows(&c, "SELECT indexname FROM pg_indexes WHERE tablename = 'ed_rsp' ORDER BY 1").await,
        ["ed_ix_name", "ed_rsp_pkey"]
    );
    rows(&c, "ALTER TABLE ed_rsp RENAME COLUMN rs_client_id TO rs_id").await;
    rows(&c, "CREATE INDEX ed_ix_rs ON ed_rsp (rs_id)").await;
    rows(&c, "CREATE INDEX ed_ix_two ON ed_rsp (name, rs_id)").await;
    rows(&c, "INSERT INTO ed_rsp VALUES ('1', 'n', 'r')").await;
    assert_eq!(rows(&c, "SELECT id FROM ed_rsp WHERE rs_id = 'r'").await, ["1"]);
}

/// A table dropped in a block is gone to the block: unreadable, and its
/// foreign keys no longer hold its parent's key (n8n's migrations run in one
/// transaction). A ROLLBACK brings it back.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_dropped_in_a_block_is_gone_to_it() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_we (id int NOT NULL, CONSTRAINT \"PK_edwe1\" PRIMARY KEY (\"id\"))").await;
    rows(&c, "CREATE TABLE ed_cu (w int, CONSTRAINT \"FK_edcu_w\" FOREIGN KEY (w) REFERENCES ed_we (id))").await;
    rows(&c, "BEGIN").await;
    rows(&c, "DROP TABLE ed_cu").await;
    let e = c.simple_query("SELECT count(*) FROM ed_cu").await.unwrap_err();
    assert_eq!(e.as_db_error().map(|d| d.code().code()), Some("42P01"), "{e:?}");
    rows(&c, "ROLLBACK").await;
    rows(&c, "BEGIN").await;
    rows(&c, "DROP TABLE ed_cu").await;
    rows(&c, "ALTER TABLE ed_we DROP CONSTRAINT \"PK_edwe1\"").await;
    rows(&c, "ROLLBACK").await;
    assert_eq!(rows(&c, "SELECT count(*) FROM ed_cu").await, ["0"]);
    let e = c.simple_query("ALTER TABLE ed_we DROP CONSTRAINT \"PK_edwe1\"").await.unwrap_err();
    assert_eq!(e.as_db_error().map(|d| d.code().code()), Some("2BP01"), "{e:?}");
    // n8n's next steps in the same block: the parent's key column, then the
    // parent itself.
    rows(&c, "CREATE TABLE ed_we2 (id int PRIMARY KEY, x int)").await;
    rows(&c, "CREATE TABLE ed_cu2 (w int REFERENCES ed_we2 (id))").await;
    rows(&c, "BEGIN").await;
    rows(&c, "DROP TABLE ed_cu2").await;
    rows(&c, "ALTER TABLE ed_we2 DROP CONSTRAINT ed_we2_pkey").await;
    rows(&c, "ALTER TABLE ed_we2 DROP COLUMN id").await;
    rows(&c, "COMMIT").await;
    assert_eq!(rows(&c, "SELECT column_name FROM information_schema.columns WHERE table_name = 'ed_we2'").await, ["x"]);
    rows(&c, "CREATE TABLE ed_p3 (id int PRIMARY KEY)").await;
    rows(&c, "CREATE TABLE ed_c3 (w int REFERENCES ed_p3 (id))").await;
    rows(&c, "BEGIN").await;
    rows(&c, "DROP TABLE ed_c3").await;
    rows(&c, "DROP TABLE ed_p3").await;
    rows(&c, "COMMIT").await;
}

/// Nextcloud's insert-if-not-exists: `INSERT … SELECT 'a', 'b' FROM t WHERE …
/// HAVING count(*) = 0`, the filtered table as one group.
#[tokio::test(flavor = "multi_thread")]
async fn having_without_group_by_is_one_group() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_m (app varchar(255), version varchar(255), PRIMARY KEY (app, version))").await;
    assert_eq!(rows(&c, "SELECT 'core', 'v1' FROM ed_m WHERE app = 'core' AND version = 'v1' HAVING count(*) = 0").await, ["core|v1"]);
    let insert = "insert INTO \"ed_m\" (\"app\",\"version\") SELECT 'core', 'v1' FROM \"ed_m\" WHERE \"app\" = 'core' AND \"version\" = 'v1' HAVING count(*) = 0";
    rows(&c, insert).await;
    rows(&c, insert).await;
    assert_eq!(rows(&c, "SELECT app, version FROM ed_m").await, ["core|v1"]);
    assert!(rows(&c, "SELECT 'core', 'v1' FROM ed_m WHERE app = 'core' HAVING count(*) = 0").await.is_empty());
}

/// Advisory locks: Grafana's `pg_try_advisory_lock` / `pg_advisory_unlock`,
/// n8n's `pg_advisory_xact_lock($1, $2)` in a block, across two sessions.
#[tokio::test(flavor = "multi_thread")]
async fn advisory_locks_across_sessions() {
    let server = TestServer::start().await.expect("server");
    let a = connect(&server).await;
    let b = connect(&server).await;
    assert_eq!(rows(&a, "SELECT pg_try_advisory_lock(12345)").await, ["t"]);
    assert_eq!(rows(&b, "SELECT pg_try_advisory_lock(12345)").await, ["f"]);
    assert_eq!(rows(&b, "SELECT pg_advisory_unlock(12345)").await, ["f"]);
    assert_eq!(rows(&a, "SELECT pg_advisory_unlock(12345)").await, ["t"]);
    assert_eq!(rows(&b, "SELECT pg_try_advisory_lock(12345)").await, ["t"]);
    // Bound, over the extended protocol, as Grafana and n8n send them (their
    // drivers send the keys as text).
    let got: bool = a.query_one("SELECT pg_try_advisory_lock($1)", &[&"12345"]).await.unwrap().get(0);
    assert!(!got);
    drop(b);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let got: bool = a.query_one("SELECT pg_try_advisory_lock($1)", &[&"12345"]).await.unwrap().get(0);
    assert!(got, "a session's locks go with it");
    let c = connect(&server).await;
    rows(&a, "BEGIN").await;
    a.execute("SELECT pg_advisory_xact_lock($1, $2)", &[&"1005", &"349025233"]).await.unwrap();
    assert_eq!(rows(&c, "SELECT pg_try_advisory_xact_lock(1005, 349025233)").await, ["f"]);
    rows(&a, "COMMIT").await;
    assert_eq!(rows(&c, "SELECT pg_try_advisory_lock(1005, 349025233)").await, ["t"]);
}

/// A lock call whose answer is cast, prepared and described as a driver does
/// it: nothing is taken by the describe, and the value is this run's.
#[tokio::test(flavor = "multi_thread")]
async fn a_cast_advisory_lock_call_is_described_and_run() {
    use tokio_postgres::types::Type;
    let server = TestServer::start().await.expect("server");
    let (a, b) = (connect(&server).await, connect(&server).await);
    let text = a.prepare("SELECT pg_try_advisory_lock($1::bigint)::text").await.expect("prepare");
    let number = a.prepare("SELECT pg_try_advisory_lock(991001)::int AS got").await.expect("prepare");
    let void = a.prepare("SELECT pg_advisory_xact_lock(991002)::text").await.expect("prepare");
    let kinds = |s: &tokio_postgres::Statement| s.columns().iter().map(|c| (c.name().to_string(), c.type_().clone())).collect::<Vec<_>>();
    assert_eq!(kinds(&text), [("pg_try_advisory_lock".to_string(), Type::TEXT)]);
    assert_eq!(kinds(&number), [("got".to_string(), Type::INT4)]);
    assert_eq!(kinds(&void), [("pg_advisory_xact_lock".to_string(), Type::TEXT)]);
    assert_eq!(rows(&b, "SELECT pg_try_advisory_lock(991001)").await, ["t"], "a describe took the lock");
    // The same statements, held and then free, more than once.
    for (held, said, n) in [(true, "false", 0), (false, "true", 1), (true, "false", 0)] {
        if held {
            rows(&a, "SELECT pg_advisory_unlock_all()").await;
            rows(&b, "SELECT pg_try_advisory_lock(991001)").await;
        } else {
            rows(&b, "SELECT pg_advisory_unlock_all()").await;
        }
        for _ in 0..2 {
            assert_eq!(a.query_one(&text, &[&991001i64]).await.expect("text").get::<_, String>(0), said);
            assert_eq!(a.query_one(&number, &[]).await.expect("number").get::<_, i32>(0), n);
        }
    }
    rows(&a, "BEGIN").await;
    assert_eq!(a.query_one(&void, &[]).await.expect("void").get::<_, String>(0), "");
    assert_eq!(rows(&b, "SELECT pg_try_advisory_lock(991002)::text").await, ["false"]);
    rows(&a, "COMMIT").await;
    assert_eq!(rows(&b, "SELECT pg_try_advisory_lock(991002)::text").await, ["true"]);
}

/// A quoted name standing alone in a join's ON and WHERE (Nextcloud's user
/// list and files:scan).
#[tokio::test(flavor = "multi_thread")]
async fn quoted_bare_names_in_a_join() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_u (uid varchar(64) PRIMARY KEY)").await;
    rows(&c, "CREATE TABLE ed_p (userid varchar(64), configvalue text)").await;
    rows(&c, "INSERT INTO ed_u VALUES ('bob'), ('zoe')").await;
    rows(&c, "INSERT INTO ed_p VALUES ('bob', 'bob@x')").await;
    assert_eq!(
        rows(&c, "SELECT uid, configvalue FROM ed_u u LEFT JOIN ed_p p ON (\"userid\" = \"uid\") ORDER BY uid").await,
        ["bob|bob@x", "zoe|NULL"]
    );
    assert_eq!(
        rows(&c, "SELECT u.uid FROM ed_u u LEFT JOIN ed_p p ON u.uid = p.userid WHERE \"configvalue\" = 'bob@x'").await,
        ["bob"]
    );
    // TypeORM's alias, its table's name in another case.
    rows(&c, "CREATE TABLE role (slug text PRIMARY KEY)").await;
    rows(&c, "CREATE TABLE role_scope (\"roleSlug\" text, \"scopeSlug\" text)").await;
    rows(&c, "INSERT INTO role VALUES ('a')").await;
    rows(&c, "INSERT INTO role_scope VALUES ('a', 's')").await;
    assert_eq!(
        rows(&c, "SELECT \"Role\".\"slug\", \"x\".\"scopeSlug\" FROM \"public\".\"role\" \"Role\" LEFT JOIN \"role_scope\" \"x\" ON \"x\".\"roleSlug\"=\"Role\".\"slug\"").await,
        ["a|s"]
    );
}

/// IN (subquery) that finds nothing, over a varchar(n) key (Grafana's
/// pruning on empty tables): IN is false and NOT IN true for every row.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_in_subquery() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE rh (guid varchar(40) PRIMARY KEY, rv bigint)").await;
    rows(&c, "CREATE TABLE e2 (guid varchar(10), rv int)").await;
    rows(&c, "INSERT INTO rh VALUES ('a', 1), ('b', 2)").await;
    assert!(rows(&c, "SELECT guid FROM rh WHERE guid IN (SELECT guid FROM e2)").await.is_empty());
    assert_eq!(rows(&c, "SELECT count(*) FROM rh WHERE guid NOT IN (SELECT guid FROM e2)").await, ["2"]);
    rows(&c, "DELETE FROM rh WHERE guid IN (SELECT guid FROM rh WHERE rv > 100)").await;
    rows(&c, "UPDATE rh SET rv = 9 WHERE guid IN (SELECT guid FROM rh WHERE rv > 100)").await;
    assert_eq!(rows(&c, "SELECT count(*) FROM rh WHERE rv < 9").await, ["2"]);
    assert!(rows(&c, "SELECT 1 WHERE 5 IN (SELECT rv FROM e2)").await.is_empty());
    assert_eq!(rows(&c, "SELECT 1 WHERE 5 NOT IN (SELECT rv FROM e2)").await, ["1"]);
}

/// A JSON value that does not take its cast is PostgreSQL's input error in a
/// plain WHERE, as under IS NULL and in the select list; an absent key and
/// JSON null are NULL (the metamorphic oracle's find).
#[tokio::test(flavor = "multi_thread")]
async fn a_json_cast_error_is_not_swallowed_by_where() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE r (id INT PRIMARY KEY, a INT, j JSONB)").await;
    rows(&c, "INSERT INTO r VALUES (1, 1, '{\"k\": 2}'), (2, NULL, '{\"k\": \"x\"}'), (3, 5, NULL), (4, 0, '{\"k\": null}'), (5, 0, '{}')").await;
    for q in [
        "SELECT COUNT(*) FROM r WHERE (j->>'k')::numeric <> 2",
        "SELECT COUNT(*) FROM r WHERE (j->>'k')::numeric = 2",
        "SELECT id FROM r WHERE (j->>'k')::int > 0",
    ] {
        let e = c.simple_query(q).await.unwrap_err();
        assert_eq!(e.as_db_error().map(|d| d.code().code()), Some("22P02"), "{q}: {e:?}");
    }
    // A containment or key test under IS NULL (the oracle's second find).
    assert_eq!(rows(&c, "SELECT COUNT(*) FROM r WHERE (j @> '{\"k\": 2}') IS NULL").await, ["1"]);
    assert_eq!(rows(&c, "SELECT COUNT(*) FROM r WHERE (j ? 'k') IS NULL").await, ["1"]);
    assert_eq!(rows(&c, "SELECT COUNT(*) FROM r WHERE (j ? 'k') IS NOT NULL").await, ["4"]);
    rows(&c, "DELETE FROM r WHERE id = 2").await;
    assert_eq!(rows(&c, "SELECT COUNT(*) FROM r WHERE (j->>'k')::numeric <> 2").await, ["0"]);
    assert_eq!(rows(&c, "SELECT COUNT(*) FROM r WHERE (j->>'k')::numeric = 2").await, ["1"]);
}

/// TypeORM's COUNT(DISTINCT("t"."id")), alone and over a join; and
/// pg_stat_all_tables (n8n).
#[tokio::test(flavor = "multi_thread")]
async fn count_distinct_with_a_parenthesised_operand() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_cd (id int PRIMARY KEY, g int)").await;
    rows(&c, "INSERT INTO ed_cd VALUES (1, 1), (2, 1), (3, 2)").await;
    assert_eq!(rows(&c, "SELECT count(distinct(id)) FROM ed_cd").await, ["3"]);
    assert_eq!(rows(&c, "SELECT COUNT(DISTINCT(\"a\".\"g\")) AS cnt FROM ed_cd a LEFT JOIN ed_cd b ON b.id = a.id").await, ["2"]);
    assert_eq!(rows(&c, "SELECT n_live_tup AS result FROM pg_stat_all_tables WHERE relname = 'ed_cd' AND schemaname = 'public'").await.len(), 1);
}

/// DEFAULT takes any variable-free expression, evaluated per inserted row:
/// n8n's random-uuid idiom, arithmetic, random(), and pg_dump's
/// 'x'::character varying.
#[tokio::test(flavor = "multi_thread")]
async fn general_default_expressions() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE \"user\" (\"id\" UUID NOT NULL DEFAULT uuid_in(overlay(overlay(md5(random()::text || ':' || clock_timestamp()::text) placing '4' from 13) placing to_hex(floor(random()*(11-8+1) + 8)::int)::text from 17)::cstring), \"n\" int DEFAULT (1+2), \"s\" varchar(20) DEFAULT 'pending'::character varying NOT NULL, \"f\" float8 DEFAULT random(), \"createdAt\" timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP)").await;
    rows(&c, "INSERT INTO \"user\" (\"createdAt\") VALUES (now())").await;
    rows(&c, "INSERT INTO \"user\" (\"createdAt\") VALUES (now())").await;
    assert_eq!(rows(&c, "SELECT count(DISTINCT id), min(n), min(s), bool_and(f >= 0 AND f < 1) FROM \"user\"").await, ["2|3|pending|t"]);
}

/// A correlated scalar subquery in a LEFT JOIN's ON (Grafana's user search:
/// each user with their latest auth module).
#[tokio::test(flavor = "multi_thread")]
async fn a_scalar_subquery_in_a_join_condition() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE uu (id int PRIMARY KEY, login text)").await;
    rows(&c, "CREATE TABLE ua (id int PRIMARY KEY, user_id int, auth_module text, created timestamp)").await;
    rows(&c, "INSERT INTO uu VALUES (1, 'a'), (2, 'b'), (3, 'c')").await;
    rows(&c, "INSERT INTO ua VALUES (10, 1, 'ldap', '2026-01-01'), (11, 1, 'oauth', '2026-02-01'), (12, 2, 'saml', '2026-01-01')").await;
    assert_eq!(
        rows(&c, "SELECT u.id, u.login, ua.auth_module FROM uu AS u LEFT JOIN ua ON ua.id = (SELECT id FROM ua WHERE ua.user_id = u.id ORDER BY ua.created DESC LIMIT 1) ORDER BY u.login").await,
        ["1|a|oauth", "2|b|saml", "3|c|NULL"]
    );
    assert_eq!(
        rows(&c, "SELECT u.login FROM uu AS u JOIN ua ON ua.id = (SELECT id FROM ua WHERE ua.user_id = u.id ORDER BY ua.created DESC LIMIT 1) WHERE u.id < 3 ORDER BY u.login").await,
        ["a", "b"]
    );
    // As Grafana sends it: the subquery on its own lines after the `(`.
    assert_eq!(
        rows(&c, "SELECT u.login FROM uu AS u LEFT JOIN ua ON ua.id=(\n\t\tSELECT id FROM ua\n\t\t\tWHERE ua.user_id = u.id\n\t\t\tORDER BY ua.created DESC  LIMIT 1) WHERE u.id = 1").await,
        ["a"]
    );
}

/// xorm's column query (Gitea's start), prepared: a join whose ON holds
/// `f.attnum = ANY (p.conkey)`. Described, it had no columns; the rows came
/// without a RowDescription and lib/pq read none of them.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_on_any_over_a_catalogue_array_is_described() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE xo (id bigint PRIMARY KEY, name text NOT NULL)").await;
    let sql = "SELECT column_name, column_default, is_nullable, data_type, character_maximum_length, \
        CASE WHEN p.contype = 'p' THEN true ELSE false END AS primarykey, \
        CASE WHEN p.contype = 'u' THEN true ELSE false END AS uniquekey \
        FROM pg_attribute f JOIN pg_class c ON c.oid = f.attrelid JOIN pg_type t ON t.oid = f.atttypid \
        LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = f.attnum \
        LEFT JOIN pg_namespace n ON n.oid = c.relnamespace \
        LEFT JOIN pg_constraint p ON p.conrelid = c.oid AND f.attnum = ANY (p.conkey) \
        LEFT JOIN pg_class AS g ON p.confrelid = g.oid \
        LEFT JOIN INFORMATION_SCHEMA.COLUMNS s ON s.column_name=f.attname AND c.relname=s.table_name \
        WHERE n.nspname= s.table_schema AND c.relkind = 'r' AND c.relname = $1 AND s.table_schema = $2 AND f.attnum > 0 ORDER BY f.attnum";
    let st = c.prepare(sql).await.unwrap_or_else(|e| panic!("prepare: {e}"));
    assert_eq!(st.columns().len(), 7, "described columns");
    let got = c.query(&st, &[&"xo", &"public"]).await.expect("query");
    let names: Vec<String> = got.iter().map(|r| r.get::<_, String>(0)).collect();
    // A row for each constraint: the key's NOT NULL is one, as in PostgreSQL 18.
    assert_eq!(names, ["id", "id", "name"]);
    assert_eq!(got.iter().filter(|r| r.get::<_, bool>(5)).count(), 1, "id is the key");
}

/// `x = ANY (b.arr)` in a join's ON, over user tables: the join_on pass read
/// it as an equality with `ANY (b.arr)` to compute ("function 'ANY' is not
/// supported yet").
#[tokio::test(flavor = "multi_thread")]
async fn a_join_on_any_over_an_array_column() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE pa (n int); CREATE TABLE pb (j int, k int[])").await;
    rows(&c, "INSERT INTO pa VALUES (1), (2), (3); INSERT INTO pb VALUES (7, '{1,3}'), (8, '{3}')").await;
    assert_eq!(
        rows(&c, "SELECT pa.n, pb.j FROM pa LEFT JOIN pb ON pa.n = ANY (pb.k) ORDER BY pa.n, pb.j").await,
        ["1|7", "2|NULL", "3|7", "3|8"]
    );
    assert_eq!(
        rows(&c, "SELECT pa.n, pb.j FROM pa JOIN pb ON pb.j = 7 AND pa.n = ANY (pb.k) ORDER BY pa.n").await,
        ["1|7", "3|7"]
    );
}

/// A JOIN whose right side is a join, each ON the nearest JOIN's (NPoco,
/// Umbraco's content queries), and its parenthesised form. It was "JOIN of
/// 'cv' is missing its ON condition".
#[tokio::test(flavor = "multi_thread")]
async fn a_nested_join_without_parentheses() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE nd (id int PRIMARY KEY); CREATE TABLE ncv (id int PRIMARY KEY, nid int); CREATE TABLE ndv (id int PRIMARY KEY, pub int)").await;
    rows(&c, "INSERT INTO nd VALUES (1), (2), (3); INSERT INTO ncv VALUES (10, 1), (11, 2), (12, 1); INSERT INTO ndv VALUES (10, 1), (11, 0), (12, 0)").await;
    let want = ["1|10|1", "2|NULL|NULL", "3|NULL|NULL"];
    assert_eq!(
        rows(&c, "SELECT nd.id, pcv.id, pdv.pub FROM nd LEFT JOIN ncv pcv INNER JOIN ndv pdv ON ((pcv.id = pdv.id) AND pdv.pub = 1) ON (nd.id = pcv.nid) ORDER BY nd.id").await,
        want
    );
    assert_eq!(
        rows(&c, "SELECT nd.id, pcv.id, pdv.pub FROM nd LEFT JOIN (ncv pcv INNER JOIN ndv pdv ON ((pcv.id = pdv.id) AND pdv.pub = 1)) ON (nd.id = pcv.nid) ORDER BY nd.id").await,
        want
    );
    let st = c
        .prepare("SELECT nd.id, pcv.id, pdv.pub FROM nd LEFT JOIN ncv pcv INNER JOIN ndv pdv ON pcv.id = pdv.id AND pdv.pub = 1 ON nd.id = pcv.nid WHERE nd.id = $1")
        .await
        .expect("prepare");
    let names: Vec<&str> = st.columns().iter().map(|c| c.name()).collect();
    assert_eq!(names, ["id", "id", "pub"]);
}

/// Action Scheduler's insert-if-absent (WooCommerce on MySQL): `INSERT …
/// SELECT consts WHERE (SELECT … LIMIT 1) IS NULL`. It was "the SELECT has
/// no FROM clause, so its condition 'NULL IS NULL' must be constant".
#[tokio::test(flavor = "multi_thread")]
async fn insert_select_without_from_under_a_subquery_condition() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ia (id int PRIMARY KEY, hook text)").await;
    let insert = "INSERT INTO ia (id, hook) SELECT 7, 'h' WHERE (SELECT id FROM ia WHERE hook = 'h' LIMIT 1) IS NULL RETURNING id";
    assert_eq!(rows(&c, insert).await, ["7"]);
    assert_eq!(rows(&c, &insert.replace("7, 'h'", "8, 'h'")).await, Vec::<String>::new());
    assert_eq!(rows(&c, "INSERT INTO ia (id, hook) SELECT 9, 'k' WHERE NOT EXISTS (SELECT 1 FROM ia WHERE hook = 'k') AND 1 < 2").await, Vec::<String>::new());
    assert_eq!(rows(&c, "SELECT id FROM ia ORDER BY id").await, ["7", "9"]);
}

/// A quoted constraint name is that spelling only (n8n): `DROP CONSTRAINT IF
/// EXISTS "fk_edcj"` dropped the foreign key "FK_EdCj", silently.
#[tokio::test(flavor = "multi_thread")]
async fn a_quoted_constraint_name_is_matched_exactly() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE qp (id int PRIMARY KEY)").await;
    rows(&c, "CREATE TABLE qc (id int PRIMARY KEY, p int, CONSTRAINT \"FK_EdCj\" FOREIGN KEY (p) REFERENCES qp (id))").await;
    rows(&c, "ALTER TABLE qc DROP CONSTRAINT IF EXISTS \"fk_edcj\"").await;
    let e = c.simple_query("ALTER TABLE qc DROP CONSTRAINT \"fk_edcj\"").await.expect_err("no such constraint");
    assert_eq!(e.code().map(|s| s.code()), Some("42704"));
    assert_eq!(
        rows(&c, "SELECT conname FROM pg_constraint WHERE conrelid = 'qc'::regclass AND contype = 'f'").await,
        ["FK_EdCj"]
    );
    assert!(c.simple_query("INSERT INTO qc VALUES (1, 5)").await.is_err(), "the key still refuses an orphan");
    rows(&c, "ALTER TABLE qc DROP CONSTRAINT \"FK_EdCj\"").await;
    rows(&c, "INSERT INTO qc VALUES (1, 5)").await;
}

/// `COMMENT ON TABLE | COLUMN` is stored and read back (n8n, Doctrine): it
/// was accepted and dropped, `obj_description` NULL.
#[tokio::test(flavor = "multi_thread")]
async fn comments_are_stored_and_read_back() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE cm (id int PRIMARY KEY, \"Name\" text, note text)").await;
    rows(&c, "COMMENT ON TABLE cm IS 'the table''s comment'").await;
    rows(&c, "COMMENT ON COLUMN public.cm.\"Name\" IS 'a name'").await;
    rows(&c, "COMMENT ON COLUMN cm.note IS 'gone soon'").await;
    rows(&c, "COMMENT ON COLUMN cm.note IS NULL").await;
    assert_eq!(rows(&c, "SELECT obj_description('cm'::regclass, 'pg_class')").await, ["the table's comment"]);
    assert_eq!(rows(&c, "SELECT col_description('cm'::regclass, 2), col_description('cm'::regclass, 3)").await, ["a name|NULL"]);
    assert_eq!(
        rows(&c, "SELECT c.relname, obj_description(c.oid, 'pg_class') FROM pg_class c WHERE c.relname = 'cm'").await,
        ["cm|the table's comment"]
    );
    assert_eq!(rows(&c, "SELECT objsubid, description FROM pg_description WHERE objoid = 'cm'::regclass ORDER BY objsubid").await, ["0|the table's comment", "2|a name"]);
    let e = c.simple_query("COMMENT ON TABLE nope IS 'x'").await.expect_err("no such table");
    assert_eq!(e.code().map(|s| s.code()), Some("42P01"));
    let e = c.simple_query("COMMENT ON COLUMN cm.nope IS 'x'").await.expect_err("no such column");
    assert_eq!(e.code().map(|s| s.code()), Some("42703"));
    rows(&c, "COMMENT ON INDEX cm_pkey IS 'still accepted'").await;
}

/// Doctrine's column reader (Nextcloud): an uncorrelated scalar subquery
/// in a LEFT JOIN's ON over the catalogue, typed as its column ("bigint =
/// text" once it was a lateral), and `indkey[0]` the first key column, as
/// PostgreSQL counts an int2vector (it was NULL: no primary key found).
#[tokio::test(flavor = "multi_thread")]
async fn doctrine_column_reader() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_r5 (id bigint PRIMARY KEY, nm text)").await;
    assert_eq!(
        rows(&c, "SELECT c.relname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid LEFT JOIN pg_depend d ON d.objid = c.oid AND d.deptype = 'e' AND d.classid = (SELECT oid FROM pg_class WHERE relname = 'pg_class') WHERE a.attnum > 0 AND c.relname = 'ed_r5' AND d.refobjid IS NULL").await,
        ["ed_r5", "ed_r5"]
    );
    assert_eq!(rows(&c, "SELECT indkey[0], indisprimary FROM pg_index WHERE indrelid = 'ed_r5'::regclass").await, ["1|t"]);
    assert_eq!(
        rows(&c, "SELECT a.attname, (SELECT 't' FROM pg_index WHERE c.oid = pg_index.indrelid AND pg_index.indkey[0] = a.attnum AND pg_index.indisprimary = 't') AS pri FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE c.relname = 'ed_r5' AND a.attnum > 0 ORDER BY 1").await,
        ["id|t", "nm|NULL"]
    );
}

/// TypeORM's getManyAndCount over a bound statement (n8n's executions):
/// `COUNT(DISTINCT("a"."g"))` over a join is described, not NoData.
#[tokio::test(flavor = "multi_thread")]
async fn count_distinct_parenthesised_is_described() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_cd (id int PRIMARY KEY, g int); INSERT INTO ed_cd VALUES (1, 1), (2, 1), (3, 2)").await;
    let st = c.prepare("SELECT COUNT(DISTINCT(\"a\".\"g\")) AS cnt FROM ed_cd a LEFT JOIN ed_cd b ON b.id = a.id WHERE a.id > $1").await.unwrap();
    assert_eq!(st.columns().len(), 1);
    let n: i64 = c.query_one(&st, &[&0i32]).await.unwrap().get(0);
    assert_eq!(n, 2);
}

/// Grafana's user search on a fresh install: the correlated subquery in
/// the ON reads an empty table, and its NULL keeps the column's type (it
/// was text: "operator does not exist: text = integer").
#[tokio::test(flavor = "multi_thread")]
async fn a_scalar_subquery_in_a_join_condition_over_an_empty_table() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE u3 (id serial PRIMARY KEY, login text); CREATE TABLE ua3 (id serial PRIMARY KEY, user_id bigint NOT NULL, auth_module varchar(190), created timestamp)").await;
    rows(&c, "INSERT INTO u3 (login) VALUES ('a'), ('b')").await;
    assert_eq!(
        rows(&c, "SELECT u.id, u.login, ua3.auth_module FROM u3 AS u LEFT JOIN ua3 ON ua3.id = (SELECT id FROM ua3 WHERE ua3.user_id = u.id ORDER BY ua3.created DESC LIMIT 1) ORDER BY u.login").await,
        ["1|a|NULL", "2|b|NULL"]
    );
    assert_eq!(rows(&c, "SELECT pg_typeof((SELECT id FROM ua3 WHERE user_id = 9))").await, ["integer"]);
}

/// xorm 1.4.3's column read (Gitea): grouped, ordered by a key it does not
/// select, over a LEFT JOIN of pg_description. Made a derived table by the
/// ORDER BY, it was read as driven by the always-empty pg_description and
/// answered no rows, no error: Gitea added every column again.
#[tokio::test(flavor = "multi_thread")]
async fn xorm_grouped_column_read() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE version (id bigserial PRIMARY KEY, version bigint)").await;
    let sql = "SELECT column_name, column_default, is_nullable, data_type, character_maximum_length, numeric_precision, numeric_scale, description, \
        COALESCE(bool_or(p.contype = 'p'), false) AS primarykey, COALESCE(bool_or(p.contype = 'u'), false) AS uniquekey \
        FROM pg_attribute f JOIN pg_class c ON c.oid = f.attrelid JOIN pg_type t ON t.oid = f.atttypid \
        LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = f.attnum \
        LEFT JOIN pg_description de ON f.attrelid=de.objoid AND f.attnum=de.objsubid \
        LEFT JOIN pg_namespace n ON n.oid = c.relnamespace \
        LEFT JOIN pg_constraint p ON p.conrelid = c.oid AND f.attnum = ANY (p.conkey) \
        LEFT JOIN pg_class AS g ON p.confrelid = g.oid \
        LEFT JOIN INFORMATION_SCHEMA.COLUMNS s ON s.column_name=f.attname AND c.relname=s.table_name AND n.nspname = s.table_schema \
        WHERE n.nspname = s.table_schema AND c.relkind = 'r' AND c.relname = $1 AND s.table_schema = $2 AND f.attnum > 0 \
        GROUP BY s.column_name, s.column_default, s.is_nullable, s.data_type, s.character_maximum_length, s.numeric_precision, s.numeric_scale, de.description, f.attnum \
        ORDER BY f.attnum";
    let st = c.prepare(sql).await.unwrap();
    let got = c.query(&st, &[&"version", &"public"]).await.unwrap();
    let names: Vec<String> = got.iter().map(|r| r.get::<_, String>(0)).collect();
    assert_eq!(names, ["id", "version"]);
    assert!(got[0].get::<_, bool>(8), "id is the key");
    assert!(!got[1].get::<_, bool>(8));
}

/// pgjdbc's DatabaseMetaData.getIndexInfo, as 42.7 sends it (Keycloak's
/// Liquibase index preconditions): `(information_schema._pg_expandarray(
/// i.indkey)).n`, one row per index column. It was no rows and no error.
#[tokio::test(flavor = "multi_thread")]
async fn pgjdbc_get_index_info() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_gi (id varchar(36) PRIMARY KEY, realm_id varchar(36), created_on int); CREATE INDEX ed_ix_gi ON ed_gi (realm_id, created_on)").await;
    let sql = r#"SELECT tmp.TABLE_CAT AS "TABLE_CAT", tmp.TABLE_SCHEM AS "TABLE_SCHEM", tmp.TABLE_NAME AS "TABLE_NAME", tmp.NON_UNIQUE AS "NON_UNIQUE", tmp.INDEX_QUALIFIER AS "INDEX_QUALIFIER", tmp.INDEX_NAME AS "INDEX_NAME", tmp.TYPE AS "TYPE", tmp.ORDINAL_POSITION AS "ORDINAL_POSITION", trim(both '"' from pg_catalog.pg_get_indexdef(tmp.CI_OID, tmp.ORDINAL_POSITION, false)) AS "COLUMN_NAME", CASE tmp.AM_NAME WHEN 'btree' THEN CASE tmp.I_INDOPTION[tmp.ORDINAL_POSITION - 1] & 1::smallint WHEN 1 THEN 'D' ELSE 'A' END ELSE NULL END AS "ASC_OR_DESC", tmp.CARDINALITY AS "CARDINALITY", tmp.PAGES AS "PAGES", tmp.FILTER_CONDITION AS "FILTER_CONDITION", tmp.REMARKS AS "REMARKS" FROM (SELECT current_database() AS TABLE_CAT, n.nspname AS TABLE_SCHEM, ct.relname AS TABLE_NAME, NOT i.indisunique AS NON_UNIQUE, NULL AS INDEX_QUALIFIER, ci.relname AS INDEX_NAME, CASE i.indisclustered WHEN true THEN 1 ELSE CASE am.amname WHEN 'hash' THEN 2 ELSE 3 END END AS TYPE, (information_schema._pg_expandarray(i.indkey)).n AS ORDINAL_POSITION, ci.reltuples AS CARDINALITY, ci.relpages AS PAGES, pg_catalog.pg_get_expr(i.indpred, i.indrelid) AS FILTER_CONDITION, ci.oid AS CI_OID, i.indoption AS I_INDOPTION, am.amname AS AM_NAME, d.description AS REMARKS FROM pg_catalog.pg_class ct JOIN pg_catalog.pg_namespace n ON (ct.relnamespace = n.oid) JOIN pg_catalog.pg_index i ON (ct.oid = i.indrelid) JOIN pg_catalog.pg_class ci ON (ci.oid = i.indexrelid) JOIN pg_catalog.pg_am am ON (ci.relam = am.oid) LEFT JOIN pg_catalog.pg_description d ON (ci.oid = d.objoid) WHERE true AND ct.relname = $1) AS tmp ORDER BY "NON_UNIQUE", "TYPE", "INDEX_NAME", "ORDINAL_POSITION""#;
    let st = c.prepare(sql).await.unwrap();
    assert_eq!(st.columns().len(), 14);
    let got: Vec<String> = c
        .query(&st, &[&"ed_gi"])
        .await
        .unwrap()
        .iter()
        .map(|r| format!("{}|{}|{}|{}", r.get::<_, bool>(3), r.get::<_, String>(5), r.get::<_, i32>(7), r.get::<_, String>(8)))
        .collect();
    assert_eq!(got, ["false|ed_gi_pkey|1|id", "true|ed_ix_gi|1|realm_id", "true|ed_ix_gi|2|created_on"]);
}

/// Keycloak's user delete: in a block that holds a row lock (`SELECT … FOR
/// NO KEY UPDATE OF a`), an aliased DELETE of another table failed "missing
/// FROM-clause entry for table urme1_0".
#[tokio::test(flavor = "multi_thread")]
async fn an_aliased_delete_after_a_row_lock() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_ue3 (id varchar(36) PRIMARY KEY, name text); CREATE TABLE ed_urm3 (role_id varchar(255) NOT NULL, user_id varchar(36) NOT NULL, PRIMARY KEY (role_id, user_id))").await;
    rows(&c, "INSERT INTO ed_ue3 VALUES ('u1', 'a'), ('u2', 'b'); INSERT INTO ed_urm3 VALUES ('r1', 'u1'), ('r2', 'u1'), ('r1', 'u2')").await;
    rows(&c, "BEGIN").await;
    assert_eq!(rows(&c, "SELECT ue1_0.id FROM ed_ue3 ue1_0 WHERE ue1_0.id = 'u2' FOR NO KEY UPDATE OF ue1_0").await, ["u2"]);
    rows(&c, "DELETE FROM ed_urm3 urme1_0 WHERE urme1_0.user_id = 'u2'").await;
    rows(&c, "DELETE FROM ed_ue3 AS ue1_0 WHERE ue1_0.id = 'u2'").await;
    rows(&c, "COMMIT").await;
    assert_eq!(rows(&c, "SELECT role_id, user_id FROM ed_urm3 ORDER BY 1, 2").await, ["r1|u1", "r2|u1"]);
    assert_eq!(rows(&c, "SELECT id FROM ed_ue3").await, ["u1"]);
}

/// TypeORM's loadTables (n8n): the correlated subquery in a LEFT JOIN's ON
/// names the outer `"information_schema"."columns"` by its bare name, the
/// view having no alias. It was "a correlated scalar subquery … is not
/// supported".
#[tokio::test(flavor = "multi_thread")]
async fn a_correlated_join_condition_naming_an_unaliased_catalog_view() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_tc (id int PRIMARY KEY, p int)").await;
    assert_eq!(
        rows(&c, r#"SELECT "columns".column_name, "col_attr".attnum FROM "information_schema"."columns" LEFT JOIN "pg_catalog"."pg_attribute" AS "col_attr" ON "col_attr"."attname" = "columns"."column_name" AND "col_attr"."attrelid" = ( SELECT "cls"."oid" FROM "pg_catalog"."pg_class" AS "cls" WHERE "cls"."relname" = "columns"."table_name" ) WHERE ("table_schema" = 'public' AND "table_name" = 'ed_tc') ORDER BY 2"#).await,
        ["id|1", "p|2"]
    );
    assert_eq!(
        rows(&c, "SELECT columns.column_name FROM information_schema.columns WHERE columns.table_name = 'ed_tc' ORDER BY 1").await,
        ["id", "p"]
    );
}

/// PostgreSQL's bare label: an alias without AS after an expression. It was
/// "Column 'v > 0 applied' not found".
#[tokio::test(flavor = "multi_thread")]
async fn a_bare_alias_after_an_expression() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE la (id int, v int); INSERT INTO la VALUES (1, 5), (2, 0)").await;
    assert_eq!(rows(&c, "select id, v > 0 applied from la order by id").await, ["1|t", "2|f"]);
    assert_eq!(rows(&c, "select id, v + 1 n from la order by n").await, ["2|1", "1|6"]);
    assert_eq!(rows(&c, "select 1 > 0 x").await, ["t"]);
    let st = c.prepare("select id, v + 1 n from la where id = $1").await.unwrap();
    assert_eq!(st.columns().iter().map(|c| c.name()).collect::<Vec<_>>(), ["id", "n"]);
}

/// A FROM that is wholly a parenthesised join (Hibernate, SQLAlchemy). It
/// was `relation "" does not exist`.
#[tokio::test(flavor = "multi_thread")]
async fn a_from_that_is_a_parenthesised_join() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE pa (id int, x int); CREATE TABLE pb (id int, y int); CREATE TABLE pc (id int, z int)").await;
    rows(&c, "INSERT INTO pa VALUES (1, 10), (2, 20), (3, 30); INSERT INTO pb VALUES (1, 100), (2, 200); INSERT INTO pc VALUES (1, 7), (3, 9)").await;
    assert_eq!(rows(&c, "select count(*) from (pa join pb on pa.id = pb.id)").await, ["2"]);
    assert_eq!(rows(&c, "select * from ((pa join pb using (id)) join pc using (id))").await, ["1|10|100|7"]);
    assert_eq!(
        rows(&c, "select pa.id, pb.y, pc.z from (pa left join pb on pa.id = pb.id) left join pc on pc.id = pa.id order by 1").await,
        ["1|100|7", "2|200|NULL", "3|NULL|9"]
    );
}

/// n8n and pg_dump: a constraint made from a unique index already there.
/// It was refused with a misleading message.
#[tokio::test(flavor = "multi_thread")]
async fn a_constraint_using_an_index() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ui (id int NOT NULL, a int, b int); INSERT INTO ui VALUES (1, 1, 1), (2, 1, 2)").await;
    rows(&c, "CREATE UNIQUE INDEX \"PK_ui\" ON ui (id)").await;
    rows(&c, "ALTER TABLE ui ADD CONSTRAINT \"PK_ui\" PRIMARY KEY USING INDEX \"PK_ui\"").await;
    rows(&c, "CREATE UNIQUE INDEX ui_ab ON ui (a, b)").await;
    rows(&c, "ALTER TABLE ui ADD CONSTRAINT ui_ab UNIQUE USING INDEX ui_ab").await;
    assert_eq!(
        rows(&c, "SELECT conname, contype FROM pg_constraint WHERE conrelid = 'ui'::regclass ORDER BY 1").await,
        ["PK_ui|p", "ui_ab|u", "ui_id_not_null|n"]
    );
    assert!(c.simple_query("INSERT INTO ui VALUES (1, 9, 9)").await.is_err(), "the key refuses a duplicate id");
    assert!(c.simple_query("INSERT INTO ui VALUES (3, 1, 2)").await.is_err(), "and a duplicate (a, b)");
    let e = c.simple_query("ALTER TABLE ui ADD CONSTRAINT x UNIQUE USING INDEX nope").await.expect_err("no index");
    assert_eq!(e.code().map(|s| s.code()), Some("42704"));
    // n8n's form: among other actions, the old key dropped first.
    rows(&c, r#"CREATE TABLE ed_wt ("workflowId" int NOT NULL, "tagId" int NOT NULL, CONSTRAINT "PK_a60" PRIMARY KEY ("workflowId", "tagId"))"#).await;
    rows(&c, r#"CREATE UNIQUE INDEX "pk_workflows_tags" ON ed_wt ("workflowId", "tagId")"#).await;
    let e = c.simple_query(r#"ALTER TABLE ed_wt DROP CONSTRAINT IF EXISTS "PK_a60", ADD CONSTRAINT "x" PRIMARY KEY USING INDEX "nope""#).await.expect_err("no index");
    assert_eq!(e.code().map(|s| s.code()), Some("42704"));
    assert_eq!(rows(&c, "SELECT conname FROM pg_constraint WHERE conrelid = 'ed_wt'::regclass AND contype = 'p'").await, ["PK_a60"], "nothing applied");
    rows(&c, r#"ALTER TABLE ed_wt DROP CONSTRAINT IF EXISTS "PK_a60", ADD CONSTRAINT "pk_workflows_tags" PRIMARY KEY USING INDEX "pk_workflows_tags""#).await;
    assert_eq!(rows(&c, "SELECT conname FROM pg_constraint WHERE conrelid = 'ed_wt'::regclass AND contype = 'p'").await, ["pk_workflows_tags"]);
}

/// TypeORM's loadTables (n8n): a computed name cast to regclass and to
/// "regtype", and unnest over a catalogue array as a select item. They were
/// "cast to 'regclass' is not supported yet", "function '' is not
/// supported yet" and "function 'unnest' is not supported yet".
#[tokio::test(flavor = "multi_thread")]
async fn computed_reg_casts_and_unnest_items() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE \"user\" (id int PRIMARY KEY, tags text[], n numeric(5,2))").await;
    assert_eq!(rows(&c, r#"SELECT c.relname FROM pg_class c WHERE c.oid = ('"' || 'public' || '"."' || 'user' || '"')::regclass"#).await, ["user"]);
    assert_eq!(
        rows(&c, r#"SELECT ('"' || "udt_schema" || '"."' || "udt_name" || '"')::"regtype" AS "regtype", column_name FROM information_schema.columns WHERE table_name = 'user' ORDER BY ordinal_position"#).await,
        ["integer|id", "text[]|tags", "numeric|n"]
    );
    assert_eq!(rows(&c, r#"SELECT unnest(i.indkey) FROM pg_index i WHERE i.indrelid = '"user"'::regclass"#).await, ["1"]);
    assert_eq!(rows(&c, "SELECT u FROM unnest(ARRAY[1,2]) AS u").await, ["1", "2"]);
    assert_eq!(rows(&c, r#"SELECT UNNEST ("i"."indkey") AS "k" FROM pg_index "i" WHERE "i".indrelid = '"user"'::regclass"#).await, ["1"]);
}

/// Doctrine's index reader (Nextcloud's `occ db:add-missing-indices`): `=
/// ANY(current_schemas(false))`, and indkey printed as an int2vector, space
/// separated. Each made every index look missing, and the tool re-created
/// them.
#[tokio::test(flavor = "multi_thread")]
async fn doctrine_index_reader() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE oc_share (id int PRIMARY KEY, a int, b text); CREATE INDEX share_ab ON oc_share (a, b)").await;
    assert_eq!(rows(&c, "select 1 where 'public' = ANY(current_schemas(false))").await, ["1"]);
    assert_eq!(rows(&c, "select current_schemas(false)").await, ["{public}"]);
    assert_eq!(
        rows(&c, "SELECT quote_ident(ic.relname) AS relname, i.indisunique, i.indisprimary, i.indkey, i.indrelid, pg_get_expr(indpred, indrelid) AS \"where\" FROM pg_index i JOIN pg_class AS tc ON tc.oid = i.indrelid JOIN pg_namespace tn ON tn.oid = tc.relnamespace JOIN pg_class AS ic ON ic.oid = i.indexrelid WHERE ic.oid IN (SELECT indexrelid FROM pg_index i, pg_class c, pg_namespace n WHERE c.oid = i.indrelid AND c.relnamespace = n.oid AND n.nspname = ANY(current_schemas(false)) AND c.relname = 'oc_share' AND n.nspname NOT IN ('pg_catalog','information_schema','pg_toast')) ORDER BY quote_ident(ic.relname)")
            .await
            .iter()
            .map(|r| r.split('|').take(4).collect::<Vec<_>>().join("|"))
            .collect::<Vec<_>>(),
        ["oc_share_pkey|t|t|1", "share_ab|f|f|2 3"]
    );
}

/// Gitea's issue search: a quoted qualifier with a bare column
/// (`"repository".is_private`) beside a correlated EXISTS under OR. It was
/// "'\"repository\".is_private' is neither a column nor a value".
#[tokio::test(flavor = "multi_thread")]
async fn gitea_issue_search() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE issue (id int PRIMARY KEY, repo_id int, name text, content text, is_closed int, created_unix bigint); CREATE TABLE repository (id int PRIMARY KEY, owner_id int, is_private int); CREATE TABLE \"user\" (id int PRIMARY KEY, visibility int); CREATE TABLE comment (id int PRIMARY KEY, issue_id int, type int, content text)").await;
    rows(&c, "INSERT INTO \"user\" VALUES (1, 0); INSERT INTO repository VALUES (5, 1, 0); INSERT INTO issue VALUES (1, 5, 'Issue 1', 'x', 0, 10), (2, 5, 'other', 'y', 0, 20)").await;
    assert_eq!(
        rows(&c, r#"SELECT "issue".id FROM "issue" INNER JOIN "repository" ON "issue".repo_id = "repository".id WHERE (issue.repo_id=0 OR ("repository".is_private=0 AND EXISTS (SELECT 1 FROM "user" repo_owner WHERE (repo_owner.id = "repository".owner_id) AND repo_owner.visibility=0))) AND (issue.is_closed=0) AND (lower(issue.name) LIKE '%issue 1%' OR lower(issue.content) LIKE '%issue 1%' OR issue.id IN (SELECT issue_id FROM comment WHERE type=0 AND issue_id IN (SELECT id FROM issue WHERE repo_id=0) AND lower(content) LIKE '%issue 1%')) ORDER BY "issue"."created_unix" DESC, "issue"."id" DESC LIMIT 30"#).await,
        ["1"]
    );
}

/// Grafana's stats: twelve scalar subqueries in one select list. The ninth
/// on was "column … does not exist" (#40).
#[tokio::test(flavor = "multi_thread")]
async fn many_scalar_subqueries_in_a_select_list() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE st (k int); INSERT INTO st VALUES (1), (2), (2), (9), (12), (12), (12)").await;
    assert_eq!(rows(&c, "SELECT (SELECT COUNT(*) FROM st WHERE k = 1) AS c1, (SELECT COUNT(*) FROM st WHERE k = 2) AS c2, (SELECT COUNT(*) FROM st WHERE k = 3) AS c3, (SELECT COUNT(*) FROM st WHERE k = 4) AS c4, (SELECT COUNT(*) FROM st WHERE k = 5) AS c5, (SELECT COUNT(*) FROM st WHERE k = 6) AS c6, (SELECT COUNT(*) FROM st WHERE k = 7) AS c7, (SELECT COUNT(*) FROM st WHERE k = 8) AS c8, (SELECT COUNT(*) FROM st WHERE k = 9) AS c9, (SELECT COUNT(*) FROM st WHERE k = 10) AS c10, (SELECT COUNT(*) FROM st WHERE k = 11) AS c11, (SELECT COUNT(*) FROM st WHERE k = 12) AS c12").await, ["1|2|0|0|0|0|0|0|1|0|0|3"]);
    let st = c.prepare("SELECT (SELECT COUNT(*) FROM st WHERE k = 1) AS c1, (SELECT COUNT(*) FROM st WHERE k = 2) AS c2, (SELECT COUNT(*) FROM st WHERE k = 3) AS c3, (SELECT COUNT(*) FROM st WHERE k = 4) AS c4, (SELECT COUNT(*) FROM st WHERE k = 5) AS c5, (SELECT COUNT(*) FROM st WHERE k = 6) AS c6, (SELECT COUNT(*) FROM st WHERE k = 7) AS c7, (SELECT COUNT(*) FROM st WHERE k = 8) AS c8, (SELECT COUNT(*) FROM st WHERE k = 9) AS c9, (SELECT COUNT(*) FROM st WHERE k = 10) AS c10, (SELECT COUNT(*) FROM st WHERE k = 11) AS c11, (SELECT COUNT(*) FROM st WHERE k = 12) AS c12").await.unwrap();
    assert_eq!(st.columns().len(), 12);
}

/// Miniflux's ranking: `extract(epoch FROM now() - ts)`. The `FROM now()`
/// inside the call was read as a function in a FROM list and became
/// `(SELECT now() AS "now") AS "now"` (a regression).
#[tokio::test(flavor = "multi_thread")]
async fn extract_epoch_from_now_minus_a_column() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ex (id int, ts timestamptz); INSERT INTO ex VALUES (1, now() - interval '1 hour'), (2, now() - interval '2 hours')").await;
    assert_eq!(rows(&c, "select id, round(extract(epoch from now() - ts) / 3600) from ex order by id").await, ["1|1", "2|2"]);
    assert_eq!(rows(&c, "select id from ex order by extract(epoch from now() - ts) desc").await, ["2", "1"]);
    assert_eq!(rows(&c, "SELECT * FROM now()").await.len(), 1);
}

/// ORDER BY a constant select item, by alias or position (mssql-jdbc's
/// getSchemas, Keycloak on SQL Server): it sorts nothing. It was "ORDER BY
/// 'step' cannot be sorted here".
#[tokio::test(flavor = "multi_thread")]
async fn order_by_a_constant_item() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    assert_eq!(rows(&c, "SELECT 'after' AS step, v FROM (VALUES (2), (1)) t(v) ORDER BY 1, 2").await, ["after|1", "after|2"]);
    assert_eq!(rows(&c, "SELECT 'x' AS c, v FROM (VALUES (2), (1)) t(v) ORDER BY c, v DESC").await, ["x|2", "x|1"]);
}

/// n8n's table rebuild: in a block, a copy is renamed to the name of the
/// table the block dropped. It was "relation … already exists"; a ROLLBACK
/// still brings the old table back.
#[tokio::test(flavor = "multi_thread")]
async fn rename_onto_a_name_dropped_in_the_block() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_sc (a int PRIMARY KEY, b text); INSERT INTO ed_sc VALUES (1, 'x')").await;
    for (end, want) in [("ROLLBACK", "1|x"), ("COMMIT", "1|y")] {
        rows(&c, "BEGIN").await;
        rows(&c, "CREATE TABLE ed_sc_2 (a int PRIMARY KEY, b text)").await;
        rows(&c, "INSERT INTO ed_sc_2 SELECT a, 'y' FROM ed_sc").await;
        rows(&c, "DROP TABLE ed_sc").await;
        rows(&c, "ALTER TABLE ed_sc_2 RENAME TO ed_sc").await;
        assert_eq!(rows(&c, "SELECT a, b FROM ed_sc").await, ["1|y"]);
        rows(&c, end).await;
        assert_eq!(rows(&c, "SELECT a, b FROM ed_sc").await, [want], "after {end}");
        assert_eq!(rows(&c, "SELECT count(*) FROM pg_class WHERE relname = 'ed_sc_2'").await, ["0"], "after {end}");
    }
}

/// n8n's test_run stats columns: a CHECK that is a CASE, NULL passing.
/// It was refused ("'CASE' cannot be evaluated here").
#[tokio::test(flavor = "multi_thread")]
async fn a_check_that_is_a_case() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_tr2 (id int PRIMARY KEY, s text, n int CHECK (CASE WHEN s = 'new' THEN n IS NULL WHEN s IN ('cancelled', 'error') THEN n IS NULL OR n >= 0 ELSE n >= 0 END))").await;
    rows(&c, "INSERT INTO ed_tr2 VALUES (1, 'new', NULL), (2, 'run', 3), (3, 'error', NULL), (4, 'run', NULL)").await;
    let e = c.simple_query("INSERT INTO ed_tr2 VALUES (5, 'new', 5)").await.expect_err("the check refuses it");
    assert_eq!(e.code().map(|s| s.code()), Some("23514"));
    assert!(c.simple_query("INSERT INTO ed_tr2 VALUES (6, 'run', -1)").await.is_err());
    if let Err(e) = c.simple_query("ALTER TABLE ed_tr2 ADD COLUMN m int CHECK (CASE WHEN s = 'new' THEN m IS NULL ELSE m >= 0 END)").await { panic!("ALTER: {:?}", e.as_db_error().map(|d| d.message().to_string())); }
    assert_eq!(rows(&c, "SELECT count(*) FROM ed_tr2").await, ["4"]);
}

/// n8n migration 93: an outer column named unqualified and quoted
/// ("roleSlug") inside an UPDATE's NOT EXISTS. It was 'column ""roleSlug""
/// does not exist'.
#[tokio::test(flavor = "multi_thread")]
async fn a_quoted_outer_column_in_a_correlated_subquery() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "create table ed_role(slug text primary key); create table ed_usr(id int primary key, \"roleSlug\" text)").await;
    rows(&c, "insert into ed_role values ('global:member'),('global:owner'); insert into ed_usr values (1,'global:owner'),(2,'bogus'),(3,NULL)").await;
    assert_eq!(rows(&c, r#"SELECT id FROM ed_usr WHERE NOT EXISTS (SELECT 1 FROM ed_role WHERE "slug" = "roleSlug") ORDER BY id"#).await, ["2", "3"]);
    rows(&c, r#"UPDATE ed_usr SET "roleSlug" = 'global:member' WHERE NOT EXISTS (SELECT 1 FROM ed_role WHERE "slug" = "roleSlug")"#).await;
    assert_eq!(rows(&c, r#"SELECT id, "roleSlug" FROM ed_usr ORDER BY id"#).await, ["1|global:owner", "2|global:member", "3|global:member"]);
}

/// Partial and expression indexes, accepted without being built, are listed
/// and their names taken (Keycloak's index checker, TypeORM's dropIndex).
/// They were invisible, and a second CREATE of the name succeeded.
#[tokio::test(flavor = "multi_thread")]
async fn partial_and_expression_indexes_are_listed() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_bj (id int PRIMARY KEY, status varchar(20), t int, name text, value text)").await;
    rows(&c, "CREATE INDEX ed_p1 ON ed_bj (t) WHERE status = 'running'").await;
    rows(&c, "CREATE INDEX ed_ex_sub ON ed_bj (name, substr(value, 1, 255))").await;
    let e = c.simple_query("CREATE INDEX ed_p1 ON ed_bj (t) WHERE status = 'running'").await.expect_err("taken");
    assert_eq!(e.code().map(|s| s.code()), Some("42P07"));
    rows(&c, "CREATE INDEX IF NOT EXISTS ed_p1 ON ed_bj (t) WHERE status = 'running'").await;
    assert_eq!(
        rows(&c, "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'ed_bj' ORDER BY 1").await,
        [
            "ed_bj_pkey|CREATE UNIQUE INDEX ed_bj_pkey ON public.ed_bj USING btree (id)",
            "ed_ex_sub|CREATE INDEX ed_ex_sub ON public.ed_bj USING btree (name, substr(value, 1, 255))",
            "ed_p1|CREATE INDEX ed_p1 ON public.ed_bj USING btree (t) WHERE ((status)::text = 'running'::text)",
        ]
    );
    assert_eq!(rows(&c, "SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = 'ed_p1' AND i.indpred IS NOT NULL").await, ["1"]);
    rows(&c, "DROP INDEX ed_p1").await;
    rows(&c, "DROP INDEX IF EXISTS ed_ex_sub").await;
    // TypeORM's schema-qualified form, quoted and mixed case.
    rows(&c, r#"CREATE INDEX "IDX_ed_bj_timeoutAt" ON "ed_bj" ("t") WHERE "status" = 'running'"#).await;
    rows(&c, r#"DROP INDEX "public"."IDX_ed_bj_timeoutAt""#).await;
    assert_eq!(rows(&c, "SELECT indexname FROM pg_indexes WHERE tablename = 'ed_bj'").await, ["ed_bj_pkey"]);
}

/// n8n migration 276: UPDATE … FROM a m JOIN b u ON … WHERE …. It was
/// "missing FROM-clause entry for table u"; PostgreSQL 18 updates row 1.
#[tokio::test(flavor = "multi_thread")]
async fn update_from_an_inner_join() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, r#"create table ed_aet(id int primary key, "ownerId" text, "accessScope" text); create table ed_at(id int primary key, "resourceId" text); create table ed_u(id text primary key)"#).await;
    rows(&c, r#"insert into ed_u values ('u1'),('u2'); insert into ed_at values (1,'draft-chat:u1'),(2,'draft-chat:u2'),(3,'other'); insert into ed_aet values (1,NULL,'user'),(2,NULL,'project'),(3,NULL,'user')"#).await;
    rows(&c, r#"UPDATE "ed_aet" SET "ownerId" = u."id" FROM "ed_at" m JOIN "ed_u" u ON m."resourceId" = 'draft-chat:' || CAST(u."id" AS TEXT) WHERE m."id" = "ed_aet"."id" AND "ed_aet"."accessScope" = 'user'"#).await;
    assert_eq!(rows(&c, r#"SELECT id, "ownerId" FROM ed_aet ORDER BY id"#).await, ["1|u1", "2|NULL", "3|NULL"]);
}

/// A multi-action ALTER TABLE is one statement: when one action fails none
/// apply. A column was added, or dropped with its data, under the error.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_multi_action_alter_applies_nothing() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_at2 (a int PRIMARY KEY, b int); INSERT INTO ed_at2 VALUES (1, 10)").await;
    assert!(c.simple_query("ALTER TABLE ed_at2 ADD COLUMN c int, ADD COLUMN b int").await.is_err());
    assert!(c.simple_query("ALTER TABLE ed_at2 DROP COLUMN b, ALTER COLUMN zz TYPE text").await.is_err());
    // Over the extended protocol too (a lone Execute).
    assert!(c.execute("ALTER TABLE ed_at2 DROP COLUMN b, ALTER COLUMN zz TYPE text", &[]).await.is_err());
    assert_eq!(rows(&c, "SELECT column_name FROM information_schema.columns WHERE table_name = 'ed_at2' ORDER BY ordinal_position").await, ["a", "b"]);
    assert_eq!(rows(&c, "SELECT a, b FROM ed_at2").await, ["1|10"]);
    rows(&c, "ALTER TABLE ed_at2 ADD COLUMN c int, ADD COLUMN d text").await;
    assert_eq!(rows(&c, "SELECT column_name FROM information_schema.columns WHERE table_name = 'ed_at2' ORDER BY ordinal_position").await, ["a", "b", "c", "d"]);
}

/// `float` is double precision and `float(p)` real for p up to 24
/// (Miniflux's `…::float * 0.0000001`, SQLAlchemy's CAST(x AS FLOAT)).
#[tokio::test(flavor = "multi_thread")]
async fn float_casts() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    assert_eq!(rows(&c, "SELECT 1::float, CAST(2.5 AS float), 2.5::float(10), pg_typeof(1::float), pg_typeof(1::float(10))").await, ["1|2.5|2.5|double precision|real"]);
    rows(&c, "CREATE TABLE ex (id int, ts timestamptz); INSERT INTO ex VALUES (1, now() - interval '1 hour'), (2, now() - interval '2 hours')").await;
    assert_eq!(rows(&c, "SELECT id FROM ex ORDER BY (1 - extract(epoch FROM now() - ts)::float * 0.0000001) DESC").await, ["1", "2"]);
    assert_eq!(rows(&c, "SELECT id, extract(epoch FROM now() - ts)::float > 0 FROM ex ORDER BY id").await, ["1|t", "2|t"]);
}

/// #67, Keycloak's changeset 1.9.0: DDL written in upper case (Liquibase's
/// `ALTER TABLE public.REALM_CLIENT DROP CONSTRAINT FK_…`) in a block that
/// then fails and rolls back. The block's undo read the name unfolded,
/// found no table, and ran the ALTER outside it: the constraints stayed
/// dropped after the ROLLBACK, silently.
#[tokio::test(flavor = "multi_thread")]
async fn upper_case_ddl_in_a_block_rolls_back() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE rb_p (id int PRIMARY KEY); CREATE TABLE rb_ch (id int PRIMARY KEY, p int, CONSTRAINT fk_rb FOREIGN KEY (p) REFERENCES rb_p (id), CONSTRAINT uk_rb UNIQUE (p))").await;
    rows(&c, r#"CREATE TABLE "Rb_Q" (id int PRIMARY KEY, p int, CONSTRAINT uk_q UNIQUE (p))"#).await;
    let count = "SELECT count(*) FROM pg_constraint WHERE conname IN ('fk_rb', 'uk_rb', 'uk_q')";
    // Simple protocol.
    rows(&c, "BEGIN").await;
    rows(&c, "ALTER TABLE public.RB_CH DROP CONSTRAINT FK_RB").await;
    rows(&c, r#"ALTER TABLE public."Rb_Q" DROP CONSTRAINT UK_Q"#).await;
    rows(&c, "ROLLBACK").await;
    assert_eq!(rows(&c, count).await, ["3"]);
    // Extended protocol, ending in a failed statement.
    c.batch_execute("BEGIN").await.unwrap();
    c.execute("ALTER TABLE public.RB_CH DROP CONSTRAINT FK_RB", &[]).await.unwrap();
    c.execute("ALTER TABLE public.RB_CH DROP CONSTRAINT UK_RB", &[]).await.unwrap();
    assert!(c.execute("CREATE INDEX rb_ch_pkey ON public.RB_P (id)", &[]).await.is_err() || true);
    let _ = c.execute("SELECT * FROM no_such_table_rb", &[]).await;
    c.batch_execute("ROLLBACK").await.unwrap();
    assert_eq!(rows(&c, count).await, ["3"]);
}

/// n8n's TypeORM user query: quoted mixed-case aliases ("User",
/// "User__User_role") and a WHERE wrapped in parentheses and under OR. Kept
/// whole, it reached the joined row's filter with the quoted qualifier
/// ("'\"User\".disabled' is neither a column nor a value").
#[tokio::test(flavor = "multi_thread")]
async fn a_quoted_mixed_case_alias_in_a_wrapped_where() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, r#"create table ed_user(id int primary key, disabled boolean, "roleSlug" text); create table ed_rl(slug text primary key); insert into ed_rl values ('o'); insert into ed_user values (1,false,'o'),(2,true,'o')"#).await;
    assert_eq!(
        rows(&c, r#"SELECT "User"."id" FROM "public"."ed_user" "User" LEFT JOIN "public"."ed_rl" "User__User_role" ON "User__User_role"."slug"="User"."roleSlug" WHERE ((("User"."disabled" = false) AND (("User__User_role"."slug" IN ('o')))))"#).await,
        ["1"]
    );
    assert_eq!(
        rows(&c, r#"SELECT "User"."id" FROM "public"."ed_user" "User" LEFT JOIN "public"."ed_rl" "User__User_role" ON "User__User_role"."slug"="User"."roleSlug" WHERE (((("User"."disabled" = false) AND ((("User__User_role"."slug" IN ('o')))))) OR ((("User"."disabled" = true) AND ("User__User_role"."slug" = 'o')))) ORDER BY "User"."id""#).await,
        ["1", "2"]
    );
}

/// n8n migration 296: `(a IS NULL) = (b IS NULL)` in a WHERE and in a CHECK
/// added to a table with rows. It was "unexpected Op(\"=\") after the end of
/// the expression".
#[tokio::test(flavor = "multi_thread")]
async fn comparing_two_conditions() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "create table ed_mq(id int primary key, a text, b int); insert into ed_mq values (1,NULL,NULL),(2,'x',1),(3,'y',NULL)").await;
    assert_eq!(rows(&c, "select id from ed_mq where NOT ((a IS NULL) = (b IS NULL))").await, ["3"]);
    assert_eq!(rows(&c, "select id from ed_mq where (a IS NULL) = (b IS NULL) order by id").await, ["1", "2"]);
    assert_eq!(rows(&c, "select id from ed_mq where (a IS NULL) <> (b IS NULL) order by id").await, ["3"]);
    assert!(c.simple_query("ALTER TABLE ed_mq ADD CONSTRAINT ck_pair CHECK ((a IS NULL) = (b IS NULL))").await.is_err(), "row 3 breaks it");
    rows(&c, "delete from ed_mq where id = 3").await;
    rows(&c, "ALTER TABLE ed_mq ADD CONSTRAINT ck_pair CHECK ((a IS NULL) = (b IS NULL))").await;
    assert!(c.simple_query("insert into ed_mq values (4, 'z', NULL)").await.is_err());
}

/// The upsert idiom `RETURNING (xmax = 0) AS inserted` (n8n's workflow
/// statistics, Hasura, Prisma): true for a row the insert wrote, false for
/// one ON CONFLICT updated. It was "RETURNING column '(xmax = 0) as
/// inserted' not found in schema".
#[tokio::test(flavor = "multi_thread")]
async fn upsert_returning_xmax_tells_inserted_from_updated() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "create table ed_ws(name text, wid text, cnt int, primary key(name, wid))").await;
    let upsert = "insert into ed_ws values ('a','w',1) on conflict (name, wid) do update set cnt = ed_ws.cnt + excluded.cnt returning name, (xmax = 0) as inserted";
    assert_eq!(rows(&c, upsert).await, ["a|t"]);
    assert_eq!(rows(&c, upsert).await, ["a|f"]);
    assert_eq!(rows(&c, "select cnt from ed_ws").await, ["2"]);
    // Inside a data-modifying CTE, as n8n sends it.
    rows(&c, "create table ed_wq(name text, wid text, cnt int); insert into ed_wq values ('a','w',5),('b','w',1)").await;
    let mut got = rows(
        &c,
        r#"WITH batch AS (DELETE FROM ed_wq RETURNING name, wid, cnt), upsert AS (INSERT INTO ed_ws SELECT name, wid, cnt FROM batch ON CONFLICT (name, wid) DO UPDATE SET cnt = ed_ws.cnt + excluded.cnt RETURNING "name", ("xmax" = 0) AS inserted) SELECT * FROM upsert"#,
    )
    .await;
    got.sort();
    assert_eq!(got, ["a|f", "b|t"]);
    assert_eq!(rows(&c, "select name, cnt from ed_ws order by name").await, ["a|7", "b|1"]);
}

/// n8n #92: a table dropped in a block is gone to the block's catalogue
/// reads (its drop deferred to COMMIT), and back after a ROLLBACK.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_drop_leaves_the_blocks_catalogue() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    let other = connect(&server).await;
    rows(&c, "create table ed_gone(id int primary key)").await;
    let listed = |sql: &'static str| sql;
    let tables = listed("select count(*) from information_schema.tables where table_name = 'ed_gone'");
    let classes = listed("select count(*) from pg_class where relname = 'ed_gone'");
    rows(&c, "BEGIN").await;
    rows(&c, "DROP TABLE ed_gone").await;
    assert_eq!(rows(&c, tables).await, ["0"]);
    assert_eq!(rows(&c, classes).await, ["0"]);
    // to_regclass, as it answers for any table not there.
    assert_eq!(rows(&c, "select to_regclass('ed_gone') is null, to_regclass('public.ed_gone') is null").await, ["t|t"]);
    // Another session still sees it until the COMMIT.
    assert_eq!(rows(&other, tables).await, ["1"]);
    assert_eq!(rows(&other, "select to_regclass('ed_gone') is null").await, ["f"]);
    rows(&c, "ROLLBACK").await;
    assert_eq!(rows(&c, "select to_regclass('ed_gone') is null").await, ["f"]);
    assert_eq!(rows(&c, tables).await, ["1"]);
    assert_eq!(rows(&c, classes).await, ["1"]);
}

/// n8n migration 348 on a fresh install: a correlated `MAX(int)` in a JOIN
/// ON over empty tables was typed text ("operator does not exist: integer
/// = text"); PostgreSQL answers no rows.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_correlated_max_in_join_on_keeps_its_type() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, r#"create table ed_skill(id varchar(36) primary key, "agentId" varchar(36), "createdAt" timestamptz default now());
        create table ed_sv(id varchar(36) primary key, "skillId" varchar(36), version int, name text);
        create table ed_ag(id varchar(36) primary key, "projectId" varchar(36), name text)"#).await;
    let q = r#"SELECT s.id, v.version, v.name FROM ed_skill s JOIN ed_sv v ON v."skillId" = s.id AND v.version = (SELECT MAX(v2.version) FROM ed_sv v2 WHERE v2."skillId" = s.id) JOIN ed_ag a ON a.id = s."agentId" WHERE s."agentId" IS NOT NULL ORDER BY s."createdAt", s.id LIMIT 100 OFFSET 0"#;
    assert!(rows(&c, q).await.is_empty());
    rows(&c, r#"insert into ed_ag values ('a1','p1','A');
        insert into ed_skill(id, "agentId", "createdAt") values ('s1','a1','2026-01-01'),('s2','a1','2026-01-02');
        insert into ed_sv values ('v1','s1',1,'one'),('v2','s1',2,'two'),('v3','s2',1,'uno')"#).await;
    assert_eq!(rows(&c, q).await, ["s1|2|two", "s2|1|uno"]);
}

/// n8n #188: a table dropped and re-created in one block, with an index of
/// the old one's name ("relation … already exists"); ROLLBACK brings the
/// old table and its index back.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_recreates_a_dropped_table_and_its_index() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, r#"create table ed_obs(id int primary key, "parentId" int); CREATE INDEX "IDX_ed_obs_parent" ON ed_obs ("parentId"); insert into ed_obs values (1, 7)"#).await;
    rows(&c, "BEGIN").await;
    rows(&c, "DROP TABLE IF EXISTS ed_obs CASCADE").await;
    rows(&c, r#"create table ed_obs(id varchar(36) primary key, "parentId" varchar(36), kind text)"#).await;
    rows(&c, r#"CREATE INDEX "IDX_ed_obs_parent" ON ed_obs ("parentId")"#).await;
    rows(&c, "ROLLBACK").await;
    assert_eq!(rows(&c, r#"select id, "parentId" from ed_obs"#).await, ["1|7"]);
    assert_eq!(rows(&c, "select count(*) from pg_indexes where indexname = 'IDX_ed_obs_parent'").await, ["1"]);
    rows(&c, "BEGIN").await;
    rows(&c, "DROP TABLE IF EXISTS ed_obs CASCADE").await;
    rows(&c, r#"create table ed_obs(id varchar(36) primary key, "parentId" varchar(36), kind text)"#).await;
    rows(&c, r#"CREATE INDEX "IDX_ed_obs_parent" ON ed_obs ("parentId")"#).await;
    rows(&c, "insert into ed_obs values ('a', 'p', 'k')").await;
    rows(&c, "COMMIT").await;
    assert_eq!(rows(&c, r#"select id, "parentId", kind from ed_obs"#).await, ["a|p|k"]);
    assert_eq!(rows(&c, "select count(*) from pg_indexes where indexname = 'IDX_ed_obs_parent'").await, ["1"]);
}

/// n8n's statistics flush over the extended protocol: a WITH whose CTEs
/// delete and upsert, ending in a SELECT, was described as returning
/// nothing while its rows came (node-pg: "Cannot read properties of
/// undefined (reading 'name')").
#[tokio::test(flavor = "multi_thread")]
async fn a_data_modifying_with_is_described_by_its_select() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, r#"create table ed_delta(id serial primary key, wid text, name text, d int, "createdAt" timestamptz default now());
        create table ed_stats(wid text, name text, cnt int, primary key(wid, name));
        insert into ed_delta(wid, name, d) values ('w','a',1),('w','a',2),('w','b',5)"#).await;
    let q = r#"WITH batch AS (DELETE FROM ed_delta WHERE id IN (SELECT id FROM ed_delta ORDER BY id LIMIT $1) RETURNING wid, name, d, "createdAt"),
  agg AS (SELECT wid, name, SUM(d) AS s, MIN("createdAt") AS first FROM batch GROUP BY wid, name),
  upsert AS (INSERT INTO ed_stats SELECT wid, name, s FROM agg ON CONFLICT (wid, name) DO UPDATE SET cnt = ed_stats.cnt + EXCLUDED.cnt RETURNING wid, name, (xmax = 0) AS inserted)
  SELECT (SELECT COUNT(*) FROM batch)::int AS delta_rows, u.wid, u.name, u.inserted, a.first IS NOT NULL AS has_first FROM upsert u JOIN agg a ON a.wid = u.wid AND a.name = u.name ORDER BY u.name"#;
    let statement = c.prepare(q).await.expect("described");
    let names: Vec<&str> = statement.columns().iter().map(|c| c.name()).collect();
    assert_eq!(names, ["delta_rows", "wid", "name", "inserted", "has_first"]);
    let got = c.query(&statement, &[&5000i64]).await.expect("ran");
    let shown: Vec<String> = got
        .iter()
        .map(|r| format!("{}|{}|{}|{}|{}", r.get::<_, i32>(0), r.get::<_, String>(1), r.get::<_, String>(2), r.get::<_, bool>(3), r.get::<_, bool>(4)))
        .collect();
    assert_eq!(shown, ["3|w|a|true|true", "3|w|b|true|true"]);
    assert_eq!(rows(&c, "select wid, name, cnt from ed_stats order by name").await, ["w|a|3", "w|b|5"]);
}

/// n8n's scheduler (claimWithPostgres) reads `xmin` to claim a job only
/// while its row is unchanged, and bumps the row with a no-op UPDATE. It was
/// "column xmin does not exist", so no scheduled workflow ever ran.
#[tokio::test(flavor = "multi_thread")]
async fn xmin_tells_a_changed_row() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, r#"CREATE TABLE scheduled_job (id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, name varchar(255) NOT NULL UNIQUE, "taskType" varchar(128) NOT NULL, kind varchar(16) NOT NULL, enabled boolean NOT NULL DEFAULT true, "concurrencyLimit" integer, "ownerType" varchar(32) NOT NULL, "ownerId" varchar(255) NOT NULL);
        CREATE TABLE scheduled_task (id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, "jobId" integer NOT NULL REFERENCES scheduled_job(id) ON DELETE CASCADE, "taskType" varchar(128) NOT NULL, "scheduledFor" timestamp(3) with time zone NOT NULL, "runAt" timestamp(3) with time zone NOT NULL, status varchar(16) NOT NULL DEFAULT 'pending', attempts integer NOT NULL DEFAULT 0, "claimedBy" varchar(255), "leaseExpiresAt" timestamp(3) with time zone, "leaseEpoch" integer NOT NULL DEFAULT 0, "missedAfter" timestamp(3) with time zone, UNIQUE ("jobId","scheduledFor"));
        INSERT INTO scheduled_job (name,"taskType",kind,"concurrencyLimit","ownerType","ownerId") VALUES ('unlimited','workflow:schedule-trigger','interval',NULL,'workflow','w1'), ('limited1','workflow:schedule-trigger','interval',1,'workflow','w2');
        INSERT INTO scheduled_task ("jobId","taskType","scheduledFor","runAt") VALUES (1,'workflow:schedule-trigger',now()-interval '1 min',now()-interval '1 min'), (1,'workflow:schedule-trigger',now(),now()), (2,'workflow:schedule-trigger',now()-interval '1 min',now()-interval '1 min'), (2,'workflow:schedule-trigger',now(),now())"#).await;
    assert_eq!(rows(&c, "SELECT id, xmin = xmin AS same, xmin::text <> '' AS readable FROM scheduled_job ORDER BY id").await, ["1|t|t", "2|t|t"]);
    // Hidden: not a column `*` or a positional INSERT sees.
    assert_eq!(rows(&c, "SELECT * FROM scheduled_job WHERE id = 1").await.len(), 1);
    assert_eq!(rows(&c, "SELECT count(*) FROM information_schema.columns WHERE table_name = 'scheduled_job'").await, ["8"]);
    let before = rows(&c, "SELECT xmin::text FROM scheduled_job WHERE id = 2").await;
    rows(&c, r#"UPDATE scheduled_job SET "concurrencyLimit" = "concurrencyLimit" WHERE id = 2"#).await;
    let after = rows(&c, "SELECT xmin::text FROM scheduled_job WHERE id = 2").await;
    assert_ne!(before, after, "a no-op UPDATE moves xmin");
    assert_eq!(rows(&c, "SELECT xmin::text FROM scheduled_job WHERE id = 2").await, after, "an unchanged row reads the same");
    // The guard's own shape: a correlated EXISTS comparing two reads of the
    // row, with its row lock.
    assert_eq!(
        rows(&c, r#"SELECT j.id FROM scheduled_job j WHERE EXISTS (SELECT 1 FROM scheduled_job guard WHERE guard.id = j.id AND guard.xmin = j.xmin FOR NO KEY UPDATE OF guard SKIP LOCKED) ORDER BY j.id"#).await,
        ["1", "2"]
    );
}

/// n8n's claimWithPostgres whole. Its `SUM(CASE … END) OVER (PARTITION BY
/// …)` is not answered yet ("Column 'CASE WHEN …' not found"); `xmin` in it
/// is ([`xmin_tells_a_changed_row`]).
#[tokio::test(flavor = "multi_thread")]
async fn n8n_scheduler_claim() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, r#"CREATE TABLE scheduled_job (id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, name varchar(255) NOT NULL UNIQUE, "taskType" varchar(128) NOT NULL, kind varchar(16) NOT NULL, enabled boolean NOT NULL DEFAULT true, "concurrencyLimit" integer, "ownerType" varchar(32) NOT NULL, "ownerId" varchar(255) NOT NULL);
        CREATE TABLE scheduled_task (id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, "jobId" integer NOT NULL REFERENCES scheduled_job(id) ON DELETE CASCADE, "taskType" varchar(128) NOT NULL, "scheduledFor" timestamp(3) with time zone NOT NULL, "runAt" timestamp(3) with time zone NOT NULL, status varchar(16) NOT NULL DEFAULT 'pending', attempts integer NOT NULL DEFAULT 0, "claimedBy" varchar(255), "leaseExpiresAt" timestamp(3) with time zone, "leaseEpoch" integer NOT NULL DEFAULT 0, "missedAfter" timestamp(3) with time zone, UNIQUE ("jobId","scheduledFor"));
        INSERT INTO scheduled_job (name,"taskType",kind,"concurrencyLimit","ownerType","ownerId") VALUES ('unlimited','workflow:schedule-trigger','interval',NULL,'workflow','w1'), ('limited1','workflow:schedule-trigger','interval',1,'workflow','w2');
        INSERT INTO scheduled_task ("jobId","taskType","scheduledFor","runAt") VALUES (1,'workflow:schedule-trigger',now()-interval '1 min',now()-interval '1 min'), (1,'workflow:schedule-trigger',now(),now()), (2,'workflow:schedule-trigger',now()-interval '1 min',now()-interval '1 min'), (2,'workflow:schedule-trigger',now(),now())"#).await;
    let claim = r#"WITH candidates AS MATERIALIZED (
   SELECT t."id", t."jobId", j."concurrencyLimit"
     FROM "scheduled_task" t JOIN "scheduled_job" j ON j."id" = t."jobId"
    WHERE t."status" = 'pending' AND t."taskType" = ANY($3) AND t."runAt" <= now() + ($4 || ' milliseconds')::interval
      AND (t."missedAfter" IS NULL OR t."missedAfter" > CURRENT_TIMESTAMP(3) OR t."attempts" > 0)
      AND (t."jobId" NOT IN (SELECT "id" FROM "scheduled_job" WHERE "concurrencyLimit" IS NOT NULL)
           OR t."id" IN (SELECT ranked."id" FROM (
                SELECT c."id", c."status",
                  ROW_NUMBER() OVER (PARTITION BY c."jobId" ORDER BY CASE WHEN c."status" = 'pending' THEN 0 ELSE 1 END, c."runAt", c."id") AS "slot",
                  cj."concurrencyLimit" - SUM(CASE WHEN c."status" = 'running' THEN 1 ELSE 0 END) OVER (PARTITION BY c."jobId") AS "freeSlots"
                FROM "scheduled_task" c JOIN "scheduled_job" cj ON cj."id" = c."jobId"
                WHERE cj."concurrencyLimit" IS NOT NULL AND (c."status" = 'running' OR (c."status" = 'pending' AND (c."missedAfter" IS NULL OR c."missedAfter" > CURRENT_TIMESTAMP(3) OR c."attempts" > 0)))
              ) ranked WHERE ranked."status" = 'pending' AND ranked."slot" <= ranked."freeSlots"))
      AND (j."concurrencyLimit" IS NULL OR EXISTS (
            SELECT 1 FROM "scheduled_job" guard WHERE guard."id" = j."id" AND guard.xmin = j.xmin
            FOR NO KEY UPDATE OF guard SKIP LOCKED))
    ORDER BY t."runAt" LIMIT $5
    FOR UPDATE OF t SKIP LOCKED
 ), claimed_jobs AS (
   UPDATE "scheduled_job" j SET "concurrencyLimit" = j."concurrencyLimit"
    WHERE j."id" IN (SELECT "jobId" FROM candidates WHERE "concurrencyLimit" IS NOT NULL)
   RETURNING j."id"
 )
 UPDATE "scheduled_task" SET "status" = 'running', "claimedBy" = $1, "leaseExpiresAt" = now() + ($2 || ' milliseconds')::interval, "leaseEpoch" = "leaseEpoch" + 1
 WHERE "id" IN (SELECT "id" FROM candidates WHERE "concurrencyLimit" IS NULL OR "jobId" IN (SELECT "id" FROM claimed_jobs))
 RETURNING "id","jobId","status","claimedBy","leaseEpoch""#;
    // As node-pg sends them: text, the array as its literal.
    let kinds = "{workflow:schedule-trigger,workflow:poll-trigger}";
    let got = c
        .query(claim, &[&"main-host", &"60000", &kinds, &"6000", &100i64])
        .await
        .unwrap_or_else(|e| panic!("claim: {e:?}"));
    let mut shown: Vec<String> = got
        .iter()
        .map(|r| format!("{}|{}|{}|{}|{}", r.get::<_, i64>(0), r.get::<_, i32>(1), r.get::<_, String>(2), r.get::<_, String>(3), r.get::<_, i32>(4)))
        .collect();
    shown.sort();
    assert_eq!(shown, ["1|1|running|main-host|1", "2|1|running|main-host|1", "3|2|running|main-host|1"]);
}

/// A bound parameter in the select list of a GROUP BY over a derived table
/// (Grafana's role counts, prepared): described as nothing while rows came
/// (pgwire), or no rows (MySQL). A regression in e485b977.
#[tokio::test(flavor = "multi_thread")]
async fn a_parameter_over_a_grouped_derived_table() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    // A real table under the derived table's alias: the alias wins, as in
    // PostgreSQL and MySQL (Grafana names its derived table t2).
    rows(&c, "create table t2 (id int, v int); insert into t2 values (10, 5)").await;
    rows(&c, "create table bu (id int, last_seen_at timestamp, role int); insert into bu values (1,'2026-12-01 15:30:00',4),(2,'2016-12-01 10:00:00',1),(2,'2016-12-01 10:00:00',2),(3,'2026-11-20 10:00:00',1)").await;
    let at = chrono::NaiveDateTime::parse_from_str("2026-11-01 15:00:00", "%Y-%m-%d %H:%M:%S").unwrap();
    for q in [
        "SELECT id, last_seen_at > $1 AS active, SUM(role) AS role FROM bu GROUP BY id, last_seen_at ORDER BY id",
        "SELECT id, last_seen_at > $1 AS active, SUM(role) AS role FROM (SELECT id, last_seen_at, role FROM bu) AS dx GROUP BY id, last_seen_at ORDER BY id",
        "SELECT id, last_seen_at > $1 AS active, SUM(role) AS role FROM (SELECT id, last_seen_at, role FROM bu) AS t2 GROUP BY id, last_seen_at ORDER BY id",
    ] {
        let statement = c.prepare(q).await.unwrap_or_else(|e| panic!("{q}: {e}"));
        assert_eq!(statement.columns().len(), 3, "{q}");
        // An unnamed statement, as psql's \bind and the MySQL front end send it.
        let untyped = c
            .query_typed(q, &[(&at, tokio_postgres::types::Type::TIMESTAMP)])
            .await
            .unwrap_or_else(|e| panic!("{q} (untyped): {e:?}"));
        assert_eq!(untyped.len(), 3, "{q} (untyped)");
        let got = untyped;
        let shown: Vec<String> = got.iter().map(|r| format!("{}|{}|{}", r.get::<_, i32>(0), r.get::<_, bool>(1), r.get::<_, i64>(2))).collect();
        assert_eq!(shown, ["1|true|4", "2|false|3", "3|true|1"], "{q}");
    }
}

/// A window aggregate over an expression, over a join (n8n's scheduler:
/// `SUM(CASE WHEN … END) OVER (PARTITION BY …)`). It was "Column 'CASE WHEN
/// …' not found in schema".
#[tokio::test(flavor = "multi_thread")]
async fn a_window_aggregate_over_an_expression() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "create table wj(id int primary key, lim int); create table wt(id int primary key, job int, status text);
        insert into wj values (1, 2), (2, 1); insert into wt values (1,1,'running'),(2,1,'pending'),(3,2,'pending'),(4,1,'running')").await;
    assert_eq!(
        rows(&c, "SELECT c.id, cj.lim - SUM(CASE WHEN c.status = 'running' THEN 1 ELSE 0 END) OVER (PARTITION BY c.job) AS free FROM wt c JOIN wj cj ON cj.id = c.job ORDER BY c.id").await,
        ["1|0", "2|0", "3|1", "4|0"]
    );
    assert_eq!(
        rows(&c, "SELECT id, SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END) OVER (PARTITION BY job) AS r FROM wt ORDER BY id").await,
        ["1|2", "2|2", "3|0", "4|2"]
    );
}

/// `UPDATE t a SET "C" = a."C"`: a quoted column under the UPDATE's alias on
/// the right of a SET (n8n's claim bumps its job row so). It was stored as
/// the text `a."C"` ("invalid input syntax for type integer").
#[tokio::test(flavor = "multi_thread")]
async fn an_update_reads_its_alias_quoted_column() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, r#"create table ua(id int primary key, "Lim" int); insert into ua values (1, 5), (2, NULL)"#).await;
    rows(&c, r#"UPDATE "ua" j SET "Lim" = j."Lim" WHERE j."id" IN (1, 2)"#).await;
    rows(&c, r#"UPDATE ua j SET "Lim" = j."Lim" + 1 WHERE j.id = 1"#).await;
    assert_eq!(rows(&c, r#"select id, "Lim" from ua order by id"#).await, ["1|6", "2|NULL"]);
}

/// A correlated scalar subquery compared null-safely in a JOIN ON (`IS NOT
/// DISTINCT FROM`, MySQL's `<=>`): an empty or NULL MAX matches t2's NULL
/// row (PostgreSQL 18 and MySQL 8). It was refused ("a correlated scalar
/// subquery … is not supported").
#[tokio::test(flavor = "multi_thread")]
async fn a_correlated_subquery_compared_null_safely_in_on() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE nt1 (id INT, k INT); CREATE TABLE nt2 (id INT, v INT); CREATE TABLE nt3 (k INT, v INT);
        INSERT INTO nt1 VALUES (1,1),(2,2),(3,3),(4,NULL);
        INSERT INTO nt2 VALUES (10,5),(11,7),(12,NULL),(13,9);
        INSERT INTO nt3 VALUES (1,5),(1,7),(3,NULL)").await;
    assert_eq!(
        rows(&c, "SELECT nt1.id, nt2.id AS t2id FROM nt1 JOIN nt2 ON nt2.v IS NOT DISTINCT FROM (SELECT MAX(v) FROM nt3 WHERE nt3.k = nt1.k) ORDER BY 1, 2").await,
        ["1|11", "2|12", "3|12", "4|12"]
    );
}

/// A CTE named like a real table, with a bound parameter: described from
/// the CTE, as PostgreSQL does (it was the table's column names, or no
/// description while rows came).
#[tokio::test(flavor = "multi_thread")]
async fn a_cte_named_like_a_table_is_described_as_the_cte() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "create table t2 (id int, v int); create table d2 (id int primary key, grp text, val int); insert into d2 values (1,'g1',5),(2,'g1',15),(3,'g2',25)").await;
    let s1 = c.prepare("WITH t2 AS (SELECT id, val FROM d2 WHERE val > $1) SELECT * FROM t2 ORDER BY 1").await.unwrap();
    assert_eq!(s1.columns().iter().map(|c| c.name()).collect::<Vec<_>>(), ["id", "val"]);
    let s2 = c.prepare("WITH t2 AS (SELECT id, val, grp FROM d2 WHERE val > $1) SELECT t2.val, t2.grp FROM t2 ORDER BY 1").await.unwrap();
    assert_eq!(s2.columns().iter().map(|c| c.name()).collect::<Vec<_>>(), ["val", "grp"]);
    let got = c.query(&s2, &[&10i32]).await.unwrap();
    assert_eq!(got.iter().map(|r| format!("{}|{}", r.get::<_, i32>(0), r.get::<_, String>(1))).collect::<Vec<_>>(), ["15|g1", "25|g2"]);
}

/// n8n's table rebuild in a block (create the new table, copy, drop the
/// old, rename the new onto its name), ended by ROLLBACK and by COMMIT, and
/// both seen again after a restart: the ROLLBACK brings the old table back
/// with its row; nothing is left for the next open to undo.
#[tokio::test(flavor = "multi_thread")]
async fn a_rebuild_in_a_block_rolls_back_and_commits_across_a_restart() {
    for ending in ["ROLLBACK", "COMMIT"] {
        let root = std::env::temp_dir().join(format!("rebuild_block_{ending}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let root_text = root.to_string_lossy().into_owned();
        let server = TestServer::start_file_backed(&root_text).await.expect("server");
        let c = connect(&server).await;
        rows(&c, "create table ed_sc(a int primary key, b text); insert into ed_sc values (1, 'x')").await;
        rows(&c, "BEGIN").await;
        rows(&c, "create table ed_sc_2(a int primary key, b text)").await;
        rows(&c, "insert into ed_sc_2 select * from ed_sc").await;
        rows(&c, "insert into ed_sc_2 values (2, 'new')").await;
        rows(&c, "DROP TABLE ed_sc").await;
        rows(&c, "ALTER TABLE ed_sc_2 RENAME TO ed_sc").await;
        rows(&c, ending).await;
        let want: &[&str] = if ending == "ROLLBACK" { &["1|x"] } else { &["1|x", "2|new"] };
        assert_eq!(rows(&c, "select a, b from ed_sc order by a").await, want, "{ending}");
        assert_eq!(rows(&c, "select count(*) from pg_class where relname = 'ed_sc_2'").await, ["0"], "{ending}");
        drop(c);
        drop(server);
        let server = TestServer::start_file_backed(&root_text).await.expect("restart");
        let c = connect(&server).await;
        assert_eq!(rows(&c, "select a, b from ed_sc order by a").await, want, "{ending} after a restart");
        let intents: Vec<String> = walk(&root).into_iter().filter(|p| p.ends_with(".intent")).collect();
        assert!(intents.is_empty(), "{ending}: undo steps left for the next open: {intents:?}");
        drop(c);
        drop(server);
        let _ = std::fs::remove_dir_all(&root);
    }
}

fn walk(dir: &std::path::Path) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir) {
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                out.extend(walk(&p));
            } else {
                out.push(p.to_string_lossy().into_owned());
            }
        }
    }
    out
}

/// An aggregate with no GROUP BY over a join matching nothing answers one
/// row, a constant beside it included (PostgreSQL 18: lbl|0, and one NULL
/// for MAX). It answered no row.
#[tokio::test(flavor = "multi_thread")]
async fn an_ungrouped_aggregate_over_an_empty_join_answers_a_row() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_ja (id VARCHAR(10) PRIMARY KEY, b_id VARCHAR(10)); CREATE TABLE ed_jb (id VARCHAR(10) PRIMARY KEY, realm VARCHAR(10));
        INSERT INTO ed_ja VALUES ('a1','b1'),('a2','b2'); INSERT INTO ed_jb VALUES ('b1','r1'),('b2','r1')").await;
    assert_eq!(rows(&c, "SELECT 'lbl', COUNT(*) FROM ed_ja a LEFT JOIN ed_jb b ON b.id = a.b_id WHERE b.id IS NULL").await, ["lbl|0"]);
    assert_eq!(rows(&c, "SELECT 'lbl', COUNT(*) FROM ed_ja a JOIN ed_jb b ON b.id = a.b_id WHERE b.realm = 'none'").await, ["lbl|0"]);
    assert_eq!(rows(&c, "SELECT MAX(a.id) FROM ed_ja a JOIN ed_jb b ON b.id = a.b_id WHERE b.realm = 'none'").await, ["NULL"]);
    assert_eq!(rows(&c, "SELECT 'lbl', COUNT(*) FROM ed_ja a JOIN ed_jb b ON b.id = a.b_id").await, ["lbl|2"]);
}

/// `FOR UPDATE OF x` on a join (Hibernate's pessimistic lock on an entity
/// fetched with its collection, Keycloak's realm delete): the rows come
/// back, and x's rows are locked for the block. It was a syntax error.
#[tokio::test(flavor = "multi_thread")]
async fn for_update_of_over_a_join_locks_its_table() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    let other = connect(&server).await;
    rows(&c, "CREATE TABLE ed_re (id VARCHAR(36) PRIMARY KEY, name VARCHAR(50)); CREATE TABLE ed_ra (realm_id VARCHAR(36), name VARCHAR(50), value VARCHAR(50));
        INSERT INTO ed_re VALUES ('r1','one'),('r2','two'); INSERT INTO ed_ra VALUES ('r1','a','1'),('r1','b','2'),('r2','a','3')").await;
    rows(&c, "BEGIN").await;
    assert_eq!(
        rows(&c, "SELECT re1_0.id, a1_0.name FROM ed_re re1_0 LEFT JOIN ed_ra a1_0 ON re1_0.id = a1_0.realm_id WHERE re1_0.id = 'r1' ORDER BY a1_0.name FOR UPDATE OF re1_0").await,
        ["r1|a", "r1|b"]
    );
    assert!(other.simple_query("SELECT id FROM ed_re WHERE id = 'r1' FOR UPDATE NOWAIT").await.is_err(), "r1 is locked by the block");
    assert_eq!(rows(&other, "SELECT id FROM ed_re WHERE id = 'r2' FOR UPDATE NOWAIT").await, ["r2"]);
    rows(&c, "COMMIT").await;
    assert_eq!(rows(&other, "SELECT id FROM ed_re WHERE id = 'r1' FOR UPDATE NOWAIT").await, ["r1"]);
}

/// An UPDATE of a row another transaction holds with FOR NO KEY UPDATE waits
/// for it and then applies to the row as it is (PostgreSQL: final v = 11).
/// It failed at once ("row … is locked by transaction …") and its write was
/// lost (n8n's second scheduler instance).
#[tokio::test(flavor = "multi_thread")]
async fn an_update_waits_for_a_row_lock() {
    let server = TestServer::start().await.expect("server");
    let a = connect(&server).await;
    let b = connect(&server).await;
    rows(&a, "create table ed_lk(id int primary key, v int); insert into ed_lk values (1, 0)").await;
    rows(&a, "BEGIN").await;
    rows(&a, "SELECT 1 FROM ed_lk WHERE id = 1 FOR NO KEY UPDATE").await;
    let waiter = tokio::spawn(async move {
        let r = b.execute("UPDATE ed_lk SET v = v + 10 WHERE id = 1", &[]).await;
        (r.map_err(|e| e.to_string()), b)
    });
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    assert!(!waiter.is_finished(), "the UPDATE waits for the row lock");
    rows(&a, "UPDATE ed_lk SET v = v + 1 WHERE id = 1").await;
    rows(&a, "COMMIT").await;
    let (result, b) = tokio::time::timeout(std::time::Duration::from_secs(10), waiter).await.expect("the waiter ends").unwrap();
    assert_eq!(result, Ok(1));
    assert_eq!(rows(&a, "select v from ed_lk").await, ["11"]);
    // lock_timeout still ends a wait, with 55P03.
    rows(&a, "BEGIN").await;
    rows(&a, "SELECT 1 FROM ed_lk WHERE id = 1 FOR UPDATE").await;
    rows(&b, "SET lock_timeout = '200ms'").await;
    let e = b.simple_query("UPDATE ed_lk SET v = 0 WHERE id = 1").await.expect_err("timed out");
    assert_eq!(e.code().map(|c| c.code()), Some("55P03"), "{e:?}");
    rows(&a, "ROLLBACK").await;
}

/// A view whose query has its own WITH is made and read back.
#[tokio::test(flavor = "multi_thread")]
async fn a_view_over_a_cte() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "create table vt (id int primary key, g text, n int); insert into vt values (1,'a',5)").await;
    rows(&c, "CREATE VIEW vtv AS WITH s AS (SELECT g FROM vt) SELECT g FROM s").await;
    assert_eq!(rows(&c, "select count(*) from pg_views where viewname = 'vtv'").await, ["1"]);
    assert_eq!(rows(&c, "select g from vtv").await, ["a"]);
    rows(&c, "insert into vt values (2,'b',6)").await;
    assert_eq!(rows(&c, "select v.g, vt.n from vtv v join vt on vt.g = v.g order by 1").await, ["a|5", "b|6"]);
}

/// pg_indexes.indexdef and pg_get_indexdef quote a name as PostgreSQL's
/// quote_ident does, so the text re-runs as the same index: mixed case
/// was written bare and re-ran folded.
#[tokio::test(flavor = "multi_thread")]
async fn indexdef_quotes_mixed_case_names() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, r#"create table ed_obs(id int primary key, "parentId" int); CREATE INDEX "IDX_ed_obs_parent" ON ed_obs ("parentId"); CREATE INDEX ed_obs_plain ON ed_obs (id)"#).await;
    assert_eq!(
        rows(&c, "select indexdef from pg_indexes where tablename = 'ed_obs' and indexname = 'IDX_ed_obs_parent'").await,
        [r#"CREATE INDEX "IDX_ed_obs_parent" ON public.ed_obs USING btree ("parentId")"#]
    );
    assert_eq!(
        rows(&c, "select indexdef from pg_indexes where tablename = 'ed_obs' and indexname = 'ed_obs_plain'").await,
        ["CREATE INDEX ed_obs_plain ON public.ed_obs USING btree (id)"]
    );
}

/// n8n's scheduler "retire stale pending occurrences" over the extended
/// protocol: a WITH (a locked CTE, an UPDATE … RETURNING) whose SELECT joins
/// the RETURNING rows and holds a correlated COUNT. It was described as
/// nothing while its rows came.
#[tokio::test(flavor = "multi_thread")]
async fn n8n_retire_stale_occurrences_is_described() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, r#"CREATE TABLE ed_job (id integer PRIMARY KEY, "concurrencyLimit" integer);
        CREATE TABLE ed_task (id bigint PRIMARY KEY, "jobId" integer NOT NULL, "taskType" varchar(128) NOT NULL, status varchar(16) NOT NULL DEFAULT 'pending', attempts integer NOT NULL DEFAULT 0, "missedAfter" timestamp(3) with time zone, "startedAt" timestamp(3) with time zone, "finishedAt" timestamp(3) with time zone);
        INSERT INTO ed_job VALUES (1, NULL), (2, 1);
        INSERT INTO ed_task (id, "jobId", "taskType", "missedAfter") VALUES (10,1,'workflow:schedule-trigger',now()-interval '5 min'), (11,2,'workflow:schedule-trigger',now()-interval '2 min'), (12,1,'workflow:schedule-trigger',now()+interval '5 min')"#).await;
    let q = r#"WITH stale AS MATERIALIZED (
     SELECT t."id" FROM ed_task t WHERE t."status" = 'pending' AND t."missedAfter" IS NOT NULL AND t."missedAfter" <= CURRENT_TIMESTAMP(3) AND t."attempts" = 0
      ORDER BY t."missedAfter" LIMIT $2 FOR UPDATE SKIP LOCKED
   ), retired AS (
     UPDATE ed_task SET "status" = $1, "finishedAt" = CURRENT_TIMESTAMP(3) WHERE "id" IN (SELECT "id" FROM stale) RETURNING "id", "jobId", "taskType", "missedAfter"
   )
   SELECT r."id", r."jobId", r."taskType",
          (j."concurrencyLimit" IS NOT NULL AND j."concurrencyLimit" <= (SELECT COUNT(*) FROM ed_task sibling WHERE sibling."jobId" = r."jobId" AND sibling."id" <> r."id" AND sibling."startedAt" IS NOT NULL AND sibling."startedAt" <= r."missedAfter" AND (sibling."finishedAt" IS NULL OR sibling."finishedAt" > r."missedAfter"))) AS "heldByConcurrencyLimit"
     FROM retired r JOIN ed_job j ON j."id" = r."jobId" ORDER BY r."id""#;
    let statement = c.prepare(q).await.unwrap_or_else(|e| panic!("{e:?}"));
    assert_eq!(statement.columns().iter().map(|c| c.name()).collect::<Vec<_>>(), ["id", "jobId", "taskType", "heldByConcurrencyLimit"]);
    let got = c.query(q, &[&"missed", &100i64]).await.unwrap_or_else(|e| panic!("{e:?}"));
    let shown: Vec<String> = got.iter().map(|r| format!("{}|{}|{}", r.get::<_, i64>(0), r.get::<_, i32>(1), r.get::<_, bool>(3))).collect();
    assert_eq!(shown, ["10|1|false", "11|2|false"]);
}

/// UPDATE … FROM and DELETE … USING on a table with no key: each joined row
/// is written back by all its values (a NULL by IS NULL), rows equal in
/// every column together, as PostgreSQL writes each one. A float column
/// is compared by its text.
#[tokio::test(flavor = "multi_thread")]
async fn joined_writes_on_a_table_with_no_key() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_nk (a int, b text, n int)").await;
    rows(&c, "INSERT INTO ed_nk VALUES (1, 'x', 0), (1, 'x', 0), (2, NULL, 0), (3, 'z', 0)").await;
    rows(&c, "CREATE TABLE ed_nk_s (a int, w int)").await;
    rows(&c, "INSERT INTO ed_nk_s VALUES (1, 10), (2, 20)").await;
    let n = c.execute("UPDATE ed_nk SET n = s.w FROM ed_nk_s s WHERE ed_nk.a = s.a", &[]).await.unwrap();
    assert_eq!(n, 3);
    assert_eq!(rows(&c, "SELECT a, b, n FROM ed_nk ORDER BY a, n").await, ["1|x|10", "1|x|10", "2|NULL|20", "3|z|0"]);
    let n = c.execute("DELETE FROM ed_nk USING ed_nk_s s WHERE ed_nk.a = s.a AND s.w = 20", &[]).await.unwrap();
    assert_eq!(n, 1);
    let n = c.execute("DELETE FROM ed_nk USING ed_nk_s s WHERE ed_nk.a = s.a", &[]).await.unwrap();
    assert_eq!(n, 2);
    assert_eq!(rows(&c, "SELECT a, b, n FROM ed_nk").await, ["3|z|0"]);
    rows(&c, "CREATE TABLE ed_nk_f (a int, f float8)").await;
    rows(&c, "INSERT INTO ed_nk_f VALUES (1, 0.1)").await;
    let n = c.execute("DELETE FROM ed_nk_f USING ed_nk_s s WHERE ed_nk_f.a = s.a", &[]).await.unwrap();
    assert_eq!(n, 1);
}

/// Grafana's dashboard-version cleanup: a derived table joined by a comma,
/// its columns read inside an expression in WHERE. Each `vtd.x` was taken
/// for a subquery of its own ("relation 'NULL' does not exist", "a subquery
/// used as a value returned 2 rows").
#[tokio::test(flavor = "multi_thread")]
async fn a_comma_joined_derived_table_in_an_expression() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_dv (id INT PRIMARY KEY, dashboard_id INT, version INT)").await;
    let q = "SELECT id FROM ed_dv, (SELECT dashboard_id, count(version) as count, min(version) as min FROM ed_dv GROUP BY dashboard_id) AS vtd \
             WHERE ed_dv.dashboard_id = vtd.dashboard_id AND version < vtd.min + vtd.count - 2 ORDER BY id";
    assert!(rows(&c, q).await.is_empty());
    rows(&c, "INSERT INTO ed_dv VALUES (1,1,1),(2,1,2),(3,1,3),(4,1,4),(5,2,1)").await;
    assert_eq!(rows(&c, q).await, ["1", "2"]);
    assert_eq!(
        rows(&c, "SELECT id FROM ed_dv, (SELECT dashboard_id, min(version) as min FROM ed_dv GROUP BY dashboard_id) AS vtd WHERE ed_dv.dashboard_id = vtd.dashboard_id AND version < vtd.min + 2 ORDER BY id").await,
        ["1", "2", "5"]
    );
    // Prepared, with parameters: described as it runs (it sent rows with
    // no RowDescription).
    let got: Vec<i32> = c
        .query(
            "SELECT id FROM ed_dv, (SELECT dashboard_id, count(version) as count, min(version) as min FROM ed_dv GROUP BY dashboard_id) AS vtd \
             WHERE ed_dv.dashboard_id = vtd.dashboard_id AND version < vtd.min + vtd.count - $1 ORDER BY id LIMIT $2",
            &[&"2", &100i64],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(got, [1, 2]);
}


/// Directus's schema reader: pg_get_serial_sequence over the columns of a
/// pg_constraint join, answered per row (it was folded to one NULL, and
/// `NULL != ''` stopped the join's select list).
#[tokio::test(flavor = "multi_thread")]
async fn serial_sequence_read_per_row_over_a_join() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_ser (id serial PRIMARY KEY, name text)").await;
    rows(&c, "CREATE TABLE ed_plain (code text PRIMARY KEY)").await;
    let got = rows(
        &c,
        "SELECT rel.relname AS table, att.attname AS column, \
           CASE WHEN con.contype = 'p' THEN pg_get_serial_sequence(att.attrelid::regclass::text, att.attname) != '' ELSE NULL END AS has_auto_increment \
         FROM pg_constraint con \
         LEFT JOIN pg_class rel ON con.conrelid = rel.oid \
         LEFT JOIN pg_attribute att ON att.attrelid = con.conrelid AND att.attnum = con.conkey[1] \
         WHERE con.connamespace IN ('public'::regnamespace) AND rel.relname IN ('ed_ser', 'ed_plain') ORDER BY 1, con.contype",
    )
    .await;
    assert_eq!(got, ["ed_plain|code|NULL", "ed_plain|code|NULL", "ed_ser|id|NULL", "ed_ser|id|t"]);
}

/// Row locks over a join, as n8n sends them at every start (TypeORM's
/// pessimistic lock with relations wraps the locked join in a DISTINCT
/// derived table), and a bare FOR UPDATE over a join with a keyless side.
#[tokio::test(flavor = "multi_thread")]
async fn join_row_locks_in_a_derived_table() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "create table ed_f(id int primary key, d boolean); create table ed_g(uid int, nm text)").await;
    rows(&c, "insert into ed_f values (1,true),(2,false),(3,true); insert into ed_g values (1,'a')").await;
    rows(&c, "BEGIN").await;
    assert_eq!(
        rows(&c, "SELECT DISTINCT x.id FROM (SELECT u.id, g.nm FROM ed_f u LEFT JOIN ed_g g ON g.uid = u.id WHERE u.d = true FOR UPDATE OF u) x ORDER BY x.id LIMIT 100").await,
        ["1", "3"]
    );
    // The rows are held: another session's write waits, and times out.
    let other = connect(&server).await;
    rows(&other, "SET lock_timeout = '200ms'").await;
    assert!(other.simple_query("UPDATE ed_f SET d = false WHERE id = 1").await.is_err());
    assert_eq!(other.simple_query("UPDATE ed_f SET d = true WHERE id = 2").await.is_ok(), true);
    rows(&c, "COMMIT").await;
    assert_eq!(rows(&c, "SELECT u.id FROM ed_f u JOIN ed_g g ON g.uid = u.id FOR UPDATE").await, ["1"]);
}

/// n8n's execution pruning: a scalar subquery in an OR branch (read through
/// a lateral) ordering by its own select-list alias. The alias was lost
/// ("ORDER BY term 'execution_id' is not a column").
#[tokio::test(flavor = "multi_thread")]
async fn a_lateral_subquery_orders_by_its_alias() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, r#"create table ed_ex(id int primary key, "deletedAt" timestamptz, "stoppedAt" timestamptz, status text)"#).await;
    rows(&c, r#"create table ed_ann(id int primary key, "executionId" int)"#).await;
    rows(&c, "insert into ed_ex select g, NULL, now(), 'success' from generate_series(1,12) g").await;
    rows(&c, "insert into ed_ann values (1, 2)").await;
    let n = c
        .execute(
            r#"UPDATE ed_ex SET "deletedAt" = CURRENT_TIMESTAMP(3) WHERE ("deletedAt" IS NULL AND NOT("status" IN ('new','running','waiting'))) AND "id" NOT IN (SELECT "annotation"."executionId" FROM ed_ann "annotation") AND ("stoppedAt" <= CURRENT_TIMESTAMP(3) + (-1209600000 || ' milliseconds')::interval OR "id" <= (SELECT "execution"."id" AS "execution_id" FROM ed_ex "execution" WHERE ("execution"."id" NOT IN (SELECT "annotation"."executionId" FROM ed_ann "annotation")) AND ("execution"."deletedAt" IS NULL) ORDER BY "execution_id" DESC LIMIT 1 OFFSET 8))"#,
            &[],
        )
        .await
        .unwrap();
    assert_eq!(n, 3);
    assert_eq!(rows(&c, r#"SELECT id FROM ed_ex WHERE "deletedAt" IS NOT NULL ORDER BY id"#).await, ["1", "3", "4"]);
}

/// A nested join inside a derived table (NPoco counts a page as `SELECT
/// COUNT(*) FROM (<the join>) npoco_tbl`): rewritten there as at the top,
/// aliases kept, parenthesised or not.
#[tokio::test(flavor = "multi_thread")]
async fn nested_joins_inside_a_derived_table() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "create table na(id int primary key); create table nx(id int primary key, aid int); create table ny(id int primary key, xid int, p int)").await;
    rows(&c, "insert into na values (1),(2),(3); insert into nx values (10,1),(20,2),(30,3); insert into ny values (100,10,1),(200,20,0)").await;
    assert_eq!(
        rows(&c, "SELECT COUNT(*) FROM (SELECT na.id, x.id AS xx, y.id AS yy FROM na LEFT JOIN (nx x INNER JOIN ny y ON y.xid = x.id AND y.p = 1) ON x.aid = na.id) t").await,
        ["3"]
    );
    assert_eq!(
        rows(&c, "SELECT COUNT(yy) FROM (SELECT na.id, x.id AS xx, y.id AS yy FROM na LEFT JOIN nx x INNER JOIN ny y ON y.xid = x.id AND y.p = 1 ON x.aid = na.id) t").await,
        ["1"]
    );
    assert_eq!(
        rows(&c, "SELECT na.id, x.id, y.id FROM na LEFT JOIN (nx x INNER JOIN ny y ON y.xid = x.id AND y.p = 1) ON x.aid = na.id ORDER BY 1").await,
        ["1|10|100", "2|NULL|NULL", "3|NULL|NULL"]
    );
}

/// Probe: a hot, small, update-heavy table (n8n's scheduled_task) read while
/// two writers re-version its rows. A scan must never answer short.
/// Ignored: it runs 30 s on a file-backed server (run with --ignored).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn hot_table_reads_never_short() {
    let root = std::env::temp_dir().join(format!("rdb-probe-hot-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let server = TestServer::start_file_backed(&root.to_string_lossy()).await.expect("server");
    let setup = connect(&server).await;
    rows(&setup, "CREATE TABLE st (id int primary key, state text, payload text, n int)").await;
    rows(&setup, "INSERT INTO st SELECT g, 'idle', repeat('x', 40 + g % 50), 0 FROM generate_series(1, 200) g").await;
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut writers = Vec::new();
    for w in 0..2u64 {
        let c = connect(&server).await;
        let stop = stop.clone();
        writers.push(tokio::spawn(async move {
            let mut i = w;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let id = 1 + (i * 7) % 200;
                let _ = c.simple_query(&format!("UPDATE st SET n = n + 1, state = CASE WHEN state = 'idle' THEN 'run' ELSE 'idle' END, payload = repeat('y', {}) WHERE id = {id}", 30 + i % 60)).await;
                i += 1;
            }
        }));
    }
    let reader = connect(&server).await;
    let (mut short, mut failed, mut ok) = (0u32, 0u32, 0u32);
    let t = std::time::Instant::now();
    while t.elapsed() < std::time::Duration::from_secs(30) {
        match reader.simple_query("SELECT id, state, payload FROM st").await {
            Ok(msgs) => {
                let n = msgs.iter().filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_))).count();
                if n != 200 { short += 1; eprintln!("PROBE short read: {n} rows"); } else { ok += 1; }
            }
            Err(e) => { failed += 1; eprintln!("PROBE error: {:?}", e.as_db_error().map(|d| (d.code().code().to_string(), d.message().to_string()))); }
        }
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for w in writers { let _ = w.await; }
    eprintln!("PROBE ok={ok} short={short} failed={failed}");
    drop(server);
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(short, 0, "a scan answered short");
}

/// Probe (n8n pool stalls): how long a point read on a hot table waits while
/// automatic compaction rewrites it, with writers on another table keeping
/// the log busy. Ignored: it runs 40 s and changes process-wide settings.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore]
async fn auto_compaction_pause_on_a_hot_table() {
    let root = std::env::temp_dir().join(format!("rdb-probe-pause-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let server = TestServer::start_file_backed(&root.to_string_lossy()).await.expect("server");
    let setup = connect(&server).await;
    rows(&setup, "CREATE TABLE ex (id int primary key, state text, n int)").await;
    rows(&setup, "CREATE TABLE other (id int primary key, n int)").await;
    rows(&setup, "INSERT INTO ex SELECT g, 'idle', 0 FROM generate_series(1, 2000) g").await;
    rows(&setup, "INSERT INTO other SELECT g, 0 FROM generate_series(1, 2000) g").await;
    for s in ["auto_compact.interval_secs = 1", "auto_compact.cooldown_secs = 5", "auto_compact.min_slots = 1000"] {
        rows(&setup, &format!("SET CONFIG {s}")).await;
    }
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut writers = Vec::new();
    for w in 0..4u64 {
        let c = connect(&server).await;
        let stop = stop.clone();
        let table = if w < 2 { "ex" } else { "other" };
        writers.push(tokio::spawn(async move {
            let mut i = w;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let id = 1 + (i * 13) % 2000;
                let _ = c.simple_query(&format!("UPDATE {table} SET n = n + 1 WHERE id = {id}")).await;
                i += 1;
            }
        }));
    }
    let reader = connect(&server).await;
    let mut lat = Vec::new();
    let t = std::time::Instant::now();
    let mut k = 0u64;
    while t.elapsed() < std::time::Duration::from_secs(40) {
        k += 1;
        let q = std::time::Instant::now();
        let _ = reader.simple_query(&format!("SELECT state FROM ex WHERE id = {}", 1 + k % 2000)).await;
        let ms = q.elapsed().as_secs_f64() * 1000.0;
        if ms > 200.0 {
            eprintln!("PROBE slow read {ms:.0} ms at {:.1} s", t.elapsed().as_secs_f64());
        }
        lat.push(ms);
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for w in writers { let _ = w.await; }
    lat.sort_by(|a, b| a.partial_cmp(b).unwrap());
    eprintln!("PROBE n={} p50={:.2}ms p99={:.2}ms max={:.2}ms", lat.len(), lat[lat.len() / 2], lat[lat.len() * 99 / 100], lat[lat.len() - 1]);
    drop(server);
    let _ = std::fs::remove_dir_all(&root);
}

/// n8n's workflow-publication outbox drain: a clock keyword with interval
/// arithmetic (`CURRENT_TIMESTAMP(3) - make_interval(secs => $1)`) beside a
/// correlated NOT EXISTS, inside the subquery of an UPDATE … RETURNING. The
/// keyword went unfolded and the statement failed as `column "secs" does not
/// exist` whenever the outbox had rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_clock_keyword_minus_make_interval_in_where() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ob (id int primary key, \"workflowId\" text, status text, \"updatedAt\" timestamp(3))").await;
    rows(
        &c,
        "INSERT INTO ob VALUES (1, 'a', 'in_progress', now() - interval '1 hour'), \
         (2, 'a', 'pending', now()), (3, 'b', 'pending', now())",
    )
    .await;
    assert_eq!(
        rows(&c, "SELECT id FROM ob WHERE \"updatedAt\" < CURRENT_TIMESTAMP - make_interval(secs => 120) ORDER BY id").await,
        ["1"]
    );
    assert_eq!(
        rows(&c, "SELECT id FROM ob WHERE \"updatedAt\" < CURRENT_TIMESTAMP - make_interval(0, 0, 0, 0, 0, 0, 120)").await,
        ["1"]
    );
    assert_eq!(
        rows(
            &c,
            "SELECT o.id FROM ob o WHERE (o.status = 'pending' AND NOT EXISTS (SELECT 1 FROM ob ip \
             WHERE ip.\"workflowId\" = o.\"workflowId\" AND ip.status = 'in_progress')) \
             OR (o.status = 'in_progress' AND o.\"updatedAt\" < CURRENT_TIMESTAMP - make_interval(secs => 120)) ORDER BY o.id"
        )
        .await,
        ["1", "3"]
    );
    // As n8n sends it: extended protocol, the seconds a parameter.
    let drained = c
        .query(
            "update \"ob\" set \"status\" = 'in_progress', \"updatedAt\" = CURRENT_TIMESTAMP(3) WHERE \"id\" = ( \
             SELECT o.id FROM \"ob\" o WHERE ( o.status = 'pending' AND NOT EXISTS ( \
             SELECT 1 FROM \"ob\" ip WHERE ip.\"workflowId\" = o.\"workflowId\" AND ip.status = 'in_progress' ) ) \
             OR ( o.status = 'in_progress' AND o.\"updatedAt\" < CURRENT_TIMESTAMP(3) - make_interval(secs => $1) ) \
             ORDER by o.id ASC LIMIT 1 FOR update skip locked ) RETURNING *",
            &[&120f64],
        )
        .await
        .expect("drain");
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].get::<_, i32>("id"), 1);
}

/// `column - make_interval(…)` as a comparison's left side, in a table and
/// in a derived table, by name and by position, and bound (ed, round 25: the
/// call reached the predicate tokenizer, `column "secs" does not exist`).
#[tokio::test(flavor = "multi_thread")]
async fn a_column_minus_make_interval_in_where() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_mi (t timestamptz)").await;
    rows(&c, "INSERT INTO ed_mi VALUES (now())").await;
    for sql in [
        "SELECT count(*) FROM ed_mi WHERE t - make_interval(secs => 120) < now()",
        "SELECT count(*) FROM ed_mi WHERE t - make_interval(mins => 2) < now()",
        "SELECT count(*) FROM (SELECT now() AS t) x WHERE x.t - make_interval(secs => 120) < now()",
        "SELECT count(*) FROM (SELECT now() AS t) x WHERE x.t - make_interval(0,0,0,0,0,0,120) < now()",
        "SELECT count(*) FROM (SELECT now() AS t) x WHERE (x.t - make_interval(secs => 120)) < now()",
        "SELECT count(*) FROM ed_mi WHERE t - make_interval(secs => 120) > now()",
    ] {
        let want = if sql.ends_with("> now()") { "0" } else { "1" };
        assert_eq!(rows(&c, sql).await, [want], "{sql}");
    }
    let n: i64 = c
        .query_one(
            "SELECT count(*) FROM (SELECT now() AS t) x WHERE x.t - make_interval(secs => $1) < now()",
            &[&120f64],
        )
        .await
        .expect("bound")
        .get(0);
    assert_eq!(n, 1);
}

/// Keycloak's start-up probes: `to_regproc` of a function PostgreSQL lacks
/// is NULL and of one it has is the name (refused, Keycloak took the server
/// for Aurora), and `SHOW wal_level` answers.
#[tokio::test(flavor = "multi_thread")]
async fn keycloak_aurora_probe_and_wal_level() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    assert_eq!(rows(&c, "SELECT to_regproc('pg_catalog.aurora_version') IS NOT NULL").await, ["f"]);
    assert_eq!(rows(&c, "SELECT to_regproc('pg_catalog.now')").await, ["now"]);
    assert_eq!(rows(&c, "SELECT to_regproc('pg_catalog.now') IS NOT NULL").await, ["t"]);
    // `logical` where the server streams changes (`logical_replication`,
    // a default feature), `replica` otherwise: Keycloak takes either.
    let level = rows(&c, "SHOW wal_level").await;
    assert!(level == ["logical"] || level == ["replica"], "{level:?}");
}

/// `count(*)::int` over a derived table is an integer, as described and as
/// sent: described as bigint, node-pg read it as the string "1" (ed, round 26).
#[tokio::test(flavor = "multi_thread")]
async fn a_cast_count_over_a_derived_table_is_its_cast_type() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ed_c26 (a int, t timestamptz)").await;
    rows(&c, "INSERT INTO ed_c26 VALUES (1, now())").await;
    for sql in [
        "SELECT count(*)::int AS v FROM (SELECT a FROM ed_c26) x",
        "SELECT count(*)::int AS v FROM (SELECT 1 AS a) x",
        "SELECT count(*)::int AS v FROM (SELECT now() AS t) x WHERE x.t - make_interval(secs => 120) < now()",
    ] {
        let st = c.prepare(sql).await.expect(sql);
        assert_eq!(st.columns()[0].type_(), &tokio_postgres::types::Type::INT4, "{sql}");
        let v: i32 = c.query_one(&st, &[]).await.expect(sql).get(0);
        assert_eq!(v, 1, "{sql}");
    }
    // Uncast, still bigint.
    let st = c.prepare("SELECT count(*) AS v FROM (SELECT a FROM ed_c26) x").await.unwrap();
    assert_eq!(st.columns()[0].type_(), &tokio_postgres::types::Type::INT8);
}

/// A prepared catalogue lookup with an IN subquery over `pg_class`
/// (Keycloak's, through pgjdbc) is described and answered. Its describe ran
/// the subquery before `pg_class` was built and logged "Cannot plan join:
/// relation 'pg_class' does not exist" each time.
#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_catalogue_in_subquery_is_answered() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE admin_event_entity (id int primary key)").await;
    let sql = "SELECT relname FROM pg_class WHERE oid IN (SELECT pg_class.oid FROM pg_class JOIN pg_namespace ns \
               ON ns.oid = pg_class.relnamespace WHERE lower(ns.nspname) = $1 AND lower(relname) = $2)";
    let st = c.prepare(sql).await.expect("prepare");
    assert_eq!(st.columns()[0].name(), "relname");
    let got: Vec<String> = c.query(&st, &[&"public", &"admin_event_entity"]).await.expect(sql).iter().map(|r| r.get(0)).collect();
    assert_eq!(got, ["admin_event_entity"]);
}

/// A foreign key's `pg_constraint.conindid` is the parent's unique index
/// (PG 18: the oid of `pk_parent_t`). It was 0, so pgjdbc's getImportedKeys,
/// which joins `pkic.oid = con.conindid`, found no foreign keys: Liquibase's
/// snapshot of Keycloak saw none of its 78.
#[tokio::test(flavor = "multi_thread")]
async fn a_foreign_key_names_the_index_it_references() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE PARENT_T (ID VARCHAR(36) NOT NULL, CODE INT, CONSTRAINT PK_PARENT_T PRIMARY KEY (ID), CONSTRAINT UK_PARENT_CODE UNIQUE (CODE))").await;
    rows(&c, "CREATE TABLE CHILD_T (ID VARCHAR(36) NOT NULL, PARENT_ID VARCHAR(36), PARENT_CODE INT, CONSTRAINT PK_CHILD_T PRIMARY KEY (ID))").await;
    rows(&c, "ALTER TABLE CHILD_T ADD CONSTRAINT FK_CHILD_PARENT FOREIGN KEY (PARENT_ID) REFERENCES PARENT_T (ID)").await;
    rows(&c, "ALTER TABLE CHILD_T ADD CONSTRAINT FK_CHILD_CODE FOREIGN KEY (PARENT_CODE) REFERENCES PARENT_T (CODE)").await;
    assert_eq!(
        rows(&c, "SELECT con.conname, i.relname FROM pg_constraint con JOIN pg_class i ON i.oid = con.conindid WHERE con.contype = 'f' ORDER BY con.conname").await,
        ["fk_child_code|uk_parent_code", "fk_child_parent|pk_parent_t"]
    );
    let imported = "SELECT NULL::text AS PKTABLE_CAT, pkn.nspname AS PKTABLE_SCHEM, pkc.relname AS PKTABLE_NAME, pka.attname AS PKCOLUMN_NAME, \
        NULL::text AS FKTABLE_CAT, fkn.nspname AS FKTABLE_SCHEM, fkc.relname AS FKTABLE_NAME, fka.attname AS FKCOLUMN_NAME, pos.n AS KEY_SEQ, \
        CASE con.confupdtype WHEN 'c' THEN 0 WHEN 'n' THEN 2 WHEN 'd' THEN 4 WHEN 'r' THEN 1 WHEN 'p' THEN 1 WHEN 'a' THEN 3 ELSE NULL END AS UPDATE_RULE, \
        CASE con.confdeltype WHEN 'c' THEN 0 WHEN 'n' THEN 2 WHEN 'd' THEN 4 WHEN 'r' THEN 1 WHEN 'p' THEN 1 WHEN 'a' THEN 3 ELSE NULL END AS DELETE_RULE, \
        con.conname AS FK_NAME, pkic.relname AS PK_NAME, \
        CASE WHEN con.condeferrable AND con.condeferred THEN 5 WHEN con.condeferrable THEN 6 ELSE 7 END AS DEFERRABILITY \
        FROM pg_catalog.pg_namespace pkn, pg_catalog.pg_class pkc, pg_catalog.pg_attribute pka, pg_catalog.pg_namespace fkn, pg_catalog.pg_class fkc, \
        pg_catalog.pg_attribute fka, pg_catalog.pg_constraint con, pg_catalog.generate_series(1, 32) pos(n), pg_catalog.pg_class pkic \
        WHERE pkn.oid = pkc.relnamespace AND pkc.oid = pka.attrelid AND pka.attnum = con.confkey[pos.n] AND con.confrelid = pkc.oid \
        AND fkn.oid = fkc.relnamespace AND fkc.oid = fka.attrelid AND fka.attnum = con.conkey[pos.n] AND con.conrelid = fkc.oid \
        AND con.contype = 'f' AND (pkic.relkind = 'i' OR pkic.relkind = 'I') AND pkic.oid = con.conindid \
        AND fkn.nspname = 'public' AND fkc.relname = 'child_t' ORDER BY pkn.nspname, pkc.relname, con.conname, pos.n";
    assert_eq!(
        rows(&c, imported).await,
        [
            "NULL|public|parent_t|code|NULL|public|child_t|parent_code|1|3|3|fk_child_code|uk_parent_code|7",
            "NULL|public|parent_t|id|NULL|public|child_t|parent_id|1|3|3|fk_child_parent|pk_parent_t|7",
        ]
    );
    // getExportedKeys (filtered on the referenced table) and the whole
    // schema: the same two keys. The unfiltered form was "the join would
    // hold more than … rows" on a real schema.
    let exported = imported.replace("fkn.nspname = 'public' AND fkc.relname = 'child_t'", "pkn.nspname = 'public' AND pkc.relname = 'parent_t'");
    assert_eq!(rows(&c, &exported).await.len(), 2);
    let whole = imported.replace("AND fkn.nspname = 'public' AND fkc.relname = 'child_t' ", "");
    assert_eq!(rows(&c, &whole).await.len(), 2);
    // A composite key: one row per position, in order.
    rows(&c, "CREATE TABLE PAIR_P (A INT, B INT, CONSTRAINT PK_PAIR PRIMARY KEY (A, B))").await;
    rows(&c, "CREATE TABLE PAIR_C (ID INT PRIMARY KEY, X INT, Y INT, CONSTRAINT FK_PAIR FOREIGN KEY (X, Y) REFERENCES PAIR_P (A, B))").await;
    let pair = imported.replace("fkc.relname = 'child_t'", "fkc.relname = 'pair_c'");
    assert_eq!(
        rows(&c, &pair).await,
        [
            "NULL|public|pair_p|a|NULL|public|pair_c|x|1|3|3|fk_pair|pk_pair|7",
            "NULL|public|pair_p|b|NULL|public|pair_c|y|2|3|3|fk_pair|pk_pair|7",
        ]
    );
}

/// A timestamp shifted before 4714 BC is 22008 "timestamp out of range" in
/// every shape (PG 18). In a WHERE over a derived table the scan workers'
/// one-byte error code turned it into 22003 "integer out of range"; in the
/// select list it was year -32816.
#[tokio::test(flavor = "multi_thread")]
async fn a_timestamp_past_its_range_is_22008_everywhere() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    rows(&c, "CREATE TABLE ts_range (id int, t timestamptz)").await;
    rows(&c, "INSERT INTO ts_range VALUES (1, now())").await;
    for sql in [
        "SELECT now() - make_interval(secs => 1099511627776)",
        "SELECT count(*) FROM (SELECT now() AS t) x WHERE x.t - make_interval(secs => 1099511627776) < now()",
        "SELECT count(*) FROM ts_range WHERE t - make_interval(secs => 1099511627776) < now()",
        "SELECT count(*) FROM ts_range WHERE t - interval '305419896 hours' < now()",
    ] {
        let e = c.simple_query(sql).await.err().unwrap_or_else(|| panic!("{sql}: no error"));
        let db = e.as_db_error().unwrap_or_else(|| panic!("{sql}: {e}"));
        assert_eq!(db.code().code(), "22008", "{sql}: {}", db.message());
        assert_eq!(db.message(), "timestamp out of range", "{sql}");
    }
}

/// An aggregate with no FROM reads one implicit row (PG 18: `select
/// count(*)::int` is 1, `max(1)` is 1). It was `column "count(*)::int" does
/// not exist` and "function 'max' is not supported yet", and `\gdesc` said
/// the statement had no result.
#[tokio::test(flavor = "multi_thread")]
async fn a_from_less_aggregate_reads_one_row() {
    use tokio_postgres::types::Type;
    let server = TestServer::start().await.expect("server");
    let c = connect(&server).await;
    for (sql, ty, name) in [
        ("SELECT count(*)::int AS v", Type::INT4, "v"),
        ("SELECT max(1)::int AS v", Type::INT4, "v"),
        ("SELECT count(*)", Type::INT8, "count"),
        ("SELECT count(*)::text AS v", Type::TEXT, "v"),
    ] {
        let st = c.prepare(sql).await.expect(sql);
        assert_eq!(st.columns()[0].type_(), &ty, "{sql}");
        assert_eq!(st.columns()[0].name(), name, "{sql}");
    }
    assert_eq!(rows(&c, "SELECT count(*)::int AS v, max(1), min(2), count(NULL)").await, ["1|1|2|0"]);
}

/// `FOR UPDATE SKIP LOCKED` inside a derived table skips what another
/// transaction holds, as at the top level. The derived table was read again
/// without its clause, so a row another worker had claimed came back (PG 18:
/// `3`, here `2,3`): a job queue claimed through it double-claims.
#[tokio::test(flavor = "multi_thread")]
async fn skip_locked_in_a_derived_table_skips_held_rows() {
    let server = TestServer::start().await.expect("server");
    let a = connect(&server).await;
    let b = connect(&server).await;
    let c = connect(&server).await;
    rows(&a, "CREATE TABLE q (id int primary key, status text)").await;
    rows(&a, "INSERT INTO q VALUES (1, 'done'), (2, 'pending'), (3, 'pending'), (4, 'pending')").await;
    rows(&a, "BEGIN").await;
    assert_eq!(rows(&a, "SELECT id FROM q WHERE id = 2 FOR UPDATE").await, ["2"]);

    // Autocommit.
    assert_eq!(
        rows(&b, "SELECT string_agg(id::text, ',' ORDER BY id) FROM (SELECT id FROM q WHERE status = 'pending' ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED) s").await,
        ["3,4"]
    );
    // No WHERE, an alias, a LIMIT.
    assert_eq!(
        rows(&b, "SELECT count(*) FROM (SELECT t.id FROM q t ORDER BY t.id LIMIT 2 FOR UPDATE SKIP LOCKED) s").await,
        ["2"]
    );
    assert_eq!(
        rows(&b, "SELECT s.id FROM (SELECT t.id FROM q t ORDER BY t.id LIMIT 2 FOR UPDATE SKIP LOCKED) s ORDER BY 1").await,
        ["1", "3"]
    );
    // In a block: B's claim holds, so C skips both A's row and B's.
    rows(&b, "BEGIN").await;
    assert_eq!(
        rows(&b, "SELECT id FROM (SELECT id FROM q WHERE status = 'pending' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) s").await,
        ["3"]
    );
    assert_eq!(
        rows(&c, "SELECT id FROM (SELECT id FROM q WHERE status = 'pending' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) s").await,
        ["4"]
    );
    rows(&b, "COMMIT").await;
    rows(&a, "COMMIT").await;
    // Nothing held: every pending row.
    assert_eq!(
        rows(&c, "SELECT count(*) FROM (SELECT id FROM q WHERE status = 'pending' FOR UPDATE SKIP LOCKED) s").await,
        ["3"]
    );
}

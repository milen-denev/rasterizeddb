//! What a deployment's least-privilege script and its start-up posture check
//! ask of the server: `REVOKE CREATE ON SCHEMA public FROM PUBLIC` takes
//! effect, the privilege functions answer for `current_user` and for the
//! oids of a catalogue query, `information_schema.column_privileges` lists
//! the column grants, and a `DO` block may use the `CASE` statement.
//! Expectations are PostgreSQL's.

use rasterizeddb_compat::TestServer;
use rasterizeddb_core::auth::AuthMethod;
use rasterizeddb_core::pgwire::TlsMode;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

async fn rows(c: &Client, sql: &str) -> Vec<String> {
    c.simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).unwrap_or("NULL").to_string()).collect::<Vec<_>>().join("|"))
            }
            _ => None,
        })
        .collect()
}

async fn run(c: &Client, sql: &str) {
    c.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

async fn refused(c: &Client, sql: &str) -> String {
    match c.simple_query(sql).await {
        Ok(_) => panic!("accepted: {sql}"),
        Err(e) => e.code().map(|c| c.code().to_string()).unwrap_or_else(|| format!("no code: {e}")),
    }
}

async fn connect(url: &str) -> Client {
    let (c, conn) = tokio_postgres::connect(url, NoTls).await.unwrap_or_else(|e| panic!("connect {url}: {e}"));
    tokio::spawn(conn);
    c
}

const POSTURE: &str = "SELECT current_user::text AS role, r.rolsuper AS superuser, r.rolcreaterole AS create_role,
       has_schema_privilege(current_user, n.oid, 'CREATE') AS create_in_schema,
       has_database_privilege(current_user, current_database(), 'CREATE') AS create_in_database,
       pg_has_role(current_user, n.nspowner, 'MEMBER') AS owns_schema,
       (SELECT count(*) FROM pg_class c WHERE c.relnamespace = n.oid AND pg_has_role(current_user, c.relowner, 'MEMBER'))::bigint AS owned_relations,
       (SELECT count(*) FROM pg_class c WHERE c.relnamespace = n.oid AND c.relkind IN ('r', 'p')
           AND (has_table_privilege(current_user, c.oid, 'TRUNCATE') OR has_table_privilege(current_user, c.oid, 'TRIGGER')))::bigint AS truncate_or_trigger_tables
  FROM pg_roles r, pg_namespace n WHERE r.rolname = current_user AND n.nspname = 'public'";

#[tokio::test(flavor = "multi_thread")]
async fn a_narrow_role_is_narrow_and_can_prove_it() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some("s3cret")).await.expect("server");
    let admin = connect(&server.url_as("rasterized", Some("s3cret"))).await;

    run(&admin, "CREATE TABLE acct (id INT PRIMARY KEY, name TEXT, secret TEXT)").await;
    run(&admin, "CREATE VIEW acct_v AS SELECT id, name FROM acct").await;
    run(&admin, "CREATE ROLE app_owner NOLOGIN").await;
    run(&admin, "CREATE ROLE app_client LOGIN PASSWORD 'pw'").await;
    let client = connect(&server.url_as("app_client", Some("pw"))).await;

    // A new database's `public` is PostgreSQL 15's: PUBLIC may not create.
    // `GRANT CREATE … TO PUBLIC` gives the old default back, every role may.
    assert_eq!(rows(&client, "SELECT has_schema_privilege(current_user, 'public', 'CREATE')").await, vec!["f"]);
    run(&admin, "GRANT CREATE ON SCHEMA public TO PUBLIC").await;
    assert_eq!(rows(&client, "SELECT has_schema_privilege(current_user, 'public', 'CREATE')").await, vec!["t"]);
    run(&client, "CREATE TABLE early (id INT)").await;
    run(&admin, "DROP TABLE early").await;

    // The role script. The words of a target may be any number of spaces apart.
    run(&admin, "ALTER SCHEMA public OWNER TO app_owner").await;
    run(&admin, "REVOKE CREATE ON SCHEMA public FROM PUBLIC").await;
    run(&admin, "REVOKE ALL ON ALL TABLES    IN SCHEMA public FROM app_client").await;
    run(&admin, "REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM app_client").await;
    run(&admin, "REVOKE ALL ON ALL FUNCTIONS IN SCHEMA public FROM app_client").await;
    run(
        &admin,
        "DO $$ DECLARE obj record; BEGIN
           FOR obj IN SELECT c.relname, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                      WHERE n.nspname = 'public' AND c.relkind IN ('r', 'v') LOOP
             CASE obj.relkind
               WHEN 'v' THEN EXECUTE format('ALTER VIEW %I OWNER TO app_owner', obj.relname);
               ELSE EXECUTE format('ALTER TABLE %I OWNER TO app_owner', obj.relname);
             END CASE;
           END LOOP;
         END $$",
    )
    .await;
    assert_eq!(
        rows(&admin, "SELECT tablename, tableowner FROM pg_tables WHERE tablename = 'acct'").await,
        vec!["acct|app_owner"]
    );
    run(&admin, "GRANT SELECT ON acct TO app_client").await;
    run(&admin, "GRANT UPDATE (name) ON acct TO app_client").await;
    run(&admin, "GRANT INSERT (id, name) ON acct TO app_client").await;

    // The column grants are listed, and enforced.
    assert_eq!(
        rows(
            &admin,
            "SELECT column_name, privilege_type FROM information_schema.column_privileges \
             WHERE grantee = 'app_client' AND table_name = 'acct' ORDER BY 1, 2"
        )
        .await,
        vec!["id|INSERT", "id|SELECT", "name|INSERT", "name|SELECT", "name|UPDATE", "secret|SELECT"]
    );
    run(&client, "INSERT INTO acct (id, name) VALUES (1, 'a')").await;
    assert_eq!(refused(&client, "INSERT INTO acct (id, name, secret) VALUES (2, 'b', 's')").await, "42501");
    run(&client, "UPDATE acct SET name = 'z' WHERE id = 1").await;
    assert_eq!(refused(&client, "UPDATE acct SET secret = 'z' WHERE id = 1").await, "42501");
    assert_eq!(refused(&client, "DELETE FROM acct WHERE id = 1").await, "42501");

    // The posture check, as the narrow role and as a superuser.
    assert_eq!(rows(&client, POSTURE).await, vec!["app_client|f|f|f|f|f|0|0"]);
    let seen = rows(&admin, POSTURE).await;
    assert!(seen[0].starts_with("rasterized|t|"), "{seen:?}");
    assert!(seen[0].contains("|t|t|t|"), "a superuser may do all of it: {seen:?}");

    // The script's closing verification: what the role can read.
    assert_eq!(
        rows(
            &admin,
            "SELECT 'table' AS kind, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
              WHERE n.nspname = 'public' AND c.relkind = 'r' AND has_table_privilege('app_client', c.oid, 'SELECT') \
             UNION ALL \
             SELECT 'view', c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
              WHERE n.nspname = 'public' AND c.relkind = 'v' AND has_table_privilege('app_client', c.oid, 'SELECT')"
        )
        .await,
        vec!["table|acct"]
    );
    assert_eq!(
        rows(
            &admin,
            "SELECT has_table_privilege('app_client', 'acct', 'SELECT'), has_table_privilege('app_client', 'acct', 'TRUNCATE'), \
                    has_any_column_privilege('app_client', 'acct', 'UPDATE'), pg_has_role('app_client', 'app_owner', 'MEMBER')"
        )
        .await,
        vec!["t|f|t|f"]
    );

    // CREATE on the schema is gone for every kind of object; a temporary table is not one.
    for sql in [
        "CREATE TABLE mine (id INT)",
        "CREATE TABLE mine AS SELECT 1 AS a",
        "CREATE VIEW mine_v AS SELECT 1 AS a",
        "CREATE SEQUENCE mine_s",
        "CREATE FUNCTION mine_f() RETURNS INT LANGUAGE sql AS 'SELECT 1'",
        "CREATE TYPE mine_t AS ENUM ('a')",
    ] {
        assert_eq!(refused(&client, sql).await, "42501", "{sql}");
    }
    run(&client, "CREATE TEMP TABLE scratch (id INT)").await;
    // Only the schema's owner or a superuser changes that.
    // PostgreSQL answers this with a warning and grants nothing; so does
    // RDB: the statement passes and the role still may not create.
    run(&client, "GRANT CREATE ON SCHEMA public TO app_client").await;
    assert_eq!(refused(&client, "CREATE TABLE still_not (id INT)").await, "42501");

    // A grantee of CREATE, and a member of one, may create again.
    run(&admin, "GRANT CREATE ON SCHEMA public TO app_client").await;
    assert_eq!(rows(&client, "SELECT has_schema_privilege(current_user, 'public', 'CREATE')").await, vec!["t"]);
    run(&client, "CREATE TABLE mine (id INT)").await;
    run(&admin, "REVOKE CREATE ON SCHEMA public FROM app_client").await;
    assert_eq!(refused(&client, "CREATE TABLE mine2 (id INT)").await, "42501");
    run(&admin, "GRANT app_owner TO app_client").await;
    run(&client, "CREATE TABLE mine2 (id INT)").await;
    run(&admin, "REVOKE app_owner FROM app_client").await;

    // Granted back to PUBLIC, it is as it was.
    run(&admin, "GRANT CREATE ON SCHEMA public TO PUBLIC").await;
    run(&client, "CREATE TABLE mine3 (id INT)").await;
}

/// `CASE`, the PL/pgSQL statement: the first branch that matches, `ELSE`
/// otherwise, and `case_not_found` (20000) with neither.
/// A roles script moves every relation `pg_class` lists to an owner role:
/// a SERIAL column's sequence is one of them, and `ALTER SEQUENCE s OWNER TO`
/// answered 42P01 for it, which rolled the whole script back.
#[tokio::test(flavor = "multi_thread")]
async fn owner_to_reaches_every_relation_pg_class_lists() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some("s3cret")).await.expect("server");
    let admin = connect(&server.url_as("rasterized", Some("s3cret"))).await;
    run(&admin, "CREATE ROLE own1").await;
    run(&admin, "CREATE SEQUENCE standalone_seq").await;
    run(&admin, "CREATE TABLE task (id INT PRIMARY KEY, number BIGSERIAL NOT NULL UNIQUE)").await;
    run(&admin, "CREATE VIEW task_v AS SELECT id FROM task").await;
    run(&admin, "CREATE MATERIALIZED VIEW task_mv AS SELECT id FROM task").await;
    for sql in [
        "ALTER SEQUENCE task_number_seq OWNER TO own1",
        "ALTER TABLE task_number_seq OWNER TO own1",
        "ALTER SEQUENCE public.standalone_seq OWNER TO own1",
        "ALTER VIEW task_v OWNER TO own1",
        "ALTER MATERIALIZED VIEW task_mv OWNER TO own1",
    ] {
        run(&admin, sql).await;
    }
    assert_eq!(refused(&admin, "ALTER SEQUENCE no_such_seq OWNER TO own1").await, "42P01");
    run(
        &admin,
        "DO $$ DECLARE obj record; BEGIN \
           FOR obj IN SELECT c.oid::regclass AS name, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                       WHERE n.nspname = 'public' AND c.relkind IN ('r', 'v', 'm', 'S') LOOP \
             CASE obj.relkind \
               WHEN 'v' THEN EXECUTE format('ALTER VIEW %s OWNER TO own1', obj.name); \
               WHEN 'm' THEN EXECUTE format('ALTER MATERIALIZED VIEW %s OWNER TO own1', obj.name); \
               WHEN 'S' THEN EXECUTE format('ALTER SEQUENCE %s OWNER TO own1', obj.name); \
               ELSE EXECUTE format('ALTER TABLE %s OWNER TO own1', obj.name); \
             END CASE; \
           END LOOP; END $$",
    )
    .await;
    assert_eq!(
        rows(
            &admin,
            "SELECT c.relname, pg_get_userbyid(c.relowner) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
              WHERE n.nspname = 'public' AND c.relkind IN ('r', 'v', 'm', 'S') ORDER BY 1"
        )
        .await,
        vec!["standalone_seq|own1", "task|own1", "task_mv|own1", "task_number_seq|own1", "task_v|own1"]
    );
}

/// `ALTER TABLE t OWNER TO` takes the table's owned sequences with it, as in
/// PostgreSQL: a serial column's, and one made `OWNED BY` a column. A
/// sequence a default only names stays whose it was.
#[tokio::test(flavor = "multi_thread")]
async fn owner_to_moves_a_tables_owned_sequences() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some("s3cret")).await.expect("server");
    let admin = connect(&server.url_as("rasterized", Some("s3cret"))).await;
    run(&admin, "CREATE ROLE seq_owner LOGIN PASSWORD 'pw'").await;
    run(&admin, "CREATE SEQUENCE named_seq").await;
    run(&admin, "CREATE SEQUENCE linked_seq").await;
    run(&admin, "CREATE TABLE t (id BIGSERIAL PRIMARY KEY, n BIGINT DEFAULT nextval('named_seq'), m BIGINT, v TEXT)").await;
    run(&admin, "ALTER SEQUENCE linked_seq OWNED BY t.m").await;
    run(&admin, "CREATE TABLE other (id BIGSERIAL PRIMARY KEY)").await;
    run(&admin, "ALTER TABLE t OWNER TO seq_owner").await;
    assert_eq!(
        rows(
            &admin,
            "SELECT relname, pg_get_userbyid(relowner) FROM pg_class \
              WHERE relname IN ('t', 't_id_seq', 'linked_seq', 'named_seq', 'other', 'other_id_seq') ORDER BY 1"
        )
        .await,
        vec![
            "linked_seq|seq_owner",
            "named_seq|rasterized",
            "other|rasterized",
            "other_id_seq|rasterized",
            "t|seq_owner",
            "t_id_seq|seq_owner"
        ]
    );
    assert_eq!(rows(&admin, "SELECT has_sequence_privilege('seq_owner', 't_id_seq', 'USAGE')").await, vec!["t"]);
    let owner = connect(&server.url_as("seq_owner", Some("pw"))).await;
    run(&owner, "INSERT INTO t (v) VALUES ('a')").await;
    assert_eq!(rows(&owner, "SELECT nextval('t_id_seq') > 1").await, vec!["t"]);
}

/// A roles script creates its roles in one block. On a `trust` server the
/// first of them keeps the session's name as a superuser; the second tried
/// to keep it again and failed with a duplicate of a role nobody named.
#[tokio::test(flavor = "multi_thread")]
async fn several_roles_in_one_block() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    let me = rows(&c, "SELECT current_user").await.remove(0);
    run(&c, "BEGIN").await;
    run(&c, "CREATE ROLE blk_a LOGIN").await;
    run(&c, "CREATE ROLE blk_b LOGIN").await;
    run(&c, "ROLLBACK").await;
    assert_eq!(rows(&c, "SELECT count(*) FROM pg_roles WHERE rolname LIKE 'blk_%'").await, vec!["0"]);
    run(&c, "BEGIN").await;
    run(&c, "CREATE ROLE blk_a LOGIN").await;
    run(&c, "CREATE ROLE blk_b LOGIN").await;
    run(&c, "CREATE ROLE blk_c").await;
    run(&c, "COMMIT").await;
    run(&c, "DO $$ BEGIN CREATE ROLE blk_d LOGIN; CREATE ROLE blk_e LOGIN; END $$").await;
    let mut want = vec!["blk_a".to_string(), "blk_b".into(), "blk_c".into(), "blk_d".into(), "blk_e".into(), me.clone()];
    want.sort();
    assert_eq!(rows(&c, "SELECT rolname FROM pg_roles WHERE rolname NOT LIKE 'pg\\_%' ORDER BY 1").await, want);
    assert_eq!(rows(&c, &format!("SELECT rolsuper FROM pg_roles WHERE rolname = '{me}'")).await, vec!["t"]);
}

/// A start-up check asks, prepared: `SELECT (SELECT rolsuper FROM pg_roles
/// WHERE rolname = current_user), has_schema_privilege(…)`. With no FROM of
/// its own and a subquery over a catalogue relation it was described as
/// nothing, and its row came with no description (sqlx: a row of no columns).
#[tokio::test(flavor = "multi_thread")]
async fn a_catalogue_subquery_in_a_bare_list_is_described() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some("s3cret")).await.expect("server");
    let c = connect(&server.url_as("rasterized", Some("s3cret"))).await;
    let one = c.query("SELECT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user)", &[]).await.expect("one");
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].columns().len(), 1);
    assert!(one[0].get::<_, bool>(0));
    let two = c
        .query(
            "SELECT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) AS su, \
                    has_schema_privilege(current_user, 'public', 'CREATE') AS may_create",
            &[],
        )
        .await
        .expect("two");
    assert_eq!(two[0].columns().iter().map(|c| c.name()).collect::<Vec<_>>(), vec!["su", "may_create"]);
    assert!(two[0].get::<_, bool>("su"));
    assert!(two[0].get::<_, bool>("may_create"));
    let n = c.query("SELECT 1 AS k, (SELECT count(*) FROM pg_roles WHERE rolname = $1) AS n", &[&"rasterized"]).await.expect("count");
    assert_eq!((n[0].get::<_, i32>("k"), n[0].get::<_, i64>("n")), (1, 1));
}

/// A partitioned parent handed to a role: that role adds partitions to it,
/// and each new partition is its creator's (PostgreSQL's rule), whoever
/// owns the parent. The parent's `OWNER TO` was replayed on the new
/// partition and refused: "must be owner of table <partition>".
#[tokio::test(flavor = "multi_thread")]
async fn a_parent_handed_over_takes_partitions_from_its_new_owner() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some("s3cret")).await.expect("server");
    let admin = connect(&server.url_as("rasterized", Some("s3cret"))).await;
    run(&admin, "CREATE ROLE part_owner LOGIN PASSWORD 'pw'").await;
    run(&admin, "ALTER SCHEMA public OWNER TO part_owner").await;
    run(&admin, "CREATE TABLE ev (ts timestamptz NOT NULL, v int) PARTITION BY RANGE (ts)").await;
    run(&admin, "CREATE TABLE ev_p12 PARTITION OF ev FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00')").await;
    run(&admin, "ALTER TABLE ev OWNER TO part_owner").await;
    let owner = connect(&server.url_as("part_owner", Some("pw"))).await;
    run(&owner, "CREATE TABLE ev_p11 PARTITION OF ev FOR VALUES FROM ('2026-11-01 00:00:00+00') TO ('2026-12-01 00:00:00+00')").await;
    run(&owner, "INSERT INTO ev VALUES ('2026-11-15 00:00:00+00', 1), ('2026-12-15 00:00:00+00', 2)").await;
    assert_eq!(rows(&owner, "SELECT count(*) FROM ev_p11").await, vec!["1"]);
    // A superuser's new partition is the superuser's.
    run(&admin, "CREATE TABLE ev_p01 PARTITION OF ev FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2027-02-01 00:00:00+00')").await;
    assert_eq!(
        rows(&admin, "SELECT relname, pg_get_userbyid(relowner) FROM pg_class WHERE relname LIKE 'ev%' AND relkind IN ('r', 'p') ORDER BY 1").await,
        vec!["ev|part_owner", "ev_p01|rasterized", "ev_p11|part_owner", "ev_p12|part_owner"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn plpgsql_case_statement() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    run(&c, "CREATE TABLE seen (k TEXT, what TEXT)").await;
    run(&c, "CREATE TABLE keys (k TEXT)").await;
    run(&c, "INSERT INTO keys VALUES ('a'), ('b'), ('z'), ('m'), ('zz')").await;
    run(
        &c,
        "DO $$
         DECLARE r record; out TEXT;
         BEGIN
           FOR r IN SELECT k FROM keys LOOP
             CASE r.k
               WHEN 'a', 'b' THEN out := 'early'; out := out || '!';
               WHEN 'z' THEN out := 'late';
               ELSE out := 'middle';
             END CASE;
             CASE WHEN length(r.k) > 1 THEN out := out || '+long'; ELSE NULL; END CASE;
             INSERT INTO seen VALUES (r.k, out);
           END LOOP;
         END $$",
    )
    .await;
    assert_eq!(
        rows(&c, "SELECT k, what FROM seen ORDER BY 1").await,
        vec!["a|early!", "b|early!", "m|middle", "z|late", "zz|middle+long"]
    );
    assert_eq!(refused(&c, "DO $$ BEGIN CASE 3 WHEN 1 THEN NULL; WHEN 2 THEN NULL; END CASE; END $$").await, "20000");
}

/// `ALL [PRIVILEGES] (col)`: every column privilege, granted and revoked as
/// PostgreSQL does, a script's per-column clean-up loop included.
#[tokio::test(flavor = "multi_thread")]
async fn all_privileges_on_a_column() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some("s3cret")).await.expect("server");
    let admin = connect(&server.url_as("rasterized", Some("s3cret"))).await;
    run(&admin, "CREATE ROLE colr").await;
    run(&admin, "CREATE TABLE zz_colpriv (a int, b int)").await;
    run(&admin, "GRANT UPDATE (b) ON zz_colpriv TO colr").await;
    let held = "SELECT privilege_type FROM information_schema.column_privileges \
                WHERE grantee = 'colr' AND table_name = 'zz_colpriv' ORDER BY 1";
    assert_eq!(rows(&admin, held).await, vec!["UPDATE"]);
    run(&admin, "REVOKE ALL (b) ON public.zz_colpriv FROM colr").await;
    assert!(rows(&admin, held).await.is_empty());
    run(&admin, "GRANT ALL PRIVILEGES (a) ON zz_colpriv TO colr").await;
    assert_eq!(rows(&admin, held).await, vec!["INSERT", "REFERENCES", "SELECT", "UPDATE"]);
    run(
        &admin,
        "DO $$ DECLARE col record; BEGIN \
           FOR col IN SELECT table_name, column_name FROM information_schema.column_privileges \
                       WHERE grantee = 'colr' AND table_schema = 'public' LOOP \
             EXECUTE format('REVOKE ALL (%I) ON public.%I FROM colr', col.column_name, col.table_name); \
           END LOOP; END $$",
    )
    .await;
    assert!(rows(&admin, held).await.is_empty());
    assert_eq!(refused(&admin, "GRANT DELETE (a) ON zz_colpriv TO colr").await, "0LP01");
}

/// A statement that begins with a note is read from its first word: a
/// CREATE behind a `--` or `/* */` comment is its creator's, and the public
/// schema's CREATE privilege is asked of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_leading_comment_hides_nothing_from_the_privilege_checks() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some("s3cret")).await.expect("server");
    let admin = connect(&server.url_as("rasterized", Some("s3cret"))).await;
    run(&admin, "CREATE ROLE ldb_store LOGIN PASSWORD 'pw-store'").await;
    run(&admin, "CREATE ROLE ldb_none LOGIN PASSWORD 'pw-none'").await;
    run(&admin, "GRANT CREATE ON SCHEMA public TO ldb_store").await;
    let store = connect(&server.url_as("ldb_store", Some("pw-store"))).await;
    run(&store, "-- a note first\nCREATE TABLE owner_probe (k TEXT PRIMARY KEY)").await;
    run(&store, "/* a block note */ CREATE TABLE owner_probe2 (k TEXT PRIMARY KEY)").await;
    assert_eq!(
        rows(&admin, "SELECT relname || ':' || pg_get_userbyid(relowner) FROM pg_class WHERE relname IN ('owner_probe', 'owner_probe2') ORDER BY 1").await,
        vec!["owner_probe2:ldb_store", "owner_probe:ldb_store"]
    );
    run(&store, "INSERT INTO owner_probe VALUES ('x')").await;
    let none = connect(&server.url_as("ldb_none", Some("pw-none"))).await;
    assert_eq!(refused(&none, "-- a note\nCREATE TABLE sneaked (k INT)").await, "42501");
}

/// A branch with no FROM and a constant WHERE, first in a set operation.
#[tokio::test(flavor = "multi_thread")]
async fn a_from_less_branch_with_a_where_leads_a_union() {
    let server = TestServer::start_with(TlsMode::Disable, AuthMethod::ScramSha256, Some("s3cret")).await.expect("server");
    let admin = connect(&server.url_as("rasterized", Some("s3cret"))).await;
    assert_eq!(rows(&admin, "SELECT 'a' WHERE true UNION ALL SELECT 'b'").await, vec!["a", "b"]);
    assert_eq!(rows(&admin, "SELECT 'a' WHERE false UNION ALL SELECT 'b'").await, vec!["b"]);
    run(&admin, "CREATE TABLE zz_union (n TEXT)").await;
    assert_eq!(
        rows(&admin, "SELECT 'a' WHERE true UNION ALL SELECT relname FROM pg_class WHERE relname = 'zz_union'").await,
        vec!["a", "zz_union"]
    );
    assert_eq!(rows(&admin, "SELECT 2 WHERE 1 = 1 UNION SELECT 1 ORDER BY 1").await, vec!["1", "2"]);
    // The verify step's shape: a problem row only when a check fails.
    assert!(
        rows(
            &admin,
            "SELECT 'problem' WHERE has_schema_privilege('public', 'USAGE') = false \
             UNION ALL SELECT relname FROM pg_class WHERE relname = 'no_such_relation'"
        )
        .await
        .is_empty()
    );
}

/// How a script asks whether a table is there before it grants on it:
/// `IF to_regclass('public.' || name) IS NOT NULL THEN` in a DO block. The
/// name is put together from a loop variable; only a single literal was read
/// ("function 'to_regclass' is not supported yet").
#[tokio::test(flavor = "multi_thread")]
async fn to_regclass_of_a_built_name_in_a_block() {
    let server = TestServer::start().await.expect("server");
    let c = connect(&server.url()).await;
    run(&c, "CREATE TABLE reg_there (id INT PRIMARY KEY)").await;
    run(&c, "CREATE TABLE reg_seen (name TEXT PRIMARY KEY)").await;
    run(&c, "CREATE TABLE reg_want (name TEXT PRIMARY KEY)").await;
    run(&c, "INSERT INTO reg_want VALUES ('reg_there'), ('reg_absent')").await;
    run(
        &c,
        "DO $$ DECLARE g RECORD; BEGIN \
           FOR g IN SELECT name AS tbl FROM reg_want ORDER BY 1 LOOP \
             IF to_regclass('public.' || g.tbl) IS NOT NULL THEN \
               INSERT INTO reg_seen VALUES (g.tbl); \
             END IF; \
           END LOOP; \
         END $$",
    )
    .await;
    assert_eq!(rows(&c, "SELECT name FROM reg_seen ORDER BY 1").await, vec!["reg_there"]);
    assert_eq!(rows(&c, "SELECT to_regclass('public.' || 'reg_there') IS NOT NULL, to_regclass('reg_' || 'absent') IS NULL").await, vec!["t|t"]);
}

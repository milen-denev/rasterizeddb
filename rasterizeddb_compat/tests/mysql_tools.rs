//! What MySQL's own tools ask (mysqldump, phpMyAdmin, Adminer, Workbench,
//! Connector/J), against the answers MySQL 8.0 gives: names that say their
//! database, ids drawn for NULL and 0, definitions that load again, every
//! system view, and results that say where a column comes from.

use rasterizeddb_core::{
    core::database::catalog::DatabaseCatalog,
    mysql::{MyAuth, MyConfig, MyTls},
    pgwire::{AuthConfig, ConnectionLimits, TlsConfig, TlsMode, start_pgwire_on_listener},
};
use rclite::Arc;
use sqlx::{AssertSqlSafe, Connection, Executor, MySqlConnection, Row};

struct Servers {
    mysql_port: u16,
    pg_port: u16,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl Drop for Servers {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

const PASSWORD: &str = "s3cret-pw";

/// One in-memory catalogue served over MySQL and PostgreSQL at once.
fn start() -> Servers {
    let (ports_tx, ports_rx) = std::sync::mpsc::channel();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let handle = std::thread::Builder::new()
        .stack_size(32 * 1024 * 1024)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(32 * 1024 * 1024)
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let catalog: Arc<DatabaseCatalog> = DatabaseCatalog::open(None, "postgres").await.unwrap();
                let config = MyConfig {
                    tcp: Some(("127.0.0.1".into(), 0)),
                    socket: None,
                    auth: MyAuth::Password,
                    tls: MyTls::Prefer,
                    cert_path: None,
                    key_path: None,
                    bootstrap_user: "rasterized".into(),
                    bootstrap_password: Some(PASSWORD.into()),
                    limits: ConnectionLimits::default(),
                };
                let listener = rasterizeddb_core::mysql::bind(config).await.unwrap();
                let mysql_port = listener.local_addr().unwrap().port();
                let server = rasterizeddb_core::mysql::serve(listener, catalog.clone()).await.unwrap();
                let pg = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let pg_port = pg.local_addr().unwrap().port();
                ports_tx.send((mysql_port, pg_port)).unwrap();
                let pg_auth = AuthConfig {
                    method: rasterizeddb_core::auth::AuthMethod::ScramSha256,
                    bootstrap_user: "rasterized".into(),
                    bootstrap_password: Some(PASSWORD.into()),
                };
                let tls = TlsConfig { mode: TlsMode::Disable, cert_path: None, key_path: None };
                tokio::select! {
                    _ = start_pgwire_on_listener(catalog, pg, tls, pg_auth, ConnectionLimits::default()) => {}
                    _ = shutdown_rx => {}
                }
                server.drain(std::time::Duration::from_secs(2)).await;
            });
            rt.shutdown_timeout(std::time::Duration::from_secs(2));
        })
        .unwrap();
    let (mysql_port, pg_port) = ports_rx.recv().unwrap();
    Servers { mysql_port, pg_port, shutdown: Some(shutdown_tx), handle: Some(handle) }
}

async fn connect(s: &Servers, user: &str, password: &str, db: &str) -> MySqlConnection {
    MySqlConnection::connect(&format!("mysql://{user}:{password}@127.0.0.1:{}/{db}?ssl-mode=required", s.mysql_port))
        .await
        .expect("mysql connect")
}

async fn postgres(s: &Servers, db: &str) -> sqlx::PgConnection {
    sqlx::PgConnection::connect(&format!("postgres://rasterized:{PASSWORD}@127.0.0.1:{}/{db}?sslmode=disable", s.pg_port))
        .await
        .expect("pg connect")
}

/// Two databases, each with a table `t` that says which one it is in.
async fn two_databases(s: &Servers) -> MySqlConnection {
    let mut c = connect(s, "rasterized", PASSWORD, "postgres").await;
    for db in ["shop_a", "shop_b"] {
        run(&mut c, &format!("CREATE DATABASE {db}")).await;
        let mut own = connect(s, "rasterized", PASSWORD, db).await;
        run(&mut own, "CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(20))").await;
        run(&mut own, &format!("INSERT INTO t VALUES (1, '{db}')")).await;
    }
    connect(s, "rasterized", PASSWORD, "shop_a").await
}

/// A statement (or several) as text, as the tools send them.
async fn run(c: &mut MySqlConnection, sql: &str) {
    if let Err(e) = c.execute(sqlx::raw_sql(AssertSqlSafe(sql.to_string()))).await {
        panic!("{sql}: {e}");
    }
}

async fn refused(c: &mut MySqlConnection, sql: &str) -> u16 {
    match c.execute(sqlx::raw_sql(AssertSqlSafe(sql.to_string()))).await {
        Ok(_) => panic!("{sql}: answered"),
        Err(sqlx::Error::Database(d)) => {
            d.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>().map(|m| m.number()).unwrap_or(0)
        }
        Err(e) => panic!("{sql}: {e}"),
    }
}

/// The rows of a query sent as text, every value as its bytes' text.
async fn rows(c: &mut MySqlConnection, sql: &str) -> Vec<Vec<Option<String>>> {
    use sqlx::ValueRef;
    let rows = match c.fetch_all(sqlx::raw_sql(AssertSqlSafe(sql.to_string()))).await {
        Ok(rows) => rows,
        Err(e) => panic!("{sql}: {e}"),
    };
    rows.iter()
        .map(|r| {
            (0..r.len())
                .map(|k| {
                    let raw = r.try_get_raw(k).unwrap();
                    (!raw.is_null()).then(|| {
                        String::from_utf8_lossy(<&[u8] as sqlx::Decode<sqlx::MySql>>::decode(raw).unwrap()).into_owned()
                    })
                })
                .collect()
        })
        .collect()
}

async fn one(c: &mut MySqlConnection, sql: &str) -> String {
    let all = rows(c, sql).await;
    all.first().and_then(|r| r.first()).cloned().flatten().unwrap_or_else(|| panic!("{sql}: no value in {all:?}"))
}

/// Mutation: the qualifier dropped, which ran each of these on the open
/// database's table of the same name (`DROP TABLE other.t` dropped `t`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_a_qualified_name_is_its_databases() {
    let s = start();
    let mut c = two_databases(&s).await;
    assert_eq!(one(&mut c, "SELECT v FROM shop_b.t").await, "shop_b");
    assert_eq!(one(&mut c, "SELECT x.v FROM `shop_b`.`t` AS x WHERE x.id = 1").await, "shop_b");
    // The same as a prepared statement.
    let v: String = sqlx::query_scalar("SELECT v FROM shop_b.t WHERE id = ?").bind(1).fetch_one(&mut c).await.unwrap();
    assert_eq!(v, "shop_b");
    for sql in [
        "INSERT INTO shop_b.t VALUES (2, 'b2')",
        "UPDATE shop_b.t SET v = 'changed' WHERE id = 1",
        "DELETE FROM shop_b.t WHERE id = 2",
        "REPLACE INTO shop_b.t (id, v) VALUES (3, 'b3')",
        "ALTER TABLE shop_b.t ADD COLUMN extra INT",
        "CREATE INDEX t_v ON shop_b.t (v)",
        "CREATE TABLE shop_b.made (id INT PRIMARY KEY)",
        "TRUNCATE TABLE shop_b.made",
        "RENAME TABLE shop_b.made TO shop_b.renamed",
    ] {
        run(&mut c, sql).await;
    }
    let own = rows(&mut c, "SELECT * FROM t").await;
    assert_eq!(own, [[Some("1".to_string()), Some("shop_a".to_string())]], "this database's table is as it was");
    assert_eq!(rows(&mut c, "SHOW TABLES").await, [[Some("t".to_string())]]);
    assert_eq!(rows(&mut c, "SHOW TABLES FROM shop_b").await.len(), 2);
    assert!(one(&mut c, "SELECT COLUMN_NAME FROM information_schema.columns WHERE table_schema = 'shop_b' AND column_name = 'extra'").await == "extra");
    run(&mut c, "DROP TABLE shop_b.t").await;
    assert_eq!(one(&mut c, "SELECT v FROM t").await, "shop_a");
    assert_eq!(refused(&mut c, "SELECT * FROM no_such_db.t").await, 1049);
    // MySQL's own databases hold views only: a name in one is not this
    // database's table.
    assert_eq!(refused(&mut c, "DROP TABLE mysql.t").await, 1044);
    assert_eq!(refused(&mut c, "SELECT * FROM performance_schema.t").await, 1146);
    assert_eq!(refused(&mut c, "SHOW COLUMNS FROM mysql.t").await, 1146);
    // A procedure's own reads. Mutation: `own_database` left out, which reads
    // `shop_a`'s table.
    run(&mut c, "CREATE PROCEDURE reads() BEGIN DECLARE x VARCHAR(20); SELECT v INTO x FROM shop_b.renamed; SELECT x; END").await;
    assert_eq!(refused(&mut c, "CALL reads()").await, 1235);
    // An alias as a DELETE's target is no table of this database.
    run(&mut c, "INSERT INTO shop_b.renamed VALUES (1)").await;
    run(&mut c, "DELETE a FROM shop_b.renamed a WHERE a.id = 1").await;
    assert_eq!(one(&mut c, "SELECT count(*) FROM shop_b.renamed").await, "0");
    // Two databases at once: refused, never read as one.
    assert_eq!(refused(&mut c, "SELECT * FROM t, shop_b.renamed").await, 1235);
}

/// Mutations: the listings of the open database alone, information_schema
/// left out of SHOW DATABASES (phpMyAdmin then reads no view of it).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_every_database_is_listed() {
    let s = start();
    let mut c = two_databases(&s).await;
    let listed: Vec<String> = rows(&mut c, "SHOW DATABASES").await.into_iter().filter_map(|r| r[0].clone()).collect();
    let schemata: Vec<String> =
        rows(&mut c, "SELECT schema_name FROM information_schema.schemata ORDER BY schema_name").await.into_iter().filter_map(|r| r[0].clone()).collect();
    for name in ["information_schema", "shop_a", "shop_b"] {
        assert!(listed.iter().any(|n| n == name), "{name} in {listed:?}");
        assert!(schemata.iter().any(|n| n == name), "{name} in {schemata:?}");
    }
    assert_eq!(rows(&mut c, "SHOW TABLES FROM information_schema LIKE 'TABLES'").await.len(), 1);
    let columns = rows(&mut c, "SHOW COLUMNS FROM information_schema.TABLES").await;
    assert!(columns.iter().any(|r| r[0].as_deref() == Some("TABLE_ROWS")), "{columns:?}");
}

/// Mutations: NULL stored as NULL (23502), 0 stored as 0, the counter not
/// moved by `AUTO_INCREMENT = n`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_null_zero_and_default_draw_an_id() {
    let s = start();
    let mut c = connect(&s, "rasterized", PASSWORD, "postgres").await;
    run(&mut c, "CREATE TABLE a (id INT AUTO_INCREMENT PRIMARY KEY, v INT)").await;
    run(&mut c, "INSERT INTO a (id, v) VALUES (NULL, 1), (0, 2), (DEFAULT, 3)").await;
    for id in [None, Some(0i32)] {
        sqlx::query("INSERT INTO a (id, v) VALUES (?, 4)").bind(id).execute(&mut c).await.unwrap();
    }
    let ids: Vec<i32> = sqlx::query_scalar("SELECT id FROM a ORDER BY id").fetch_all(&mut c).await.unwrap();
    assert_eq!(ids, [1, 2, 3, 4, 5]);
    run(&mut c, "ALTER TABLE a AUTO_INCREMENT = 100").await;
    run(&mut c, "INSERT INTO a (v) VALUES (5)").await;
    assert_eq!(one(&mut c, "SELECT max(id) FROM a").await, "100");
    let status = rows(&mut c, "SHOW TABLE STATUS LIKE 'a'").await;
    assert_eq!(status[0][10].as_deref(), Some("101"), "the next id: {status:?}");
}

/// How phpMyAdmin's dumps end: the key and the counter come after the rows.
/// Mutations: `TYPE serial` alone, which numbers nothing; the counter not
/// moved past the rows there are; a MODIFY that keeps the old default.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_modify_makes_a_column_auto_increment() {
    let s = start();
    let mut c = connect(&s, "rasterized", PASSWORD, "postgres").await;
    run(&mut c, "CREATE TABLE p (id INT(11) NOT NULL, v INT DEFAULT 7)").await;
    run(&mut c, "INSERT INTO p VALUES (4, 1), (9, 2)").await;
    run(&mut c, "ALTER TABLE p ADD PRIMARY KEY (id)").await;
    run(&mut c, "ALTER TABLE p MODIFY id INT(11) NOT NULL AUTO_INCREMENT, AUTO_INCREMENT = 20").await;
    run(&mut c, "INSERT INTO p (v) VALUES (3)").await;
    assert_eq!(one(&mut c, "SELECT max(id) FROM p").await, "20");
    assert!(rows(&mut c, "SHOW CREATE TABLE p").await[0][1].as_deref().is_some_and(|t| t.contains("AUTO_INCREMENT,")));
    // Said again, the counter goes on.
    run(&mut c, "ALTER TABLE p MODIFY id BIGINT NOT NULL AUTO_INCREMENT, MODIFY v INT").await;
    run(&mut c, "INSERT INTO p (id) VALUES (NULL)").await;
    assert_eq!(rows(&mut c, "SELECT id, v FROM p WHERE id > 20").await, [[Some("21".to_string()), None]]);
}

/// Mutation: USE read as the whole text's statement, or refused inside a
/// transaction when nothing changes (mysqldump --single-transaction).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_use_is_a_statement_among_others() {
    let s = start();
    let mut c = two_databases(&s).await;
    assert_eq!(one(&mut c, "USE shop_b; SELECT v FROM t").await, "shop_b");
    run(&mut c, "START TRANSACTION").await;
    run(&mut c, "USE shop_b").await;
    assert_eq!(one(&mut c, "SELECT v FROM t").await, "shop_b");
    run(&mut c, "COMMIT").await;
    assert_eq!(refused(&mut c, "USE no_such_db").await, 1049);
}

const DECLARED: &str = "CREATE TABLE c (id INT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT 'the key', n VARCHAR(20) NOT NULL, \
    e ENUM('a','b') DEFAULT 'a', s SET('x','y'), tiny TINYINT(1) DEFAULT 1, j JSON, b BLOB, bits BIT(8), \
    ts TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP, u SMALLINT UNSIGNED, amount DECIMAL(8,2) DEFAULT 0.5, \
    PRIMARY KEY (id), UNIQUE KEY n_u (n), CONSTRAINT u_small CHECK (u < 1000)) COMMENT='of things'";

/// Mutations: the engine's type printed for the declared one, a comment, an
/// ON UPDATE or a CHECK left out, the check of an ENUM shown as one's own.
/// What is printed loads again and prints the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_a_definition_is_what_was_declared_and_loads_again() {
    let s = start();
    let mut c = two_databases(&s).await;
    run(&mut c, DECLARED).await;
    let printed = rows(&mut c, "SHOW CREATE TABLE c").await[0][1].clone().unwrap();
    for part in [
        "`id` int unsigned NOT NULL AUTO_INCREMENT COMMENT 'the key'",
        "enum('a','b')",
        "set('x','y')",
        "tinyint(1)",
        "bit(8)",
        "ON UPDATE CURRENT_TIMESTAMP",
        "smallint unsigned",
        "decimal(8,2)",
        "UNIQUE KEY `n_u` (`n`)",
        "CONSTRAINT `u_small` CHECK",
        "COMMENT='of things'",
    ] {
        assert!(printed.contains(part), "{part} in {printed}");
    }
    assert!(!printed.contains("mysql_enum__"), "{printed}");
    run(&mut c, "USE shop_b").await;
    run(&mut c, &printed).await;
    assert_eq!(rows(&mut c, "SHOW CREATE TABLE c").await[0][1].as_deref(), Some(printed.as_str()), "the same again");
    // SHOW FULL COLUMNS and information_schema say the same.
    let full = rows(&mut c, "SHOW FULL COLUMNS FROM c").await;
    assert_eq!((full[0][1].as_deref(), full[0][8].as_deref()), (Some("int unsigned"), Some("the key")));
    assert_eq!(
        one(&mut c, "SELECT column_comment FROM information_schema.columns WHERE table_schema = 'shop_b' AND table_name = 'c' AND column_name = 'id'").await,
        "the key"
    );
    assert_eq!(one(&mut c, "SELECT column_type FROM information_schema.columns WHERE table_name = 'c' AND column_name = 'e'").await, "enum('a','b')");
    // The checks a type stands for are not listed; one's own is.
    assert_eq!(rows(&mut c, "SELECT constraint_name FROM information_schema.check_constraints").await, [[Some("u_small".to_string())]]);
    // The values a type refuses.
    assert_eq!(refused(&mut c, "INSERT INTO c (n, u) VALUES ('neg', -5)").await, 1264);
}

/// Mutation: a PostgreSQL type printed as it is (`character varying[]`),
/// which no MySQL loads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_a_table_made_over_postgresql_prints_a_definition_that_loads() {
    let s = start();
    let mut c = two_databases(&s).await;
    let mut p = postgres(&s, "shop_a").await;
    p.execute(
        "CREATE TABLE pg_made (id bigserial PRIMARY KEY, tags text[], doc jsonb, at timestamptz DEFAULT now(), span interval, \
         addr inet, key uuid DEFAULT gen_random_uuid(), body bytea, big numeric, ok boolean DEFAULT true)",
    )
    .await
    .unwrap();
    let printed = rows(&mut c, "SHOW CREATE TABLE pg_made").await[0][1].clone().unwrap();
    assert!(!printed.contains("::") && !printed.contains("[]") && !printed.contains("now()"), "{printed}");
    run(&mut c, "USE shop_b").await;
    run(&mut c, &printed).await;
    assert_eq!(rows(&mut c, "SHOW COLUMNS FROM pg_made").await.len(), 10);
}

/// Mutations: a view answered 1146, its columns left out of
/// information_schema, a name with a space not found.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_views_and_names_with_a_space() {
    let s = start();
    let mut c = connect(&s, "rasterized", PASSWORD, "postgres").await;
    run(&mut c, "CREATE TABLE c (id INT PRIMARY KEY, n VARCHAR(20))").await;
    run(&mut c, "INSERT INTO c VALUES (1, 'x'), (2, 'y')").await;
    run(&mut c, "CREATE VIEW v1 AS SELECT id, n FROM c WHERE id > 1").await;
    let names: Vec<_> = rows(&mut c, "SHOW FULL COLUMNS FROM v1").await.into_iter().map(|r| r[0].clone().unwrap()).collect();
    assert_eq!(names, ["id", "n"]);
    let created = rows(&mut c, "SHOW CREATE VIEW v1").await;
    assert_eq!(created[0].len(), 4);
    let text = created[0][1].clone().unwrap();
    assert!(text.starts_with("CREATE ") && text.contains("VIEW `v1` AS"), "{text}");
    assert_eq!(rows(&mut c, "SHOW CREATE TABLE v1").await[0][1].as_deref(), Some(text.as_str()));
    assert_eq!(rows(&mut c, "SELECT 1 FROM information_schema.columns WHERE table_name = 'v1'").await.len(), 2);
    let view = rows(&mut c, "SELECT definer, security_type FROM information_schema.views WHERE table_schema = 'postgres' AND table_name = 'v1'").await;
    assert_eq!(view, [[Some("rasterized@%".to_string()), Some("DEFINER".to_string())]]);
    assert_eq!(refused(&mut c, "SHOW CREATE VIEW c").await, 1347);

    run(&mut c, "CREATE TABLE `Mixed Case` (`Key One` INT PRIMARY KEY, v INT)").await;
    let columns = rows(&mut c, "SHOW COLUMNS FROM `Mixed Case`").await;
    assert_eq!((columns.len(), columns[0][0].as_deref(), columns[0][3].as_deref()), (2, Some("Key One"), Some("PRI")));
    let index = rows(&mut c, "SHOW INDEX FROM `Mixed Case`").await;
    assert_eq!(index[0][4].as_deref().map(str::to_lowercase).as_deref(), Some("key one"));
    assert!(one(&mut c, "SHOW CREATE TABLE `Mixed Case`").await.contains(' '));
}

/// Every view answers, from any database, by its columns' names and by `*`.
/// Mutation: a view left to the engine, whose schema has none of it (1146).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_every_system_view_answers() {
    let s = start();
    let mut c = two_databases(&s).await;
    for (view, column) in [
        ("TABLES", "TABLE_ROWS"),
        ("VIEWS", "DEFINER"),
        ("SCHEMATA", "SCHEMA_NAME"),
        ("ROUTINES", "ROUTINE_NAME"),
        ("TRIGGERS", "TRIGGER_NAME"),
        ("EVENTS", "EVENT_NAME"),
        ("PARTITIONS", "PARTITION_NAME"),
        ("CHECK_CONSTRAINTS", "CHECK_CLAUSE"),
        ("CHARACTER_SETS", "CHARACTER_SET_NAME"),
        ("COLLATIONS", "COLLATION_NAME"),
        ("PROCESSLIST", "ID"),
        ("PROCESSLIST", "USER"),
        ("PLUGINS", "PLUGIN_NAME"),
        ("USER_PRIVILEGES", "GRANTEE"),
        ("SCHEMA_PRIVILEGES", "GRANTEE"),
        ("TABLE_PRIVILEGES", "TABLE_NAME"),
        ("COLUMN_PRIVILEGES", "COLUMN_NAME"),
        ("FILES", "FILE_ID"),
        ("ENGINES", "ENGINE"),
        ("COLUMN_STATISTICS", "HISTOGRAM"),
        ("STATISTICS", "INDEX_NAME"),
        ("KEY_COLUMN_USAGE", "COLUMN_NAME"),
        ("TABLE_CONSTRAINTS", "CONSTRAINT_NAME"),
        ("REFERENTIAL_CONSTRAINTS", "UPDATE_RULE"),
        ("COLUMNS", "COLUMN_TYPE"),
    ] {
        for db in ["shop_a", "shop_b"] {
            run(&mut c, &format!("USE {db}")).await;
            rows(&mut c, &format!("SELECT {column} FROM information_schema.{view} LIMIT 1")).await;
            rows(&mut c, &format!("SELECT * FROM information_schema.{view}")).await;
        }
    }
    // `*` names a view's columns as MySQL does.
    let row = sqlx::query("SELECT * FROM information_schema.engines").fetch_one(&mut c).await.unwrap();
    assert_eq!(row.get::<String, _>("ENGINE"), "InnoDB");
    let users = rows(&mut c, "SELECT User, Host FROM mysql.user").await;
    assert!(users.contains(&vec![Some("rasterized".to_string()), Some("%".to_string())]), "{users:?}");
    // The password's verifier is not among them.
    assert_eq!(one(&mut c, "SELECT authentication_string FROM mysql.user WHERE User = 'rasterized'").await, "");
    for name in ["max_connections", "event_scheduler", "have_profiling", "innodb_version", "disabled_storage_engines", "basedir"] {
        assert_eq!(rows(&mut c, &format!("SELECT @@{name}")).await.len(), 1, "{name}");
    }
}

/// A plain role sees what MySQL shows one. Mutations: another's thread, its
/// grants or mysql.user shown to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_a_plain_account_sees_its_own() {
    let s = start();
    let mut c = connect(&s, "rasterized", PASSWORD, "postgres").await;
    run(&mut c, "CREATE TABLE seen (id INT PRIMARY KEY)").await;
    run(&mut c, "CREATE TABLE hidden (id INT PRIMARY KEY)").await;
    run(&mut c, "CREATE VIEW hidden_view AS SELECT id FROM hidden").await;
    run(&mut c, "CREATE USER 'clerk'@'%' IDENTIFIED BY 'pw1234'").await;
    run(&mut c, "GRANT SELECT, INSERT ON seen TO 'clerk'@'%'").await;
    let grants = rows(&mut c, "SHOW GRANTS FOR 'clerk'@'%'").await;
    let text = format!("{grants:?}");
    assert!(text.contains("GRANT USAGE ON *.* TO `clerk`@`%`") && text.contains("ON `postgres`.`seen` TO `clerk`@`%`"), "{text}");
    assert!(!text.contains("hidden"), "{text}");
    assert_eq!(refused(&mut c, "SHOW GRANTS FOR 'nobody'@'%'").await, 1141);

    let mut plain = connect(&s, "clerk", "pw1234", "postgres").await;
    assert_eq!(refused(&mut plain, "SELECT User FROM mysql.user").await, 1142);
    assert_eq!(refused(&mut plain, "SHOW GRANTS FOR 'rasterized'@'%'").await, 1044);
    assert!(rows(&mut plain, "SHOW GRANTS").await.len() >= 2);
    let threads = rows(&mut plain, "SELECT DISTINCT USER FROM information_schema.processlist").await;
    assert_eq!(threads, [[Some("clerk".to_string())]]);
    let shown = rows(&mut plain, "SHOW PROCESSLIST").await;
    assert!(shown.iter().all(|r| r[1].as_deref() == Some("clerk")), "{shown:?}");
    assert_eq!(rows(&mut plain, "SELECT DISTINCT grantee FROM information_schema.user_privileges").await, [[Some("'clerk'@'%'".to_string())]]);
    assert_eq!(refused(&mut plain, "SHOW CREATE VIEW hidden_view").await, 1142);
    // Mutation: a table it holds nothing on described or listed.
    for sql in ["SHOW CREATE TABLE hidden", "SHOW COLUMNS FROM hidden", "SHOW COLUMNS FROM hidden_view"] {
        assert_eq!(refused(&mut plain, sql).await, 1142, "{sql}");
    }
    assert!(rows(&mut plain, "SHOW CREATE TABLE seen").await[0][1].as_deref().is_some_and(|t| t.contains("`id`")));
    for view in ["tables", "columns"] {
        let sql = format!("SELECT DISTINCT table_name FROM information_schema.{view}");
        assert_eq!(rows(&mut plain, &sql).await, [[Some("seen".to_string())]], "{view}");
    }
    drop(plain);
    run(&mut c, "REVOKE SELECT, INSERT ON seen FROM 'clerk'@'%'").await;
    run(&mut c, "DROP USER IF EXISTS clerk").await;
    run(&mut c, "DROP USER IF EXISTS nobody").await;
}

/// Mutations: ANALYZE answered without rows, the figures left NULL or 0, a
/// number compared as text by SHOW's WHERE.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_maintenance_and_figures() {
    let s = start();
    let mut c = connect(&s, "rasterized", PASSWORD, "postgres").await;
    run(&mut c, "CREATE TABLE c (id INT AUTO_INCREMENT PRIMARY KEY, n VARCHAR(20), m INT, UNIQUE KEY n_u (n), KEY m_i (m))").await;
    run(&mut c, "INSERT INTO c (n, m) VALUES ('a', 1), ('b', 1)").await;
    let analyzed = rows(&mut c, "ANALYZE TABLE c").await;
    assert_eq!(analyzed, [["postgres.c", "analyze", "status", "OK"].map(|v| Some(v.to_string()))]);
    let status = rows(&mut c, "SHOW TABLE STATUS LIKE 'c'").await;
    assert_eq!((status[0][4].as_deref(), status[0][10].as_deref()), (Some("2"), Some("3")), "{status:?}");
    assert_eq!(one(&mut c, "SELECT table_rows FROM information_schema.tables WHERE table_name = 'c'").await, "2");
    let unique = rows(&mut c, "SHOW INDEX FROM c WHERE Non_unique = 0").await;
    assert_eq!(unique.len(), 2, "{unique:?}");
    assert_eq!(rows(&mut c, "CHECK TABLE c, no_table").await.len(), 3);
    run(&mut c, "ALTER TABLE c RENAME INDEX n_u TO n_u2").await;
    assert_eq!(rows(&mut c, "SHOW INDEX FROM c WHERE Key_name = 'n_u2'").await.len(), 1);
    run(&mut c, "ALTER DATABASE postgres DEFAULT COLLATE utf8mb4_bin").await;
    assert_eq!(refused(&mut c, "ALTER DATABASE no_such_db COLLATE utf8mb4_bin").await, 1049);
    assert_eq!(refused(&mut c, "ALTER DATABASE postgres CHARACTER SET latin1").await, 1115);
}

/// Mutations: the engine's lines under one column for the traditional form,
/// text for FORMAT=JSON, a SLEEP that does not wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_explain_sleep_and_functions() {
    let s = start();
    let mut c = connect(&s, "rasterized", PASSWORD, "postgres").await;
    run(&mut c, "CREATE TABLE c (id INT PRIMARY KEY, n VARCHAR(20), b BLOB)").await;
    run(&mut c, "INSERT INTO c VALUES (1, 'a', x'DEAD')").await;
    let plan = rows(&mut c, "EXPLAIN SELECT * FROM c x WHERE id = 1 ORDER BY n").await;
    assert_eq!((plan.len(), plan[0].len()), (1, 12));
    assert_eq!((plan[0][1].as_deref(), plan[0][2].as_deref()), (Some("SIMPLE"), Some("x")));
    assert_eq!(plan[0][11].as_deref(), Some("Using where; Using filesort"));
    let json: serde_json::Value = serde_json::from_str(&one(&mut c, "EXPLAIN FORMAT=JSON SELECT * FROM c").await).unwrap();
    assert_eq!(json["query_block"]["table"]["table_name"], "c");
    let asked = std::time::Instant::now();
    assert_eq!(rows(&mut c, "SELECT SLEEP(0.2), 1").await, [[Some("0".to_string()), Some("1".to_string())]]);
    assert!(asked.elapsed() >= std::time::Duration::from_millis(200));
    assert_eq!(refused(&mut c, "SELECT SLEEP(1) FROM c").await, 1235);
    for (sql, answer) in [
        ("SELECT BIN(5)", "101"),
        ("SELECT BIN(id + 9) FROM c", "1010"),
        ("SELECT BIN(0)", "0"),
        ("SELECT UNHEX('4142')", "AB"),
        ("SELECT TO_BASE64('a')", "YQ=="),
        ("SELECT TO_BASE64(b) FROM c", "3q0="),
        ("SELECT FROM_BASE64('YQ==')", "a"),
        ("SELECT SHA2('a', 256)", "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb"),
        ("SELECT FIND_IN_SET('b', 'a,b')", "2"),
        ("SELECT FIND_IN_SET('z', 'a,b')", "0"),
        ("SELECT CURRENT_ROLE()", "NONE"),
        ("SELECT HEX(b) FROM c", "DEAD"),
    ] {
        assert_eq!(one(&mut c, sql).await, answer, "{sql}");
    }
}

/// The table and column a result's column is of.
/// Mutations: the names left empty (phpMyAdmin's grid is then read-only),
/// the alias sent as the table, an expression given its column's name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_result_columns_name_their_origin() {
    use sqlx::{Column, ColumnOrigin};
    let s = start();
    let mut c = connect(&s, "rasterized", PASSWORD, "postgres").await;
    run(&mut c, "CREATE TABLE c (id INT PRIMARY KEY, n VARCHAR(20))").await;
    run(&mut c, "INSERT INTO c VALUES (1, 'x')").await;
    let from = |column: &sqlx::mysql::MySqlColumn| match column.origin() {
        ColumnOrigin::Table(t) => Some((t.table.to_string(), t.name.to_string())),
        _ => None,
    };
    // As text, and as a prepared statement.
    let text = c.fetch_one(sqlx::raw_sql("SELECT id, n AS z, id + 1 AS e FROM c")).await.unwrap();
    let bound = sqlx::query("SELECT id, n AS z, id + 1 AS e FROM c WHERE id = ?").bind(1).fetch_one(&mut c).await.unwrap();
    for row in [&text, &bound] {
        let origins: Vec<_> = row.columns().iter().map(from).collect();
        assert!(origins[1].as_ref().is_some_and(|(table, name)| table.ends_with('c') && name == "n"), "{origins:?}");
        assert_eq!(origins[2], None);
        assert_eq!(row.columns()[1].name(), "z");
    }
}

/// Mutations: a bare condition passed on (a syntax error), HEX and LEFT of a
/// BLOB's text form, TINYINT(1) as `t` in an expression, LIKE over a date,
/// a decimal or JSON without its text, a dump's BIT byte read as a digit,
/// SET and UNSIGNED values kept unchecked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_tools_values_are_read_by_their_columns_type() {
    let s = start();
    let mut c = connect(&s, "rasterized", PASSWORD, "postgres").await;
    run(
        &mut c,
        "CREATE TABLE d (id INT PRIMARY KEY, photo BLOB, tiny TINYINT(1), made DATETIME, bal DECIMAL(8,2), extra JSON, \
         bits BIT(8), s SET('a','b','c'), u SMALLINT UNSIGNED)",
    )
    .await;
    run(&mut c, "INSERT INTO d VALUES (1, x'DEADBEEF', 1, '2026-01-01 10:00:00', 1.50, '{\"n\": 1}', _binary '\u{5}', 'a,c', 65535)").await;
    for (sql, answer) in [
        ("SELECT count(*) FROM d WHERE TRUE", "1"),
        ("SELECT count(*) FROM d WHERE 1", "1"),
        ("SELECT count(*) FROM d WHERE 0", "0"),
        ("SELECT count(*) FROM d WHERE (id) = 1", "1"),
        ("SELECT count(*) FROM d WHERE (id) IN (1, 2) AND (id)", "1"),
        ("SELECT HEX(photo) FROM d", "DEADBEEF"),
        ("SELECT HEX(LEFT(photo, 2)) FROM d", "DEAD"),
        ("SELECT HEX(x'4142')", "4142"),
        ("SELECT HEX(UNHEX('4142'))", "4142"),
        ("SELECT CONCAT(tiny) FROM d", "1"),
        ("SELECT IFNULL(tiny, 5) FROM d", "1"),
        ("SELECT count(*) FROM d WHERE made LIKE '2026-01-01%'", "1"),
        ("SELECT count(*) FROM d WHERE bal LIKE '%1.%'", "1"),
        ("SELECT count(*) FROM d WHERE extra LIKE '%n%'", "1"),
        ("SELECT bits + 0 FROM d", "5"),
        ("SELECT s FROM d", "a,c"),
        ("SELECT u FROM d", "65535"),
    ] {
        assert_eq!(one(&mut c, sql).await, answer, "{sql}");
    }
    assert_eq!(refused(&mut c, "INSERT INTO d (id, s) VALUES (2, 'z')").await, 1265);
    assert_eq!(refused(&mut c, "INSERT INTO d (id, u) VALUES (2, -5)").await, 1264);
    assert_eq!(one(&mut c, "SELECT count(*) FROM d").await, "1");
}

//! The MySQL protocol, driven by sqlx's MySQL driver: TLS and
//! caching_sha2_password (full, then fast), the text protocol, prepared
//! statements with typed binds and the binary row format, transactions with
//! MySQL's statement atomicity, autocommit off, upserts, insert ids, errors
//! by MySQL number, and the same rows seen over PostgreSQL at the same time.

use rasterizeddb_core::{
    core::database::catalog::DatabaseCatalog,
    mysql::{MyAuth, MyConfig, MyTls},
    pgwire::{AuthConfig, ConnectionLimits, TlsConfig, TlsMode, start_pgwire_on_listener},
};
use rclite::Arc;
use sqlx::{Connection, Executor, Row};

struct Servers {
    mysql_port: u16,
    pg_port: u16,
    catalog: Arc<DatabaseCatalog>,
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
fn start(auth: MyAuth) -> Servers {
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
                    auth,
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
                ports_tx.send((mysql_port, pg_port, catalog.clone())).unwrap();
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
    let (mysql_port, pg_port, catalog) = ports_rx.recv().unwrap();
    Servers {
        mysql_port,
        pg_port,
        catalog,
        shutdown: Some(shutdown_tx),
        handle: Some(handle),
    }
}

fn mysql_url(s: &Servers, db: &str, ssl: &str) -> String {
    format!(
        "mysql://rasterized:{PASSWORD}@127.0.0.1:{}/{db}?ssl-mode={ssl}",
        s.mysql_port
    )
}

async fn mysql(s: &Servers) -> sqlx::MySqlConnection {
    sqlx::MySqlConnection::connect(&mysql_url(s, "postgres", "required"))
        .await
        .expect("mysql connect")
}

fn code(e: &sqlx::Error) -> (Option<u16>, Option<String>) {
    match e {
        sqlx::Error::Database(d) => {
            let my = d.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>();
            (my.map(|m| m.number()), d.code().map(|c| c.into_owned()))
        }
        _ => (None, None),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_driver_end_to_end() {
    let s = start(MyAuth::Password);

    // First login: full authentication over TLS. Second: the fast path.
    let mut c = mysql(&s).await;
    let mut c2 = mysql(&s).await;

    let v: String = sqlx::query_scalar("SELECT @@version_comment")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert!(v.contains("RasterizedDB"), "{v}");
    let db: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&mut c2)
        .await
        .unwrap();
    assert_eq!(db, "postgres");

    c.execute(
        "CREATE TABLE `items` (
            `id` BIGINT NOT NULL AUTO_INCREMENT,
            `Name` VARCHAR(64) NOT NULL,
            `qty` INT NOT NULL DEFAULT 0,
            `price` DECIMAL(10,2),
            `ok` BOOLEAN NOT NULL DEFAULT TRUE,
            `seen` DATETIME(6),
            `blob` BLOB,
            `ratio` DOUBLE,
            PRIMARY KEY (`id`),
            UNIQUE KEY `uq_name` (`Name`)
        ) ENGINE=InnoDB",
    )
    .await
    .unwrap();

    // A prepared insert with typed binds; the auto-increment id comes back
    // in the OK packet.
    let seen = chrono::NaiveDate::from_ymd_opt(2024, 5, 6)
        .unwrap()
        .and_hms_micro_opt(7, 8, 9, 123456)
        .unwrap();
    let r = sqlx::query("INSERT INTO items (Name, qty, price, ok, seen, `blob`, ratio) VALUES (?, ?, ?, ?, ?, ?, ?)")
        .bind("widget")
        .bind(3i32)
        .bind(rust_decimal::Decimal::new(1999, 2))
        .bind(false)
        .bind(seen)
        .bind(vec![0u8, 1, 255])
        .bind(0.25f64)
        .execute(&mut c)
        .await
        .unwrap();
    assert_eq!(r.rows_affected(), 1);
    assert_eq!(r.last_insert_id(), 1);
    let r = sqlx::query("INSERT INTO items (Name) VALUES (?), (?)")
        .bind("gadget")
        .bind("gizmo")
        .execute(&mut c)
        .await
        .unwrap();
    assert_eq!(r.rows_affected(), 2);
    assert_eq!(r.last_insert_id(), 2, "the first id of a multi-row insert");

    // Binary rows decode to the right Rust types.
    let row =
        sqlx::query("SELECT id, Name, qty, price, ok, seen, `blob`, ratio FROM items WHERE id = ?")
            .bind(1i64)
            .fetch_one(&mut c)
            .await
            .unwrap();
    assert_eq!(row.get::<i64, _>("id"), 1);
    assert_eq!(row.get::<String, _>("Name"), "widget");
    assert_eq!(row.get::<i32, _>("qty"), 3);
    assert_eq!(
        row.get::<rust_decimal::Decimal, _>("price"),
        rust_decimal::Decimal::new(1999, 2)
    );
    assert!(!row.get::<bool, _>("ok"));
    assert_eq!(row.get::<chrono::NaiveDateTime, _>("seen"), seen);
    assert_eq!(row.get::<Vec<u8>, _>("blob"), vec![0u8, 1, 255]);
    assert_eq!(row.get::<f64, _>("ratio"), 0.25);

    // NULLs and the text protocol.
    let rows = c
        .fetch_all("SELECT id, price, `blob` FROM items ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows.len(), 3);
    assert!(
        rows[1]
            .try_get::<Option<rust_decimal::Decimal>, _>("price")
            .unwrap()
            .is_none()
    );

    // Upsert on the unique key, and INSERT IGNORE.
    sqlx::query("INSERT INTO items (Name, qty) VALUES (?, ?) ON DUPLICATE KEY UPDATE qty = qty + VALUES(qty)")
        .bind("widget")
        .bind(10)
        .execute(&mut c)
        .await
        .unwrap();
    let qty: i32 = sqlx::query_scalar("SELECT qty FROM items WHERE Name = 'widget'")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(qty, 13);
    let r = c
        .execute("INSERT IGNORE INTO items (Name) VALUES ('widget')")
        .await
        .unwrap();
    assert_eq!(r.rows_affected(), 0);

    // A duplicate is ER_DUP_ENTRY, SQLSTATE 23000.
    let e = c
        .execute("INSERT INTO items (Name) VALUES ('gadget')")
        .await
        .unwrap_err();
    assert_eq!(code(&e), (Some(1062), Some("23000".into())), "{e}");
    let e = c.execute("SELECT nope FROM items").await.unwrap_err();
    assert_eq!(code(&e).0, Some(1054), "{e}");
    let e = c
        .execute("SELECT nope AS Nope FROM items")
        .await
        .unwrap_err();
    assert_eq!(code(&e).0, Some(1054), "{e}");
    let e = c.execute("SELECT * FROM missing_table").await.unwrap_err();
    assert_eq!(code(&e).0, Some(1146), "{e}");

    // In a transaction, a failed statement fails alone (MySQL), and the
    // rest commits.
    {
        let mut tx = c.begin().await.unwrap();
        tx.execute("INSERT INTO items (Name) VALUES ('t1')")
            .await
            .unwrap();
        assert!(
            tx.execute("INSERT INTO items (Name) VALUES ('gadget')")
                .await
                .is_err()
        );
        tx.execute("INSERT INTO items (Name) VALUES ('t2')")
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM items WHERE Name IN ('t1', 't2')")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(n, 2);
    {
        let mut tx = c.begin().await.unwrap();
        tx.execute("DELETE FROM items WHERE Name = 't1'")
            .await
            .unwrap();
        tx.rollback().await.unwrap();
    }
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM items WHERE Name = 't1'")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(n, 1, "the rolled-back delete is undone");

    // autocommit = 0: work is held until COMMIT, and ROLLBACK drops it.
    c2.execute("SET autocommit = 0").await.unwrap();
    c2.execute("INSERT INTO items (Name) VALUES ('held')")
        .await
        .unwrap();
    let seen_elsewhere: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM items WHERE Name = 'held'")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(
        seen_elsewhere, 0,
        "uncommitted work is not visible to another connection"
    );
    c2.execute("ROLLBACK").await.unwrap();
    c2.execute("SET autocommit = 1").await.unwrap();
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM items WHERE Name = 'held'")
        .fetch_one(&mut c2)
        .await
        .unwrap();
    assert_eq!(n, 0);

    // MySQL's division, LIMIT offset, and functions.
    let row = c
        .fetch_one("SELECT 7 / 2 AS q, 7 DIV 2 AS d, IFNULL(NULL, 'x') AS f, CONCAT('a', 1) AS c")
        .await
        .unwrap();
    assert_eq!(
        row.get::<rust_decimal::Decimal, _>("q"),
        rust_decimal::Decimal::new(35, 1)
    );
    assert_eq!(row.get::<i64, _>("d"), 3);
    assert_eq!(row.get::<String, _>("f"), "x");
    // DIV has the rank of `*` and `/`, read from the left, and takes any
    // operand. MySQL 8.4's answers.
    let row = c
        .fetch_one(
            "SELECT (7) DIV 2 AS a, (5 + 4) DIV (2) AS b, 5 * 3 DIV 2 AS c, 1 + 9 DIV 2 * 3 AS d, \
             ABS(-9) DIV 2 AS e, (90 DIV 4) DIV 5 AS f, '9' DIV '2' AS g, \
             CASE WHEN 1 = 1 THEN 9 ELSE 4 END DIV 2 AS h, -9 DIV 2 AS i",
        )
        .await
        .unwrap();
    for (name, want) in [("a", 3i64), ("b", 4), ("c", 7), ("d", 13), ("e", 4), ("f", 4), ("g", 4), ("h", 4), ("i", -4)] {
        let got = row.try_get::<i64, _>(name).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(got, want, "{name}");
    }
    let names: Vec<String> = sqlx::query_scalar("SELECT Name FROM items ORDER BY id LIMIT 1, 2")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(names, vec!["gadget".to_string(), "gizmo".to_string()]);

    // SHOW and DESCRIBE.
    let tables: Vec<String> = c
        .fetch_all("SHOW TABLES")
        .await
        .unwrap()
        .iter()
        .map(|r| r.get::<String, _>(0))
        .collect();
    assert_eq!(tables, vec!["items".to_string()]);
    let fields = c.fetch_all("DESCRIBE items").await.unwrap();
    assert_eq!(fields[0].get::<String, _>("Field"), "id");
    assert_eq!(fields[0].get::<String, _>("Key"), "PRI");
    assert_eq!(fields[0].get::<String, _>("Extra"), "auto_increment");

    // The same rows over PostgreSQL, at the same time.
    let (pg, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=rasterized password={PASSWORD} dbname=postgres",
            s.pg_port
        ),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(conn);
    let n: i64 = pg
        .query_one("SELECT COUNT(*) FROM items", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(n, 5);
    pg.execute("INSERT INTO items (name) VALUES ('from-pg')", &[])
        .await
        .unwrap();
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM items WHERE Name = 'from-pg'")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(n, 1);

    // Databases: CREATE DATABASE, then a connection to it, then USE.
    // A database is made from the default one (1142 in another).
    c.execute("CREATE DATABASE IF NOT EXISTS shop")
        .await
        .unwrap();
    c.execute("CREATE DATABASE other").await.unwrap();
    let mut c3 = sqlx::MySqlConnection::connect(&mysql_url(&s, "shop", "required"))
        .await
        .unwrap();
    c3.execute("CREATE TABLE t (a INT)").await.unwrap();
    c.execute("USE shop").await.unwrap();
    let db: String = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(db, "shop");
    // A write that names a table of another database is made there, where no
    // such table is: it wrote this one's table of that name. A name that is no
    // database's is refused.
    c.execute("INSERT INTO shop.t VALUES (1)").await.unwrap();
    assert!(c.execute("UPDATE nosuch.t SET a = 2").await.is_err());
    assert_eq!(code(&c.execute("CREATE DATABASE third").await.unwrap_err()).0, Some(1142));
    for sql in ["UPDATE other.t SET a = 3", "DELETE FROM other.t", "INSERT INTO other.t VALUES (4)", "DROP TABLE other.t"] {
        let e = c.execute(sql).await.unwrap_err();
        assert_eq!(code(&e).0, Some(if sql.starts_with("DROP") { 1051 } else { 1146 }), "{sql}: {e}");
    }
    let kept: Vec<i32> = sqlx::query_scalar("SELECT a FROM t").fetch_all(&mut c).await.unwrap();
    assert_eq!(kept, [1]);

    c.close().await.unwrap();
    c2.close().await.unwrap();
    c3.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_refuses_a_wrong_password_and_takes_a_plain_first_login_by_rsa() {
    let s = start(MyAuth::Password);
    let wrong = format!(
        "mysql://rasterized:nope@127.0.0.1:{}/postgres?ssl-mode=required",
        s.mysql_port
    );
    let e = sqlx::MySqlConnection::connect(&wrong).await.unwrap_err();
    assert_eq!(code(&e).0, Some(1045), "{e}");
    // Without TLS, a first login (nothing cached: a full authentication)
    // asks for the server's RSA key and sends its password encrypted to it,
    // as with MySQL. It was refused: PHP applications without TLS could not
    // log in after a restart.
    let wrong_plain = format!("mysql://rasterized:nope@127.0.0.1:{}/postgres?ssl-mode=disabled", s.mysql_port);
    let e = sqlx::MySqlConnection::connect(&wrong_plain).await.unwrap_err();
    assert_eq!(code(&e).0, Some(1045), "a wrong password over RSA: {e}");
    let mut c = sqlx::MySqlConnection::connect(&mysql_url(&s, "postgres", "disabled"))
        .await
        .expect("a plain first login, by RSA");
    let one: i64 = sqlx::query_scalar("SELECT 1").fetch_one(&mut c).await.unwrap();
    assert_eq!(one, 1);
    c.close().await.unwrap();
    // An unknown database.
    let e = sqlx::MySqlConnection::connect(&mysql_url(&s, "nosuch", "required"))
        .await
        .unwrap_err();
    assert_eq!(code(&e).0, Some(1049), "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_prepared_session_statements_and_catalogue() {
    let s = start(MyAuth::Trust);
    // A trust login runs as the role it names, which must exist (roles plan
    // R0, the same rule as pgwire's and the native protocol's): the
    // bootstrap superuser here.
    let mut c = sqlx::MySqlConnection::connect(&format!(
        "mysql://rasterized@127.0.0.1:{}/postgres?ssl-mode=disabled",
        s.mysql_port
    ))
    .await
    .unwrap();
    c.execute("CREATE TABLE people (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(20), born DATE, t TIME)").await.unwrap();
    sqlx::query("INSERT INTO people (name, born, t) VALUES (?, ?, ?)")
        .bind("ada")
        .bind(chrono::NaiveDate::from_ymd_opt(1815, 12, 10).unwrap())
        .bind(chrono::NaiveTime::from_hms_opt(13, 14, 15).unwrap())
        .execute(&mut c)
        .await
        .unwrap();
    // Statements the engine does not prepare (SHOW, SET) still prepare, and
    // answer in the binary row format.
    let rows = sqlx::query("SHOW COLUMNS FROM people")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[1].get::<String, _>("Field"), "name");
    sqlx::query("SET @who = ?")
        .bind("ada")
        .execute(&mut c)
        .await
        .unwrap();
    let name: String = sqlx::query_scalar("SELECT name FROM people WHERE name = @who")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(name, "ada");
    // Dates and times round-trip through binds and binary rows.
    let row = sqlx::query("SELECT born, t FROM people WHERE id = ?")
        .bind(1)
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(
        row.get::<chrono::NaiveDate, _>("born"),
        chrono::NaiveDate::from_ymd_opt(1815, 12, 10).unwrap()
    );
    assert_eq!(
        row.get::<chrono::NaiveTime, _>("t"),
        chrono::NaiveTime::from_hms_opt(13, 14, 15).unwrap()
    );
    // MySQL's information_schema calls the database TABLE_SCHEMA.
    let found: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
    )
    .bind("postgres")
    .bind("people")
    .fetch_one(&mut c)
    .await
    .unwrap();
    assert_eq!(found, 1);
    // A query cancelled with KILL QUERY from another connection.
    let id: i64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&mut c)
        .await
        .unwrap();
    // KILL QUERY of another connection's statement: as that role or a
    // superuser.
    let mut killer = sqlx::MySqlConnection::connect(&format!(
        "mysql://rasterized@127.0.0.1:{}/postgres?ssl-mode=disabled",
        s.mysql_port
    ))
    .await
    .unwrap();
    let kill = format!("KILL QUERY {id}");
    killer.execute(sqlx::AssertSqlSafe(kill)).await.unwrap();
    c.close().await.unwrap();
}

/// Point-select latency over MySQL against the same over PostgreSQL, one
/// connection each: what the translation costs. `--ignored --nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore]
async fn mysql_point_select_overhead() {
    let s = start(MyAuth::Trust);
    let mut my = sqlx::MySqlConnection::connect(&format!(
        "mysql://rasterized@127.0.0.1:{}/postgres?ssl-mode=disabled",
        s.mysql_port
    ))
    .await
    .unwrap();
    let mut pg = sqlx::PgConnection::connect(&format!(
        "postgres://rasterized:{PASSWORD}@127.0.0.1:{}/postgres?sslmode=disable",
        s.pg_port
    ))
    .await
    .unwrap();
    my.execute("CREATE TABLE bench (id INT PRIMARY KEY, v VARCHAR(40))")
        .await
        .unwrap();
    for start in (1..=10_000).step_by(1000) {
        let values: Vec<String> = (start..start + 1000)
            .map(|i| format!("({i}, 'value {i}')"))
            .collect();
        my.execute(sqlx::AssertSqlSafe(format!(
            "INSERT INTO bench VALUES {}",
            values.join(",")
        )))
        .await
        .unwrap();
    }
    const N: usize = 5000;
    for round in 0..2 {
        let t = std::time::Instant::now();
        for i in 0..N {
            let _: String = sqlx::query_scalar("SELECT v FROM bench WHERE id = $1")
                .bind((i % 10_000 + 1) as i32)
                .fetch_one(&mut pg)
                .await
                .unwrap();
        }
        let pg_us = t.elapsed().as_micros() as f64 / N as f64;
        let t = std::time::Instant::now();
        for i in 0..N {
            let _: String = sqlx::query_scalar("SELECT v FROM bench WHERE id = ?")
                .bind((i % 10_000 + 1) as i32)
                .fetch_one(&mut my)
                .await
                .unwrap();
        }
        let my_prep_us = t.elapsed().as_micros() as f64 / N as f64;
        let t = std::time::Instant::now();
        for i in 0..N {
            let q = format!("SELECT v FROM bench WHERE id = {}", i % 10_000 + 1);
            let _ = my.fetch_one(sqlx::AssertSqlSafe(q)).await.unwrap();
        }
        let my_text_us = t.elapsed().as_micros() as f64 / N as f64;
        let t = std::time::Instant::now();
        for i in 0..N {
            let q = format!("SELECT v FROM bench WHERE id = {}", i % 10_000 + 1);
            let _ = pg
                .fetch_one(sqlx::raw_sql(sqlx::AssertSqlSafe(q)))
                .await
                .unwrap();
        }
        let pg_text_us = t.elapsed().as_micros() as f64 / N as f64;
        println!(
            "round {round}: pgwire prepared {pg_us:.1} us, simple {pg_text_us:.1} us; mysql prepared {my_prep_us:.1} us, text {my_text_us:.1} us"
        );
    }
}

async fn changed(c: &mut sqlx::MySqlConnection, id: i32) -> String {
    sqlx::query_scalar::<_, String>("SELECT CAST(changed AS CHAR) FROM posts WHERE id = ?")
        .bind(id)
        .fetch_one(c)
        .await
        .unwrap()
}

/// TEMPORARY tables and ON UPDATE CURRENT_TIMESTAMP, which the engine does
/// not have: kept by the MySQL front end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_temporary_tables_and_on_update() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    let mut other = mysql(&s).await;

    // A temporary table hides a table of its name, for this connection
    // only, and is not committed or rolled back with a transaction.
    c.execute("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(10))")
        .await
        .unwrap();
    c.execute("INSERT INTO t VALUES (1, 'real')").await.unwrap();
    c.execute("START TRANSACTION").await.unwrap();
    c.execute("INSERT INTO t VALUES (2, 'real2')")
        .await
        .unwrap();
    c.execute("CREATE TEMPORARY TABLE t (id INT, v VARCHAR(10))")
        .await
        .unwrap();
    c.execute("INSERT INTO t VALUES (7, 'temp')").await.unwrap();
    let v: String = sqlx::query_scalar("SELECT v FROM t WHERE id = 7")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(v, "temp");
    c.execute("COMMIT").await.unwrap();
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM t")
        .fetch_one(&mut other)
        .await
        .unwrap();
    assert_eq!(
        n, 2,
        "the other connection sees the real table, with the committed row"
    );
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM t AS x JOIN t2 ON 1 = 0")
        .fetch_one(&mut c)
        .await
        .map(|_: i64| 0)
        .unwrap_or(-1);
    assert_eq!(n, -1);
    let names: Vec<String> = sqlx::query_scalar::<_, String>("SHOW TABLES")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(names, ["t"], "{names:?}");
    c.execute("DROP TEMPORARY TABLE t").await.unwrap();
    let v: String = sqlx::query_scalar("SELECT v FROM t WHERE id = 1")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(v, "real");
    let e = c.execute("DROP TEMPORARY TABLE t").await.unwrap_err();
    assert_eq!(code(&e).0, Some(1051), "{e}");
    c.execute("DROP TEMPORARY TABLE IF EXISTS t").await.unwrap();
    // Gone when the connection closes.
    c.execute("CREATE TEMPORARY TABLE scratch (a INT)")
        .await
        .unwrap();
    drop(c);
    let mut c = mysql(&s).await;
    assert!(c.execute("SELECT * FROM scratch").await.is_err());

    // ON UPDATE CURRENT_TIMESTAMP: set when an UPDATE changes the row, not
    // when it leaves it as it was or sets the column itself.
    c.execute(
        "CREATE TABLE posts (id INT PRIMARY KEY, title VARCHAR(20),
            changed DATETIME(6) DEFAULT '2000-01-01 00:00:00' ON UPDATE CURRENT_TIMESTAMP(6))",
    )
    .await
    .unwrap();
    c.execute("INSERT INTO posts (id, title) VALUES (1, 'a'), (2, 'b')")
        .await
        .unwrap();

    c.execute("UPDATE posts SET title = 'a' WHERE id = 1")
        .await
        .unwrap();
    assert!(
        changed(&mut c, 1).await.starts_with("2000-01-01"),
        "an unchanged row keeps it"
    );
    c.execute("UPDATE posts SET title = 'A' WHERE id = 1")
        .await
        .unwrap();
    assert!(
        !changed(&mut c, 1).await.starts_with("2000"),
        "a changed row gets the time"
    );
    assert!(
        changed(&mut c, 2).await.starts_with("2000-01-01"),
        "other rows keep it"
    );
    c.execute("UPDATE posts SET title = 'B', changed = '2010-05-05 00:00:00' WHERE id = 2")
        .await
        .unwrap();
    assert!(
        changed(&mut c, 2).await.starts_with("2010-05-05"),
        "set explicitly wins"
    );
    c.execute("INSERT INTO posts (id, title) VALUES (2, 'B2') ON DUPLICATE KEY UPDATE title = VALUES(title)").await.unwrap();
    assert!(
        !changed(&mut c, 2).await.starts_with("2010"),
        "an upsert that changes the row sets it"
    );
    // MODIFY without the attribute removes it.
    c.execute("ALTER TABLE posts MODIFY changed DATETIME(6) DEFAULT '2000-01-01 00:00:00'")
        .await
        .unwrap();
    c.execute("UPDATE posts SET changed = '2001-01-01 00:00:00'")
        .await
        .unwrap();
    c.execute("UPDATE posts SET title = 'Z' WHERE id = 1")
        .await
        .unwrap();
    assert!(
        changed(&mut c, 1).await.starts_with("2001-01-01"),
        "no longer set"
    );
    // A table made through the attribute by RENAME keeps it.
    c.execute("ALTER TABLE posts MODIFY changed DATETIME(6) NULL ON UPDATE CURRENT_TIMESTAMP(6)")
        .await
        .unwrap();
    c.execute("RENAME TABLE posts TO articles").await.unwrap();
    c.execute("UPDATE articles SET title = 'Y' WHERE id = 1")
        .await
        .unwrap();
    let v: Option<String> =
        sqlx::query_scalar("SELECT CAST(changed AS CHAR) FROM articles WHERE id = 1")
            .fetch_one(&mut c)
            .await
            .unwrap();
    assert!(
        v.is_some_and(|v| !v.starts_with("2001")),
        "renamed table keeps the attribute"
    );
    let names: Vec<String> = sqlx::query_scalar::<_, String>("SHOW TABLES")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert!(!names.iter().any(|n| n.starts_with("__")), "{names:?}");
}

/// Stored procedures in MySQL's language, run by the front end: parameters
/// (IN, OUT into user variables, INOUT), variables, IF/CASE/loops with
/// labels, a cursor loop with a NOT FOUND handler, an EXIT handler, SIGNAL,
/// result sets from the body, and the catalogue statements.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_stored_procedures() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE acct (id INT PRIMARY KEY, owner VARCHAR(20), balance INT)")
        .await
        .unwrap();
    c.execute("INSERT INTO acct VALUES (1, 'ann', 100), (2, 'bo', 50), (3, 'cy', 0)")
        .await
        .unwrap();

    // One query, as a client sends it after DELIMITER: the body's `;`s stay in it.
    c.execute(
        "CREATE DEFINER=`root`@`%` PROCEDURE transfer(IN p_from INT, IN p_to INT, IN p_amount INT, OUT p_status VARCHAR(20))
         MODIFIES SQL DATA
         BEGIN
           DECLARE have INT DEFAULT 0;
           DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN ROLLBACK; SET p_status = 'failed'; END;
           SELECT balance INTO have FROM acct WHERE id = p_from;
           IF have < p_amount THEN
             SET p_status = 'insufficient';
           ELSE
             START TRANSACTION;
             UPDATE acct SET balance = balance - p_amount WHERE id = p_from;
             UPDATE acct SET balance = balance + p_amount WHERE id = p_to;
             COMMIT;
             SET p_status = 'ok';
           END IF;
         END",
    )
    .await
    .unwrap();
    c.execute("CALL transfer(1, 2, 30, @st)").await.unwrap();
    let st: String = sqlx::query_scalar("SELECT @st")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(st, "ok");
    c.execute("CALL transfer(3, 1, 10, @st)").await.unwrap();
    let st: String = sqlx::query_scalar("SELECT @st")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(st, "insufficient");
    let balances: Vec<i32> = sqlx::query_scalar("SELECT balance FROM acct ORDER BY id")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(balances, [70, 80, 0]);

    // A cursor loop with a CONTINUE handler, INOUT, a label, CASE, and a
    // result set from the body.
    c.execute(
        "CREATE PROCEDURE summarize(INOUT p_total INT)
         BEGIN
           DECLARE done INT DEFAULT FALSE;
           DECLARE v INT;
           DECLARE n INT DEFAULT 0;
           DECLARE cur CURSOR FOR SELECT balance FROM acct ORDER BY id;
           DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = TRUE;
           OPEN cur;
           read_loop: LOOP
             FETCH cur INTO v;
             IF done THEN LEAVE read_loop; END IF;
             SET n = n + 1;
             CASE WHEN v > 75 THEN SET p_total = p_total + v * 2; ELSE SET p_total = p_total + v; END CASE;
           END LOOP;
           CLOSE cur;
           SELECT n AS accounts, p_total AS total;
         END",
    )
    .await
    .unwrap();
    c.execute("SET @t = 1000").await.unwrap();
    let row = sqlx::query("CALL summarize(@t)")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(row.get::<i64, _>("accounts"), 3);
    assert_eq!(row.get::<i64, _>("total"), 1000 + 70 + 160 + 0);
    let t: i64 = sqlx::query_scalar("SELECT @t")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(t, 1230);

    // SIGNAL, an unknown procedure, a wrong argument count.
    c.execute("CREATE PROCEDURE guard(IN x INT) BEGIN IF x < 0 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'negative'; END IF; SELECT x; END").await.unwrap();
    let e = c.execute("CALL guard(-1)").await.unwrap_err();
    assert_eq!(code(&e), (Some(1644), Some("45000".into())), "{e}");
    assert!(e.to_string().contains("negative"), "{e}");
    let e = c.execute("CALL nothere()").await.unwrap_err();
    assert_eq!(code(&e).0, Some(1305), "{e}");
    let e = c.execute("CALL guard(1, 2)").await.unwrap_err();
    assert_eq!(code(&e).0, Some(1318), "{e}");
    // The connection is in step after the errors.
    let one: i32 = sqlx::query_scalar("SELECT 1")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(one, 1);

    // Catalogue: SHOW PROCEDURE STATUS, SHOW CREATE PROCEDURE, DROP.
    let names: Vec<String> = sqlx::query("SHOW PROCEDURE STATUS")
        .fetch_all(&mut c)
        .await
        .unwrap()
        .iter()
        .map(|r| r.get::<String, _>("Name"))
        .collect();
    assert_eq!(names, ["guard", "summarize", "transfer"]);
    let row = sqlx::query("SHOW CREATE PROCEDURE guard")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert!(
        row.get::<String, _>("Create Procedure")
            .contains("SIGNAL SQLSTATE '45000'")
    );
    let e = c
        .execute("CREATE PROCEDURE guard() SELECT 1")
        .await
        .unwrap_err();
    assert_eq!(code(&e).0, Some(1304), "{e}");
    c.execute("DROP PROCEDURE guard").await.unwrap();
    c.execute("DROP PROCEDURE IF EXISTS guard").await.unwrap();
    let e = c.execute("DROP PROCEDURE guard").await.unwrap_err();
    assert_eq!(code(&e).0, Some(1305), "{e}");
    let e = c
        .execute("CREATE FUNCTION f() RETURNS INT RETURN 1")
        .await
        .unwrap_err();
    assert_eq!(code(&e).0, Some(1235), "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_full_text_search() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute(
        "CREATE TABLE articles (id INT PRIMARY KEY, title VARCHAR(200), body TEXT, FULLTEXT KEY ft (title, body))",
    )
    .await
    .unwrap();
    c.execute(
        "INSERT INTO articles VALUES
         (1, 'MySQL Tutorial', 'DBMS stands for DataBase ...'),
         (2, 'How To Use MySQL Well', 'After you went through a ...'),
         (3, 'Optimizing MySQL', 'In this tutorial, we show ...'),
         (4, '1001 MySQL Tricks', '1. Never run mysqld as root. 2. ...'),
         (5, 'MySQL vs. YourSQL', 'In the following database comparison ...'),
         (6, 'MySQL Security', 'When configured properly, MySQL ...'),
         (7, NULL, 'a tutorial without a title')",
    )
    .await
    .unwrap();
    let ids = |rows: Vec<sqlx::mysql::MySqlRow>| rows.iter().map(|r| r.get::<i32, _>(0)).collect::<Vec<_>>();

    // Natural language: any word, case-insensitive.
    let rows = sqlx::query("SELECT id FROM articles WHERE MATCH (title, body) AGAINST ('DATABASE') ORDER BY id")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(ids(rows), vec![1, 5]);
    let rows = sqlx::query("SELECT id FROM articles WHERE MATCH (title, body) AGAINST ('tutorial security' IN NATURAL LANGUAGE MODE) ORDER BY id")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(ids(rows), vec![1, 3, 6, 7]);
    // Words InnoDB never indexes find nothing: a stop word, a short word.
    let rows = sqlx::query("SELECT id FROM articles WHERE MATCH (title, body) AGAINST ('the') OR MATCH (title, body) AGAINST ('as')")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert!(rows.is_empty());

    // Boolean mode.
    let rows = sqlx::query("SELECT id FROM articles WHERE MATCH (title, body) AGAINST ('+MySQL -YourSQL' IN BOOLEAN MODE) ORDER BY id")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(ids(rows), vec![1, 2, 3, 4, 6]);
    let rows = sqlx::query("SELECT id FROM articles WHERE MATCH (title, body) AGAINST ('tutor*' IN BOOLEAN MODE) ORDER BY id")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(ids(rows), vec![1, 3, 7]);
    let rows = sqlx::query("SELECT id FROM articles WHERE MATCH (title, body) AGAINST ('\"database comparison\"' IN BOOLEAN MODE)")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(ids(rows), vec![5]);

    // Relevance: a number, 0 where the row does not match, ordered by.
    let rows = sqlx::query(
        "SELECT id, MATCH (title, body) AGAINST ('security tutorial') AS score FROM articles ORDER BY score DESC, id",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    let scores: Vec<(i32, f64)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert!(scores[..4].iter().all(|(_, s)| *s > 0.0), "{scores:?}");
    assert!(scores[4..].iter().all(|(_, s)| *s == 0.0), "{scores:?}");
    let rows = sqlx::query("SELECT id FROM articles WHERE MATCH (title, body) AGAINST ('tutorial') > 0 ORDER BY id")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(ids(rows), vec![1, 3, 7]);

    // A search string bound at execute.
    let rows = sqlx::query("SELECT id FROM articles WHERE MATCH (title, body) AGAINST (? IN BOOLEAN MODE) ORDER BY id")
        .bind("+root +mysqld")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(ids(rows), vec![4]);

    // The other two ways to declare one, and dropping one.
    c.execute("CREATE TABLE notes (id INT PRIMARY KEY, txt TEXT)").await.unwrap();
    c.execute("INSERT INTO notes VALUES (1, 'alpha beta'), (2, 'gamma delta')").await.unwrap();
    c.execute("ALTER TABLE notes ADD FULLTEXT INDEX ft_txt (txt)").await.unwrap();
    c.execute("CREATE FULLTEXT INDEX ft_txt2 ON notes (txt)").await.unwrap();
    let rows = sqlx::query("SELECT id FROM notes WHERE MATCH (txt) AGAINST ('delta')").fetch_all(&mut c).await.unwrap();
    assert_eq!(ids(rows), vec![2]);
    c.execute("DROP INDEX ft_txt2 ON notes").await.unwrap();

    // Refused rather than answered differently.
    for sql in [
        "SELECT id FROM articles WHERE MATCH (title, body) AGAINST ('database' WITH QUERY EXPANSION)",
        "CREATE TABLE ng (id INT PRIMARY KEY, t TEXT, FULLTEXT KEY f (t) WITH PARSER ngram)",
    ] {
        let e = c.execute(sql).await.expect_err(sql);
        assert_eq!(code(&e).0, Some(1235), "{sql}: {e}");
    }
}

/// A column's case-insensitive collation is the engine's; a table's default
/// is not applied (schemas loaded before keep their answers).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_column_collations() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute(
        "CREATE TABLE users (id INT PRIMARY KEY, email VARCHAR(100) COLLATE utf8mb4_0900_ai_ci UNIQUE, \
         login VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, nick VARCHAR(20)) \
         ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
    )
    .await
    .unwrap();
    c.execute("INSERT INTO users VALUES (1, 'Ann@Example.com', 'Ann', 'Annie'), (2, 'bo@x.org', 'bo', 'Bo')")
        .await
        .unwrap();
    let id: i32 = sqlx::query_scalar("SELECT id FROM users WHERE email = ?")
        .bind("ANN@example.COM")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(id, 1);
    // Accents too, under ai_ci.
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users WHERE email = 'bó@x.org'").fetch_one(&mut c).await.unwrap();
    assert_eq!(n, 1);
    // `_bin` and the table default: the bytes.
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users WHERE login = 'ann' OR nick = 'annie'")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(n, 0);
    let e = c.execute("INSERT INTO users VALUES (3, 'BO@X.ORG', 'x', 'y')").await.expect_err("duplicate");
    assert_eq!(code(&e).0, Some(1062), "{e}");
    let rows = sqlx::query("SHOW FULL COLUMNS FROM users").fetch_all(&mut c).await.unwrap();
    let collations: Vec<Option<String>> = rows.iter().map(|r| r.get::<Option<String>, _>(2)).collect();
    assert_eq!(
        collations,
        [None, Some("utf8mb4_0900_ai_ci".into()), Some("utf8mb4_bin".into()), Some("utf8mb4_bin".into())]
    );
    let rows = sqlx::query("SHOW CREATE TABLE users").fetch_all(&mut c).await.unwrap();
    let ddl: String = rows[0].get(1);
    assert!(ddl.contains("`email` varchar(100) COLLATE utf8mb4_0900_ai_ci"), "{ddl}");
    assert!(ddl.contains("UNIQUE KEY"), "{ddl}");
    assert!(!ddl.contains("__ci"), "{ddl}");
}

/// MySQL sums, averages and orders booleans — its BOOLEAN is TINYINT(1),
/// and `SUM(active)` is how it counts — though PostgreSQL has none of these
/// aggregates and refuses them on its own protocol (42883). A statement the
/// MySQL front end sends keeps them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_aggregates_over_a_boolean_still_answer() {
    let s = start(MyAuth::Trust);
    // The role must exist: before pgwire seeds the bootstrap role any name
    // gets in, after it only a real one — logging in as `anyone` raced.
    let mut c = sqlx::MySqlConnection::connect(&format!(
        "mysql://rasterized@127.0.0.1:{}/postgres?ssl-mode=disabled",
        s.mysql_port
    ))
    .await
    .unwrap();
    c.execute("CREATE TABLE flags (id INT PRIMARY KEY, active TINYINT(1), done BOOLEAN)").await.unwrap();
    c.execute("INSERT INTO flags VALUES (1, 1, TRUE), (2, 0, TRUE), (3, 1, FALSE)").await.unwrap();
    let row = sqlx::query(
        "SELECT CAST(SUM(active) AS SIGNED) AS a, CAST(SUM(done) AS SIGNED) AS d, \
         CAST(MAX(active) AS SIGNED) AS m, CAST(MIN(done) AS SIGNED) AS n FROM flags",
    )
    .fetch_one(&mut c)
    .await
    .unwrap();
    assert_eq!(
        (row.get::<i64, _>("a"), row.get::<i64, _>("d"), row.get::<i64, _>("m"), row.get::<i64, _>("n")),
        (2, 2, 1, 0)
    );
}

/// `SELECT *` names its columns as they were declared, as MySQL does: the
/// engine's `*` gave `id` for a column declared `ID`, and WordPress's
/// `$post->ID` found nothing (every page then looped in get_page_children).
/// Per table, so two tables spelling one name differently each keep theirs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_select_star_names_columns_as_declared() {
    use sqlx::{Column, Executor, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    for sql in [
        "CREATE TABLE wp_posts (ID bigint unsigned NOT NULL AUTO_INCREMENT PRIMARY KEY, post_title text, postStatus varchar(20))",
        "CREATE TABLE wc_orders (id bigint NOT NULL PRIMARY KEY, parent_order_id bigint)",
        "CREATE TABLE plain (a int, b int)",
        "INSERT INTO wp_posts (post_title, postStatus) VALUES ('Hello', 'publish')",
        "INSERT INTO wc_orders VALUES (7, 1)",
        "INSERT INTO plain VALUES (1, 2)",
    ] {
        c.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    async fn names(c: &mut sqlx::MySqlConnection, sql: &'static str) -> Vec<String> {
        let row = sqlx::query(sql).fetch_one(&mut *c).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        row.columns().iter().map(|col| col.name().to_string()).collect()
    }
    assert_eq!(names(&mut c, "SELECT * FROM wp_posts").await, ["ID", "post_title", "postStatus"]);
    assert_eq!(names(&mut c, "SELECT p.* FROM wp_posts p").await, ["ID", "post_title", "postStatus"]);
    assert_eq!(names(&mut c, "SELECT wp_posts.* FROM wp_posts WHERE ID = 1").await, ["ID", "post_title", "postStatus"]);
    assert_eq!(
        names(&mut c, "SELECT * FROM wp_posts p JOIN wc_orders o ON o.parent_order_id = p.ID").await,
        ["ID", "post_title", "postStatus", "id", "parent_order_id"],
        "each table keeps its own spelling"
    );
    assert_eq!(names(&mut c, "SELECT o.*, p.ID FROM wc_orders o, wp_posts p").await, ["id", "parent_order_id", "ID"]);
    assert_eq!(names(&mut c, "SELECT * FROM plain").await, ["a", "b"], "a table with none is as before");
    // Not covered: `*` over a derived table (`FROM (SELECT ID …) d`) names
    // its columns as the engine does (`id`); naming them as written would
    // make them case-sensitive to the outer query's references.
    let row = sqlx::query("SELECT * FROM wp_posts").fetch_one(&mut c).await.unwrap();
    assert_eq!(row.try_get::<String, _>("postStatus").unwrap(), "publish");
    // DDL keeps the spellings in step.
    c.execute("ALTER TABLE wp_posts RENAME COLUMN postStatus TO PostState").await.unwrap();
    c.execute("ALTER TABLE wp_posts ADD COLUMN menuOrder int DEFAULT 0").await.unwrap();
    c.execute("ALTER TABLE wp_posts CHANGE post_title PostTitle text").await.unwrap();
    assert_eq!(names(&mut c, "SELECT * FROM wp_posts").await, ["ID", "PostTitle", "PostState", "menuOrder"]);
    c.execute("ALTER TABLE wp_posts DROP COLUMN menuOrder").await.unwrap();
    assert_eq!(names(&mut c, "SELECT * FROM wp_posts").await, ["ID", "PostTitle", "PostState"]);
    c.execute("DROP TABLE wp_posts").await.unwrap();
    c.execute("CREATE TABLE wp_posts (id int, title text)").await.unwrap();
    c.execute("INSERT INTO wp_posts VALUES (1, 'x')").await.unwrap();
    assert_eq!(names(&mut c, "SELECT * FROM wp_posts").await, ["id", "title"], "a dropped table's spellings went with it");
    // The record is the front end's own.
    let tables: Vec<String> = sqlx::query_scalar("SHOW TABLES").fetch_all(&mut c).await.unwrap();
    assert!(!tables.iter().any(|t| t.starts_with("__")), "{tables:?}");
    c.close().await.unwrap();
}

/// AUTO_INCREMENT moves past a value an INSERT gives the column itself, as
/// MySQL's does: WordPress's installer writes its first category as
/// term_id 1, and the next category collided with it. And the zero date,
/// which MySQL accepts where NO_ZERO_DATE is off (WordPress's drafts carry
/// `post_date_gmt = '0000-00-00 00:00:00'`): stored, compared and shown back
/// as written, over the text and the binary protocol.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_auto_increment_after_explicit_ids_and_zero_dates() {
    use sqlx::{Executor, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE wp_terms (term_id bigint unsigned NOT NULL AUTO_INCREMENT PRIMARY KEY, name varchar(200))").await.unwrap();
    c.execute("INSERT INTO wp_terms (term_id, name) VALUES (1, 'Uncategorized')").await.unwrap();
    let r = c.execute("INSERT INTO wp_terms (name) VALUES ('News')").await.expect("the counter moved past 1");
    assert!(r.last_insert_id() > 1, "{}", r.last_insert_id());
    c.execute("INSERT INTO wp_terms VALUES (50, 'Fifty')").await.unwrap();
    let r = c.execute("INSERT INTO wp_terms (name) VALUES ('After')").await.unwrap();
    assert!(r.last_insert_id() > 50, "{}", r.last_insert_id());
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM wp_terms").fetch_one(&mut c).await.unwrap();
    assert_eq!(n, 4);

    c.execute("CREATE TABLE wp_posts (ID bigint NOT NULL AUTO_INCREMENT PRIMARY KEY, post_date_gmt datetime NOT NULL DEFAULT '0000-00-00 00:00:00', d date, note varchar(30))").await.unwrap();
    c.execute("INSERT INTO wp_posts (post_date_gmt, d, note) VALUES ('0000-00-00 00:00:00', '0000-00-00', 'draft'), ('2026-11-30 10:00:00', '2026-11-30', 'published')").await.expect("a zero date is accepted");
    sqlx::query("INSERT INTO wp_posts (post_date_gmt, note) VALUES (?, 'bound')").bind("0000-00-00 00:00:00").execute(&mut c).await.expect("a bound zero date");
    // The text protocol.
    let rows = c.fetch_all("SELECT note, CAST(post_date_gmt AS CHAR) FROM wp_posts WHERE post_date_gmt = '0000-00-00 00:00:00' ORDER BY ID").await.unwrap();
    let notes: Vec<String> = rows.iter().map(|r| r.get::<String, _>(0)).collect();
    assert_eq!(notes, ["draft", "bound"], "compared with the zero date");
    let shown: Vec<(String, Option<String>)> = sqlx::raw_sql("SELECT post_date_gmt, d FROM wp_posts ORDER BY ID")
        .fetch_all(&mut c)
        .await
        .unwrap()
        .iter()
        .map(|r| (r.try_get_unchecked::<String, _>(0).unwrap(), r.try_get_unchecked::<Option<String>, _>(1).unwrap()))
        .collect();
    assert_eq!(shown[0], ("0000-00-00 00:00:00".to_string(), Some("0000-00-00".to_string())));
    assert_eq!(shown[1].0, "2026-11-30 10:00:00");
    // The binary protocol (a prepared statement): MySQL sends the zero date with no bytes.
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM wp_posts WHERE post_date_gmt = ? AND note = ?")
        .bind("0000-00-00 00:00:00")
        .bind("draft")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(n, 1);
    // MySQL's binary protocol sends the zero date as a temporal value of
    // length 0: the one length byte, which sqlx hands back raw; a stand-in
    // sent instead would carry year 1's seven bytes.
    let r = sqlx::query("SELECT post_date_gmt FROM wp_posts WHERE note = ?").bind("draft").fetch_one(&mut c).await.unwrap();
    assert_eq!(r.try_get_unchecked::<String, _>(0).unwrap(), "\0", "a zero date over the binary protocol");
    let r = sqlx::query("SELECT post_date_gmt FROM wp_posts WHERE note = ?").bind("published").fetch_one(&mut c).await.unwrap();
    assert_eq!(
        r.try_get::<chrono::NaiveDateTime, _>(0).unwrap(),
        chrono::NaiveDate::from_ymd_opt(2026, 11, 30).unwrap().and_hms_opt(10, 0, 0).unwrap()
    );
    c.close().await.unwrap();
}

/// MySQL's own `information_schema.tables` columns: Gitea and WordPress read
/// ENGINE, Directus TABLE_COLLATION.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_information_schema_tables_has_engine_and_collation() {
    use sqlx::{Executor, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE board (id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY, title text)").await.unwrap();
    let row = sqlx::query(
        "SELECT TABLE_NAME, ENGINE, AUTO_INCREMENT, TABLE_COMMENT, TABLE_COLLATION FROM information_schema.tables \
         WHERE TABLE_SCHEMA = DATABASE() AND (ENGINE = 'MyISAM' OR ENGINE = 'InnoDB' OR ENGINE = 'TokuDB') AND TABLE_NAME = 'board'",
    )
    .fetch_one(&mut c)
    .await
    .unwrap();
    assert_eq!(row.try_get::<String, _>(1).unwrap(), "InnoDB");
    assert_eq!(row.try_get::<String, _>(4).unwrap(), "utf8mb4_bin");
    assert_eq!(row.try_get::<String, _>(3).unwrap(), "");
    let row = sqlx::query("SELECT t.engine FROM information_schema.tables t WHERE t.table_name = 'board'").fetch_one(&mut c).await.unwrap();
    assert_eq!(row.try_get::<String, _>(0).unwrap(), "InnoDB");
}

/// A negative number is a number: Grafana's first insert on MySQL is
/// `VALUES (1,-1,-1,NULL,…)`, which was sent as `- 1` and refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_negative_numbers_are_numbers() {
    use sqlx::{Executor, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE acl (id BIGINT PRIMARY KEY, org_id BIGINT, d DECIMAL(5,2))").await.unwrap();
    c.execute("INSERT INTO acl (id, org_id, d) VALUES (8,-1,-2.5),(9, -7, - 1.25)").await.unwrap();
    let rows = sqlx::query("SELECT org_id, d, org_id -1, 3 - -1 FROM acl ORDER BY id").fetch_all(&mut c).await.unwrap();
    assert_eq!(rows[0].try_get::<i64, _>(0).unwrap(), -1);
    assert_eq!(rows[0].try_get::<rust_decimal::Decimal, _>(1).unwrap().to_string(), "-2.50");
    assert_eq!(rows[0].try_get::<i64, _>(2).unwrap(), -2);
    assert_eq!(rows[1].try_get::<i64, _>(0).unwrap(), -7);
    assert_eq!(rows[1].try_get::<i64, _>(3).unwrap(), 4);
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM acl WHERE org_id = -1").fetch_one(&mut c).await.unwrap();
    assert_eq!(n, 1);
}

/// WordPress + WooCommerce shapes MySQL answers and the front end refused:
/// a DELETE from two aliases of one table (the expired-transient sweep,
/// which picks both rows before deleting either), arithmetic on a longtext
/// column (`meta_value = meta_value + 2.000000`) and SUM over one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_wordpress_multi_delete_and_text_arithmetic() {
    use sqlx::{Executor, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute(
        "CREATE TABLE wp_options (option_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, \
         option_name VARCHAR(191) NOT NULL UNIQUE, option_value LONGTEXT NOT NULL)",
    )
    .await
    .unwrap();
    c.execute(
        "INSERT INTO wp_options (option_name, option_value) VALUES \
         ('_transient_a', 'x'), ('_transient_timeout_a', '100'), \
         ('_transient_b', 'y'), ('_transient_timeout_b', '900'), ('siteurl', 'http://h')",
    )
    .await
    .unwrap();
    let done = c
        .execute(
            "DELETE a, b FROM wp_options a, wp_options b \
             WHERE a.option_name LIKE '\\_transient\\_%' \
             AND a.option_name NOT LIKE '\\_transient\\_timeout\\_%' \
             AND b.option_name = CONCAT( '_transient_timeout_', SUBSTRING( a.option_name, 12 ) ) \
             AND b.option_value < 500",
        )
        .await
        .unwrap();
    assert_eq!(done.rows_affected(), 2, "the transient and its timeout");
    let left: Vec<String> = sqlx::query_scalar("SELECT option_name FROM wp_options ORDER BY option_id").fetch_all(&mut c).await.unwrap();
    assert_eq!(left, ["_transient_b", "_transient_timeout_b", "siteurl"]);
    // Neither target may be a table the FROM list does not name.
    let e = c.execute("DELETE a, z FROM wp_options a WHERE a.option_id = 0").await.unwrap_err();
    assert_eq!(code(&e).0, Some(1109), "{e}");

    c.execute("CREATE TABLE wp_postmeta (meta_id BIGINT AUTO_INCREMENT PRIMARY KEY, post_id BIGINT, meta_key VARCHAR(255), meta_value LONGTEXT)")
        .await
        .unwrap();
    c.execute("INSERT INTO wp_postmeta (post_id, meta_key, meta_value) VALUES (19, 'total_sales', '0'), (20, '_refund_amount', '1.50'), (21, '_refund_amount', '2.25')")
        .await
        .unwrap();
    c.execute("UPDATE wp_postmeta SET meta_value = meta_value + 2.000000 WHERE post_id = 19 AND meta_key='total_sales'").await.unwrap();
    c.execute("UPDATE wp_postmeta SET meta_value = meta_value + 3 WHERE post_id = 19").await.unwrap();
    let total: String = sqlx::query_scalar("SELECT meta_value FROM wp_postmeta WHERE post_id = 19").fetch_one(&mut c).await.unwrap();
    assert_eq!(total, "5");
    let row = sqlx::query("SELECT SUM( postmeta.meta_value ), AVG(meta_value) * 2 FROM wp_postmeta AS postmeta WHERE postmeta.meta_key = '_refund_amount'")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(row.try_get::<f64, _>(0).unwrap(), 3.75);
    assert_eq!(row.try_get::<f64, _>(1).unwrap(), 3.75);
    // Not a product: `SELECT *` and `COUNT(*)` keep working.
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM wp_postmeta").fetch_one(&mut c).await.unwrap();
    assert_eq!(n, 3);

    // The posts list's month dropdown: DISTINCT ordered by a NOT NULL column
    // it does not select (MySQL without ONLY_FULL_GROUP_BY, as WordPress
    // sets it), its DESC sent with MySQL's NULLS LAST.
    c.execute("SET SESSION sql_mode = 'NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION'").await.unwrap();
    c.execute("CREATE TABLE wp_posts (ID BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, post_date DATETIME NOT NULL, post_type VARCHAR(20) NOT NULL)")
        .await
        .unwrap();
    c.execute("INSERT INTO wp_posts (post_date, post_type) VALUES ('2026-03-01 10:00:00', 'post'), ('2026-05-02 10:00:00', 'post'), ('2026-05-09 10:00:00', 'post'), ('2025-12-24 10:00:00', 'post')")
        .await
        .unwrap();
    let months: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT DISTINCT YEAR( post_date ) AS year, MONTH( post_date ) AS month FROM wp_posts \
         WHERE post_type = 'post' ORDER BY post_date DESC",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    assert_eq!(months, [(2026, 5), (2026, 3), (2025, 12)]);

    // A SELECT with no FROM over two subqueries, one counting a derived
    // table with a join inside (WooCommerce's HPOS sync count): not
    // correlated, though its qualifiers name the derived table's relations.
    let n: i64 = sqlx::query_scalar(
        "SELECT( COALESCE(( SELECT COUNT(1) FROM wp_posts posts LEFT JOIN wp_postmeta pm ON posts.ID = pm.post_id WHERE pm.post_id IS NULL ), 0) \
         + ( SELECT COUNT(1) FROM ( SELECT pm.meta_id FROM wp_postmeta pm JOIN wp_posts posts ON posts.ID = pm.post_id ) x ) ) count",
    )
    .fetch_one(&mut c)
    .await
    .unwrap();
    assert_eq!(n, 4, "4 posts without meta, no post with any");
}

/// A primary key is PRIMARY in SHOW INDEX and SHOW CREATE TABLE, composite
/// or added later (Connector/J's getPrimaryKeys reads Key_name = 'PRIMARY';
/// Keycloak's Liquibase added it a second time when it found none).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_a_primary_key_is_named_primary() {
    use sqlx::{Executor, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_pk2 (id VARCHAR(20) NOT NULL, a VARCHAR(20) NOT NULL)").await.unwrap();
    c.execute("ALTER TABLE ed_pk2 ADD PRIMARY KEY (id, a)").await.unwrap();
    c.execute("CREATE TABLE ed_pk3 (id INT NOT NULL, b INT NOT NULL, PRIMARY KEY (id, b))").await.unwrap();
    for (t, show, create) in [
        ("ed_pk2", "SHOW INDEX FROM ed_pk2", "SHOW CREATE TABLE ed_pk2"),
        ("ed_pk3", "SHOW INDEX FROM ed_pk3", "SHOW CREATE TABLE ed_pk3"),
    ] {
        let keys: Vec<String> = sqlx::query(show)
            .fetch_all(&mut c)
            .await
            .unwrap()
            .iter()
            .map(|r| r.try_get::<String, _>("Key_name").unwrap())
            .collect();
        assert_eq!(keys, ["PRIMARY", "PRIMARY"], "{t}");
        let create: String = sqlx::query(create).fetch_one(&mut c).await.unwrap().try_get(1).unwrap();
        assert!(create.contains("PRIMARY KEY ("), "{create}");
        assert!(!create.contains("UNIQUE KEY"), "{create}");
    }
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT constraint_name FROM information_schema.table_constraints WHERE table_schema = DATABASE() AND table_name = 'ed_pk2' AND constraint_type = 'PRIMARY KEY'",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    assert_eq!(names, ["PRIMARY"]);
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT constraint_name FROM information_schema.key_column_usage WHERE table_schema = DATABASE() AND table_name = 'ed_pk3'",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    assert_eq!(names, ["PRIMARY"]);
}

/// information_schema.STATISTICS, SCHEMATA and KEYWORDS, and a table's
/// TABLE_ROWS a number (Grafana, Keycloak's Liquibase, Connector/J, xorm).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_statistics_schemata_and_keywords() {
    use sqlx::{Executor, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE permission (id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, role_id BIGINT, scope VARCHAR(40))").await.unwrap();
    c.execute("CREATE INDEX `IDX_permission_role_id_scope` ON `permission` (`role_id`, `scope`)").await.unwrap();
    let rows = sqlx::query(
        "SELECT TABLE_NAME, INDEX_NAME, NON_UNIQUE, SEQ_IN_INDEX, COLUMN_NAME FROM information_schema.statistics \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'permission' ORDER BY INDEX_NAME, SEQ_IN_INDEX",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    let got: Vec<(String, i64, String)> = rows
        .iter()
        .map(|r| (r.try_get::<String, _>(1).unwrap(), r.try_get::<i64, _>(2).unwrap(), r.try_get::<String, _>(4).unwrap()))
        .collect();
    assert!(got.contains(&("PRIMARY".into(), 0, "id".into())), "{got:?}");
    assert!(got.iter().any(|(n, u, col)| n.eq_ignore_ascii_case("IDX_permission_role_id_scope") && *u == 1 && col == "scope"), "{got:?}");
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM `INFORMATION_SCHEMA`.`STATISTICS` WHERE `TABLE_SCHEMA` = DATABASE() AND `TABLE_NAME` = 'permission' AND `INDEX_NAME` = 'IDX_permission_role_id_scope'")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(n, 2, "the index as Grafana created it");
    let cs: String = sqlx::query_scalar("SELECT default_character_set_name FROM information_schema.schemata WHERE schema_name = DATABASE()")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(cs, "utf8mb4");
    let kw: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM INFORMATION_SCHEMA.KEYWORDS WHERE RESERVED=1 AND WORD = 'SELECT'").fetch_one(&mut c).await.unwrap();
    assert_eq!(kw, 1);
    let rows: i64 = sqlx::query_scalar("SELECT TABLE_ROWS FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'permission' AND ENGINE = 'InnoDB'")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(rows, 0);
}

/// GET_LOCK / RELEASE_LOCK / IS_FREE_LOCK (Grafana's migration lock on
/// MySQL, sent prepared with the timeout as a string).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_named_locks() {
    let s = start(MyAuth::Password);
    let mut a = mysql(&s).await;
    let mut b = mysql(&s).await;
    let got: i64 = sqlx::query_scalar("SELECT GET_LOCK(?, ?)").bind("1667824628").bind("0").fetch_one(&mut a).await.unwrap();
    assert_eq!(got, 1);
    let got: i64 = sqlx::query_scalar("SELECT GET_LOCK('1667824628', 0)").fetch_one(&mut b).await.unwrap();
    assert_eq!(got, 0);
    let free: i64 = sqlx::query_scalar("SELECT IS_FREE_LOCK('1667824628')").fetch_one(&mut b).await.unwrap();
    assert_eq!(free, 0);
    let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK('1667824628')").fetch_one(&mut b).await.unwrap();
    assert_eq!(released, Some(0), "not b's");
    let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)").bind("1667824628").fetch_one(&mut a).await.unwrap();
    assert_eq!(released, Some(1));
    let got: i64 = sqlx::query_scalar("SELECT GET_LOCK('1667824628', 0)").fetch_one(&mut b).await.unwrap();
    assert_eq!(got, 1);
}

/// `db.table` naming the current database, as Liquibase writes every
/// statement on MySQL: UPDATE and DELETE were "Table not found".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_database_qualified_names() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    let db: String = sqlx::query_scalar("SELECT DATABASE()").fetch_one(&mut c).await.unwrap();
    for sql in [
        format!("CREATE TABLE {db}.ed_q (id INT PRIMARY KEY, v INT)"),
        format!("INSERT INTO {db}.ed_q VALUES (1,10),(2,20),(3,30)"),
        format!("UPDATE {db}.ed_q SET v = 99 WHERE {db}.ed_q.id = 3"),
        format!("DELETE FROM `{db}`.`ed_q` WHERE id = 1"),
    ] {
        c.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(sql.clone()))).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let rows: Vec<(i32, i32)> = sqlx::query_as("SELECT id, v FROM ed_q ORDER BY id").fetch_all(&mut c).await.unwrap();
    assert_eq!(rows, [(2, 20), (3, 99)]);
    // CHAR(n, …), as Grafana builds its key paths.
    let x: String = sqlx::query_scalar("SELECT CONCAT('a', CHAR(47), 'b', CHAR(65,66), CHAR(126 USING utf8mb4))").fetch_one(&mut c).await.unwrap();
    assert_eq!(x, "a/bAB~");
}

/// INSERT … SELECT * FROM (…) AS derived ON DUPLICATE KEY UPDATE title =
/// derived.title (Grafana's folder backfill): the derived row is the row
/// that would have been inserted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_upsert_from_a_derived_select() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    for sql in [
        "CREATE TABLE db (id INT PRIMARY KEY, uid VARCHAR(10), org_id INT, is_folder TINYINT, title VARCHAR(20))",
        "INSERT INTO db VALUES (1,'u1',5,1,'F1'),(2,'u2',5,0,'D2')",
        "CREATE TABLE fo (id INT AUTO_INCREMENT PRIMARY KEY, uid VARCHAR(10), org_id INT, title VARCHAR(20), UNIQUE KEY (uid, org_id))",
        "INSERT INTO fo (uid, org_id, title) SELECT * FROM (SELECT uid, org_id, title FROM db WHERE is_folder = 1) AS derived ON DUPLICATE KEY UPDATE title = derived.title",
        "UPDATE db SET title = 'F1b' WHERE id = 1",
        "INSERT INTO fo (uid, org_id, title) SELECT * FROM (SELECT uid, org_id, title FROM db WHERE is_folder = 1) AS derived ON DUPLICATE KEY UPDATE title = derived.title",
    ] {
        c.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let rows: Vec<(String, i32, String)> = sqlx::query_as("SELECT uid, org_id, title FROM fo").fetch_all(&mut c).await.unwrap();
    assert_eq!(rows, [("u1".to_string(), 5, "F1b".to_string())]);
}

/// `ON DUPLICATE KEY UPDATE` asks an account for INSERT and UPDATE, as in
/// MySQL, and for SELECT only on the columns whose stored values it reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_upsert_by_an_account_that_may_not_read() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut root = mysql(&s).await;
    root.execute("CREATE TABLE up (id INT AUTO_INCREMENT PRIMARY KEY, n INT)").await.unwrap();
    root.execute("CREATE USER 'clerk'@'%' IDENTIFIED BY 'pw1234'").await.unwrap();
    postgres(&s).await.batch_execute("GRANT INSERT, UPDATE ON up TO clerk").await.unwrap();
    let url = format!("mysql://clerk:pw1234@127.0.0.1:{}/postgres?ssl-mode=required", s.mysql_port);
    let mut clerk = sqlx::MySqlConnection::connect(&url).await.unwrap();
    for sql in [
        "INSERT INTO up (id, n) VALUES (1, 5) ON DUPLICATE KEY UPDATE n = VALUES(n)",
        "INSERT INTO up (id, n) VALUES (1, 6) ON DUPLICATE KEY UPDATE n = VALUES(n)",
    ] {
        let done = clerk.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        // The id may be that of a row that was there: not told.
        assert_eq!((done.rows_affected() > 0, done.last_insert_id()), (true, 0), "{sql}");
    }
    let bound = "INSERT INTO up (id, n) VALUES (?, ?) ON DUPLICATE KEY UPDATE n = VALUES(n)";
    for (id, n) in [(1, 7), (2, 8)] {
        sqlx::query(bound).bind(id).bind(n).execute(&mut clerk).await.unwrap();
    }
    for sql in ["INSERT INTO up (id, n) VALUES (1, 1) ON DUPLICATE KEY UPDATE n = up.n + 1", "SELECT n FROM up"] {
        assert!(clerk.execute(sql).await.is_err(), "{sql}");
    }
    let rows: Vec<(i32, i32)> = sqlx::query_as("SELECT id, n FROM up ORDER BY id").fetch_all(&mut root).await.unwrap();
    assert_eq!(rows, [(1, 7), (2, 8)]);
    // An account that may read the column is told the id.
    let told = root.execute("INSERT INTO up (id, n) VALUES (3, 9) ON DUPLICATE KEY UPDATE n = VALUES(n)").await.unwrap();
    assert_eq!(told.last_insert_id(), 3);
}

/// An `ON UPDATE CURRENT_TIMESTAMP` column is set for an account that may
/// write the table and not read it, as in MySQL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_on_update_time_by_an_account_that_may_not_read() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut root = mysql(&s).await;
    root.execute(
        "CREATE TABLE stamped (id INT PRIMARY KEY, a INT, u DATETIME(6) DEFAULT '2000-01-01 00:00:00' ON UPDATE CURRENT_TIMESTAMP(6))",
    )
    .await
    .unwrap();
    root.execute("INSERT INTO stamped (id, a) VALUES (1, 1)").await.unwrap();
    root.execute("CREATE USER 'clerk'@'%' IDENTIFIED BY 'pw1234'").await.unwrap();
    postgres(&s).await.batch_execute("GRANT INSERT, UPDATE ON stamped TO clerk").await.unwrap();
    let url = format!("mysql://clerk:pw1234@127.0.0.1:{}/postgres?ssl-mode=required", s.mysql_port);
    let mut clerk = sqlx::MySqlConnection::connect(&url).await.unwrap();
    let reset = "UPDATE stamped SET u = '2000-01-01 00:00:00'";
    let stamped = "SELECT count(*) FROM stamped WHERE u > '2001-01-01 00:00:00'";
    for (sql, changes) in [
        ("UPDATE stamped SET a = 2", 1i64),
        ("UPDATE stamped SET a = 2", 0),
        ("INSERT INTO stamped (id, a) VALUES (1, 3) ON DUPLICATE KEY UPDATE a = 3", 1),
        ("INSERT INTO stamped (id, a) VALUES (1, 4) ON DUPLICATE KEY UPDATE a = VALUES(a)", 1),
    ] {
        root.execute(reset).await.unwrap();
        clerk.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let (n,): (i64,) = sqlx::query_as(stamped).fetch_one(&mut root).await.unwrap();
        assert_eq!(n, changes, "{sql}");
    }
    sqlx::query("UPDATE stamped SET a = ?").bind(9).execute(&mut clerk).await.unwrap();
    for sql in ["UPDATE stamped SET a = a + 1", "UPDATE stamped SET a = 1 WHERE u IS NOT NULL", "SELECT a FROM stamped"] {
        assert!(clerk.execute(sql).await.is_err(), "{sql}");
    }
}

/// REPLACE takes the row in its way with DELETE, as in MySQL, and not without.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_replace_by_an_account_that_may_insert_and_delete() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut root = mysql(&s).await;
    root.execute("CREATE TABLE swapped (id INT PRIMARY KEY, n INT)").await.unwrap();
    root.execute("INSERT INTO swapped VALUES (1, 5)").await.unwrap();
    root.execute("CREATE USER 'clerk'@'%' IDENTIFIED BY 'pw1234'").await.unwrap();
    postgres(&s).await.batch_execute("GRANT INSERT ON swapped TO clerk").await.unwrap();
    let url = format!("mysql://clerk:pw1234@127.0.0.1:{}/postgres?ssl-mode=required", s.mysql_port);
    let mut clerk = sqlx::MySqlConnection::connect(&url).await.unwrap();
    assert!(clerk.execute("REPLACE INTO swapped (id, n) VALUES (1, 6)").await.is_err());
    postgres(&s).await.batch_execute("GRANT DELETE ON swapped TO clerk").await.unwrap();
    clerk.execute("REPLACE INTO swapped (id, n) VALUES (1, 7)").await.unwrap();
    assert!(clerk.execute("INSERT INTO swapped (id, n) VALUES (1, 8) ON DUPLICATE KEY UPDATE n = 8").await.is_err());
    let rows: Vec<(i32, i32)> = sqlx::query_as("SELECT id, n FROM swapped").fetch_all(&mut root).await.unwrap();
    assert_eq!(rows, [(1, 7)]);
}

/// The counter moves past the ids a statement gave, though its account may not
/// read them: the next id drawn is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_the_counter_passes_the_ids_of_an_account_that_may_not_read() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut root = mysql(&s).await;
    root.execute("CREATE TABLE up (id INT AUTO_INCREMENT PRIMARY KEY, n INT)").await.unwrap();
    root.execute("CREATE USER 'clerk'@'%' IDENTIFIED BY 'pw1234'").await.unwrap();
    postgres(&s).await.batch_execute("GRANT INSERT, UPDATE ON up TO clerk").await.unwrap();
    let url = format!("mysql://clerk:pw1234@127.0.0.1:{}/postgres?ssl-mode=required", s.mysql_port);
    let mut clerk = sqlx::MySqlConnection::connect(&url).await.unwrap();
    let mut last = 0;
    for (sql, given) in [
        ("INSERT INTO up (id, n) VALUES (1, 5) ON DUPLICATE KEY UPDATE n = VALUES(n)", 1),
        ("INSERT INTO up (id, n) VALUES (10, 5)", 10),
        ("REPLACE INTO up (id, n) VALUES (20, 5)", 20),
    ] {
        clerk.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let drawn = root.execute("INSERT INTO up (n) VALUES (9)").await.unwrap_or_else(|e| panic!("after {sql}: {e}")).last_insert_id();
        assert!(drawn > given && drawn > last, "after {sql}: {drawn}");
        last = drawn;
    }
    assert!(clerk.execute("SELECT max(id) FROM up").await.is_err());
}

/// information_schema.columns in MySQL's words (Doctrine's MySQL schema
/// reader, Nextcloud's install): COLUMN_TYPE, COLUMN_KEY, EXTRA, MySQL type
/// names and unquoted defaults.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_information_schema_columns_in_mysql_terms() {
    use sqlx::{Executor, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_c (id INT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(20) NOT NULL DEFAULT 'x', amt DECIMAL(10,2), flag TINYINT(1))").await.unwrap();
    let rows = sqlx::query(
        "SELECT c.column_name AS field, c.column_type AS type, c.is_nullable AS `null`, c.column_key AS `key`, c.column_default AS `default`, c.extra AS EXTRA, c.data_type \
         FROM information_schema.COLUMNS c INNER JOIN information_schema.TABLES t ON t.TABLE_NAME = c.TABLE_NAME \
         WHERE c.TABLE_SCHEMA = DATABASE() AND t.TABLE_SCHEMA = DATABASE() AND t.TABLE_TYPE = 'BASE TABLE' AND c.TABLE_NAME = 'ed_c' ORDER BY ORDINAL_POSITION",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    let got: Vec<(String, String, String, Option<String>, String, String)> = rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(3), r.get(4), r.get(5), r.get(6)))
        .collect();
    assert_eq!(got[0], ("id".into(), "int".into(), "PRI".into(), None, "auto_increment".into(), "int".into()), "{got:?}");
    assert_eq!(got[1], ("name".into(), "varchar(20)".into(), "".into(), Some("x".into()), "".into(), "varchar".into()), "{got:?}");
    assert_eq!(got[2].1, "decimal(10,2)", "{got:?}");
}

/// MySqlConnector's text protocol: TIMESTAMP('…') for every DateTime, and
/// `SET sql_select_limit=1; <query>; SET sql_select_limit=default` around a
/// SingleRow read (Orchard Core, every .NET app on MySQL).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_timestamp_function_and_sql_select_limit() {
    use sqlx::{Executor, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_ts (id INT PRIMARY KEY, d DATETIME(6))").await.unwrap();
    c.execute("INSERT INTO ed_ts VALUES (1, timestamp('2026-11-30 20:34:46.016215')), (2, TIMESTAMP('2026-11-30'))").await.unwrap();
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ed_ts WHERE d > timestamp('2026-11-30 00:00:00')").fetch_one(&mut c).await.unwrap();
    assert_eq!(n, 1);
    let t: String = sqlx::query_scalar("SELECT CAST(TIMESTAMP('2026-11-30 10:00:00', '01:30:00') AS CHAR)").fetch_one(&mut c).await.unwrap();
    assert!(t.starts_with("2026-11-30 11:30:00"), "{t}");
    // Over the text protocol, as MySqlConnector sends a SingleRow read.
    c.execute("SET sql_select_limit=1").await.unwrap();
    let rows = sqlx::raw_sql("SELECT id FROM ed_ts ORDER BY id").fetch_all(&mut c).await.unwrap();
    assert_eq!(rows.len(), 1);
    let rows = sqlx::raw_sql("SELECT id FROM ed_ts ORDER BY id LIMIT 1").fetch_all(&mut c).await.unwrap();
    assert_eq!(rows.len(), 1, "its own LIMIT, once");
    c.execute("SET sql_select_limit=default").await.unwrap();
    let rows = sqlx::raw_sql("SELECT id FROM ed_ts ORDER BY id").fetch_all(&mut c).await.unwrap();
    assert_eq!(rows.len(), 2);
    let _ = rows[0].get::<i32, _>(0);
}

/// Doctrine's foreign key reader (Nextcloud on MySQL): KEY_COLUMN_USAGE's
/// REFERENCED_* columns joined to REFERENTIAL_CONSTRAINTS by TABLE_NAME.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_foreign_keys_in_information_schema() {
    use sqlx::{Executor, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_kp (id INT PRIMARY KEY)").await.unwrap();
    c.execute("CREATE TABLE ed_kc (id INT PRIMARY KEY, p INT, CONSTRAINT ed_kc_fk FOREIGN KEY (p) REFERENCES ed_kp (id) ON DELETE CASCADE)").await.unwrap();
    let rows = sqlx::query(
        "SELECT DISTINCT k.TABLE_NAME, k.CONSTRAINT_NAME, k.COLUMN_NAME, k.REFERENCED_TABLE_NAME, k.REFERENCED_COLUMN_NAME, k.ORDINAL_POSITION, c.UPDATE_RULE, c.DELETE_RULE \
         FROM information_schema.key_column_usage k INNER JOIN information_schema.referential_constraints c ON c.CONSTRAINT_NAME = k.CONSTRAINT_NAME AND c.TABLE_NAME = k.TABLE_NAME \
         WHERE k.TABLE_SCHEMA = DATABASE() AND k.REFERENCED_COLUMN_NAME IS NOT NULL AND c.CONSTRAINT_SCHEMA = DATABASE() ORDER BY k.ORDINAL_POSITION",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    assert_eq!(rows.len(), 1);
    let got: (String, String, String, String, String, String) =
        (rows[0].get(0), rows[0].get(2), rows[0].get(3), rows[0].get(4), rows[0].get(6), rows[0].get(7));
    assert_eq!(got, ("ed_kc".into(), "p".into(), "ed_kp".into(), "id".into(), "NO ACTION".into(), "CASCADE".into()));
    let pk: Vec<String> = sqlx::query_scalar("SELECT constraint_name FROM information_schema.key_column_usage WHERE table_name = 'ed_kc' AND referenced_table_name IS NULL")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(pk, ["PRIMARY"]);
    // Doctrine's table options read.
    let rows = sqlx::query(
        "SELECT t.TABLE_NAME, t.ENGINE, t.AUTO_INCREMENT, t.TABLE_COMMENT, t.CREATE_OPTIONS, t.TABLE_COLLATION, ccsa.CHARACTER_SET_NAME \
         FROM information_schema.TABLES t INNER JOIN information_schema.COLLATION_CHARACTER_SET_APPLICABILITY ccsa ON ccsa.COLLATION_NAME = t.TABLE_COLLATION \
         WHERE t.TABLE_SCHEMA = DATABASE() AND t.TABLE_TYPE = 'BASE TABLE' ORDER BY t.TABLE_NAME",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<String, _>(6), "utf8mb4");
}

/// UPDATE / DELETE … WHERE … ORDER BY … LIMIT n (Grafana's alertmanager,
/// queues): the WHERE was lost inside the key subquery.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_update_and_delete_with_order_by_and_limit() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    for sql in [
        "CREATE TABLE ach (id INT AUTO_INCREMENT PRIMARY KEY, org_id INT, h VARCHAR(10), last_applied INT DEFAULT 0)",
        "INSERT INTO ach (org_id, h) VALUES (1,'x'),(1,'x'),(2,'x')",
        "UPDATE ach SET last_applied = 99 WHERE (org_id = 1 AND h = 'x') ORDER BY id DESC LIMIT 1",
        "UPDATE ach SET last_applied = 97 ORDER BY id DESC LIMIT 1",
        "DELETE FROM ach WHERE (org_id = 1) ORDER BY id LIMIT 1",
    ] {
        c.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let rows: Vec<(i32, i32)> = sqlx::query_as("SELECT id, last_applied FROM ach ORDER BY id").fetch_all(&mut c).await.unwrap();
    assert_eq!(rows, [(2, 99), (3, 97)]);
    // An empty IN (subquery) over a case-insensitive collation column
    // (Grafana's pruning on _ci guids).
    for sql in [
        "CREATE TABLE r4 (guid VARCHAR(36) COLLATE utf8mb4_0900_ai_ci NOT NULL PRIMARY KEY, rv BIGINT)",
        "INSERT INTO r4 VALUES ('a',1),('b',2)",
        "DELETE FROM r4 WHERE guid IN (SELECT guid FROM r4 WHERE rv > 100)",
        "UPDATE r4 SET rv = 5 WHERE guid NOT IN (SELECT guid FROM r4 WHERE rv > 100)",
    ] {
        c.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM r4 WHERE rv = 5").fetch_one(&mut c).await.unwrap();
    assert_eq!(n, 2);
    // FOR UPDATE then UPDATE in a block, over a composite _ci key (Grafana's
    // resource_version on every save).
    for sql in [
        "CREATE TABLE c1 (a VARCHAR(20) COLLATE utf8mb4_0900_ai_ci NOT NULL, b VARCHAR(20) COLLATE utf8mb4_0900_ai_ci NOT NULL, v INT, PRIMARY KEY (a,b))",
        "INSERT INTO c1 VALUES ('x','y',1)",
        "START TRANSACTION",
        "SELECT v FROM c1 WHERE a = 'x' FOR UPDATE",
        "UPDATE c1 SET v = 2 WHERE a = 'x'",
        "COMMIT",
    ] {
        c.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let v: i32 = sqlx::query_scalar("SELECT v FROM c1").fetch_one(&mut c).await.unwrap();
    assert_eq!(v, 2);
}

/// With autocommit off a transaction is always open: SAVEPOINT right after a
/// COMMIT or a DDL statement opens it (Connector/J's setSavepoint, Keycloak).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_savepoint_with_autocommit_off() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    for sql in [
        "SET autocommit = 0",
        "CREATE TABLE ed_sp (id INT PRIMARY KEY)",
        "SAVEPOINT a1",
        "COMMIT",
        "SAVEPOINT a3",
        "INSERT INTO ed_sp VALUES (1)",
        "SAVEPOINT a4",
        "INSERT INTO ed_sp VALUES (2)",
        "ROLLBACK TO SAVEPOINT a4",
        "COMMIT",
    ] {
        c.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ed_sp").fetch_one(&mut c).await.unwrap();
    assert_eq!(n, 1);
}

/// A string with a backslash stored into a BLOB is its bytes (Nextcloud's
/// ICS and vCard bodies).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_blob_takes_a_string_with_a_backslash() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_bl (id INT PRIMARY KEY, d LONGBLOB, t TEXT)").await.unwrap();
    c.execute(r"INSERT INTO ed_bl VALUES (2, 'a\\b', 'y')").await.unwrap();
    c.execute(r"INSERT INTO ed_bl (t, id, d) VALUES ('z', 3, 'DESCRIPTION:x\\,y\\nz')").await.unwrap();
    let d: Vec<u8> = sqlx::query_scalar("SELECT d FROM ed_bl WHERE id = 2").fetch_one(&mut c).await.unwrap();
    assert_eq!(d, b"a\\b");
    let d: Vec<u8> = sqlx::query_scalar("SELECT d FROM ed_bl WHERE id = 3").fetch_one(&mut c).await.unwrap();
    assert_eq!(d, b"DESCRIPTION:x\\,y\\nz");
    let h: String = sqlx::query_scalar("SELECT HEX(t) FROM ed_bl WHERE id = 2").fetch_one(&mut c).await.unwrap();
    assert_eq!(h, "79");
    let h: String = sqlx::query_scalar("SELECT HEX(255)").fetch_one(&mut c).await.unwrap();
    assert_eq!(h, "FF");
}

/// HAVING with no GROUP BY, on a select-list alias that hides a base column
/// (Connector/J's getTables, Keycloak).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_having_without_group_by_filters_the_output() {
    use sqlx::{Executor, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_t1 (id INT PRIMARY KEY)").await.unwrap();
    let rows = sqlx::query(
        "SELECT TABLE_SCHEMA AS TABLE_CAT, NULL AS TABLE_SCHEM, TABLE_NAME, CASE WHEN TABLE_TYPE='BASE TABLE' THEN CASE WHEN TABLE_SCHEMA = 'mysql' OR TABLE_SCHEMA = 'performance_schema' OR TABLE_SCHEMA = 'sys' THEN 'SYSTEM TABLE' ELSE 'TABLE' END WHEN TABLE_TYPE='TEMPORARY' THEN 'LOCAL_TEMPORARY' ELSE TABLE_TYPE END AS TABLE_TYPE, TABLE_COMMENT AS REMARKS \
         FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'ed_t1' HAVING TABLE_TYPE IN ('TABLE',null,null,null,null) ORDER BY TABLE_TYPE, TABLE_SCHEMA, TABLE_NAME",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<String, _>(3), "TABLE");
    let n: Vec<String> = sqlx::query_scalar("SELECT TABLE_NAME AS tn FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = DATABASE() HAVING tn = 'ed_t1'")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(n, ["ed_t1"]);
}

/// xorm's column query (Gitea on MySQL): `SUBSTRING_INDEX`, `&&` and `||` as
/// logical operators over `VERSION()`. It was "function '' is not supported yet".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_xorm_column_query_with_substring_index() {
    use sqlx::{Executor, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_xo (id BIGINT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(255) NOT NULL)").await.unwrap();
    let parts: (String, String, String) = sqlx::query_as("SELECT SUBSTRING_INDEX('www.mysql.com', '.', 2), SUBSTRING_INDEX('www.mysql.com', '.', -2), SUBSTRING_INDEX(SUBSTRING_INDEX('10.2.7-x', '.', 2), '.', -1)")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(parts, ("www.mysql".into(), "mysql.com".into(), "2".into()));
    // sqlx adds PIPES_AS_CONCAT as it connects; Gitea's driver does not,
    // and xorm's `||` is OR.
    c.execute("SET sql_mode = 'STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION'").await.unwrap();
    let quoted = "(INSTR(VERSION(), 'maria') > 0 && (SUBSTRING_INDEX(VERSION(), '.', 1) > 10 || (SUBSTRING_INDEX(VERSION(), '.', 1) = 10 && (SUBSTRING_INDEX(SUBSTRING_INDEX(VERSION(), '.', 2), '.', -1) > 2 || (SUBSTRING_INDEX(SUBSTRING_INDEX(VERSION(), '.', 2), '.', -1) = 2 && SUBSTRING_INDEX(SUBSTRING_INDEX(VERSION(), '.', 3), '.', -1) >= 7)))))";
    let sql = format!(
        "SELECT `COLUMN_NAME`, `IS_NULLABLE`, `DATA_TYPE`, `COLUMN_TYPE`, `COLUMN_KEY`, `EXTRA`, `COLUMN_COMMENT`, `CHARACTER_MAXIMUM_LENGTH`, {quoted} AS NEEDS_QUOTE \
         FROM `INFORMATION_SCHEMA`.`COLUMNS` WHERE `TABLE_SCHEMA` = DATABASE() AND `TABLE_NAME` = ? ORDER BY `COLUMNS`.ORDINAL_POSITION"
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql)).bind("ed_xo").fetch_all(&mut c).await.unwrap();
    let names: Vec<String> = rows.iter().map(|r| r.get::<String, _>(0)).collect();
    assert_eq!(names, ["id", "name"]);
}

/// WordPress's count queries keep their ORDER BY (`wp comment list
/// --format=count`): one row, the sort over nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_count_with_order_by() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_cm (comment_ID BIGINT PRIMARY KEY AUTO_INCREMENT, comment_post_ID BIGINT, comment_approved VARCHAR(20), comment_date_gmt DATETIME)").await.unwrap();
    c.execute("INSERT INTO ed_cm (comment_post_ID, comment_approved, comment_date_gmt) VALUES (1, '1', '2026-01-01 00:00:00'), (2, '1', '2026-01-02 00:00:00'), (2, '0', '2026-01-03 00:00:00'), (2, 'spam', '2026-01-04 00:00:00')").await.unwrap();
    let sql = "SELECT COUNT(*) FROM ed_cm WHERE ( ( comment_approved = '0' OR comment_approved = '1' ) ) ORDER BY ed_cm.comment_date_gmt DESC, ed_cm.comment_ID DESC";
    let n: i64 = sqlx::query_scalar(sql).fetch_one(&mut c).await.unwrap();
    assert_eq!(n, 3);
}

/// WordPress's search sorts by whether the title matches
/// (`ORDER BY wp_posts.post_title LIKE '%k%' DESC, wp_posts.post_date DESC`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_order_by_a_like_expression() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_po (ID BIGINT PRIMARY KEY, post_title TEXT, post_content TEXT, post_type VARCHAR(20), post_status VARCHAR(20), post_date DATETIME)").await.unwrap();
    c.execute("INSERT INTO ed_po VALUES (1, 'Post 1', 'body Keyword-3', 'post', 'publish', '2026-01-03 00:00:00'), (2, 'Post Keyword-3', 'body', 'post', 'publish', '2026-01-01 00:00:00'), (3, 'Other', 'none', 'post', 'publish', '2026-01-02 00:00:00')").await.unwrap();
    let sql = "SELECT ed_po.ID FROM ed_po WHERE 1=1 AND (((ed_po.post_title LIKE '%Keyword-3%') OR (ed_po.post_content LIKE '%Keyword-3%'))) AND ((ed_po.post_type = 'post' AND (ed_po.post_status = 'publish'))) ORDER BY ed_po.post_title LIKE '%Keyword-3%' DESC, ed_po.post_date DESC LIMIT 0, 10";
    let ids: Vec<i64> = sqlx::query_scalar(sql).fetch_all(&mut c).await.unwrap();
    assert_eq!(ids, [2, 1]);
}

/// Grafana's star migration: `UPDATE star LEFT JOIN dashboard ON … SET …`.
/// The rows with a match take its values, those without take NULL. `LEFT`
/// was read as the alias of `star`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_update_left_join() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_dash (id BIGINT PRIMARY KEY, uid VARCHAR(40), org_id BIGINT)").await.unwrap();
    c.execute("CREATE TABLE ed_star (id BIGINT PRIMARY KEY, dashboard_id BIGINT, dashboard_uid VARCHAR(40), org_id BIGINT, updated DATETIME)").await.unwrap();
    c.execute("INSERT INTO ed_dash VALUES (1, 'u1', 7), (2, 'u2', 8)").await.unwrap();
    c.execute("INSERT INTO ed_star VALUES (10, 1, NULL, NULL, NULL), (11, 2, 'x', 3, NULL), (12, 99, NULL, 5, NULL)").await.unwrap();
    let done = c
        .execute("UPDATE ed_star LEFT JOIN ed_dash ON ed_star.dashboard_id = ed_dash.id SET ed_star.dashboard_uid = ed_dash.uid, ed_star.org_id = ed_dash.org_id, ed_star.updated = NOW() WHERE ed_star.dashboard_uid IS NULL OR ed_star.org_id IS NULL")
        .await
        .unwrap();
    assert_eq!(done.rows_affected(), 2);
    let rows: Vec<(i64, Option<String>, Option<i64>, bool)> =
        sqlx::query_as("SELECT id, dashboard_uid, org_id, updated IS NOT NULL FROM ed_star ORDER BY id").fetch_all(&mut c).await.unwrap();
    assert_eq!(
        rows,
        [(10, Some("u1".into()), Some(7), true), (11, Some("x".into()), Some(3), false), (12, None, None, true)]
    );
}

/// Grafana's provenance upsert: ON DUPLICATE KEY UPDATE whose conflicting
/// unique key has `_ci` columns. It was "ON CONFLICT DO UPDATE could not
/// tell which row conflicted".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_odku_on_a_ci_unique_key() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_pt (id BIGINT AUTO_INCREMENT PRIMARY KEY, record_key VARCHAR(190) COLLATE utf8mb4_0900_ai_ci NOT NULL, record_type VARCHAR(190) COLLATE utf8mb4_0900_ai_ci NOT NULL, org_id BIGINT NOT NULL, provenance VARCHAR(190) COLLATE utf8mb4_0900_ai_ci NOT NULL, UNIQUE KEY uq_pt (record_type, record_key, org_id))").await.unwrap();
    let upsert = |p: &str| format!("INSERT INTO ed_pt (record_key, record_type, org_id, provenance) VALUES ('k1','alertRule',1,'{p}') ON DUPLICATE KEY UPDATE record_key=VALUES(record_key), record_type=VALUES(record_type), org_id=VALUES(org_id), provenance=VALUES(provenance)");
    assert_eq!(c.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(upsert("api")))).await.unwrap().rows_affected(), 1);
    // MySQL counts the update as 2 rows; here it is 1 (open).
    c.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(upsert("file")))).await.unwrap();
    let rows: Vec<(i64, String, String)> = sqlx::query_as("SELECT id, record_key, provenance FROM ed_pt").fetch_all(&mut c).await.unwrap();
    assert_eq!(rows, [(1, "k1".to_string(), "file".to_string())]);
    // The key compares without case: 'K1' is the same row.
    c.execute("INSERT INTO ed_pt (record_key, record_type, org_id, provenance) VALUES ('K1','alertrule',1,'x') ON DUPLICATE KEY UPDATE provenance=VALUES(provenance)").await.unwrap();
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ed_pt").fetch_one(&mut c).await.unwrap();
    assert_eq!(n, 1);
}

/// Keycloak's changeset 1.3.0 re-keys a table: DROP PRIMARY KEY, then ADD
/// PRIMARY KEY over other columns. It was "doesn't yet support 'DROP
/// PRIMARY KEY'".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_drop_primary_key() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_pkx (a INT NOT NULL, b VARCHAR(36) NOT NULL, c VARCHAR(255) NOT NULL DEFAULT ' ', PRIMARY KEY (a, b))").await.unwrap();
    c.execute("INSERT INTO ed_pkx VALUES (1,'u1','x'),(2,'u1','y')").await.unwrap();
    c.execute("ALTER TABLE ed_pkx DROP PRIMARY KEY").await.unwrap();
    c.execute("INSERT INTO ed_pkx VALUES (1,'u1','z')").await.unwrap();
    c.execute("DELETE FROM ed_pkx WHERE c = 'z'").await.unwrap();
    c.execute("ALTER TABLE ed_pkx ADD PRIMARY KEY (c, b)").await.unwrap();
    assert!(c.execute("INSERT INTO ed_pkx VALUES (9,'u1','x')").await.is_err(), "(c, b) is the key now");
    let keys: Vec<String> = sqlx::query_scalar("SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'ed_pkx' AND CONSTRAINT_NAME = 'PRIMARY' ORDER BY ORDINAL_POSITION")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(keys, ["c", "b"]);
}

/// Nextcloud's systemtag cleanup: a varchar column compared with a number
/// and joined to a bigint column, compared as numbers as MySQL does ('x' is
/// 0). Both were "operator does not exist".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_string_column_compared_with_a_number() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_sm (objectid VARCHAR(64), objecttype VARCHAR(64))").await.unwrap();
    c.execute("CREATE TABLE ed_fc (fileid BIGINT PRIMARY KEY)").await.unwrap();
    c.execute("INSERT INTO ed_sm VALUES ('1','files'),('2','files'),('x','files')").await.unwrap();
    c.execute("INSERT INTO ed_fc VALUES (1)").await.unwrap();
    let one: Vec<String> = sqlx::query_scalar("SELECT objectid FROM ed_sm WHERE objectid = 1").fetch_all(&mut c).await.unwrap();
    assert_eq!(one, ["1"]);
    let orphans: Vec<String> = sqlx::query_scalar("SELECT t1.objectid FROM ed_sm t1 LEFT JOIN ed_fc t2 ON t1.objectid = t2.fileid WHERE (objecttype = 'files') AND (t2.fileid IS NULL) GROUP BY t1.objectid ORDER BY 1")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(orphans, ["2", "x"]);
}

/// Keycloak 21.1.0: MODIFY a VARCHAR column to a number, which MySQL
/// converts implicitly. It was "cannot be cast automatically".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_modify_converts_the_values() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_mod (id VARCHAR(36) PRIMARY KEY, decision_strategy INT, s VARCHAR(10), n INT)").await.unwrap();
    c.execute("INSERT INTO ed_mod VALUES ('a', 1, '7', 5), ('b', NULL, '-3', 6)").await.unwrap();
    c.execute("ALTER TABLE ed_mod MODIFY decision_strategy TINYINT").await.unwrap();
    c.execute("ALTER TABLE ed_mod MODIFY s INT").await.unwrap();
    c.execute("ALTER TABLE ed_mod CHANGE n n_text VARCHAR(20)").await.unwrap();
    let rows: Vec<(String, i32, String)> = sqlx::query_as("SELECT id, s + 1, n_text FROM ed_mod ORDER BY id").fetch_all(&mut c).await.unwrap();
    assert_eq!(rows, [("a".to_string(), 8, "5".to_string()), ("b".to_string(), -2, "6".to_string())]);
}

/// Grafana's alert rule delete: a prepared SELECT joining a grouped derived
/// table on `_ci` columns. Described as no columns, the rows came without
/// metadata (0 columns, 0 rows for the Go driver, then "busy buffer").
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_prepared_join_on_a_grouped_derived_table_over_ci_columns() {
    use sqlx::{Executor, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE arv2 (id INT AUTO_INCREMENT PRIMARY KEY, rule_org_id INT, rule_uid VARCHAR(40) COLLATE utf8mb4_0900_ai_ci, rule_guid VARCHAR(40) COLLATE utf8mb4_0900_ai_ci, title VARCHAR(40))").await.unwrap();
    c.execute("INSERT INTO arv2 (rule_org_id, rule_uid, rule_guid, title) VALUES (1,'u1','g1','v1'),(1,'u1','g1','v2'),(1,'u2','g2','w1')").await.unwrap();
    let rows = sqlx::query("SELECT v1.* FROM arv2 AS v1 INNER JOIN (SELECT rule_guid, MAX(id) AS id FROM arv2 WHERE rule_org_id = ? AND rule_uid IN (?) GROUP BY rule_guid) AS v2 ON v1.rule_guid = v2.rule_guid AND v1.id = v2.id")
        .bind(1)
        .bind("u1")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].columns().len(), 5);
    assert_eq!(rows[0].get::<String, _>("title"), "v2");
}

/// Any cell as text, whatever integer, decimal or boolean type it came as.
fn cell(row: &sqlx::mysql::MySqlRow, i: usize) -> String {
    use sqlx::Row;
    if let Ok(v) = row.try_get::<i64, _>(i) {
        return v.to_string();
    }
    if let Ok(v) = row.try_get::<i32, _>(i) {
        return v.to_string();
    }
    if let Ok(v) = row.try_get::<i8, _>(i) {
        return v.to_string();
    }
    if let Ok(v) = row.try_get::<bool, _>(i) {
        return (v as i32).to_string();
    }
    if let Ok(v) = row.try_get::<String, _>(i) {
        return v.trim_end_matches(".0").to_string();
    }
    if let Ok(v) = row.try_get::<f64, _>(i) {
        return v.to_string();
    }
    panic!("cell {i}: undecodable")
}

/// Grafana's role counts (stats.go updateUserRoleCounts), over its org_user
/// whose `role` is utf8mb4_0900_ai_ci with no unique key: `CASE role …` and
/// `UPPER(role)` with `GROUP BY role` were 42803 "column must appear in the
/// GROUP BY clause", so Grafana's stats showed 0 admins and 0 editors.
/// Answers are real MySQL 8's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_grafana_role_counts_over_a_case_insensitive_group() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    for sql in [
        "CREATE TABLE `user` (`id` bigint NOT NULL AUTO_INCREMENT, `version` int NOT NULL, `login` varchar(190) COLLATE utf8mb4_0900_ai_ci NOT NULL, `email` varchar(190) COLLATE utf8mb4_0900_ai_ci NOT NULL, `name` varchar(255) COLLATE utf8mb4_0900_ai_ci DEFAULT NULL, `org_id` bigint NOT NULL, `is_admin` tinyint(1) NOT NULL, `created` datetime(6) NOT NULL, `updated` datetime(6) NOT NULL, `last_seen_at` datetime(6) DEFAULT NULL, `is_service_account` tinyint(1) DEFAULT 0, PRIMARY KEY (`id`), UNIQUE KEY `uqe_user_login` (`login`), UNIQUE KEY `uqe_user_email` (`email`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin",
        "CREATE TABLE `org_user` (`id` bigint NOT NULL AUTO_INCREMENT, `org_id` bigint NOT NULL, `user_id` bigint NOT NULL, `role` varchar(20) COLLATE utf8mb4_0900_ai_ci NOT NULL, `created` datetime(6) NOT NULL, `updated` datetime(6) NOT NULL, PRIMARY KEY (`id`), UNIQUE KEY `uqe_org_user_org_id_user_id` (`org_id`,`user_id`), KEY `idx_org_user_org_id` (`org_id`), KEY `idx_org_user_user_id` (`user_id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin",
        "INSERT INTO `user` (version, login, email, name, org_id, is_admin, created, updated, last_seen_at) VALUES (0,'admin','admin@localhost','',1,1,'2026-12-01 10:00:00','2026-12-01 10:00:00','2026-12-01 15:30:00'), (0,'zoe','zoe@ex.com','Zoe',1,0,'2026-12-01 10:00:00','2026-12-01 10:00:00','2016-12-01 10:00:00'), (0,'vic','vic@ex.com','Vic',1,0,'2026-12-01 10:00:00','2026-12-01 10:00:00','2026-11-20 10:00:00')",
        "INSERT INTO org_user (org_id, user_id, role, created, updated) VALUES (1,1,'Admin','2026-12-01 10:00:00','2026-12-01 10:00:00'), (2,1,'Admin','2026-12-01 10:00:00','2026-12-01 10:00:00'), (1,2,'Viewer','2026-12-01 10:00:00','2026-12-01 10:00:00'), (2,2,'Editor','2026-12-01 10:00:00','2026-12-01 10:00:00'), (1,3,'Viewer','2026-12-01 10:00:00','2026-12-01 10:00:00')",
    ] {
        c.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let table = |rows: Vec<sqlx::mysql::MySqlRow>, n: usize| -> Vec<String> {
        rows.iter().map(|r| (0..n).map(|i| cell(r, i)).collect::<Vec<_>>().join("|")).collect()
    };
    let r = sqlx::query("SELECT CASE role WHEN 'Admin' THEN 4 WHEN 'Editor' THEN 2 ELSE 1 END AS r, COUNT(*) AS n FROM org_user GROUP BY role ORDER BY r")
        .fetch_all(&mut c)
        .await
        .expect("CASE over the grouped column");
    assert_eq!(table(r, 2), ["1|2", "2|1", "4|2"]);
    let r = sqlx::query("SELECT UPPER(role) AS r, COUNT(*) AS n FROM org_user GROUP BY role ORDER BY r")
        .fetch_all(&mut c)
        .await
        .expect("UPPER over the grouped column");
    assert_eq!(table(r, 2), ["ADMIN|2", "EDITOR|1", "VIEWER|2"]);

    let grafana = "SELECT role AS bitrole, active, COUNT(role) AS count FROM \
          (SELECT last_seen_at>? AS active, last_seen_at>? AS daily_active, SUM(role) AS role \
           FROM (SELECT \
              u.id, \
              CASE org_user.role \
                WHEN 'Admin' THEN 4 \
                WHEN 'Editor' THEN 2 \
                ELSE 1 \
              END AS role, \
              u.last_seen_at \
            FROM `user` AS u INNER JOIN org_user ON org_user.user_id = u.id \
            GROUP BY u.id, u.last_seen_at, org_user.role) AS t2 \
          GROUP BY id, last_seen_at) AS t1 \
        GROUP BY active, daily_active, role";
    let at = |s: &str| chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").unwrap();
    let r = sqlx::query(grafana)
        .bind(at("2026-11-01 15:00:00"))
        .bind(at("2026-11-30 15:00:00"))
        .fetch_all(&mut c)
        .await
        .expect("Grafana's role counts");
    let mut got = table(r, 3);
    got.sort();
    assert_eq!(got, ["1|1|1", "3|0|1", "4|1|1"]);
}

/// `BINARY x` and `COLLATE utf8mb4_bin` compare the bytes, over a `_ci`
/// column too: both were dropped, so `DELETE … WHERE name = 'X' COLLATE
/// utf8mb4_bin` deleted 'x' as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_binary_and_bin_collate_over_a_ci_column() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_mc (id INT PRIMARY KEY, a VARCHAR(10) COLLATE utf8mb4_0900_ai_ci)").await.unwrap();
    c.execute("INSERT INTO ed_mc VALUES (1,'x'),(2,'X'),(3,'y')").await.unwrap();
    let n = |sql: &'static str| sql;
    for (sql, want) in [
        (n("SELECT COUNT(*) FROM ed_mc WHERE a = 'X'"), 2i64),
        (n("SELECT COUNT(*) FROM ed_mc WHERE a = 'X' COLLATE utf8mb4_bin"), 1),
        (n("SELECT COUNT(*) FROM ed_mc WHERE BINARY a = 'X'"), 1),
        (n("SELECT COUNT(*) FROM ed_mc WHERE a COLLATE utf8mb4_0900_as_cs = 'X'"), 1),
    ] {
        let got: i64 = sqlx::query_scalar(sql).fetch_one(&mut c).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got, want, "{sql}");
    }
    let r = sqlx::query("SELECT BINARY a FROM ed_mc WHERE id = 2").fetch_all(&mut c).await.expect("a select-list BINARY");
    assert_eq!(r.len(), 1);
    c.execute("DELETE FROM ed_mc WHERE a = 'X' COLLATE utf8mb4_bin").await.unwrap();
    let ids: Vec<i32> = sqlx::query_scalar("SELECT id FROM ed_mc ORDER BY id").fetch_all(&mut c).await.unwrap();
    assert_eq!(ids, [1, 3]);
}

/// Liquibase's indexExists over information_schema.STATISTICS looks an
/// index created as `IDX_…` up as `idx_…`: the name columns compare without
/// case, as MySQL's do (Keycloak 26.8.0 found none and re-created it).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_statistics_names_compare_without_case() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_ous10 (id VARCHAR(36) PRIMARY KEY, realm_id VARCHAR(36), created_on INT)").await.unwrap();
    c.execute("CREATE INDEX IDX_ED_OUS10 ON ed_ous10 (realm_id, created_on)").await.unwrap();
    let cols: Vec<String> = sqlx::query_scalar(
        "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'ED_OUS10' AND INDEX_NAME='idx_ed_ous10'ORDER BY NON_UNIQUE, INDEX_NAME, SEQ_IN_INDEX",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    assert_eq!(cols, ["realm_id", "created_on"]);
    let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.statistics s WHERE s.index_name = ?")
        .bind("Idx_Ed_Ous10")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(n, 2);
}

/// MySQL sorts NULLs first ascending and last descending (the engine's own
/// rule is PostgreSQL's, the other way round): pages of a nullable sort
/// column held other rows than MySQL's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_nulls_sort_first_ascending() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE eo (id int, v varchar(10))").await.unwrap();
    c.execute("INSERT INTO eo VALUES (1,'x'),(2,'X'),(3,'y'),(4,'a'),(8,NULL),(9,NULL)").await.unwrap();
    let ids = |sql: &'static str| sql;
    for (sql, want) in [
        // A plain varchar here compares by its bytes: 'X' < 'a' < 'x' < 'y'.
        (ids("SELECT id FROM eo ORDER BY v, id"), vec![8, 9, 2, 4, 1, 3]),
        (ids("SELECT id FROM eo ORDER BY v DESC, id"), vec![3, 1, 4, 2, 8, 9]),
        (ids("SELECT id FROM eo ORDER BY v, id LIMIT 3"), vec![8, 9, 2]),
        (ids("SELECT id FROM (SELECT id, v FROM eo ORDER BY v LIMIT 2) d ORDER BY id"), vec![8, 9]),
        (ids("SELECT id FROM eo ORDER BY v IS NULL, v, id"), vec![2, 4, 1, 3, 8, 9]),
    ] {
        let got: Vec<i32> = sqlx::query_scalar(sql).fetch_all(&mut c).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(got, want, "{sql}");
    }
    // Inside GROUP_CONCAT's ORDER BY too.
    let joined: String = sqlx::query_scalar("SELECT GROUP_CONCAT(id ORDER BY v, id) FROM eo").fetch_one(&mut c).await.unwrap();
    assert_eq!(joined, "8,9,2,4,1,3");
    let joined: String = sqlx::query_scalar("SELECT GROUP_CONCAT(id ORDER BY v DESC, id) FROM eo").fetch_one(&mut c).await.unwrap();
    assert_eq!(joined, "3,1,4,2,8,9");
}

/// `DELETE a FROM t a WHERE …`: Hibernate 6's MySQL form of every bulk
/// delete (Keycloak's user update and delete). It was 1235 "this form of
/// multi-table DELETE".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_single_table_delete_in_multi_table_form() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_u (id VARCHAR(36) PRIMARY KEY, realm_id VARCHAR(36))").await.unwrap();
    c.execute("CREATE TABLE ed_ua (id VARCHAR(36) PRIMARY KEY, user_id VARCHAR(36), name VARCHAR(255), value TEXT)").await.unwrap();
    c.execute("INSERT INTO ed_u VALUES ('u1','r1'),('u2','r1'),('u3','r2')").await.unwrap();
    c.execute("INSERT INTO ed_ua VALUES ('a1','u1','note','x'),('a2','u1','amount','1'),('a3','u2','note','y')").await.unwrap();
    let n = sqlx::query("delete uae1_0 from ed_ua uae1_0 where uae1_0.user_id=? and uae1_0.name=?")
        .bind("u1")
        .bind("note")
        .execute(&mut c)
        .await
        .unwrap()
        .rows_affected();
    assert_eq!(n, 1);
    c.execute("DELETE ua FROM ed_ua ua JOIN ed_u u ON u.id = ua.user_id WHERE u.realm_id = 'r1' AND ua.name = 'amount'").await.unwrap();
    c.execute("DELETE ed_ua FROM ed_ua WHERE id = 'a3'").await.unwrap();
    // A JOIN with no ON, its condition in the WHERE (Keycloak's user and
    // client delete).
    c.execute("INSERT INTO ed_ua VALUES ('a4','u1','x','1'),('a5','u3','x','2')").await.unwrap();
    let n = sqlx::query("delete c from ed_ua c join ed_u u where c.user_id = u.id and u.realm_id = ?")
        .bind("r1")
        .execute(&mut c)
        .await
        .unwrap()
        .rows_affected();
    assert_eq!(n, 1);
    c.execute("DELETE FROM ed_ua WHERE id = 'a5'").await.unwrap();
    let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ed_ua").fetch_one(&mut c).await.unwrap();
    assert_eq!(left, 0);
}

/// STRCMP, GREATEST and LEAST as MySQL answers them: NULL for a NULL
/// argument (STRCMP said 0, "equal"; GREATEST skipped the NULL), and an
/// explicit case-sensitive collation inside them refused, not ignored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_strcmp_and_greatest_with_null() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    let row = sqlx::query("SELECT STRCMP(NULL,'x'), STRCMP('a',NULL), STRCMP('b','a'), STRCMP('a','a'), GREATEST('a',NULL), LEAST(1, 2, NULL), GREATEST(1, 3, 2)")
        .fetch_one(&mut c)
        .await
        .unwrap();
    use sqlx::Row;
    assert_eq!(row.try_get::<Option<i64>, _>(0).ok().flatten(), None);
    assert_eq!(row.try_get::<Option<i64>, _>(1).ok().flatten(), None);
    assert_eq!(cell(&row, 2), "1");
    assert_eq!(cell(&row, 3), "0");
    assert!(row.try_get::<Option<String>, _>(4).unwrap().is_none());
    assert!(row.try_get::<Option<i64>, _>(5).unwrap().is_none());
    assert_eq!(cell(&row, 6), "3");
    c.execute("CREATE TABLE eg (id int, v varchar(10) COLLATE utf8mb4_0900_ai_ci)").await.unwrap();
    c.execute("INSERT INTO eg VALUES (1,'x'),(2,'B')").await.unwrap();
    for refused in [
        "SELECT id, STRCMP(v COLLATE utf8mb4_0900_as_cs, 'B') FROM eg",
        "SELECT id, GREATEST(v COLLATE utf8mb4_0900_as_cs, 'B') FROM eg",
    ] {
        assert!(sqlx::query(refused).fetch_all(&mut c).await.is_err(), "{refused}");
    }
}

/// Keycloak's realm delete on MySQL: a LEFT JOIN with FOR UPDATE OF its
/// first table. It was 1064 "syntax error at or near FOR".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_for_update_of_over_a_join() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_re (id VARCHAR(36) PRIMARY KEY, name VARCHAR(50))").await.unwrap();
    c.execute("CREATE TABLE ed_ra (realm_id VARCHAR(36), name VARCHAR(50), value VARCHAR(50))").await.unwrap();
    c.execute("INSERT INTO ed_re VALUES ('r1','one'),('r2','two')").await.unwrap();
    c.execute("INSERT INTO ed_ra VALUES ('r1','a','1'),('r1','b','2'),('r2','a','3')").await.unwrap();
    c.execute("BEGIN").await.unwrap();
    let names: Vec<String> = sqlx::query_scalar("SELECT a1_0.name FROM ed_re re1_0 LEFT JOIN ed_ra a1_0 ON re1_0.id = a1_0.realm_id WHERE re1_0.id = ? ORDER BY a1_0.name FOR UPDATE OF re1_0")
        .bind("r1")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(names, ["a", "b"]);
    c.execute("COMMIT").await.unwrap();
}

/// A window function in the select list with no alias: the MySQL front end
/// names it by its text (`AS "ROW_NUMBER() OVER (…)"`), whose parentheses
/// were taken for the window's ("is not part of a window definition").
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_unaliased_window_column() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ew (id int, v varchar(5))").await.unwrap();
    c.execute("INSERT INTO ew VALUES (1,'b'),(2,'a')").await.unwrap();
    use sqlx::Row;
    let rows = sqlx::query("SELECT id, ROW_NUMBER() OVER (ORDER BY v, id) FROM ew ORDER BY id").fetch_all(&mut c).await.unwrap();
    let got: Vec<String> = rows.iter().map(|r| format!("{}|{}", cell(r, 0), cell(r, 1))).collect();
    assert_eq!(got, ["1|2", "2|1"]);
    use sqlx::Column;
    assert_eq!(rows[0].columns()[1].name(), "ROW_NUMBER() OVER (ORDER BY v, id)");
}

/// CREATE TABLE t AS SELECT … and CREATE TABLE t SELECT …: the table the
/// query makes. Both were 1064 "CREATE TABLE needs a column list".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_create_table_as_select() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE src (id int, v varchar(5))").await.unwrap();
    c.execute("INSERT INTO src VALUES (1,'a'),(2,'b'),(3,'c')").await.unwrap();
    c.execute("CREATE TABLE ct1 AS SELECT id, v FROM src WHERE id > 1").await.unwrap();
    c.execute("CREATE TABLE ct2 SELECT id FROM src").await.unwrap();
    c.execute("CREATE TABLE IF NOT EXISTS ct2 SELECT id FROM src WHERE id = 99").await.unwrap();
    let a: Vec<i32> = sqlx::query_scalar("SELECT id FROM ct1 ORDER BY id").fetch_all(&mut c).await.unwrap();
    assert_eq!(a, [2, 3]);
    let b: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM ct2").fetch_one(&mut c).await.unwrap();
    assert_eq!(b, 3);
    // A `?` that is a column has the type it was bound with.
    let day = chrono::NaiveDate::from_ymd_opt(2024, 1, 2).unwrap();
    sqlx::query("CREATE TABLE ct3 AS SELECT ? AS n, ? AS d, ? AS s, ? AS x")
        .bind(5i32)
        .bind(day)
        .bind("007")
        .bind(1.5f64)
        .execute(&mut c)
        .await
        .unwrap();
    let types: Vec<String> = sqlx::query_scalar(
        "SELECT CAST(DATA_TYPE AS CHAR) FROM information_schema.COLUMNS WHERE TABLE_NAME = 'ct3' ORDER BY ORDINAL_POSITION",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    assert_eq!((types[0].as_str(), types[1].as_str(), types[3].as_str()), ("bigint", "date", "double"), "{types:?}");
    let s: String = sqlx::query_scalar("SELECT s FROM ct3").fetch_one(&mut c).await.unwrap();
    assert_eq!(s, "007");
}

/// A DELETE joining three tables (Hibernate's bulk delete across two
/// associations, Keycloak's realm delete), with and without ON. It was 1235
/// "DELETE across more than two tables".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_delete_across_three_tables() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    for sql in [
        "CREATE TABLE ed_t3ue (id VARCHAR(10) PRIMARY KEY, realm_id VARCHAR(10))",
        "CREATE TABLE ed_t3uc (id VARCHAR(10) PRIMARY KEY, user_id VARCHAR(10))",
        "CREATE TABLE ed_t3cs (consent_id VARCHAR(10) NOT NULL, scope VARCHAR(10) NOT NULL, PRIMARY KEY (scope, consent_id))",
        "INSERT INTO ed_t3ue VALUES ('u1','r1'),('u2','r2')",
        "INSERT INTO ed_t3uc VALUES ('c1','u1'),('c2','u2')",
        "INSERT INTO ed_t3cs VALUES ('c1','s1'),('c1','s2'),('c2','s1')",
    ] {
        c.execute(sql).await.unwrap();
    }
    let n = sqlx::query("delete cc from ed_t3cs cc join ed_t3uc uc join ed_t3ue u where cc.consent_id = uc.id and uc.user_id = u.id and u.realm_id = ?")
        .bind("r1")
        .execute(&mut c)
        .await
        .unwrap()
        .rows_affected();
    assert_eq!(n, 2);
    c.execute("INSERT INTO ed_t3cs VALUES ('c1','s3')").await.unwrap();
    c.execute("DELETE cc FROM ed_t3cs cc JOIN ed_t3uc uc ON cc.consent_id = uc.id JOIN ed_t3ue u ON uc.user_id = u.id WHERE u.realm_id = 'r1'").await.unwrap();
    let left: Vec<String> = sqlx::query_scalar("SELECT CONCAT(consent_id, '|', scope) FROM ed_t3cs").fetch_all(&mut c).await.unwrap();
    assert_eq!(left, ["c2|s1"]);
}

/// `GROUP_CONCAT(DISTINCT n ORDER BY n)` was 42P10 (PostgreSQL's DISTINCT
/// aggregate orders only by its argument, the text it was cast to). Numbers
/// in their own order, each once, NULLs left out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_group_concat_distinct_ordered() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    for sql in [
        "CREATE TABLE ed_gcd (g INT, n INT)",
        "INSERT INTO ed_gcd VALUES (1, 10), (1, 9), (1, 10), (1, NULL), (1, 2), (2, NULL)",
    ] {
        c.execute(sql).await.unwrap();
    }
    let rows: Vec<(i32, Option<String>)> = sqlx::query_as(
        "SELECT g, GROUP_CONCAT(DISTINCT n ORDER BY n SEPARATOR ',') FROM ed_gcd GROUP BY g ORDER BY g",
    )
    .fetch_all(&mut c)
    .await
    .unwrap();
    assert_eq!(rows, [(1, Some("2,9,10".to_string())), (2, None)]);
    let desc: Option<String> = sqlx::query_scalar("SELECT GROUP_CONCAT(DISTINCT n ORDER BY n DESC) FROM ed_gcd")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(desc.as_deref(), Some("10,9,2"));
    c.execute("CREATE TABLE ed_gct (name VARCHAR(10))").await.unwrap();
    c.execute("INSERT INTO ed_gct VALUES ('b'), ('a'), ('b'), ('c')").await.unwrap();
    let names: Option<String> = sqlx::query_scalar("SELECT GROUP_CONCAT(DISTINCT name ORDER BY name SEPARATOR '; ') FROM ed_gct")
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(names.as_deref(), Some("a; b; c"));
}

/// MySQL's SQL-level prepared statements: PREPARE from a string or a
/// variable, EXECUTE … USING @vars (read at each EXECUTE), DEALLOCATE.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_sql_level_prepare_execute() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_pe (id INT PRIMARY KEY, v VARCHAR(10))").await.unwrap();
    c.execute("PREPARE ins FROM 'INSERT INTO ed_pe VALUES (?, ?)'").await.unwrap();
    c.execute("SET @a = 1, @b = 'one'").await.unwrap();
    c.execute("EXECUTE ins USING @a, @b").await.unwrap();
    c.execute("SET @a = 2, @b = 'two'").await.unwrap();
    c.execute("EXECUTE ins USING @a, @b").await.unwrap();
    c.execute("SET @q = 'SELECT v FROM ed_pe WHERE id > ? ORDER BY id'").await.unwrap();
    c.execute("PREPARE sel FROM @q").await.unwrap();
    c.execute("SET @min = 0").await.unwrap();
    let got: Vec<String> = sqlx::query_scalar("EXECUTE sel USING @min").fetch_all(&mut c).await.unwrap();
    assert_eq!(got, ["one", "two"]);
    assert!(c.execute("EXECUTE ins USING @a").await.is_err(), "too few arguments");
    c.execute("DEALLOCATE PREPARE ins").await.unwrap();
    assert!(c.execute("EXECUTE ins USING @a, @b").await.is_err(), "deallocated");
    c.execute("DROP PREPARE sel").await.unwrap();
    // The statements over prepared ones are not prepared (1295).
    for text in ["EXECUTE own", "/* a */ execute own", "PREPARE p FROM ''SELECT 1''", "DEALLOCATE PREPARE own", "DROP PREPARE own"] {
        let refused = c.execute(sqlx::AssertSqlSafe(format!("PREPARE own FROM '{text}'"))).await.unwrap_err();
        assert!(refused.to_string().contains("1295"), "{text}: {refused}");
        assert!(c.execute("EXECUTE own").await.is_err(), "{text}");
    }
}

/// knex's columnInfo (Directus's setNullable): `select * from
/// information_schema.columns`, read by `DATA_TYPE` / `COLUMN_NAME`, as
/// MySQL 8 names them. Lower case, the type came back undefined.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_information_schema_columns_star_in_capitals() {
    use sqlx::{Column, Row};
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed_kc (id INT PRIMARY KEY, `user` CHAR(36) NOT NULL)").await.unwrap();
    let rows = sqlx::query("select * from information_schema.columns where table_name = ? and table_schema = database()")
        .bind("ed_kc")
        .fetch_all(&mut c)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    let names: Vec<String> = rows[0].columns().iter().map(|col| col.name().to_string()).collect();
    assert!(names.contains(&"DATA_TYPE".to_string()) && names.contains(&"COLUMN_NAME".to_string()), "{names:?}");
    let user = rows.iter().find(|r| r.get::<String, _>("COLUMN_NAME") == "user").expect("user");
    // Named and typed (CHAR(36) reads varchar here, a separate gap).
    assert!(matches!(user.get::<String, _>("DATA_TYPE").as_str(), "char" | "varchar"));
}

/// A point read by primary key over MySQL runs on a PostgreSQL-protocol
/// session, whose learned parse the express lane answers
/// (`core::rql::express`): the rows are the table's, a write is seen by
/// the next read, and the engine's count says the lane answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_point_reads_take_the_express_lane() {
    use rasterizeddb_core::pgwire::PGWIRE_EXPRESS;
    use std::sync::atomic::Ordering;
    let s = start(MyAuth::Trust);
    let mut my = sqlx::MySqlConnection::connect(&format!(
        "mysql://rasterized@127.0.0.1:{}/postgres?ssl-mode=disabled",
        s.mysql_port
    ))
    .await
    .unwrap();
    my.execute("CREATE TABLE lane_my (id INT PRIMARY KEY, v VARCHAR(40), n INT)").await.unwrap();
    let values: Vec<String> = (1..=300).map(|i| format!("({i}, 'value {i}', {})", i * 3)).collect();
    my.execute(sqlx::AssertSqlSafe(format!("INSERT INTO lane_my VALUES {}", values.join(","))))
        .await
        .unwrap();

    let before = PGWIRE_EXPRESS.load(Ordering::Relaxed);
    for i in (1..=300).map(|i| (i * 37) % 300 + 1) {
        let row = sqlx::query("SELECT v, n FROM lane_my WHERE id = ?").bind(i).fetch_one(&mut my).await.unwrap();
        assert_eq!(row.get::<String, _>(0), format!("value {i}"));
        assert_eq!(row.get::<i32, _>(1), i * 3);
    }
    let prepared = PGWIRE_EXPRESS.load(Ordering::Relaxed);
    assert!(prepared > before, "no prepared point read over MySQL took the lane");
    for i in (1..=300).map(|i| (i * 41) % 300 + 1) {
        let q = format!("SELECT v, n FROM lane_my WHERE id = {i}");
        let row = my.fetch_one(sqlx::AssertSqlSafe(q)).await.unwrap();
        assert_eq!(row.get::<String, _>(0), format!("value {i}"));
        assert_eq!(row.get::<i32, _>(1), i * 3);
    }
    assert!(PGWIRE_EXPRESS.load(Ordering::Relaxed) > prepared, "no text point read over MySQL took the lane");

    for i in 1..=40 {
        my.execute(sqlx::AssertSqlSafe(format!("UPDATE lane_my SET v = 'moved {i}', n = {i} WHERE id = {i}")))
            .await
            .unwrap();
        let row = sqlx::query("SELECT v, n FROM lane_my WHERE id = ?").bind(i).fetch_one(&mut my).await.unwrap();
        assert_eq!(row.get::<String, _>(0), format!("moved {i}"));
        assert_eq!(row.get::<i32, _>(1), i);
        my.execute(sqlx::AssertSqlSafe(format!("DELETE FROM lane_my WHERE id = {}", i + 100))).await.unwrap();
        let gone = sqlx::query("SELECT v, n FROM lane_my WHERE id = ?").bind(i + 100).fetch_optional(&mut my).await.unwrap();
        assert!(gone.is_none());
    }
}

/// Breaks when a call at the head of an item of an `INSERT … SELECT` without
/// a FROM is stored for the whole item.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_insert_select_without_from_stores_whole_items() {
    use sqlx::Column;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE due (id INT PRIMARY KEY, at DATETIME, t VARCHAR(80))").await.unwrap();
    for sql in [
        "INSERT INTO due (id, at) SELECT 1, NOW() + INTERVAL 1 DAY",
        "INSERT INTO due (id, at) SELECT 2, NOW() + INTERVAL 1 DAY FROM DUAL WHERE NOT EXISTS (SELECT 1 FROM due WHERE id = 2)",
        "INSERT INTO due (id, t) SELECT 3, CONCAT(UUID(), 'abc')",
    ] {
        c.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // The unit is no name of the column; what follows it is.
    let row = c.fetch_one("SELECT DATE('2027-01-01') + INTERVAL 1 DAY, DATE('2027-01-01') + INTERVAL 1 DAY day").await.unwrap();
    assert_eq!(row.columns().iter().map(|c| c.name()).last(), Some("day"));
    let row = c.fetch_one("SELECT SUM(at > NOW() + INTERVAL 23 HOUR), MAX(CHAR_LENGTH(t)) FROM due").await.unwrap();
    assert_eq!([cell(&row, 0), cell(&row, 1)], ["2", "39"]);
}

/// `IFNULL(d, '')` over a date is no refusal here, though the PostgreSQL
/// protocol refuses `coalesce(d, '')`, and `'today'` is no date: MySQL has
/// no such word.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_a_date_beside_an_empty_string() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE ed (id INT PRIMARY KEY, d DATE, dt DATETIME)").await.unwrap();
    c.execute("INSERT INTO ed VALUES (1, '2024-01-02', '2024-01-02 03:04:05'), (2, NULL, NULL)").await.unwrap();
    for sql in [
        "SELECT IFNULL(d, '') FROM ed ORDER BY id",
        "SELECT COALESCE(dt, '') FROM ed ORDER BY id",
        "SELECT IF(d IS NULL, '', d) FROM ed ORDER BY id",
        "SELECT NULLIF(d, '') FROM ed ORDER BY id",
        "SELECT CONCAT(IFNULL(d, ''), 'x') FROM ed ORDER BY id",
    ] {
        assert_eq!(c.fetch_all(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).len(), 2, "{sql}");
    }
    let row = c.fetch_one("SELECT d = '', d = 'nope', d = 'today' FROM ed WHERE id = 1").await.unwrap();
    assert_eq!([cell(&row, 0), cell(&row, 1), cell(&row, 2)], ["0", "0", "0"]);
}

/// A client that speaks the protocol by itself: sqlx opens no cursors.
struct Raw(tokio::net::TcpStream);

impl Raw {
    async fn read(&mut self) -> Vec<u8> {
        use tokio::io::AsyncReadExt;
        let mut head = [0u8; 4];
        self.0.read_exact(&mut head).await.unwrap();
        let mut body = vec![0u8; u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize];
        self.0.read_exact(&mut body).await.unwrap();
        body
    }

    async fn write(&mut self, seq: u8, body: &[u8]) {
        use tokio::io::AsyncWriteExt;
        let mut packet = (body.len() as u32).to_le_bytes()[..3].to_vec();
        packet.push(seq);
        packet.extend_from_slice(body);
        self.0.write_all(&packet).await.unwrap();
    }

    /// Protocol 4.1 with the caller's password length first, and no more.
    async fn login(port: u16) -> Raw {
        let mut raw = Raw(tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap());
        assert_eq!(raw.read().await[0], 10);
        let mut hello = 0x8200u32.to_le_bytes().to_vec();
        hello.extend_from_slice(&(1u32 << 24).to_le_bytes());
        hello.push(45);
        hello.extend_from_slice(&[0; 23]);
        hello.extend_from_slice(b"rasterized\0\0");
        raw.write(1, &hello).await;
        assert_eq!(raw.read().await[0], 0, "the login was refused");
        raw
    }

    async fn command(&mut self, code: u8, body: &[u8]) {
        self.write(0, &[&[code][..], body].concat()).await;
    }

    /// Packets up to the EOF, and the status in it.
    async fn until_eof(&mut self) -> (Vec<Vec<u8>>, u16) {
        let mut packets = Vec::new();
        loop {
            let p = self.read().await;
            assert_ne!(p[0], 0xff, "{}", String::from_utf8_lossy(&p));
            if p[0] == 0xfe && p.len() < 9 {
                return (packets, u16::from_le_bytes([p[3], p[4]]));
            }
            packets.push(p);
        }
    }
}

/// A cursor's rows come in their order, as many as are asked for, also when
/// they are more than are kept in memory; after the last there is no cursor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_a_cursor_gives_many_rows_in_parts() {
    const ROWS: i64 = 4000;
    let s = start(MyAuth::Trust);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE cur_many (id BIGINT PRIMARY KEY, pad TEXT)").await.unwrap();
    for part in 0..8 {
        let rows: Vec<String> =
            (part * 500..(part + 1) * 500).map(|i| format!("({i}, '{}')", format!("{i:04}").repeat(250))).collect();
        c.execute(sqlx::AssertSqlSafe(format!("INSERT INTO cur_many VALUES {}", rows.join(", ")))).await.unwrap();
    }

    let mut raw = Raw::login(s.mysql_port).await;
    raw.command(0x16, b"SELECT id, pad FROM cur_many ORDER BY id").await;
    let ready = raw.read().await;
    assert_eq!(ready[0], 0, "{}", String::from_utf8_lossy(&ready));
    let id = &ready[1..5];
    raw.until_eof().await;

    // CURSOR_TYPE_READ_ONLY, one iteration.
    raw.command(0x17, &[id, &[1, 1, 0, 0, 0]].concat()).await;
    assert_eq!(raw.read().await, [2]);
    let (columns, status) = raw.until_eof().await;
    assert_eq!((columns.len(), status & 0x40), (2, 0x40), "no cursor was opened");

    let mut next = 0i64;
    for part in [1u32, 999, 2500, 10_000] {
        raw.command(0x1c, &[id, &part.to_le_bytes()].concat()).await;
        let (rows, status) = raw.until_eof().await;
        assert_eq!(rows.len() as i64, (ROWS - next).min(part as i64));
        for row in rows {
            // The row's 0, its NULLs, the id, the text's length (0xfc, u16).
            assert_eq!(&row[..2], [0, 0]);
            assert_eq!(i64::from_le_bytes(row[2..10].try_into().unwrap()), next);
            assert_eq!(row[10..13], [0xfc, 0xe8, 0x03]);
            assert_eq!(row[13..], *format!("{next:04}").repeat(250).as_bytes());
            next += 1;
        }
        // SERVER_STATUS_LAST_ROW_SENT, with the last row only.
        assert_eq!(status & 0x80 != 0, next == ROWS, "after {next} rows");
    }

    raw.command(0x1c, &[id, &1u32.to_le_bytes()].concat()).await;
    let refused = raw.read().await;
    assert_eq!((refused[0], u16::from_le_bytes([refused[1], refused[2]])), (0xff, 1421));
}

/// The process ids of the sessions in `database`, asked over PostgreSQL. A
/// test counts those of a database of its own: every server of this process
/// lists its sessions in one place.
async fn sessions(pg: &tokio_postgres::Client, database: &str) -> Vec<i32> {
    let sql = format!("SELECT pid FROM pg_stat_activity WHERE datname = '{database}' ORDER BY pid");
    pg.query(sql.as_str(), &[]).await.unwrap().iter().map(|r| r.get(0)).collect()
}

/// Waits until `database` has no more than `count` sessions.
async fn sessions_end(pg: &tokio_postgres::Client, database: &str, count: usize, what: &str) {
    let since = std::time::Instant::now();
    while sessions(pg, database).await.len() > count {
        assert!(since.elapsed() < std::time::Duration::from_secs(20), "{what}: its session goes on");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

async fn mysql_in(s: &Servers, database: &str) -> sqlx::MySqlConnection {
    sqlx::MySqlConnection::connect(&mysql_url(s, database, "required")).await.expect("mysql connect")
}

async fn postgres(s: &Servers) -> tokio_postgres::Client {
    let to = format!("host=127.0.0.1 port={} user=rasterized password={PASSWORD} dbname=postgres", s.pg_port);
    let (pg, conn) = tokio_postgres::connect(&to, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    pg
}

/// The procedures of the tests below: none ends by itself, and some send the
/// engine nothing.
const ENDLESS: [(&str, &str); 6] = [
    ("e_while", "WHILE TRUE DO SET @i = 1; END WHILE;"),
    ("e_repeat", "REPEAT SET @i = 1; UNTIL FALSE END REPEAT;"),
    ("e_loop", "l: LOOP ITERATE l; END LOOP;"),
    ("e_handler", "DECLARE CONTINUE HANDLER FOR SQLEXCEPTION BEGIN END; l: LOOP ITERATE l; END LOOP;"),
    ("e_select", "DECLARE n INT; l: LOOP SELECT 1 INTO n; END LOOP;"),
    (
        "e_sleeping",
        "DECLARE CONTINUE HANDLER FOR SQLEXCEPTION BEGIN END; l: LOOP SELECT pg_sleep(60); END LOOP;",
    ),
];

async fn endless(c: &mut sqlx::MySqlConnection) {
    for (name, body) in ENDLESS {
        let sql = format!("CREATE PROCEDURE {name}() BEGIN {body} END");
        c.execute(sqlx::AssertSqlSafe(sql)).await.unwrap_or_else(|e| panic!("{name}: {e}"));
    }
}

/// A CALL is one statement: its time ends it wherever it is, no handler of
/// its own goes on after that, and the session answers the next statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_call_ends_with_its_time() {
    let wait = std::time::Duration::from_secs(20);
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    endless(&mut c).await;
    c.execute("SET max_execution_time = 1000").await.unwrap();
    for (name, _) in ENDLESS {
        let call = sqlx::AssertSqlSafe(format!("CALL {name}()"));
        let ended = tokio::time::timeout(wait, c.execute(call)).await.unwrap_or_else(|_| panic!("{name} did not end"));
        let e = ended.err().unwrap_or_else(|| panic!("{name} ended without an error"));
        assert_eq!(code(&e).0, Some(1317), "{name}: {e}");
        let one: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&mut c).await.unwrap();
        assert_eq!(one, 1, "after {name}");
    }
}

/// KILL QUERY ends a CALL between two statements of it, and a client that
/// has gone leaves none running.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_call_ends_with_a_kill_and_with_its_client() {
    let wait = std::time::Duration::from_secs(20);
    let s = start(MyAuth::Password);
    let pg = postgres(&s).await;
    let own = "my_ends_with_its_client";
    pg.batch_execute(&format!("CREATE DATABASE {own}")).await.unwrap();
    let mut killer = mysql_in(&s, own).await;
    endless(&mut killer).await;
    for name in ["e_loop", "e_handler"] {
        let mut c = mysql_in(&s, own).await;
        let id: i64 = sqlx::query_scalar("SELECT CONNECTION_ID()").fetch_one(&mut c).await.unwrap();
        let running = tokio::spawn(async move {
            let ended = c.execute(sqlx::AssertSqlSafe(format!("CALL {name}()"))).await;
            (ended.err(), c)
        });
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        killer.execute(sqlx::AssertSqlSafe(format!("KILL QUERY {id}"))).await.unwrap();
        let (e, mut c) = tokio::time::timeout(wait, running).await.expect("the killed CALL ends").unwrap();
        let e = e.expect("an error");
        assert_eq!(code(&e).0, Some(1317), "{name}: {e}");
        let one: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&mut c).await.unwrap();
        assert_eq!(one, 1);
        c.close().await.unwrap();
        // The killer's alone.
        sessions_end(&pg, own, 1, "a closed client").await;

        let mut c = mysql_in(&s, own).await;
        let call = c.execute(sqlx::AssertSqlSafe(format!("CALL {name}()")));
        assert!(tokio::time::timeout(std::time::Duration::from_millis(500), call).await.is_err(), "it runs");
        assert_eq!(sessions(&pg, own).await.len(), 2, "its session is there");
        drop(c);
        sessions_end(&pg, own, 1, name).await;
    }
}

/// `pg_terminate_backend` and `DROP DATABASE … WITH (FORCE)` end a MySQL
/// client wherever it is: its CALL stops, no handler goes on, its connection
/// is closed and no session is opened for it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_client_ends_with_its_session() {
    let wait = std::time::Duration::from_secs(20);
    let s = start(MyAuth::Password);
    let pg = postgres(&s).await;
    let own = "my_ends_with_its_session";
    pg.batch_execute(&format!("CREATE DATABASE {own}")).await.unwrap();
    let mut maker = mysql_in(&s, own).await;
    endless(&mut maker).await;
    maker.close().await.unwrap();
    sessions_end(&pg, own, 0, "a closed client").await;
    for (name, forced) in [("e_loop", false), ("e_handler", false), ("e_sleeping", false), ("e_handler", true)] {
        let mut c = mysql_in(&s, own).await;
        // Kept as a table of the session's own: it goes with it.
        c.execute("CREATE TEMPORARY TABLE mine (a INT)").await.unwrap();
        let running = tokio::spawn(async move {
            let ended = c.execute(sqlx::AssertSqlSafe(format!("CALL {name}()"))).await;
            (ended.err(), c)
        });
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        let pids = sessions(&pg, own).await;
        assert_eq!(pids.len(), 1, "{name}");
        let shown = format!("SELECT state, protocol FROM rdb_sessions WHERE pid = {}", pids[0]);
        let row = pg.query_one(shown.as_str(), &[]).await.unwrap();
        assert_eq!((row.get::<_, &str>(0), row.get::<_, &str>(1)), ("active", "mysql"), "{name}");
        if forced {
            let drop = format!("DROP DATABASE {own} WITH (FORCE)");
            tokio::time::timeout(wait, pg.batch_execute(&drop)).await.expect("the drop ends").unwrap();
        } else {
            let end = format!("SELECT pg_terminate_backend({})", pids[0]);
            let ended: bool = pg.query_one(end.as_str(), &[]).await.unwrap().get(0);
            assert!(ended, "{name}");
        }
        let (e, mut c) = tokio::time::timeout(wait, running).await.expect("the CALL ends").unwrap();
        let e = e.unwrap_or_else(|| panic!("{name} ended without an error"));
        assert!(matches!(code(&e).0, Some(1317) | None), "{name}: {e}");
        let next = tokio::time::timeout(wait, sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(&mut c)).await;
        assert!(next.expect("an answer").is_err(), "{name}: the connection is closed");
        if !forced {
            sessions_end(&pg, own, 0, name).await;
        }
    }
}

/// MySQL's process list has the sessions of the other protocols, and `KILL`
/// takes them; a plain account sees and ends its own user's alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_kill_reaches_every_protocol() {
    let wait = std::time::Duration::from_secs(20);
    let s = start(MyAuth::Password);
    let mut root = mysql(&s).await;
    root.execute("CREATE USER 'clerk'@'%' IDENTIFIED BY 'pw1234'").await.unwrap();
    let url = format!("mysql://clerk:pw1234@127.0.0.1:{}/postgres?ssl-mode=required", s.mysql_port);
    let mut clerk = sqlx::MySqlConnection::connect(&url).await.unwrap();
    let other = postgres(&s).await;
    let pid: i32 = other.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0);

    async fn listed(c: &mut sqlx::MySqlConnection, pid: i32) -> usize {
        let sql = format!("SELECT id FROM information_schema.processlist WHERE id = {pid}");
        c.fetch_all(sqlx::AssertSqlSafe(sql)).await.unwrap().len()
    }
    assert_eq!(listed(&mut root, pid).await, 1);
    assert_eq!(listed(&mut clerk, pid).await, 0, "another user's");
    let kill = |id: i64| sqlx::AssertSqlSafe(format!("KILL {id}"));
    let e = clerk.execute(kill(pid.into())).await.unwrap_err();
    assert_eq!(code(&e).0, Some(1095), "{e}");
    let e = root.execute(kill(2_000_000_000)).await.unwrap_err();
    assert_eq!(code(&e).0, Some(1094), "{e}");
    assert!(other.simple_query("SELECT 1").await.is_ok(), "it is still there");

    root.execute(kill(pid.into())).await.unwrap();
    let since = std::time::Instant::now();
    while other.simple_query("SELECT 1").await.is_ok() {
        assert!(since.elapsed() < wait, "the killed session goes on");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    // An idle MySQL connection, by its own number.
    let id: i64 = sqlx::query_scalar("SELECT CONNECTION_ID()").fetch_one(&mut clerk).await.unwrap();
    root.execute(kill(id)).await.unwrap();
    let next = tokio::time::timeout(wait, sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(&mut clerk)).await;
    assert!(next.expect("an answer").is_err(), "the killed connection is closed");
}

/// More loops that wait for nothing than the server has threads: the other
/// sessions still get their turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_loops_leave_the_threads_to_the_others() {
    let wait = std::time::Duration::from_secs(30);
    let s = start(MyAuth::Password);
    let mut other = mysql(&s).await;
    endless(&mut other).await;
    let mut loops = Vec::new();
    for _ in 0..8 {
        let mut c = mysql(&s).await;
        c.execute("SET max_execution_time = 5000").await.unwrap();
        loops.push(tokio::spawn(async move { c.execute("CALL e_loop()").await.err().map(|e| code(&e).0) }));
    }
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let began = std::time::Instant::now();
    for _ in 0..5 {
        let answer = sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(&mut other);
        assert_eq!(tokio::time::timeout(wait, answer).await.expect("an answer beside the loops").unwrap(), 1);
    }
    assert!(began.elapsed() < std::time::Duration::from_secs(4), "answered only when the loops had ended");
    for l in loops {
        assert_eq!(tokio::time::timeout(wait, l).await.expect("each ends").unwrap(), Some(Some(1317)));
    }
}

/// A DECIMAL variable or parameter is a number with its own decimals,
/// wherever its value came from.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_decimals_of_a_procedure_are_numbers() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE dc (id INT PRIMARY KEY, b DECIMAL(12,2), f DOUBLE)").await.unwrap();
    c.execute("INSERT INTO dc VALUES (1, 100, 100.5)").await.unwrap();
    for (name, body, expected) in [
        ("d_set", "DECLARE c DECIMAL(12,2); SET c = 100; IF c < 30 THEN SET @r = 'less'; ELSE SET @r = c; END IF;", "100.00"),
        (
            "d_into",
            "DECLARE c DECIMAL(12,2); SELECT b INTO c FROM dc WHERE id = 1; IF c < 30 THEN SET @r = 'less'; ELSE SET @r = c; END IF;",
            "100.00",
        ),
        (
            "d_param",
            "DECLARE c DECIMAL(12,2); SELECT b INTO c FROM dc WHERE id = 1; IF c < amt THEN SET @r = 'less'; ELSE SET @r = c - amt; END IF;",
            "70.00",
        ),
        (
            "d_fetch",
            "DECLARE c DECIMAL(12,2); DECLARE k CURSOR FOR SELECT b FROM dc; OPEN k; FETCH k INTO c; CLOSE k; \
             IF c < 30 THEN SET @r = 'less'; ELSE SET @r = c; END IF;",
            "100.00",
        ),
        (
            "d_user",
            "SELECT b INTO @held FROM dc WHERE id = 1; IF @held < 30 THEN SET @r = 'less'; ELSE SET @r = @held; END IF;",
            "100.00",
        ),
        (
            "d_double",
            "DECLARE d DOUBLE; SELECT f INTO d FROM dc WHERE id = 1; IF d < 30 THEN SET @r = 'less'; ELSE SET @r = d; END IF;",
            "100.5",
        ),
        (
            "d_small",
            "DECLARE d DOUBLE; SELECT f * 1e-9 INTO d FROM dc WHERE id = 1; IF d < 30 THEN SET @r = 'less'; ELSE SET @r = 'more'; END IF;",
            "less",
        ),
        ("d_of_text", "DECLARE n INT; SELECT '100' INTO n; IF n < 30.5 THEN SET @r = 'less'; ELSE SET @r = n; END IF;", "100"),
        // A function of text reads it as it is written.
        ("d_text", "DECLARE c DECIMAL(6,2) DEFAULT 12.5; SET @r = CONCAT(LENGTH(c), ' ', UPPER(c), ' ', TRIM(c));", "5 12.50 12.50"),
        ("d_text_user", "DECLARE c DECIMAL(6,2) DEFAULT 12.5; SET @held = c; SET @r = CONCAT(LENGTH(@held), ' ', LEFT(@held, 5));", "5 12.50"),
        ("d_round", "DECLARE c DECIMAL(6,1); SET c = -2.25; SET @r = c;", "-2.3"),
        (
            "d_past",
            "DECLARE c DECIMAL(4,2) DEFAULT 1; DECLARE CONTINUE HANDLER FOR 1264 SET @r = CONCAT('past ', c); SET c = 100;",
            "past 1.00",
        ),
        (
            "d_update",
            "DECLARE c DECIMAL(12,2); SELECT b INTO c FROM dc WHERE id = 1; \
             UPDATE dc SET b = b - amt WHERE id = 1 AND c >= amt; SELECT b INTO @r FROM dc WHERE id = 1;",
            "70.00",
        ),
    ] {
        let sql = format!("CREATE PROCEDURE {name}(amt DECIMAL(12,2)) BEGIN {body} END");
        c.execute(sqlx::AssertSqlSafe(sql)).await.unwrap_or_else(|e| panic!("{name}: {e}"));
        c.execute("SET @r = NULL").await.unwrap();
        let call = format!("CALL {name}(30)");
        c.execute(sqlx::AssertSqlSafe(call)).await.unwrap_or_else(|e| panic!("{name}: {e}"));
        let r: Option<String> = sqlx::query_scalar("SELECT CAST(@r AS CHAR)").fetch_one(&mut c).await.unwrap();
        assert_eq!(r.as_deref(), Some(expected), "{name}");
    }
    let e = c.execute("CALL d_set(100000000000)").await.unwrap_err();
    assert_eq!(code(&e).0, Some(1264), "{e}");
}

/// A number bound to a statement that ran with another kind of number before
/// is read as itself: 2.5 after 5 was a bigint, 3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_a_bound_number_keeps_its_fraction() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE bn (id INT PRIMARY KEY, n BIGINT, f DOUBLE)").await.unwrap();
    c.execute("INSERT INTO bn VALUES (1, 5, 0), (2, 500000000000, 0)").await.unwrap();
    for (v, doubled, halved, whole) in [(5f64, "10", 2.5, "2"), (2.5, "5", 1.25, "1"), (-5.0, "-10", -2.5, "-2")] {
        let r: String = sqlx::query_scalar("SELECT CAST(CAST(? * 2 AS SIGNED) AS CHAR)").bind(v).fetch_one(&mut c).await.unwrap();
        assert_eq!(r, doubled, "{v}");
        let r: String = sqlx::query_scalar("SELECT CAST(? DIV 2 AS CHAR)").bind(v).fetch_one(&mut c).await.unwrap();
        assert_eq!(r, whole, "{v}");
        sqlx::query("UPDATE bn SET f = ? / 2 WHERE id = 1").bind(v).execute(&mut c).await.unwrap();
        let f: f64 = sqlx::query_scalar("SELECT f FROM bn WHERE id = 1").fetch_one(&mut c).await.unwrap();
        assert_eq!(f, halved, "{v}");
    }
    // A whole-number column beside it, and a product past an int.
    for (v, found) in [(5f64, 1), (5.5, 0), (5.0, 1)] {
        let r = sqlx::query("SELECT id FROM bn WHERE n = ?").bind(v).fetch_all(&mut c).await.unwrap();
        assert_eq!(r.len(), found, "{v}");
    }
    let r: i32 = sqlx::query_scalar("SELECT id FROM bn WHERE n = ? * 100000").bind(5_000_000i64).fetch_one(&mut c).await.unwrap();
    assert_eq!(r, 2);
}

/// `SELECT … INTO @v` outside a procedure made a table named as the
/// variable's value, and left the variable NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_select_into_sets_user_variables() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE si (id INT PRIMARY KEY, x INT, d DECIMAL(12,2), s VARCHAR(20), f DOUBLE)").await.unwrap();
    c.execute("INSERT INTO si VALUES (1, 10, 100.00, '100', 1e20), (2, 20, 5.5, 'abc', 1e-7)").await.unwrap();
    async fn held(c: &mut sqlx::MySqlConnection, expression: &str) -> Option<String> {
        let sql = format!("SELECT CAST({expression} AS CHAR)");
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql)).fetch_one(c).await.unwrap()
    }
    for (sql, expression, expected) in [
        ("SELECT x INTO @v FROM si WHERE id = 1", "@v", "10"),
        ("SELECT x FROM si WHERE id = 2 INTO @V", "@v", "20"),
        ("SELECT x INTO @v FROM si WHERE id = 1 FOR UPDATE", "@v", "10"),
        ("SELECT x, d INTO @v, @w FROM si WHERE id = 1", "CONCAT(@v, ' ', @w)", "10 100.00"),
        ("SELECT 3 UNION SELECT 3 INTO @v", "@v", "3"),
        ("WITH q AS (SELECT 9 AS n) SELECT n INTO @v FROM q", "@v", "9"),
        ("SELECT f INTO @f FROM si WHERE id = 2", "IF(@f < 30, 'less', 'more')", "less"),
        ("SELECT f INTO @f FROM si WHERE id = 1", "IF(@f < 30, 'less', 'more')", "more"),
        ("SELECT d INTO @d FROM si WHERE id = 1", "IF(@d < 30, 'less', 'more')", "more"),
        ("SELECT COUNT(*) INTO @n FROM information_schema.columns WHERE table_name = 'si'", "@n", "5"),
    ] {
        c.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(held(&mut c, expression).await.as_deref(), Some(expected), "{sql}");
    }

    // No row: a warning, and the variables as they were.
    c.execute("SET @v = 7").await.unwrap();
    c.execute("SELECT x INTO @v FROM si WHERE id = 99").await.unwrap();
    let warning = sqlx::raw_sql("SHOW WARNINGS").fetch_one(&mut c).await.unwrap();
    assert_eq!(cell(&warning, 1), "1329");
    for (sql, number) in [
        ("SELECT x INTO @v FROM si", 1172),
        ("SELECT x, d INTO @v FROM si WHERE id = 1", 1222),
        ("SELECT x INTO @v, @w FROM si WHERE id = 99", 1222),
        ("SELECT x INTO v FROM si WHERE id = 1", 1327),
        ("SELECT x INTO @v, FROM si WHERE id = 1", 1064),
        ("SELECT x INTO @v FROM si UNION SELECT 3", 3954),
        ("SELECT x INTO @v FROM si WHERE id = 1 UNION SELECT 10", 3954),
        ("SELECT (SELECT x INTO @v FROM si WHERE id = 1)", 3954),
    ] {
        let e = c.execute(sql).await.unwrap_err();
        assert_eq!(code(&e).0, Some(number), "{sql}: {e}");
        assert_eq!(held(&mut c, "@v").await.as_deref(), Some("7"), "{sql}");
    }
    let tables = sqlx::raw_sql("SHOW TABLES").fetch_all(&mut c).await.unwrap();
    assert_eq!(tables.len(), 1, "no table was made");

    // Prepared, with a parameter; and a failure inside a transaction leaves
    // what that did.
    sqlx::query("SELECT x INTO @p FROM si WHERE id = ?").bind(2).execute(&mut c).await.unwrap();
    assert_eq!(held(&mut c, "@p").await.as_deref(), Some("20"));
    c.execute("CREATE PROCEDURE bad() BEGIN DECLARE n INT; DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SET @r = 'handled'; SELECT nope INTO n FROM si; END")
        .await
        .unwrap();
    c.execute("START TRANSACTION").await.unwrap();
    c.execute("UPDATE si SET x = 11 WHERE id = 1").await.unwrap();
    c.execute("SELECT nope INTO @v FROM si").await.unwrap_err();
    c.execute("CALL bad()").await.unwrap();
    c.execute("COMMIT").await.unwrap();
    assert_eq!(held(&mut c, "@r").await.as_deref(), Some("handled"));
    assert_eq!(held(&mut c, "(SELECT x FROM si WHERE id = 1)").await.as_deref(), Some("11"));
}

/// An error in a handler's own body is not that handler's to handle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_handler_does_not_handle_itself() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute(
        "CREATE PROCEDURE again()
         BEGIN
           DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'second';
           SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'first';
         END",
    )
    .await
    .unwrap();
    let e = c.execute("CALL again()").await.unwrap_err();
    assert_eq!(code(&e).0, Some(1644), "{e}");
    assert!(e.to_string().contains("second"), "{e}");

    // A block further out handles it, and is the one that is left.
    c.execute(
        "CREATE PROCEDURE further_out()
         BEGIN
           SET @after = 0;
           BEGIN
             DECLARE EXIT HANDLER FOR SQLEXCEPTION SET @after = 1;
             BEGIN
               DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'second';
               SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'first';
               SET @after = 2;
             END;
             SET @after = 3;
           END;
         END",
    )
    .await
    .unwrap();
    c.execute("CALL further_out()").await.unwrap();
    let after: i64 = sqlx::query_scalar("SELECT @after").fetch_one(&mut c).await.unwrap();
    assert_eq!(after, 1);
}

/// The tables in `database` that hold temporary ones.
fn temporaries(s: &Servers, database: &str) -> Vec<String> {
    let mut names = s.catalog.get(database).unwrap().table_names();
    names.retain(|n| n.starts_with("__rdb_tmp_"));
    names
}

async fn temporaries_go(s: &Servers, database: &str, what: &str) {
    let since = std::time::Instant::now();
    while !temporaries(s, database).is_empty() {
        assert!(since.elapsed() < std::time::Duration::from_secs(20), "{what}: left in {database}");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// A connection's temporary tables go with it: cut off while its statement
/// visits another database, made in two databases, held by another session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_temporary_tables_go_with_their_client() {
    let wait = std::time::Duration::from_secs(20);
    let s = start(MyAuth::Password);
    let pg = postgres(&s).await;
    let own = "my_temporaries";
    pg.batch_execute(&format!("CREATE DATABASE {own}")).await.unwrap();
    let mut maker = mysql_in(&s, own).await;
    maker.execute("CREATE TABLE visited (a INT)").await.unwrap();
    maker.execute("INSERT INTO visited VALUES (1)").await.unwrap();
    maker.close().await.unwrap();

    for killed in [true, false] {
        let mut c = mysql(&s).await;
        c.execute("CREATE TEMPORARY TABLE mine (a INT)").await.unwrap();
        let id: i64 = sqlx::query_scalar("SELECT CONNECTION_ID()").fetch_one(&mut c).await.unwrap();
        assert_eq!(temporaries(&s, "postgres").len(), 1);
        // The visit waits for a lock: `pg_sleep` beside a FROM is refused.
        let to = format!("host=127.0.0.1 port={} user=rasterized password={PASSWORD} dbname={own}", s.pg_port);
        let (holder, conn) = tokio_postgres::connect(&to, tokio_postgres::NoTls).await.unwrap();
        tokio::spawn(conn);
        holder.batch_execute("BEGIN; LOCK TABLE visited IN ACCESS EXCLUSIVE MODE").await.unwrap();
        let running = tokio::spawn(async move {
            let _ = c.execute(sqlx::AssertSqlSafe(format!("SELECT a FROM {own}.visited"))).await;
        });
        let since = std::time::Instant::now();
        // The holder's and the visitor's.
        while sessions(&pg, own).await.len() < 2 {
            assert!(since.elapsed() < wait && !running.is_finished(), "it visits the other database");
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        if killed {
            mysql(&s).await.execute(sqlx::AssertSqlSafe(format!("KILL {id}"))).await.unwrap();
            tokio::time::timeout(wait, running).await.expect("the killed client ends").unwrap();
        } else {
            running.abort();
        }
        // While the lock is still held.
        temporaries_go(&s, "postgres", "a visiting client").await;
        sessions_end(&pg, own, 1, "a visiting client").await;
        holder.batch_execute("COMMIT").await.unwrap();
        drop(holder);
        sessions_end(&pg, own, 0, "the holder").await;
    }

    // Each database has its own; a USE back finds them again.
    let mut c = mysql(&s).await;
    c.execute("CREATE TEMPORARY TABLE mine (a INT)").await.unwrap();
    c.execute("INSERT INTO mine VALUES (7)").await.unwrap();
    c.execute(sqlx::AssertSqlSafe(format!("USE {own}"))).await.unwrap();
    assert!(c.execute("SELECT * FROM mine").await.is_err(), "the other database's");
    c.execute("CREATE TEMPORARY TABLE mine (a INT)").await.unwrap();
    c.execute("USE postgres").await.unwrap();
    let seven: i32 = sqlx::query_scalar("SELECT a FROM mine").fetch_one(&mut c).await.unwrap();
    assert_eq!(seven, 7);
    assert_eq!((temporaries(&s, "postgres").len(), temporaries(&s, own).len()), (1, 1));
    c.close().await.unwrap();
    temporaries_go(&s, "postgres", "a closed client").await;
    temporaries_go(&s, own, "a closed client").await;

    // Held by another session: the connection ends all the same, and the
    // table goes once it is let go.
    let mut c = mysql_in(&s, own).await;
    c.execute("CREATE TEMPORARY TABLE mine (a INT)").await.unwrap();
    let to = format!("host=127.0.0.1 port={} user=rasterized password={PASSWORD} dbname={own}", s.pg_port);
    let (holder, conn) = tokio_postgres::connect(&to, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    let table = temporaries(&s, own).remove(0);
    holder.batch_execute(&format!("BEGIN; LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE")).await.unwrap();
    c.close().await.unwrap();
    // The holder's alone.
    sessions_end(&pg, own, 1, "a client whose table is held").await;
    assert_eq!(temporaries(&s, own), [table]);
    holder.batch_execute("COMMIT").await.unwrap();
    temporaries_go(&s, own, "a held table").await;
}

/// A client that stops reading is cut off after `net_write_timeout`, and
/// what its transaction had locked is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_client_that_does_not_read_is_cut_off() {
    use futures_util::StreamExt;
    let wait = std::time::Duration::from_secs(30);
    let s = start(MyAuth::Password);
    let pg = postgres(&s).await;
    // More than the sockets hold.
    pg.batch_execute(
        "CREATE TABLE wide (id INT PRIMARY KEY, t TEXT); \
         INSERT INTO wide SELECT g, repeat('x', 1000) FROM generate_series(1, 60000) AS g; \
         CREATE TABLE held (id INT PRIMARY KEY, n INT); INSERT INTO held VALUES (1, 0)",
    )
    .await
    .unwrap();
    let mut c = mysql(&s).await;
    c.execute("SET net_write_timeout = 1").await.unwrap();
    let shown: i64 = sqlx::query_scalar("SELECT @@net_write_timeout").fetch_one(&mut c).await.unwrap();
    assert_eq!(shown, 1);
    c.execute("START TRANSACTION").await.unwrap();
    c.execute("UPDATE held SET n = 1").await.unwrap();
    let mut rows = c.fetch("SELECT t FROM wide");
    assert!(rows.next().await.unwrap().is_ok(), "it is answered");

    let mut other = mysql(&s).await;
    let update = other.execute("UPDATE held SET n = n + 2");
    tokio::time::timeout(wait, update).await.expect("the row is let go").unwrap();
    let n: i32 = sqlx::query_scalar("SELECT n FROM held").fetch_one(&mut other).await.unwrap();
    assert_eq!(n, 2, "its transaction was rolled back");
    let mut ended = false;
    while let Some(row) = tokio::time::timeout(wait, rows.next()).await.expect("the answer ends") {
        ended |= row.is_err();
    }
    assert!(ended, "the rest of its answer is not there");
}

/// `KILL` of another customer's session is refused, whoever asks in its own
/// database and whatever the session's protocol; its own database's it takes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_kill_stays_in_its_database() {
    let wait = std::time::Duration::from_secs(20);
    let s = start(MyAuth::Password);
    let pg = postgres(&s).await;
    let open = |user: &str, database: &str| {
        let url = format!("mysql://{user}:pw1234@127.0.0.1:{}/{database}?ssl-mode=required", s.mysql_port);
        async move { sqlx::MySqlConnection::connect(&url).await.unwrap() }
    };
    for database in ["my_kill_a", "my_kill_b"] {
        pg.batch_execute(&format!("CREATE DATABASE {database}")).await.unwrap();
        let to = format!("host=127.0.0.1 port={} user=rasterized password={PASSWORD} dbname={database}", s.pg_port);
        let (own, conn) = tokio_postgres::connect(&to, tokio_postgres::NoTls).await.unwrap();
        tokio::spawn(conn);
        own.batch_execute("CREATE ROLE boss LOGIN SUPERUSER PASSWORD 'pw1234'; CREATE ROLE clerk LOGIN PASSWORD 'pw1234'")
            .await
            .unwrap();
    }
    let mut a = open("boss", "my_kill_a").await;
    let mut b = open("boss", "my_kill_b").await;
    let to = format!("host=127.0.0.1 port={} user=boss password=pw1234 dbname=my_kill_a", s.pg_port);
    let (other, conn) = tokio_postgres::connect(&to, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    let id: i64 = sqlx::query_scalar("SELECT CONNECTION_ID()").fetch_one(&mut a).await.unwrap();
    let pid: i32 = other.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0);
    for target in [id, i64::from(pid)] {
        for kill in ["KILL", "KILL QUERY"] {
            let e = b.execute(sqlx::AssertSqlSafe(format!("{kill} {target}"))).await.unwrap_err();
            assert!(matches!(code(&e).0, Some(1094 | 1095)), "{kill} {target}: {e}");
        }
        let listed = format!("SELECT id FROM information_schema.processlist WHERE id = {target}");
        assert!(b.fetch_all(sqlx::AssertSqlSafe(listed)).await.unwrap().is_empty(), "nor is it listed");
    }
    let one: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&mut a).await.unwrap();
    assert_eq!(one, 1);
    assert!(other.simple_query("SELECT 1").await.is_ok());

    let mut clerk = open("clerk", "my_kill_a").await;
    let id: i64 = sqlx::query_scalar("SELECT CONNECTION_ID()").fetch_one(&mut clerk).await.unwrap();
    a.execute(sqlx::AssertSqlSafe(format!("KILL {id}"))).await.unwrap();
    let next = tokio::time::timeout(wait, sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(&mut clerk)).await;
    assert!(next.expect("an answer").is_err(), "its own database's is closed");
}

/// INSERT … SELECT over rows no table holds: a function, a VALUES list and a
/// recursive CTE, into a row and a column-only table. `'x' || g` is OR in
/// MySQL, which the engine reported as a missing column (1105); a missing
/// column is 1054.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_insert_select_over_computed_rows() {
    let s = start(MyAuth::Password);
    let pg = postgres(&s).await;
    pg.batch_execute("CREATE TABLE gs_row (a INT); CREATE TABLE gs_col (a INT) USING column_only; CREATE TABLE gs_text (a INT, b TEXT)")
        .await
        .unwrap();
    let mut c = mysql(&s).await;
    for table in ["gs_row", "gs_col"] {
        for (from, rows, sum) in [
            ("SELECT g FROM generate_series(1, 3) g", 3u64, 6i64),
            ("SELECT CAST(u AS SIGNED) FROM unnest(string_to_array('4,5', ',')) u", 2, 9),
            ("SELECT x FROM (VALUES ROW(1), ROW(2)) v(x)", 2, 3),
            ("WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 4) SELECT i FROM n", 4, 10),
        ] {
            let sql = format!("INSERT INTO {table} {from}");
            let done = c.execute(sqlx::AssertSqlSafe(sql.clone())).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(done.rows_affected(), rows, "{sql}");
            let got: i64 = pg.query_one(&format!("SELECT sum(a) FROM {table}"), &[]).await.unwrap().get(0);
            assert_eq!(got, sum, "{sql}");
            pg.batch_execute(&format!("DELETE FROM {table}")).await.unwrap();
        }
    }
    let e = c.execute("INSERT INTO gs_row SELECT nosuch FROM generate_series(1, 3) g").await.unwrap_err();
    assert_eq!(code(&e).0, Some(1054), "{e}");
    // sqlx sets PIPES_AS_CONCAT as it connects; MySQL's default has it off.
    c.execute("SET sql_mode = ''").await.unwrap();
    let e = c.execute("INSERT INTO gs_text SELECT g, 'x' || g FROM generate_series(1, 3) g").await.unwrap_err();
    assert_eq!(code(&e).0, Some(1064), "{e}");
    assert!(e.to_string().contains("CONCAT"), "{e}");
    c.execute("INSERT INTO gs_text SELECT g, CONCAT('x', g) FROM generate_series(1, 3) g").await.unwrap();
    c.execute("SET sql_mode = 'PIPES_AS_CONCAT'").await.unwrap();
    c.execute("INSERT INTO gs_text SELECT g, 'x' || g FROM generate_series(1, 3) g").await.unwrap();
    let n: i64 = pg.query_one("SELECT count(*) FROM gs_text WHERE b = 'x2'", &[]).await.unwrap().get(0);
    assert_eq!(n, 2);
}

/// An UPDATE and a DELETE behind a WITH answer a count and take MySQL's own
/// forms, as they do alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_with_in_front_of_a_write() {
    let s = start(MyAuth::Password);
    let pg = postgres(&s).await;
    pg.batch_execute("CREATE TABLE ww (id INT PRIMARY KEY, v INT); INSERT INTO ww VALUES (1, 1), (2, 2), (3, 3), (4, 4); \
         CREATE TABLE wo (id INT PRIMARY KEY, v INT); INSERT INTO wo VALUES (4, 100), (8, 100)").await.unwrap();
    let mut c = mysql(&s).await;
    for (sql, rows, sum) in [
        ("WITH n AS (SELECT 2 AS id) UPDATE ww JOIN n ON ww.id = n.id SET ww.v = 20", 1u64, 28i64),
        ("WITH n AS (SELECT 3 AS id) UPDATE n JOIN ww ON ww.id = n.id SET ww.v = 30", 1, 55),
        ("WITH n AS (SELECT 1 AS id) UPDATE ww SET v = v + 1 WHERE id > (SELECT id FROM n) ORDER BY id LIMIT 1", 1, 56),
        ("WITH n AS (SELECT 1 AS id) DELETE FROM ww WHERE id IN (SELECT id FROM n)", 1, 55),
        ("WITH n AS (SELECT 2 AS id) DELETE ww FROM ww JOIN n ON ww.id = n.id", 1, 34),
        ("INSERT INTO ww WITH n AS (SELECT 9 AS id) SELECT id, id FROM n", 1, 43),
    ] {
        let done = c.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(done.rows_affected(), rows, "{sql}");
        let got: i64 = pg.query_one("SELECT sum(v) FROM ww", &[]).await.unwrap().get(0);
        assert_eq!(got, sum, "{sql}");
    }
    // The table a CTE hides is not written, whatever names the CTE.
    for sql in [
        "WITH ww AS (SELECT 3 AS id) DELETE FROM ww",
        "WITH ww AS (SELECT 3 AS id) DELETE x FROM ww AS x WHERE x.id = 3",
        "WITH ww AS (SELECT 3 AS id, 0 AS v) UPDATE wo JOIN ww ON wo.id = ww.id SET ww.v = 5",
    ] {
        let e = c.execute(sql).await.unwrap_err();
        assert_eq!(code(&e).0, Some(1288), "{sql}: {e}");
    }
    // `b` alone is written over a LEFT JOIN, `a` of the same column never.
    let done = c.execute("UPDATE wo LEFT JOIN ww ON wo.id = ww.id SET ww.v = 5").await.unwrap();
    assert_eq!(done.rows_affected(), 1);
    let row = pg.query_one("SELECT (SELECT sum(v) FROM ww), (SELECT sum(v) FROM wo)", &[]).await.unwrap();
    assert_eq!((row.get::<_, i64>(0), row.get::<_, i64>(1)), (44, 200));
}

/// A key asked to be deferred is refused, not made without the clause; so is
/// SET CONSTRAINTS.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_deferred_keys_are_refused() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE dk (a INT, b INT)").await.unwrap();
    for sql in [
        "CREATE TABLE dk2 (a INT, CONSTRAINT u UNIQUE (a) DEFERRABLE INITIALLY DEFERRED)",
        "CREATE TABLE dk2 (a INT UNIQUE DEFERRABLE)",
        "ALTER TABLE dk ADD CONSTRAINT u UNIQUE (a) DEFERRABLE",
        "SET CONSTRAINTS ALL DEFERRED",
    ] {
        let e = c.execute(sqlx::raw_sql(sql)).await.unwrap_err();
        assert_eq!(code(&e).0, Some(1064), "{sql}: {e}");
    }
    assert!(!s.catalog.get("postgres").unwrap().table_names().iter().any(|t| t == "dk2"));
}

/// A recursive CTE ends after `cte_max_recursion_depth` iterations with
/// 3636, 1000 until the session sets it; a PostgreSQL client's does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_a_recursion_stops_at_its_depth() {
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    let pg = postgres(&s).await;
    let to = |n: u32| format!("WITH RECURSIVE c (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < {n}) SELECT i FROM c");
    c.execute("CREATE TABLE rec_row (a INT)").await.unwrap();
    let depth: i64 = sqlx::query_scalar("SELECT @@cte_max_recursion_depth").fetch_one(&mut c).await.unwrap();
    assert_eq!(depth, 1000);
    for (set, most) in [
        (None, 1000),
        (Some("SET SESSION cte_max_recursion_depth = 20"), 20),
        (Some("SET cte_max_recursion_depth = 1100"), 1100),
        (Some("SET cte_max_recursion_depth = DEFAULT"), 1000),
    ] {
        if let Some(set) = set {
            c.execute(set).await.unwrap_or_else(|e| panic!("{set}: {e}"));
        }
        let rows = c.fetch_all(sqlx::AssertSqlSafe(to(most))).await.unwrap_or_else(|e| panic!("{set:?}: {e}"));
        assert_eq!(rows.len(), most as usize, "{set:?}");
        let e = c.execute(sqlx::AssertSqlSafe(format!("INSERT INTO rec_row {}", to(most + 1)))).await.unwrap_err();
        assert_eq!(code(&e).0, Some(3636), "{set:?}: {e}");
        assert!(e.to_string().contains(&format!("aborted after {} iterations", most + 1)), "{e}");
    }
    let e = c.execute("SET cte_max_recursion_depth = 'deep'").await.unwrap_err();
    assert_eq!(code(&e).0, Some(1231), "{e}");
    let n: i64 = pg.query_one("SELECT count(*) FROM rec_row", &[]).await.unwrap().get(0);
    assert_eq!(n, 0, "a statement that was stopped wrote nothing");
    assert_eq!(pg.query(&to(1200), &[]).await.unwrap().len(), 1200);
}

/// UPDATE and DELETE over joined tables write the joined rows of the table
/// named, however the join is written; what cannot be is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_a_write_over_a_join_writes_the_joined_rows() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE jw_a (id BIGINT PRIMARY KEY, x BIGINT)").await.unwrap();
    c.execute("CREATE TABLE jw_b (id BIGINT PRIMARY KEY, y BIGINT, x BIGINT)").await.unwrap();
    c.execute("INSERT INTO jw_a VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6)").await.unwrap();
    c.execute("INSERT INTO jw_b VALUES (2, 2, 0), (3, 3, 0), (4, 4, 0), (5, 5, 0)").await.unwrap();
    for sql in [
        "UPDATE jw_a JOIN jw_b ON jw_a.id = jw_b.id SET jw_a.x = 9, jw_b.x = 9",
        "UPDATE jw_a STRAIGHT_JOIN jw_b ON jw_a.id = jw_b.id SET jw_a.x = 9",
        "UPDATE jw_a NATURAL JOIN jw_b SET jw_a.x = 9",
        "UPDATE jw_a, jw_b SET jw_a.x = 9 WHERE jw_a.id = jw_b.id",
    ] {
        let e = c.execute(sql).await.unwrap_err();
        assert_eq!(code(&e).0, Some(1235), "{sql}: {e}");
    }
    // The joined table's column, never the first one's of that name.
    c.execute("UPDATE jw_a JOIN jw_b ON jw_a.id = jw_b.id SET jw_b.x = 9 WHERE jw_a.x < 4").await.unwrap();
    let written: Vec<i64> = sqlx::query_scalar("SELECT x FROM jw_b ORDER BY id").fetch_all(&mut c).await.unwrap();
    assert_eq!(written, [9, 9, 0, 0]);
    let kept: Vec<i64> = sqlx::query_scalar("SELECT x FROM jw_a ORDER BY id").fetch_all(&mut c).await.unwrap();
    assert_eq!(kept, [1, 2, 3, 4, 5, 6]);
    for (sql, left) in [
        ("DELETE jw_a FROM jw_a LEFT JOIN jw_b ON jw_a.id = jw_b.id WHERE jw_b.id IS NULL AND jw_a.id > 1", vec![1i64, 2, 3, 4, 5]),
        ("DELETE jw_a FROM jw_a CROSS JOIN jw_b WHERE jw_a.id = jw_b.id AND jw_b.y = 5", vec![1, 2, 3, 4]),
        ("DELETE jw_a FROM jw_a JOIN jw_b USING (id) WHERE jw_b.y = 4", vec![1, 2, 3]),
        ("DELETE FROM jw_a USING jw_a JOIN jw_b ON jw_a.id = jw_b.id WHERE jw_b.y = 3", vec![1, 2]),
        ("DELETE jw_a FROM jw_a JOIN jw_b USING (id)", vec![1]),
    ] {
        assert_eq!(c.execute(sql).await.unwrap().rows_affected(), 1, "{sql}");
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM jw_a ORDER BY id").fetch_all(&mut c).await.unwrap();
        assert_eq!(ids, left, "{sql}");
    }
    // Prepared, with a parameter: by a key of two columns, and over a CROSS
    // JOIN.
    c.execute("CREATE TABLE jw_l (o BIGINT NOT NULL, n BIGINT NOT NULL, PRIMARY KEY (o, n))").await.unwrap();
    c.execute("INSERT INTO jw_l VALUES (2, 1), (2, 2), (3, 1), (4, 1), (9, 1)").await.unwrap();
    for (sql, y, left) in [
        ("DELETE l FROM jw_l l LEFT JOIN jw_b b ON l.o = b.id WHERE b.y = ? AND l.n = 1", 2i64, vec![22i64, 31, 41, 91]),
        ("DELETE l FROM jw_l l CROSS JOIN jw_b b WHERE l.o = b.id AND b.y = ?", 3, vec![22, 41, 91]),
        ("DELETE l FROM jw_l l LEFT JOIN jw_b b ON l.o = b.id WHERE b.id IS NULL AND l.n = ?", 1, vec![22, 41]),
    ] {
        assert_eq!(sqlx::query(sql).bind(y).execute(&mut c).await.unwrap().rows_affected(), 1, "{sql}");
        let rows: Vec<i64> = sqlx::query_scalar("SELECT o * 10 + n FROM jw_l ORDER BY o, n").fetch_all(&mut c).await.unwrap();
        assert_eq!(rows, left, "{sql}");
    }
    // Of two rows alike, the one the target's label names.
    c.execute("CREATE TABLE jw_c (id BIGINT PRIMARY KEY, x BIGINT)").await.unwrap();
    for (sql, left) in [
        ("DELETE jw_c FROM jw_c z JOIN jw_c ON z.x = jw_c.x AND z.id < jw_c.id", 1i64),
        ("DELETE z FROM jw_c z JOIN jw_c ON z.x = jw_c.x AND z.id > jw_c.id", 1),
        ("DELETE z FROM jw_c z JOIN jw_c ON z.x = jw_c.x AND z.id < jw_c.id", 2),
    ] {
        c.execute("DELETE FROM jw_c").await.unwrap();
        c.execute("INSERT INTO jw_c VALUES (1, 7), (2, 7)").await.unwrap();
        c.execute(sql).await.unwrap();
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM jw_c").fetch_all(&mut c).await.unwrap();
        assert_eq!(ids, [left], "{sql}");
    }
}

/// The rows and the values an UPDATE or a DELETE writes are MySQL's: LIMIT
/// under an alias, a LEFT JOIN with a subquery over the joined table, a SET
/// list from left to right, `sql_safe_updates`, a later server's comment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_a_write_takes_the_rows_mysql_takes() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut c = mysql(&s).await;
    c.execute("CREATE TABLE lw (id INT PRIMARY KEY, a INT, v INT)").await.unwrap();
    c.execute("INSERT INTO lw VALUES (1, 0, 0), (2, 1, 0), (3, 1, 0), (4, 1, 0)").await.unwrap();
    for (sql, count, values) in [
        ("UPDATE lw AS x SET x.v = 9 WHERE x.a = 1 ORDER BY x.id DESC LIMIT 1", 1, vec![0, 0, 0, 9]),
        ("UPDATE lw x SET v = 7 WHERE a = 1 AND v = 0 ORDER BY x.id DESC LIMIT 1", 1, vec![0, 0, 7, 9]),
        ("UPDATE lw AS x SET x.v = 8 WHERE x.a = 1 ORDER BY x.id LIMIT 2", 2, vec![0, 8, 8, 9]),
        ("DELETE FROM lw AS x ORDER BY x.id DESC LIMIT 1", 1, vec![0, 8, 8]),
        // A column assigned before is read as it was assigned.
        ("UPDATE lw SET a = a + 1, v = a WHERE id = 2", 1, vec![0, 2, 8]),
        ("UPDATE lw SET a = 2.6, v = a * 10 WHERE id = 3", 1, vec![0, 2, 30]),
        ("DELETE FROM lw WHERE id = 3 /*!99999 OR 1 = 1 */", 1, vec![0, 2]),
    ] {
        assert_eq!(c.execute(sql).await.unwrap().rows_affected(), count, "{sql}");
        let v: Vec<i32> = sqlx::query_scalar("SELECT v FROM lw ORDER BY id").fetch_all(&mut c).await.unwrap();
        assert_eq!(v, values, "{sql}");
    }
    let done = sqlx::query("UPDATE lw SET a = ?, v = a + 1 WHERE id = ?").bind(40).bind(1).execute(&mut c).await.unwrap();
    assert_eq!(done.rows_affected(), 1);
    let v: i32 = sqlx::query_scalar("SELECT v FROM lw WHERE id = 1").fetch_one(&mut c).await.unwrap();
    assert_eq!(v, 41);
    // A boolean column is one where a condition reads it, whatever it was given.
    c.execute("CREATE TABLE lwb (id INT PRIMARY KEY, a BOOLEAN, b BOOLEAN, n INT, label VARCHAR(9))").await.unwrap();
    c.execute("INSERT INTO lwb VALUES (1, 0, 0, 3, '')").await.unwrap();
    for (list, on) in [
        ("a = 1, label = IF(a, 'on', 'off')", true),
        ("a = NOT (n > 5), label = IF(a, 'on', 'off')", true),
        ("a = !(n < 5), label = IF(a, 'on', 'off')", false),
        ("a = (n > 1) AND (n < 3), label = IF(a, 'on', 'off')", false),
        ("a = 0, b = NOT a, label = IF(b, 'on', 'off')", true),
        ("a = 1, label = IF(a AND n BETWEEN 1 AND 5, 'on', 'off')", true),
        ("a = 1, label = IF(n BETWEEN 4 AND 5 AND a, 'on', 'off')", false),
        ("a = 1, b = a AND n BETWEEN 1 AND 5, label = IF(b, 'on', 'off')", true),
    ] {
        c.execute(sqlx::AssertSqlSafe(format!("UPDATE lwb SET {list} WHERE id = 1"))).await.unwrap();
        let label: String = sqlx::query_scalar("SELECT label FROM lwb WHERE id = 1").fetch_one(&mut c).await.unwrap();
        assert_eq!(label, if on { "on" } else { "off" }, "{list}");
    }
    // The row a key met is assigned so too.
    for (list, row) in [
        ("a = a + 1, v = a", (41, 41)),
        ("a = VALUES(a), v = a + 1", (5, 6)),
        ("a = 9, v = VALUES(a)", (9, 5)),
    ] {
        let sql = format!("INSERT INTO lw (id, a) VALUES (1, 5) ON DUPLICATE KEY UPDATE {list}");
        c.execute(sqlx::AssertSqlSafe(sql.clone())).await.unwrap();
        let got: (i32, i32) = sqlx::query_as("SELECT a, v FROM lw WHERE id = 1").fetch_one(&mut c).await.unwrap();
        assert_eq!(got, row, "{sql}");
    }

    c.execute("CREATE TABLE lj_a (id INT PRIMARY KEY, x INT)").await.unwrap();
    c.execute("CREATE TABLE lj_b (id INT PRIMARY KEY, aid INT, flag INT)").await.unwrap();
    c.execute("INSERT INTO lj_b VALUES (10, 1, 1), (11, 9, 1)").await.unwrap();
    for (rest, values) in [
        ("a.x = 1 WHERE EXISTS (SELECT 1 FROM lj_b b WHERE b.flag = 1)", [1, 1, 1]),
        ("a.x = 1 WHERE NOT EXISTS (SELECT 1 FROM lj_b b WHERE b.flag = 1)", [0, 0, 0]),
        ("a.x = 1 WHERE a.id < (SELECT MAX(b.aid) FROM lj_b b)", [1, 1, 1]),
        ("a.x = (SELECT MAX(b.id) FROM lj_b b)", [11, 11, 11]),
        ("a.x = 1 WHERE b.id IS NULL", [0, 1, 1]),
    ] {
        c.execute("DELETE FROM lj_a").await.unwrap();
        c.execute("INSERT INTO lj_a VALUES (1, 0), (2, 0), (3, 0)").await.unwrap();
        let sql = format!("UPDATE lj_a a LEFT JOIN lj_b b ON a.id = b.aid SET {rest}");
        c.execute(sqlx::AssertSqlSafe(sql)).await.unwrap_or_else(|e| panic!("{rest}: {e}"));
        let x: Vec<i32> = sqlx::query_scalar("SELECT x FROM lj_a ORDER BY id").fetch_all(&mut c).await.unwrap();
        assert_eq!(x, values, "{rest}");
    }
    // A table without a key, over a list with a comma.
    c.execute("CREATE TABLE lj_h (id INT)").await.unwrap();
    c.execute("INSERT INTO lj_h VALUES (1), (2)").await.unwrap();
    let done = c.execute("DELETE h FROM lj_h h JOIN lj_a a, lj_b b WHERE h.id = a.id AND a.id = b.aid").await.unwrap();
    assert_eq!(done.rows_affected(), 1);
    let e = c.execute("DELETE lj_h FROM lj_h h JOIN lj_a a ON h.id = a.id").await.unwrap_err();
    assert_eq!(code(&e).0, Some(1109), "{e}");

    // Prepared before the setting too.
    let all = "UPDATE lj_a SET x = ?";
    sqlx::query(all).bind(3).execute(&mut c).await.unwrap();
    c.execute("SET sql_safe_updates = 1").await.unwrap();
    let e = sqlx::query(all).bind(4).execute(&mut c).await.unwrap_err();
    assert_eq!(code(&e).0, Some(1175), "{e}");
    for sql in ["UPDATE lj_a SET x = 4", "DELETE FROM lj_a WHERE x = 3"] {
        let e = c.execute(sql).await.unwrap_err();
        assert_eq!(code(&e).0, Some(1175), "{sql}: {e}");
    }
    c.execute("UPDATE lj_a SET x = 5 WHERE id = 1").await.unwrap();
    c.execute("UPDATE lj_a SET x = 6 WHERE x = 3 ORDER BY id LIMIT 1").await.unwrap();
    c.execute("SET sql_safe_updates = 0").await.unwrap();
    sqlx::query("UPDATE lj_a SET x = x + ?").bind(1).execute(&mut c).await.unwrap();
    let x: Vec<i32> = sqlx::query_scalar("SELECT x FROM lj_a ORDER BY id").fetch_all(&mut c).await.unwrap();
    assert_eq!(x, [6, 7, 4]);
}

/// A procedure is its maker's to drop: another login's DROP and CREATE put a
/// body of its own under the name, which ran with the rights of who called it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_procedures_have_an_owner() {
    use sqlx::Executor;
    let s = start(MyAuth::Password);
    let mut root = mysql(&s).await;
    for user in ["maker", "other"] {
        root.execute(sqlx::AssertSqlSafe(format!("CREATE USER '{user}'@'%' IDENTIFIED BY 'pw1234'"))).await.unwrap();
    }
    let login = |user: &str| format!("mysql://{user}:pw1234@127.0.0.1:{}/postgres?ssl-mode=required", s.mysql_port);
    let mut maker = sqlx::MySqlConnection::connect(&login("maker")).await.unwrap();
    let mut other = sqlx::MySqlConnection::connect(&login("other")).await.unwrap();
    postgres(&s).await.batch_execute("GRANT CREATE ON SCHEMA public TO maker, other").await.unwrap();
    root.execute("CREATE PROCEDURE monthly() SELECT 1 AS n").await.unwrap();
    maker.execute("CREATE PROCEDURE mine() SELECT 2 AS n").await.unwrap();
    for sql in ["DROP PROCEDURE monthly", "DROP PROCEDURE IF EXISTS monthly", "DROP PROCEDURE mine"] {
        let e = other.execute(sql).await.unwrap_err();
        assert_eq!(code(&e).0, Some(1142), "{sql}: {e}");
    }
    assert!(maker.execute("DROP PROCEDURE monthly").await.is_err());
    other.execute("CALL mine()").await.unwrap();
    // Its own, and again under the name.
    maker.execute("DROP PROCEDURE mine").await.unwrap();
    other.execute("CREATE PROCEDURE mine() SELECT 3 AS n").await.unwrap();
    assert!(maker.execute("DROP PROCEDURE mine").await.is_err());
    other.execute("DROP PROCEDURE IF EXISTS nothere").await.unwrap();
    root.execute("DROP PROCEDURE mine").await.unwrap();
    // So are the names and the ON UPDATE columns of a table, whoever's table
    // was the first to have some.
    root.execute("CREATE TABLE Kept (Id INT, Up TIMESTAMP NULL ON UPDATE CURRENT_TIMESTAMP)").await.unwrap();
    maker.execute("CREATE TABLE Own2 (Id INT, Up TIMESTAMP NULL ON UPDATE CURRENT_TIMESTAMP)").await.unwrap();
    maker.execute("RENAME TABLE Own2 TO Own3").await.unwrap();
    maker.execute("DROP TABLE Own3").await.unwrap();
    // Another's IF NOT EXISTS makes nothing and records nothing: its column
    // would be written by every UPDATE of the owner's.
    maker.execute("CREATE TABLE `own 4` (id INT, v INT)").await.unwrap();
    maker.execute("INSERT INTO `own 4` VALUES (1, 1)").await.unwrap();
    other.execute("CREATE TABLE IF NOT EXISTS `own 4` (id INT, up TIMESTAMP NULL ON UPDATE CURRENT_TIMESTAMP)").await.unwrap();
    maker.execute("UPDATE `own 4` SET v = 2").await.unwrap();
    // CREATE on the schema is asked for, as of a function.
    postgres(&s).await.batch_execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC, other").await.unwrap();
    assert!(other.execute("CREATE PROCEDURE late() SELECT 4 AS n").await.is_err());
}

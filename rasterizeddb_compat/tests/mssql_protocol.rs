//! The SQL Server protocol, driven by tiberius: TLS inside PRELOGIN, SQL
//! Server authentication, batches, sp_executesql with typed parameters,
//! IDENTITY and SCOPE_IDENTITY, error numbers, nested transactions, the unix
//! socket, and the same rows seen over PostgreSQL.

use rasterizeddb_core::{
    core::database::catalog::DatabaseCatalog,
    mssql::{MsAuth, MsConfig, MsSocket, MsTls},
    pgwire::{AuthConfig, ConnectionLimits, TlsConfig, TlsMode, start_pgwire_on_listener},
};
use rclite::Arc;
use tiberius::{AuthMethod, Client, Config, EncryptionLevel};
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

const PASSWORD: &str = "Tds-Pass#1";

struct Servers {
    port: u16,
    pg_port: u16,
    catalog: Arc<DatabaseCatalog>,
    socket: std::path::PathBuf,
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
        let _ = std::fs::remove_file(&self.socket);
    }
}

fn start() -> Servers {
    start_with(false)
}

/// A server whose text columns are case-insensitive by default
/// (`MsConfig::case_insensitive`, `--mssql-collation ci`).
fn start_with(case_insensitive: bool) -> Servers {
    start_config(case_insensitive, 2601)
}

/// [`start_with`], a duplicate in a unique index reported as
/// `unique_index_error` (`--mssql-unique-index-error`).
fn start_config(case_insensitive: bool, unique_index_error: i32) -> Servers {
    start_at(case_insensitive, unique_index_error, None)
}

/// [`start_config`], the databases kept in `root` (on disk) when given: a
/// partitioned table is not made in memory.
fn start_at(case_insensitive: bool, unique_index_error: i32, root: Option<std::path::PathBuf>) -> Servers {
    let _ = env_logger::builder().is_test(true).try_init();
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    // A socket path must fit sun_path: kept short, under /tmp.
    let socket = std::path::PathBuf::from(format!(
        "/tmp/rdb_tds_{}_{}.sock",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let socket_path = socket.clone();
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
                let catalog: Arc<DatabaseCatalog> =
                    DatabaseCatalog::open(root.as_deref().and_then(|p| p.to_str()), "postgres").await.unwrap();
                let config = MsConfig {
                    tcp: Some(("127.0.0.1".into(), 0)),
                    // No unix socket where the platform has none: `bind` refuses one
                    // there, and only `tiberius_socket_and_refusals` (unix only) uses it.
                    socket: cfg!(unix).then(|| MsSocket { path: socket_path, mode: 0o600, group: None, auth: None }),
                    auth: MsAuth::Password,
                    tls: MsTls::Prefer,
                    cert_path: None,
                    key_path: None,
                    bootstrap_user: "rasterized".into(),
                    bootstrap_password: Some(PASSWORD.into()),
                    limits: ConnectionLimits::default(),
                    // Most tests pin the byte-compared answers they were
                    // written against; `start_with(true)` is SQL Server's
                    // case-insensitive default.
                    case_insensitive,
                    unique_index_error,
                    guid_order: case_insensitive,
                };
                let listener = rasterizeddb_core::mssql::bind(config).await.unwrap();
                let port = listener.local_addr().unwrap().port();
                let server = rasterizeddb_core::mssql::serve(listener, catalog.clone()).await.unwrap();
                let pg = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let pg_port = pg.local_addr().unwrap().port();
                ports_tx.send((port, pg_port, catalog.clone())).unwrap();
                let auth = AuthConfig {
                    method: rasterizeddb_core::auth::AuthMethod::ScramSha256,
                    bootstrap_user: "rasterized".into(),
                    bootstrap_password: Some(PASSWORD.into()),
                };
                let tls = TlsConfig { mode: TlsMode::Disable, cert_path: None, key_path: None };
                tokio::select! {
                    _ = start_pgwire_on_listener(catalog, pg, tls, auth, ConnectionLimits::default()) => {}
                    _ = shutdown_rx => {}
                }
                server.drain(std::time::Duration::from_secs(2)).await;
            });
            rt.shutdown_timeout(std::time::Duration::from_secs(2));
        })
        .unwrap();
    let (port, pg_port, catalog) = ports_rx.recv().unwrap();
    Servers {
        port,
        pg_port,
        catalog,
        socket,
        shutdown: Some(shutdown_tx),
        handle: Some(handle),
    }
}

fn config(s: &Servers, password: &str, encryption: EncryptionLevel) -> Config {
    let mut c = Config::new();
    c.host("127.0.0.1");
    c.port(s.port);
    c.authentication(AuthMethod::sql_server("rasterized", password));
    c.encryption(encryption);
    c.trust_cert();
    c.database("postgres");
    c
}

async fn connect(s: &Servers) -> Client<Compat<tokio::net::TcpStream>> {
    connect_to(s, "postgres").await
}

async fn connect_to(s: &Servers, database: &str) -> Client<Compat<tokio::net::TcpStream>> {
    let mut c = config(s, PASSWORD, EncryptionLevel::Required);
    c.database(database);
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", s.port))
        .await
        .unwrap();
    tcp.set_nodelay(true).unwrap();
    Client::connect(c, tcp.compat_write())
        .await
        .expect("tds connect")
}

fn number(e: &tiberius::error::Error) -> Option<u32> {
    match e {
        tiberius::error::Error::Server(t) => Some(t.code()),
        _ => None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_end_to_end() {
    let s = start();
    let mut c = connect(&s).await;

    let row = c
        .simple_query("SELECT @@VERSION")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap();
    assert!(row.get::<&str, _>(0).unwrap().contains("RasterizedDB"));

    c.simple_query(
        "IF OBJECT_ID(N'dbo.Items') IS NULL
         CREATE TABLE [dbo].[Items] (
            [Id] int IDENTITY(1,1) NOT NULL,
            [Name] nvarchar(50) NOT NULL,
            [Price] decimal(10,2) NULL,
            [Seen] datetime2 NULL,
            [Ok] bit NOT NULL DEFAULT ((1)),
            [Data] varbinary(max) NULL,
            CONSTRAINT [PK_Items] PRIMARY KEY CLUSTERED ([Id] ASC),
            CONSTRAINT [UQ_Items_Name] UNIQUE ([Name])
         )",
    )
    .await
    .unwrap()
    .into_results()
    .await
    .unwrap();

    // sp_executesql with typed parameters, and SCOPE_IDENTITY.
    let seen = chrono::NaiveDate::from_ymd_opt(2024, 5, 6)
        .unwrap()
        .and_hms_micro_opt(7, 8, 9, 123456)
        .unwrap();
    let price = rust_decimal::Decimal::new(1999, 2);
    let id: i32 = c
        .query(
            "INSERT INTO Items (Name, Price, Seen, Data) VALUES (@P1, @P2, @P3, @P4); SELECT CAST(SCOPE_IDENTITY() AS int)",
            &[&"widget", &price, &seen, &vec![0u8, 1, 255]],
        )
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap()
        .last()
        .unwrap()[0]
        .get::<i32, _>(0)
        .unwrap();
    assert_eq!(id, 1);

    let row = c
        .query(
            "SELECT Id, Name, Price, Seen, Ok, Data FROM Items WHERE Id = @P1",
            &[&id],
        )
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.get::<i32, _>("Id"), Some(1));
    assert_eq!(row.get::<&str, _>("Name"), Some("widget"));
    assert_eq!(row.get::<rust_decimal::Decimal, _>("Price"), Some(price));
    assert_eq!(row.get::<chrono::NaiveDateTime, _>("Seen"), Some(seen));
    assert_eq!(row.get::<bool, _>("Ok"), Some(true));
    assert_eq!(row.get::<&[u8], _>("Data"), Some(&[0u8, 1, 255][..]));

    // Rows affected, and errors by SQL Server's numbers.
    let r = c
        .execute(
            "INSERT INTO Items (Name) VALUES (@P1), (@P2)",
            &[&"a", &"b"],
        )
        .await
        .unwrap();
    assert_eq!(r.total(), 2);
    let e = c
        .execute("INSERT INTO Items (Name) VALUES (@P1)", &[&"a"])
        .await
        .unwrap_err();
    assert_eq!(number(&e), Some(2627), "{e}");
    let e = c.simple_query("SELECT Nope FROM Items").await.unwrap_err();
    assert_eq!(number(&e), Some(207), "{e}");
    let e = c
        .simple_query("SELECT Nope AS [N] FROM Items")
        .await
        .unwrap_err();
    assert_eq!(number(&e), Some(207), "{e}");
    let e = c.simple_query("SELECT * FROM Missing").await.unwrap_err();
    assert_eq!(number(&e), Some(208), "{e}");

    // An optional filter, with the parameter NULL and not.
    for (p, want) in [(None, 3), (Some("a"), 1)] {
        let n = c
            .query(
                "SELECT COUNT(*) FROM Items WHERE @P1 IS NULL OR Name = @P1",
                &[&p],
            )
            .await
            .unwrap()
            .into_row()
            .await
            .unwrap()
            .unwrap()
            .get::<i32, _>(0);
        assert_eq!(n, Some(want), "{p:?}");
    }
    let n = c
        .simple_query("DECLARE @n nvarchar(10) = NULL; SELECT COUNT(*) FROM Items WHERE @n IS NOT NULL AND Name = @n")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap()
        .get::<i32, _>(0);
    assert_eq!(n, Some(0));

    // Nested transactions: only the outer COMMIT commits; a failed
    // statement inside fails alone.
    c.simple_query("BEGIN TRAN")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    c.simple_query("BEGIN TRAN")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    let n = c
        .simple_query("SELECT @@TRANCOUNT")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap()
        .get::<i32, _>(0);
    assert_eq!(n, Some(2));
    c.execute("INSERT INTO Items (Name) VALUES (@P1)", &[&"t1"])
        .await
        .unwrap();
    assert!(
        c.execute("INSERT INTO Items (Name) VALUES (@P1)", &[&"a"])
            .await
            .is_err()
    );
    c.simple_query("COMMIT")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    c.simple_query("COMMIT")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    let n = c
        .simple_query("SELECT COUNT(*) FROM Items WHERE Name = N't1'")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap()
        .get::<i32, _>(0);
    assert_eq!(n, Some(1));
    c.simple_query("BEGIN TRAN; DELETE FROM Items; ROLLBACK")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    let n = c
        .simple_query("SELECT COUNT(*) FROM Items")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap()
        .get::<i32, _>(0);
    assert_eq!(n, Some(4));

    // TOP, OFFSET/FETCH, + as concatenation, OUTPUT.
    let rows = c
        .simple_query("SELECT TOP (2) N'<' + Name + N'>' AS x FROM Items ORDER BY Id")
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    let names: Vec<&str> = rows.iter().map(|r| r.get::<&str, _>(0).unwrap()).collect();
    assert_eq!(names, vec!["<widget>", "<a>"]);
    let rows = c
        .simple_query("SELECT Name FROM Items ORDER BY Id OFFSET 1 ROWS FETCH NEXT 2 ROWS ONLY")
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    let out = c
        .query(
            "INSERT INTO Items (Name) OUTPUT INSERTED.Id VALUES (@P1)",
            &[&"out"],
        )
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap()
        .get::<i32, _>(0)
        .unwrap();
    assert!(out > 4);

    // The same rows over PostgreSQL.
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
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_socket_and_refusals() {
    let s = start();
    // The unix socket: no TLS there, and the same login.
    let unix = tokio::net::UnixStream::connect(&s.socket).await.unwrap();
    let mut c = Client::connect(
        config(&s, PASSWORD, EncryptionLevel::NotSupported),
        unix.compat_write(),
    )
    .await
    .expect("socket connect");
    let v = c
        .simple_query("SELECT 40 + 2")
        .await
        .unwrap()
        .into_row()
        .await
        .unwrap()
        .unwrap()
        .get::<i32, _>(0);
    assert_eq!(v, Some(42));

    // A wrong password is 18456.
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", s.port))
        .await
        .unwrap();
    let e = Client::connect(
        config(&s, "wrong", EncryptionLevel::Required),
        tcp.compat_write(),
    )
    .await
    .err()
    .expect("a wrong password is refused");
    assert_eq!(number(&e), Some(18456), "{e}");
}

async fn batch(
    c: &mut Client<Compat<tokio::net::TcpStream>>,
    sql: &str,
) -> Result<Vec<Vec<tiberius::Row>>, tiberius::error::Error> {
    c.simple_query(sql).await?.into_results().await
}

/// Stored procedures (parameters, defaults, OUTPUT, RETURN, nesting, their
/// own #tables), table variables and cursors: kept by the front end, since
/// the engine has none of them.
#[tokio::test(flavor = "multi_thread")]
async fn tiberius_procedures_cursors_table_variables() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE Nums (N int PRIMARY KEY, Label nvarchar(20))",
    )
    .await
    .unwrap();
    batch(
        &mut c,
        "INSERT INTO Nums VALUES (1, N'one'), (2, N'two'), (3, N'three')",
    )
    .await
    .unwrap();

    batch(
        &mut c,
        "CREATE PROCEDURE dbo.CountAbove @min int = 0, @total int OUTPUT AS
         BEGIN
           SET NOCOUNT ON;
           SELECT @total = COUNT(*) FROM Nums WHERE N > @min;
           SELECT Label FROM Nums WHERE N > @min ORDER BY N;
           RETURN 7
         END",
    )
    .await
    .unwrap();
    let r = batch(
        &mut c,
        "DECLARE @t int, @rc int; EXEC @rc = CountAbove @min = 1, @total = @t OUTPUT; SELECT @t AS total, @rc AS rc",
    )
    .await
    .unwrap();
    let labels: Vec<&str> = r[0]
        .iter()
        .map(|row| row.get::<&str, _>(0).unwrap())
        .collect();
    assert_eq!(labels, ["two", "three"]);
    assert_eq!(r[1][0].get::<i32, _>("total"), Some(2));
    assert_eq!(r[1][0].get::<i32, _>("rc"), Some(7));
    // The default, positionally.
    let r = batch(
        &mut c,
        "DECLARE @t int; EXEC CountAbove DEFAULT, @t OUTPUT; SELECT @t",
    )
    .await
    .unwrap();
    assert_eq!(r.last().unwrap()[0].get::<i32, _>(0), Some(3));
    // Errors by SQL Server's numbers.
    let e = batch(&mut c, "EXEC CountAbove").await.unwrap_err();
    assert_eq!(number(&e), Some(201), "{e}");
    let e = batch(&mut c, "EXEC NoSuchProc").await.unwrap_err();
    assert_eq!(number(&e), Some(2812), "{e}");
    let e = batch(&mut c, "CREATE PROCEDURE CountAbove AS SELECT 1")
        .await
        .unwrap_err();
    assert_eq!(number(&e), Some(2714), "{e}");
    let e = batch(&mut c, "DECLARE @t int; EXEC CountAbove 1, @t OUTPUT, 5")
        .await
        .unwrap_err();
    assert_eq!(number(&e), Some(8144), "{e}");
    // The catalogue sees it.
    let r = batch(
        &mut c,
        "SELECT CASE WHEN OBJECT_ID(N'dbo.CountAbove', N'P') IS NOT NULL THEN 1 ELSE 0 END AS p,
                CASE WHEN OBJECT_ID(N'dbo.CountAbove', N'U') IS NULL THEN 1 ELSE 0 END AS u;
         SELECT COUNT(*) AS n FROM sys.procedures WHERE name = N'CountAbove'",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<i32, _>("p"), Some(1));
    assert_eq!(r[0][0].get::<i32, _>("u"), Some(1));
    assert_eq!(r[1][0].get::<i32, _>("n"), Some(1));
    // CREATE OR ALTER replaces it; DROP removes it.
    batch(
        &mut c,
        "CREATE OR ALTER PROCEDURE CountAbove @min int = 0, @total int OUTPUT AS SET @total = 99",
    )
    .await
    .unwrap();
    let r = batch(
        &mut c,
        "DECLARE @t int; EXEC CountAbove @total = @t OUTPUT; SELECT @t",
    )
    .await
    .unwrap();
    assert_eq!(r.last().unwrap()[0].get::<i32, _>(0), Some(99));
    batch(&mut c, "DROP PROCEDURE CountAbove").await.unwrap();
    let e = batch(&mut c, "EXEC CountAbove").await.unwrap_err();
    assert_eq!(number(&e), Some(2812), "{e}");
    batch(&mut c, "DROP PROCEDURE IF EXISTS CountAbove")
        .await
        .unwrap();
    let e = batch(&mut c, "DROP PROCEDURE CountAbove")
        .await
        .unwrap_err();
    assert_eq!(number(&e), Some(3701), "{e}");

    // A #table made in a procedure goes when it returns: a second call
    // makes it again.
    batch(
        &mut c,
        "CREATE PROCEDURE Fill AS BEGIN
           CREATE TABLE #work (n int);
           INSERT INTO #work SELECT N FROM Nums;
           SELECT COUNT(*) AS c FROM #work
         END",
    )
    .await
    .unwrap();
    for _ in 0..2 {
        let r = batch(&mut c, "EXEC Fill").await.unwrap();
        assert_eq!(r.last().unwrap()[0].get::<i32, _>("c"), Some(3));
    }
    // Nesting stops at 32.
    batch(
        &mut c,
        "CREATE PROCEDURE Deep @n int AS BEGIN DECLARE @m int = @n - 1; IF @n > 0 EXEC Deep @m END",
    )
    .await
    .unwrap();
    batch(&mut c, "EXEC Deep 10").await.unwrap();
    let e = batch(&mut c, "EXEC Deep 40").await.unwrap_err();
    assert_eq!(number(&e), Some(217), "{e}");

    // Table variables: declared once per scope, gone after the batch.
    let r = batch(
        &mut c,
        "DECLARE @t TABLE (id int, name nvarchar(10));
         DECLARE @i int = 0;
         WHILE @i < 2 BEGIN
           DECLARE @again TABLE (x int);
           INSERT INTO @again VALUES (@i);
           SET @i = @i + 1
         END
         INSERT INTO @t VALUES (1, N'a'), (2, N'b');
         UPDATE @t SET name = N'B' WHERE id = 2;
         SELECT t.name FROM @t AS t ORDER BY t.id;
         SELECT COUNT(*) AS c FROM @again",
    )
    .await
    .unwrap();
    let names: Vec<&str> = r[0]
        .iter()
        .map(|row| row.get::<&str, _>(0).unwrap())
        .collect();
    assert_eq!(names, ["a", "B"]);
    assert_eq!(r[1][0].get::<i32, _>("c"), Some(2));
    assert!(batch(&mut c, "SELECT * FROM @t").await.is_err());

    // A cursor loop, and a scrollable cursor read without INTO.
    let r = batch(
        &mut c,
        "DECLARE @n int, @sum int = 0;
         DECLARE c CURSOR LOCAL FAST_FORWARD FOR SELECT N FROM Nums ORDER BY N;
         OPEN c;
         FETCH NEXT FROM c INTO @n;
         WHILE @@FETCH_STATUS = 0
         BEGIN
           SET @sum = @sum + @n;
           FETCH NEXT FROM c INTO @n;
         END
         CLOSE c;
         DEALLOCATE c;
         SELECT @sum AS s",
    )
    .await
    .unwrap();
    assert_eq!(r.last().unwrap()[0].get::<i32, _>("s"), Some(6));
    let r = batch(
        &mut c,
        "DECLARE s SCROLL CURSOR FOR SELECT N, Label FROM Nums ORDER BY N;
         OPEN s;
         FETCH LAST FROM s;
         FETCH ABSOLUTE 1 FROM s;
         CLOSE s;
         DEALLOCATE s",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<i32, _>(0), Some(3));
    assert_eq!(r[1][0].get::<&str, _>(1), Some("one"));
    let e = batch(
        &mut c,
        "DECLARE f CURSOR FOR SELECT N FROM Nums; OPEN f; FETCH LAST FROM f",
    )
    .await
    .unwrap_err();
    assert_eq!(number(&e), Some(16911), "{e}");
    let e = batch(&mut c, "OPEN nothere").await.unwrap_err();
    assert_eq!(number(&e), Some(16916), "{e}");

    // A batch's #table lasts for the connection, and only it sees it.
    batch(
        &mut c,
        "CREATE TABLE #keep (a int); INSERT INTO #keep VALUES (1), (2)",
    )
    .await
    .unwrap();
    batch(&mut c, "SELECT N INTO #copy FROM Nums WHERE N > 1")
        .await
        .unwrap();
    let r = batch(
        &mut c,
        "SELECT COUNT(*) AS k FROM #keep; SELECT COUNT(*) AS c FROM #copy",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<i32, _>("k"), Some(2));
    assert_eq!(r[1][0].get::<i32, _>("c"), Some(2));
    let mut other = connect(&s).await;
    let e = batch(&mut other, "SELECT * FROM #keep").await.unwrap_err();
    assert_eq!(number(&e), Some(208), "{e}");
    batch(
        &mut other,
        "CREATE TABLE #keep (b nvarchar(5)); INSERT INTO #keep VALUES (N'x')",
    )
    .await
    .unwrap();
    let r = batch(&mut other, "SELECT b FROM #keep").await.unwrap();
    assert_eq!(r[0][0].get::<&str, _>(0), Some("x"));
    let r = batch(
        &mut c,
        "IF OBJECT_ID('tempdb..#keep') IS NOT NULL DROP TABLE #keep;
         SELECT CASE WHEN OBJECT_ID('tempdb..#keep') IS NULL THEN 1 ELSE 0 END AS gone",
    )
    .await
    .unwrap();
    assert_eq!(r.last().unwrap()[0].get::<i32, _>("gone"), Some(1));
}

/// A general MERGE: run as its parts, atomically, as SQL Server would.
#[tokio::test(flavor = "multi_thread")]
async fn tiberius_merge() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE Stock (Id int PRIMARY KEY, Qty int, Note nvarchar(10))",
    )
    .await
    .unwrap();
    batch(
        &mut c,
        "INSERT INTO Stock VALUES (1, 10, N'a'), (2, 20, N'b'), (3, 30, N'c'), (4, 40, N'd')",
    )
    .await
    .unwrap();
    // 1: updated; 2: deleted (Qty 0); 3: untouched by source → deleted by
    // BY SOURCE only when Qty > 25; 4: not in source, Qty 40 → deleted;
    // 5: inserted.
    let r = batch(
        &mut c,
        "MERGE INTO dbo.Stock WITH (HOLDLOCK) AS t
         USING (VALUES (1, 5), (2, 0), (5, 7)) AS s (Id, Qty) ON t.Id = s.Id
         WHEN MATCHED AND s.Qty = 0 THEN DELETE
         WHEN MATCHED THEN UPDATE SET Qty = t.Qty + s.Qty, Note = CASE WHEN s.Qty > 3 THEN N'big' ELSE N'small' END
         WHEN NOT MATCHED BY TARGET THEN INSERT (Id, Qty, Note) VALUES (s.Id, s.Qty, N'new')
         WHEN NOT MATCHED BY SOURCE AND t.Qty > 35 THEN DELETE
         WHEN NOT MATCHED BY SOURCE THEN UPDATE SET Note = N'kept';
         SELECT @@ROWCOUNT AS n;
         SELECT Id, Qty, Note FROM Stock ORDER BY Id",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<i32, _>("n"), Some(5));
    let rows: Vec<(i32, i32, String)> = r[1]
        .iter()
        .map(|row| {
            (
                row.get(0).unwrap(),
                row.get(1).unwrap(),
                row.get::<&str, _>(2).unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            (1, 15, "big".to_string()),
            (3, 30, "kept".to_string()),
            (5, 7, "new".to_string())
        ]
    );
    // From a table, with parameters.
    batch(&mut c, "CREATE TABLE Incoming (Id int, Qty int)")
        .await
        .unwrap();
    batch(&mut c, "INSERT INTO Incoming VALUES (3, 1), (6, 2)")
        .await
        .unwrap();
    let n = c
        .execute(
            "MERGE Stock AS t USING Incoming AS s ON t.Id = s.Id
             WHEN MATCHED THEN UPDATE SET Qty = s.Qty * @P1
             WHEN NOT MATCHED THEN INSERT (Id, Qty, Note) VALUES (s.Id, s.Qty * @P1, @P2);",
            &[&100i32, &"param"],
        )
        .await
        .unwrap();
    assert_eq!(n.total(), 2);
    let r = batch(
        &mut c,
        "SELECT Qty, Note FROM Stock WHERE Id IN (3, 6) ORDER BY Id",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<i32, _>(0), Some(100));
    assert_eq!(r[0][1].get::<i32, _>(0), Some(200));
    assert_eq!(r[0][1].get::<&str, _>(1), Some("param"));
    // A target row matched twice is an error, and nothing changes.
    let e = batch(
        &mut c,
        "MERGE Stock AS t USING (VALUES (1, 1), (1, 2)) AS s (Id, Qty) ON t.Id = s.Id
         WHEN MATCHED THEN UPDATE SET Qty = s.Qty
         WHEN NOT MATCHED THEN INSERT (Id, Qty) VALUES (s.Id + 100, s.Qty);",
    )
    .await
    .unwrap_err();
    assert_eq!(number(&e), Some(8672), "{e}");
    let r = batch(
        &mut c,
        "SELECT Qty FROM Stock WHERE Id = 1; SELECT COUNT(*) FROM Stock WHERE Id > 100",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<i32, _>(0), Some(15));
    assert_eq!(r[1][0].get::<i32, _>(0), Some(0));
    // Inside a transaction that is rolled back.
    batch(
        &mut c,
        "BEGIN TRAN;
         MERGE Stock AS t USING (VALUES (1, 99)) AS s (Id, Qty) ON t.Id = s.Id WHEN MATCHED THEN UPDATE SET Qty = s.Qty;
         ROLLBACK",
    )
    .await
    .unwrap();
    let r = batch(&mut c, "SELECT Qty FROM Stock WHERE Id = 1")
        .await
        .unwrap();
    assert_eq!(r[0][0].get::<i32, _>(0), Some(15));
}

/// FOR JSON PATH/AUTO, FOR XML PATH (and the STUFF(… FOR XML PATH('')) way
/// of joining strings), and T-SQL inside subqueries (TOP).
#[tokio::test(flavor = "multi_thread")]
async fn tiberius_for_json_and_xml() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE Authors (Id int PRIMARY KEY, Name nvarchar(40), Born int)",
    )
    .await
    .unwrap();
    batch(
        &mut c,
        "CREATE TABLE Books (Id int PRIMARY KEY, AuthorId int, Title nvarchar(60))",
    )
    .await
    .unwrap();
    batch(
        &mut c,
        "INSERT INTO Authors VALUES (1, N'Ann \"A\" <x>', 1970), (2, N'Bo', NULL)",
    )
    .await
    .unwrap();
    batch(
        &mut c,
        "INSERT INTO Books VALUES (10, 1, N'First'), (11, 1, N'Second'), (12, 2, N'Third')",
    )
    .await
    .unwrap();

    let json = |r: &Vec<Vec<tiberius::Row>>| r[0][0].get::<&str, _>(0).unwrap().to_string();
    // Compact, in column order, NULLs left out, nested by dotted names.
    let r = batch(&mut c, "SELECT Id, Name AS [person.name], Born AS [person.born] FROM Authors ORDER BY Id FOR JSON PATH").await.unwrap();
    assert_eq!(
        json(&r),
        r#"[{"Id":1,"person":{"name":"Ann \"A\" <x>","born":1970}},{"Id":2,"person":{"name":"Bo"}}]"#
    );
    let r = batch(&mut c, "SELECT Id, Born FROM Authors WHERE Id = 2 FOR JSON PATH, INCLUDE_NULL_VALUES, WITHOUT_ARRAY_WRAPPER").await.unwrap();
    assert_eq!(json(&r), r#"{"Id":2,"Born":null}"#);
    let r = batch(
        &mut c,
        "SELECT Id FROM Authors ORDER BY Id DESC FOR JSON AUTO, ROOT('authors')",
    )
    .await
    .unwrap();
    assert_eq!(json(&r), r#"{"authors":[{"Id":2},{"Id":1}]}"#);
    // A nested FOR JSON is JSON, not a string; aggregates go through a
    // derived table.
    let r = batch(
        &mut c,
        "SELECT a.Name AS name,
                (SELECT b.Title AS title FROM Books b WHERE b.AuthorId = a.Id ORDER BY b.Id FOR JSON PATH) AS books
         FROM Authors a ORDER BY a.Id FOR JSON PATH",
    )
    .await
    .unwrap();
    assert_eq!(
        json(&r),
        r#"[{"name":"Ann \"A\" <x>","books":[{"title":"First"},{"title":"Second"}]},{"name":"Bo","books":[{"title":"Third"}]}]"#
    );
    let r = batch(&mut c, "SELECT AuthorId AS a, COUNT(*) AS n FROM Books GROUP BY AuthorId ORDER BY AuthorId FOR JSON PATH").await.unwrap();
    assert_eq!(json(&r), r#"[{"a":1,"n":2},{"a":2,"n":1}]"#);
    // No rows: no rows at the top, NULL in a subquery.
    let r = batch(&mut c, "SELECT Id FROM Authors WHERE Id > 5 FOR JSON PATH")
        .await
        .unwrap();
    assert!(r.is_empty() || r[0].is_empty(), "{r:?}");
    let r = batch(
        &mut c,
        "SELECT ISNULL((SELECT Id FROM Authors WHERE Id > 5 FOR JSON PATH), '[]') AS j",
    )
    .await
    .unwrap();
    assert_eq!(json(&r), "[]");
    let e = batch(&mut c, "SELECT Id + 1 FROM Authors FOR JSON PATH")
        .await
        .unwrap_err();
    assert_eq!(number(&e), Some(13605), "{e}");

    // FOR XML PATH: elements, escaping, and the string-joining idioms.
    let r = batch(
        &mut c,
        "SELECT Id, Name FROM Authors ORDER BY Id FOR XML PATH('author'), ROOT('authors')",
    )
    .await
    .unwrap();
    assert_eq!(
        json(&r),
        "<authors><author><Id>1</Id><Name>Ann \"A\" &lt;x&gt;</Name></author><author><Id>2</Id><Name>Bo</Name></author></authors>"
    );
    let r = batch(
        &mut c,
        "SELECT a.Id, STUFF((SELECT ', ' + b.Title FROM Books b WHERE b.AuthorId = a.Id ORDER BY b.Id FOR XML PATH('')), 1, 2, '') AS titles
         FROM Authors a ORDER BY a.Id",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<&str, _>("titles"), Some("First, Second"));
    assert_eq!(r[0][1].get::<&str, _>("titles"), Some("Third"));
    let r = batch(
        &mut c,
        "SELECT (SELECT ';' + Name FROM Authors ORDER BY Id FOR XML PATH(''), TYPE).value('.', 'NVARCHAR(MAX)') AS raw,
                (SELECT ';' + Name FROM Authors ORDER BY Id FOR XML PATH('')) AS escaped",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<&str, _>("raw"), Some(";Ann \"A\" <x>;Bo"));
    assert_eq!(
        r[0][0].get::<&str, _>("escaped"),
        Some(";Ann \"A\" &lt;x&gt;;Bo")
    );

    // TOP inside a subquery.
    let r = batch(
        &mut c,
        "SELECT (SELECT TOP 1 Title FROM Books ORDER BY Id DESC) AS last",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<&str, _>("last"), Some("Third"));
}

/// Full-text search: CREATE FULLTEXT CATALOG / INDEX, CONTAINS, FREETEXT,
/// CONTAINSTABLE and FREETEXTTABLE, answered from the engine's GIN indexes.
#[tokio::test(flavor = "multi_thread")]
async fn tiberius_full_text_search() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE Docs (Id int NOT NULL PRIMARY KEY, Title nvarchar(100), Body nvarchar(max));
         INSERT INTO Docs VALUES
           (1, N'Running shoes', N'Light shoes for a daily run'),
           (2, N'Trail guide', N'Where the trail runs past the old mill'),
           (3, N'Apple pie', N'A recipe for apple pie with a crumbly crust'),
           (4, N'Pie charts', N'Charts for applications'),
           (5, NULL, N'The quick brown fox jumps over the lazy dog');
         CREATE FULLTEXT CATALOG ftCatalog AS DEFAULT;
         CREATE FULLTEXT INDEX ON dbo.Docs (Title LANGUAGE 1033, Body) KEY INDEX PK_Docs ON ftCatalog WITH CHANGE_TRACKING AUTO;
         ALTER FULLTEXT INDEX ON Docs START FULL POPULATION;",
    )
    .await
    .unwrap();
    let ids = |r: &Vec<Vec<tiberius::Row>>| r[0].iter().map(|row| row.get::<i32, _>(0).unwrap()).collect::<Vec<_>>();

    for (condition, want) in [
        ("CONTAINS(Body, 'pie')", vec![3]),
        ("CONTAINS((Title, Body), '\"apple pie\"')", vec![3]),
        ("CONTAINS((Title, Body), 'pie AND NOT crust')", vec![4]),
        ("CONTAINS((Title, Body), '\"appl*\"')", vec![3, 4]),
        ("CONTAINS(Body, 'fox OR mill')", vec![2, 5]),
        ("CONTAINS(Body, 'NEAR((quick, fox), 2)')", vec![5]),
        ("CONTAINS(Body, 'NEAR((fox, quick), 2, TRUE)')", vec![]),
        ("CONTAINS((Title, Body), 'FORMSOF(INFLECTIONAL, run)')", vec![1, 2]),
        ("FREETEXT((Title, Body), 'running')", vec![1, 2]),
        ("CONTAINS(Body, 'run')", vec![1]),
    ] {
        let r = batch(&mut c, &format!("SELECT Id FROM Docs WHERE {condition} ORDER BY Id")).await.unwrap();
        assert_eq!(ids(&r), want, "{condition}");
    }

    // A parameter, as sp_executesql binds it.
    let r = c
        .query("SELECT Id FROM Docs WHERE CONTAINS(Body, @P1) ORDER BY Id", &[&"crust OR charts"])
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    assert_eq!(ids(&r), vec![3, 4]);

    // The table-valued forms join on KEY and order by RANK.
    let r = batch(
        &mut c,
        "SELECT d.Id, ct.RANK FROM Docs AS d INNER JOIN CONTAINSTABLE(Docs, *, 'pie') AS ct ON d.Id = ct.[KEY] ORDER BY ct.RANK DESC, d.Id",
    )
    .await
    .unwrap();
    let ranked: Vec<(i32, i32)> = r[0].iter().map(|row| (row.get(0).unwrap(), row.get(1).unwrap())).collect();
    assert_eq!(ranked.iter().map(|(id, _)| *id).collect::<Vec<_>>(), vec![3, 4], "{ranked:?}");
    assert!(ranked.iter().all(|(_, rank)| (1..=1000).contains(rank)), "{ranked:?}");
    let r = batch(&mut c, "SELECT [KEY] FROM FREETEXTTABLE(Docs, (Title, Body), 'runs', 1)").await.unwrap();
    assert_eq!(r[0].len(), 1);

    // Refused rather than read another way.
    let e = batch(&mut c, "SELECT Id FROM Docs WHERE CONTAINS(Body, 'NOT fox')").await.expect_err("NOT first");
    assert_eq!(number(&e), Some(7630), "{e}");

    batch(&mut c, "DROP FULLTEXT INDEX ON Docs; DROP FULLTEXT CATALOG ftCatalog").await.unwrap();
    // Without the index the predicates still answer, from a scan.
    let r = batch(&mut c, "SELECT Id FROM Docs WHERE CONTAINS(Body, 'pie') ORDER BY Id").await.unwrap();
    assert_eq!(ids(&r), vec![3]);
}

/// A column's case-insensitive collation is the engine's.
#[tokio::test(flavor = "multi_thread")]
async fn tiberius_column_collations() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE Accounts (Id int PRIMARY KEY, Login nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL UNIQUE, \
         City nvarchar(50) COLLATE Latin1_General_CI_AI, Code varchar(10) COLLATE Latin1_General_BIN2);
         INSERT INTO Accounts VALUES (1, N'Admin', N'Zürich', 'AB'), (2, N'guest', N'Bern', 'cd');",
    )
    .await
    .unwrap();
    let ids = |r: &Vec<Vec<tiberius::Row>>| r[0].iter().map(|row| row.get::<i32, _>(0).unwrap()).collect::<Vec<_>>();
    for (condition, want) in [
        ("Login = N'ADMIN'", vec![1]),
        ("City = N'zurich'", vec![1]),
        ("Login LIKE N'G%'", vec![2]),
        ("Code = 'ab'", vec![]),
    ] {
        let r = batch(&mut c, &format!("SELECT Id FROM Accounts WHERE {condition} ORDER BY Id")).await.unwrap();
        assert_eq!(ids(&r), want, "{condition}");
    }
    let r = c
        .query("SELECT Id FROM Accounts WHERE Login = @P1", &[&"GUEST"])
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    assert_eq!(ids(&r), vec![2]);
    let e = batch(&mut c, "INSERT INTO Accounts VALUES (3, N'admin', NULL, NULL)").await.expect_err("duplicate");
    assert_eq!(number(&e), Some(2627), "{e}");
}

fn int(rows: &[tiberius::Row]) -> Vec<i32> {
    rows.iter().map(|r| r.get::<i32, _>(0).unwrap()).collect()
}

fn texts(rows: &[tiberius::Row]) -> Vec<Option<String>> {
    rows.iter().map(|r| r.get::<&str, _>(0).map(str::to_string)).collect()
}

/// What EF Core 10 contexts named like DenevCloud's send: a mixed-case
/// database, `[dbo].[DenevCloud.ERP.Colors]` tables, filtered unique keys,
/// sp_rename of an index, the DropColumn script's catalogue join, the
/// migration lock, APPLY, and text that compares without case as under
/// SQL Server's default collation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_ef_core_shapes() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE DATABASE [DenevColors]").await.unwrap();
    drop(c);
    // The database is found without case, however the login spells it.
    let _ = connect_to(&s, "DENEVCOLORS").await;
    let mut c = connect_to(&s, "DenevColors").await;
    batch(
        &mut c,
        "CREATE TABLE [dbo].[DenevCloud.ERP.Colors] ([Id] int NOT NULL, [Name] nvarchar(50) NOT NULL, \
         [Code] nvarchar(20) NULL, [Deleted] bit NOT NULL DEFAULT 0, CONSTRAINT [PK_DenevCloud.ERP.Colors] PRIMARY KEY ([Id]))",
    )
    .await
    .unwrap();
    batch(
        &mut c,
        "INSERT INTO [dbo].[DenevCloud.ERP.Colors] ([Id], [Name], [Code]) VALUES (1, N'Red', N'R1'), (2, N'blue', NULL), (3, N'RED', NULL)",
    )
    .await
    .unwrap();
    // Every statement reads the dotted name as one table: UPDATE and
    // DELETE once answered 0 rows, a SELECT a relation named 'colors'.
    let r = batch(&mut c, "UPDATE [d] SET [d].[Code] = N'B1' FROM [dbo].[DenevCloud.ERP.Colors] AS [d] WHERE [d].[Id] = 2; SELECT @@ROWCOUNT")
        .await
        .unwrap();
    assert_eq!(int(r.last().unwrap()), vec![1]);
    let r = batch(&mut c, "SELECT [d].[Id] FROM [dbo].[DenevCloud.ERP.Colors] AS [d] WHERE [d].[Code] = N'b1'").await.unwrap();
    assert_eq!(int(&r[0]), vec![2], "text compares without case");
    let r = batch(&mut c, "SELECT COUNT(*) FROM [dbo].[DenevCloud.ERP.Colors] WHERE [Name] = N'red'").await.unwrap();
    assert_eq!(int(&r[0]), vec![2]);
    let r = batch(&mut c, "SELECT [Name] FROM [dbo].[DenevCloud.ERP.Colors] GROUP BY [Name] ORDER BY [Name]").await.unwrap();
    assert_eq!(texts(&r[0]), vec![Some("blue".into()), Some("RED".into())]);
    let r = batch(
        &mut c,
        "SELECT [Name] FROM [dbo].[DenevCloud.ERP.Colors] EXCEPT SELECT N'RED' ORDER BY [Name]",
    )
    .await
    .unwrap();
    assert_eq!(texts(&r[0]), vec![Some("blue".into())]);
    let r = batch(
        &mut c,
        "SELECT CASE WHEN OBJECT_ID(N'[dbo].[DenevCloud.ERP.Colors]') IS NULL THEN 0 ELSE 1 END; SELECT [name] FROM sys.tables",
    )
    .await
    .unwrap();
    assert_eq!(int(&r[0]), vec![1]);
    // Shown as declared (SqlBulkCopy matches names exactly), found without case.
    assert!(texts(&r[1]).contains(&Some("DenevCloud.ERP.Colors".into())), "{:?}", texts(&r[1]));
    // OUTER APPLY, as EF writes FirstOrDefault in a projection.
    let r = batch(
        &mut c,
        "SELECT [d].[Id], [x].[Name] FROM [dbo].[DenevCloud.ERP.Colors] AS [d] OUTER APPLY (SELECT TOP(1) [e].[Name] \
         FROM [dbo].[DenevCloud.ERP.Colors] AS [e] WHERE [e].[Id] > [d].[Id] ORDER BY [e].[Id]) AS [x] ORDER BY [d].[Id]",
    )
    .await
    .unwrap();
    assert_eq!(r[0].len(), 3);
    let names: Vec<Option<String>> = r[0].iter().map(|row| row.get::<&str, _>(1).map(str::to_string)).collect();
    assert_eq!(names, vec![Some("blue".into()), Some("RED".into()), None]);
    // A unique index filtered by `IS NOT NULL` is the key, under the
    // collation; NULLs repeat. Any other filter on a unique index is
    // refused (it was once built whole).
    batch(&mut c, "CREATE UNIQUE INDEX [IX_DenevCloud.ERP.Colors_Code] ON [dbo].[DenevCloud.ERP.Colors] ([Code]) WHERE [Code] IS NOT NULL")
        .await
        .unwrap();
    let e = batch(&mut c, "INSERT INTO [dbo].[DenevCloud.ERP.Colors] ([Id], [Name], [Code]) VALUES (4, N'x', N'r1')").await.unwrap_err();
    assert!(matches!(number(&e), Some(2601 | 2627)), "{e:?}");
    batch(&mut c, "INSERT INTO [dbo].[DenevCloud.ERP.Colors] ([Id], [Name], [Code]) VALUES (5, N'y', NULL)").await.unwrap();
    assert!(batch(&mut c, "CREATE UNIQUE INDEX [IX_D] ON [dbo].[DenevCloud.ERP.Colors] ([Name]) WHERE [Deleted] = 0").await.is_err());
    // sp_rename of an index, then DROP INDEX by the new name.
    batch(&mut c, "EXEC sp_rename N'[DenevCloud.ERP.Colors].[IX_DenevCloud.ERP.Colors_Code]', N'IX_Code', 'INDEX'").await.unwrap();
    batch(&mut c, "DROP INDEX [IX_Code] ON [dbo].[DenevCloud.ERP.Colors]").await.unwrap();
    batch(&mut c, "INSERT INTO [dbo].[DenevCloud.ERP.Colors] ([Id], [Name], [Code]) VALUES (6, N'z', N'r1')").await.unwrap();
    // EF Core's DropColumn script: the join has the columns it reads.
    batch(
        &mut c,
        "DECLARE @var sysname; SELECT @var = [d].[name] FROM [sys].[default_constraints] [d] \
         INNER JOIN [sys].[columns] [c] ON [d].[parent_column_id] = [c].[column_id] AND [d].[parent_object_id] = [c].[object_id] \
         WHERE ([d].[parent_object_id] = OBJECT_ID(N'[DenevCloud.ERP.Colors]') AND [c].[name] = N'Deleted'); \
         IF @var IS NOT NULL EXEC(N'ALTER TABLE [DenevCloud.ERP.Colors] DROP CONSTRAINT [' + @var + '];'); \
         ALTER TABLE [DenevCloud.ERP.Colors] DROP COLUMN [Deleted];",
    )
    .await
    .unwrap();
    // The migration lock: held by one connection, refused to another
    // within its timeout, free again once released.
    let lock = "DECLARE @r int; EXEC @r = sp_getapplock @Resource = '__EFMigrationsLock', @LockOwner = 'Session', @LockMode = 'Exclusive', @LockTimeout = 0; SELECT @r";
    let r = batch(&mut c, lock).await.unwrap();
    assert_eq!(int(r.last().unwrap()), vec![0]);
    let mut other = connect_to(&s, "denevcolors").await;
    let r = batch(&mut other, lock).await.unwrap();
    assert_eq!(int(r.last().unwrap()), vec![-1]);
    batch(&mut c, "DECLARE @r int; EXEC @r = sp_releaseapplock @Resource = '__EFMigrationsLock', @LockOwner = 'Session'; SELECT @r").await.unwrap();
    let r = batch(&mut other, lock).await.unwrap();
    assert_eq!(int(r.last().unwrap()), vec![0]);
    // tinyint is a TDS tinyint (EF reads a byte?), 0..=255.
    batch(&mut c, "CREATE TABLE [dbo].[DenevCloud.ERP.Companies] ([Id] int PRIMARY KEY, [N] tinyint NULL)").await.unwrap();
    batch(&mut c, "INSERT INTO [dbo].[DenevCloud.ERP.Companies] VALUES (1, 255), (2, 0), (3, NULL)").await.unwrap();
    let r = batch(&mut c, "SELECT [N] FROM [dbo].[DenevCloud.ERP.Companies] ORDER BY [Id]").await.unwrap();
    let bytes: Vec<Option<u8>> = r[0].iter().map(|row| row.get::<u8, _>(0)).collect();
    assert_eq!(bytes, vec![Some(255), Some(0), None]);
    assert!(batch(&mut c, "INSERT INTO [dbo].[DenevCloud.ERP.Companies] VALUES (4, 256)").await.is_err());
    // A bound SELECT the engine describes as rowless (a derived table
    // beside a ROW_NUMBER one) still sends its column metadata: the rows
    // reached the client without it and the connection broke.
    let q = "SELECT [d6].[Id], [d6].[c], [d8].[Name] FROM (SELECT TOP(@P1) [d].[Id], (SELECT TOP(1) [x].[Code] \
             FROM [dbo].[DenevCloud.ERP.Colors] AS [x] WHERE [x].[Id] = [d].[Id]) AS [c] FROM [dbo].[DenevCloud.ERP.Colors] AS [d]) AS [d6] \
             LEFT JOIN (SELECT [d7].[Name], [d7].[Id] FROM (SELECT [e].[Name], [e].[Id], ROW_NUMBER() OVER(PARTITION BY [e].[Id] ORDER BY [e].[Name]) AS [row] \
             FROM [dbo].[DenevCloud.ERP.Colors] AS [e]) AS [d7] WHERE [d7].[row] <= 1) AS [d8] ON [d6].[Id] = [d8].[Id] ORDER BY [d6].[Id]";
    let rows = c.query(q, &[&10i32]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(rows.len(), 5, "every color");
    assert_eq!(rows[0].get::<i32, _>(0), Some(1));
    assert_eq!(rows[0].get::<&str, _>(2), Some("Red"));
    // Search terms a user types, bound: what is stored is found, and a value
    // that looks like SQL is only a value.
    batch(&mut c, "INSERT INTO [dbo].[DenevCloud.ERP.Colors] ([Id], [Name], [Code]) VALUES (20, N'x''); DROP TABLE t; --', N'Е''\\')").await.unwrap();
    for (term, id) in [("x'); DROP TABLE t; --", 20), ("Е'\\", 20)] {
        let rows = c
            .query("SELECT [d].[Id] FROM [dbo].[DenevCloud.ERP.Colors] AS [d] WHERE [d].[Name] = @P1 OR [d].[Code] = @P1", &[&term])
            .await
            .unwrap()
            .into_first_result()
            .await
            .unwrap();
        assert_eq!(rows.iter().map(|r| r.get::<i32, _>(0).unwrap()).collect::<Vec<_>>(), vec![id], "{term}");
    }
    let r = batch(&mut c, "SELECT COUNT(*) FROM [dbo].[DenevCloud.ERP.Colors]").await.unwrap();
    assert_eq!(int(&r[0]), vec![6], "the table is all there");
    // Rows written with their own identity values (IDENTITY_INSERT, EF
    // seeding, a copy's KeepIdentity) move the counter past them: the next
    // generated id was 1, a duplicate key once it reached a copied row.
    batch(&mut c, "CREATE TABLE [dbo].[DenevCloud.ERP.Seeded] ([Id] int IDENTITY(1,1) NOT NULL PRIMARY KEY, [Name] nvarchar(20))").await.unwrap();
    batch(
        &mut c,
        "SET IDENTITY_INSERT [dbo].[DenevCloud.ERP.Seeded] ON; INSERT INTO [dbo].[DenevCloud.ERP.Seeded] ([Id], [Name]) VALUES (5, N'a'), (100, N'b'), (7, N'c'); SET IDENTITY_INSERT [dbo].[DenevCloud.ERP.Seeded] OFF",
    )
    .await
    .unwrap();
    let r = batch(&mut c, "INSERT INTO [dbo].[DenevCloud.ERP.Seeded] ([Name]) VALUES (N'd'); SELECT CAST(SCOPE_IDENTITY() AS int)").await.unwrap();
    assert!(int(r.last().unwrap())[0] > 100, "{:?}", int(r.last().unwrap()));
    // SqlBulkCopy reads the identity column from FMTONLY's metadata
    // (fIdentity) to leave it out unless KeepIdentity.
    let r = batch(&mut c, "SET FMTONLY ON; SELECT * FROM [dbo].[DenevCloud.ERP.Seeded]; SET FMTONLY OFF").await.unwrap();
    assert_eq!(r.iter().map(|x| x.len()).sum::<usize>(), 0, "FMTONLY answers no rows");
    // EnsureDeleted's statement before DROP DATABASE.
    drop(other);
    drop(c);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "IF SERVERPROPERTY('EngineEdition') <> 5 BEGIN ALTER DATABASE [DenevColors] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; END; DROP DATABASE [DenevColors];",
    )
    .await
    .unwrap();
}

/// Names keep the case they were declared in, as SQL Server shows them:
/// SqlBulkCopy maps columns by case-sensitive name and copied nothing
/// when `SELECT *` and sp_tablecollations answered `id`, `companyid`. An
/// unaliased expression has no name (SqlBulkCopy and Dapper read `''`, not
/// `count_big`), an alias stays as typed beside a column spelt otherwise,
/// and the catalogue finds a name however a lookup spells it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_declared_names() {
    async fn check(c: &mut Client<Compat<tokio::net::TcpStream>>, sql: &str, want: &[&str]) {
        let mut q = c.simple_query(sql).await.unwrap();
        let got: Vec<String> = q.columns().await.unwrap().unwrap_or_default().iter().map(|c| c.name().to_string()).collect();
        q.into_results().await.unwrap();
        assert_eq!(got, want, "{sql}");
    }
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [dbo].[DenevCloud.ERP.Categories] ([Id] int IDENTITY(1,1) NOT NULL PRIMARY KEY, \
         [CompanyId] uniqueidentifier NOT NULL, [Code] nvarchar(20) NULL, [N] int NULL); \
         ALTER TABLE [dbo].[DenevCloud.ERP.Categories] ADD [SortOrder] int NULL; \
         INSERT INTO [dbo].[DenevCloud.ERP.Categories] ([CompanyId], [Code], [N]) VALUES (NEWID(), N'AB-1', 1)",
    )
    .await
    .unwrap();
    check(&mut c, "SELECT * FROM [dbo].[DenevCloud.ERP.Categories]", &["Id", "CompanyId", "Code", "N", "SortOrder"]).await;
    check(&mut c, "SELECT [c].[code], [c].[Code] AS [code2] FROM [dbo].[DenevCloud.ERP.Categories] AS [c]", &["Code", "code2"]).await;
    check(&mut c, "SELECT COUNT_BIG(*), [n] AS [n] FROM [dbo].[DenevCloud.ERP.Categories] GROUP BY [n]", &["", "n"]).await;

    let r = batch(&mut c, "EXEC sp_tablecollations_100 N'[dbo].[DenevCloud.ERP.Categories]'").await.unwrap();
    let got: Vec<(String, Option<String>)> = r[0]
        .iter()
        .map(|r| (r.get::<&str, _>(1).unwrap().to_string(), r.get::<&str, _>(3).map(str::to_string)))
        .collect();
    assert_eq!(got.iter().map(|g| g.0.as_str()).collect::<Vec<_>>(), ["Id", "CompanyId", "Code", "N", "SortOrder"]);
    assert_eq!(got[2].1.as_deref(), Some("SQL_Latin1_General_CP1_CI_AS"));

    // The catalogue shows declared names and finds them without case.
    let r = batch(&mut c, "SELECT name FROM sys.tables WHERE name = N'denevcloud.erp.categories'").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("DenevCloud.ERP.Categories".to_string())]);
    let r = batch(&mut c, "SELECT t.name FROM sys.tables AS t WHERE t.name LIKE N'DENEVCLOUD.ERP.CAT%'").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("DenevCloud.ERP.Categories".to_string())]);
    let r = c
        .query(
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = @P1 ORDER BY ORDINAL_POSITION",
            &[&"denevcloud.erp.CATEGORIES"],
        )
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(texts(&r).into_iter().flatten().collect::<Vec<_>>(), ["Id", "CompanyId", "Code", "N", "SortOrder"]);
    let r = batch(&mut c, "SELECT name FROM sys.columns WHERE object_id = OBJECT_ID(N'[dbo].[DenevCloud.ERP.Categories]') AND name <> N'id'")
        .await
        .unwrap();
    assert_eq!(texts(&r[0]).into_iter().flatten().collect::<Vec<_>>(), ["CompanyId", "Code", "N", "SortOrder"]);

    // A table named `__…` is the client's when it made it (EF Core's
    // history table): listed, where every `__` name was taken for the
    // engine's own and hidden. The engine's own stay hidden.
    batch(
        &mut c,
        "IF OBJECT_ID(N'[__EFMigrationsHistory]') IS NULL BEGIN CREATE TABLE [__EFMigrationsHistory] \
         ([MigrationId] nvarchar(150) NOT NULL, [ProductVersion] nvarchar(32) NOT NULL, \
         CONSTRAINT [PK___EFMigrationsHistory] PRIMARY KEY ([MigrationId])); END;",
    )
    .await
    .unwrap();
    let r = batch(
        &mut c,
        "SELECT name FROM sys.tables WHERE name = N'__EFMigrationsHistory'; \
         SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = N'__EFMigrationsHistory' ORDER BY ORDINAL_POSITION; \
         SELECT COUNT(*) FROM sys.objects WHERE name LIKE N'[_][_]rdb%'",
    )
    .await
    .unwrap();
    assert_eq!(texts(&r[0]), [Some("__EFMigrationsHistory".to_string())]);
    assert_eq!(texts(&r[1]).into_iter().flatten().collect::<Vec<_>>(), ["MigrationId", "ProductVersion"]);
    assert_eq!(int(&r[2]), [0], "the engine's own relations are listed");

    // Recorded, not remembered by the session: a new connection shows them.
    drop(c);
    let mut c = connect(&s).await;
    check(&mut c, "SELECT * FROM [dbo].[DenevCloud.ERP.Categories]", &["Id", "CompanyId", "Code", "N", "SortOrder"]).await;
    // A table dropped and created again shows its new spelling only.
    batch(&mut c, "DROP TABLE [dbo].[DenevCloud.ERP.Categories]; CREATE TABLE [DENEVCLOUD.ERP.CATEGORIES] ([ID] int PRIMARY KEY)").await.unwrap();
    let r = batch(&mut c, "SELECT name FROM sys.tables WHERE name LIKE N'denevcloud%'; SELECT name FROM sys.columns WHERE object_id = OBJECT_ID(N'[denevcloud.erp.categories]')")
        .await
        .unwrap();
    assert_eq!(texts(&r[0]), [Some("DENEVCLOUD.ERP.CATEGORIES".to_string())]);
    assert_eq!(texts(&r[1]), [Some("ID".to_string())]);
}

/// Constraint violations come back as SQL Server's: error 547 for a
/// foreign key, 2627 for a primary or unique key, 2601 for a unique index,
/// worded as its messages and naming everything as declared (the engine's
/// read `"denevcloud․erp․kids"`). And sp_rename keeps the declared names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_constraint_errors() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [dbo].[DenevCloud.ERP.Companies] ([Id] int NOT NULL, [Code] nvarchar(20) NOT NULL, [Tax] nvarchar(20) NULL, \
         CONSTRAINT [PK_DenevCloud.ERP.Companies] PRIMARY KEY ([Id]), CONSTRAINT [AK_Companies_Tax] UNIQUE ([Tax])); \
         CREATE UNIQUE INDEX [IX_DenevCloud.ERP.Companies_Code] ON [dbo].[DenevCloud.ERP.Companies] ([Code]); \
         CREATE TABLE [dbo].[DenevCloud.ERP.ClientSpecifics] ([Id] int NOT NULL PRIMARY KEY, [CompanyId] int NOT NULL, \
         CONSTRAINT [FK_DenevCloud.ERP.ClientSpecifics_DenevCloud.ERP.Companies_CompanyId] FOREIGN KEY ([CompanyId]) \
         REFERENCES [dbo].[DenevCloud.ERP.Companies] ([Id])); \
         INSERT INTO [dbo].[DenevCloud.ERP.Companies] ([Id], [Code], [Tax]) VALUES (1, N'C1', N'T1'); \
         INSERT INTO [dbo].[DenevCloud.ERP.ClientSpecifics] ([Id], [CompanyId]) VALUES (10, 1)",
    )
    .await
    .unwrap();
    let fails = |e: Result<Vec<Vec<tiberius::Row>>, tiberius::error::Error>| -> (u32, String) {
        let e = e.err().expect("refused");
        let tiberius::error::Error::Server(t) = &e else { panic!("{e}") };
        (t.code(), t.message().to_string())
    };
    let (n, m) = fails(batch(&mut c, "INSERT INTO [dbo].[DenevCloud.ERP.ClientSpecifics] ([Id], [CompanyId]) VALUES (11, 99)").await);
    assert_eq!(n, 547, "{m}");
    assert!(
        m.starts_with(
            "The INSERT statement conflicted with the FOREIGN KEY constraint \"FK_DenevCloud.ERP.ClientSpecifics_DenevCloud.ERP.Companies_CompanyId\". \
             The conflict occurred in database \"postgres\", table \"dbo.DenevCloud.ERP.Companies\", column 'Id'."
        ),
        "{m}"
    );
    assert!(m.contains("\"FK_DenevCloud.ERP.ClientSpecifics_DenevCloud.ERP.Companies_CompanyId\""), "{m}");
    assert!(!m.contains('\u{2024}'), "{m}");
    let (n, m) = fails(batch(&mut c, "DELETE FROM [dbo].[DenevCloud.ERP.Companies] WHERE [Id] = 1").await);
    assert_eq!(n, 547, "{m}");
    assert!(
        m.starts_with("The DELETE statement conflicted with the REFERENCE constraint \"FK_DenevCloud.ERP.ClientSpecifics_DenevCloud.ERP.Companies_CompanyId\".")
            && m.contains("table \"dbo.DenevCloud.ERP.ClientSpecifics\", column 'CompanyId'."),
        "{m}"
    );
    let (n, m) = fails(batch(&mut c, "INSERT INTO [dbo].[DenevCloud.ERP.Companies] ([Id], [Code]) VALUES (1, N'C9')").await);
    assert_eq!(n, 2627, "{m}");
    assert!(
        m.starts_with("Violation of PRIMARY KEY constraint 'PK_DenevCloud.ERP.Companies'. Cannot insert duplicate key in object 'dbo.DenevCloud.ERP.Companies'."),
        "{m}"
    );
    let (n, m) = fails(batch(&mut c, "INSERT INTO [dbo].[DenevCloud.ERP.Companies] ([Id], [Code], [Tax]) VALUES (2, N'C2', N'T1')").await);
    assert_eq!(n, 2627, "{m}");
    assert!(m.starts_with("Violation of UNIQUE KEY constraint 'AK_Companies_Tax'."), "{m}");
    let (n, m) = fails(batch(&mut c, "INSERT INTO [dbo].[DenevCloud.ERP.Companies] ([Id], [Code]) VALUES (3, N'c1')").await);
    assert_eq!(n, 2601, "{m}");
    assert!(
        m.starts_with("Cannot insert duplicate key row in object 'dbo.DenevCloud.ERP.Companies' with unique index 'IX_DenevCloud.ERP.Companies_Code'."),
        "{m}"
    );

    // sp_rename: the new spellings show, a column's and an index's.
    batch(&mut c, "EXEC sp_rename N'[dbo].[DenevCloud.ERP.Companies].[Tax]', N'TaxNumber', 'COLUMN'").await.unwrap();
    batch(&mut c, "EXEC sp_rename N'[DenevCloud.ERP.Companies].[IX_DenevCloud.ERP.Companies_Code]', N'IX_Code', 'INDEX'").await.unwrap();
    let mut q = c.simple_query("SELECT * FROM [dbo].[DenevCloud.ERP.Companies]").await.unwrap();
    let got: Vec<String> = q.columns().await.unwrap().unwrap_or_default().iter().map(|c| c.name().to_string()).collect();
    q.into_results().await.unwrap();
    assert_eq!(got, ["Id", "Code", "TaxNumber"]);
    let (n, m) = fails(batch(&mut c, "INSERT INTO [dbo].[DenevCloud.ERP.Companies] ([Id], [Code]) VALUES (3, N'C1')").await);
    assert_eq!(n, 2601, "{m}");
    assert!(m.contains("with unique index 'IX_Code'"), "{m}");
    // A table renamed keeps its columns' spellings.
    batch(&mut c, "EXEC sp_rename N'[dbo].[DenevCloud.ERP.ClientSpecifics]', N'DenevCloud.ERP.Clients'").await.unwrap();
    let r = batch(&mut c, "SELECT name FROM sys.tables WHERE name LIKE N'%clients'; SELECT * FROM [DenevCloud.ERP.Clients]").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("DenevCloud.ERP.Clients".to_string())]);
    let cols: Vec<&str> = r[1][0].columns().iter().map(|c| c.name()).collect();
    assert_eq!(cols, ["Id", "CompanyId"]);
}

/// T-SQL's TRY_CAST / TRY_CONVERT are NULL where the conversion fails, as
/// SQL Server's: they were plain casts, and the statement failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_try_cast() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE [Raw] ([Id] int PRIMARY KEY, [V] nvarchar(40) NULL); \
                   INSERT INTO [Raw] VALUES (1, N'12'), (2, N'x1'), (3, NULL), (4, N'2024-02-29'), (5, N'99999999999')")
        .await
        .unwrap();
    let r = batch(&mut c, "SELECT TRY_CAST([V] AS int) FROM [Raw] ORDER BY [Id]").await.unwrap();
    let got: Vec<Option<i32>> = r[0].iter().map(|r| r.get::<i32, _>(0)).collect();
    assert_eq!(got, [Some(12), None, None, None, None]);
    let r = batch(&mut c, "SELECT [Id] FROM [Raw] WHERE TRY_CONVERT(int, [V]) IS NOT NULL").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
    let r = batch(&mut c, "SELECT [Id] FROM [Raw] WHERE TRY_CAST([V] AS date) IS NOT NULL").await.unwrap();
    assert_eq!(int(&r[0]), [4]);
    let r = batch(&mut c, "SELECT TRY_CAST(N'abc' AS bigint), TRY_CAST(N'7' AS bigint), TRY_CONVERT(uniqueidentifier, N'nope')").await.unwrap();
    assert_eq!(r[0][0].get::<i64, _>(0), None);
    assert_eq!(r[0][0].get::<i64, _>(1), Some(7));
    assert_eq!(r[0][0].get::<uuid::Uuid, _>(2), None);
}

/// A database shows the name CREATE DATABASE gave it (`DB_NAME()`,
/// sys.databases, an error's "in database"), where the engine folds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_database_name_case() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    // `IF DB_ID(N'x') IS NULL CREATE DATABASE [x]`: DB_ID was 5 for any
    // name, and the CREATE was skipped.
    batch(&mut c, "IF DB_ID(N'DenevCloudERP') IS NULL CREATE DATABASE [DenevCloudERP]").await.unwrap();
    let r = batch(&mut c, "SELECT name FROM sys.databases WHERE name = N'denevclouderp'").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("DenevCloudERP".to_string())]);
    batch(&mut c, "IF DB_ID(N'DenevCloudERP') IS NULL CREATE DATABASE [DenevCloudERP]").await.unwrap();
    batch(&mut c, "CREATE DATABASE [Other]").await.unwrap();
    let ids = |r: &[tiberius::Row]| -> Vec<Option<i32>> { r.iter().map(|r| r.get::<i32, _>(0)).collect() };
    let r = batch(
        &mut c,
        "SELECT DB_ID(N'DoesNotExist42'); SELECT DB_ID(N'master'); SELECT DB_ID(); SELECT DB_ID(N'denevCLOUDerp'); \
         SELECT DB_ID(N'Other'); SELECT database_id FROM sys.databases WHERE name = N'DenevCloudERP'",
    )
    .await
    .unwrap();
    assert_eq!(ids(&r[0]), [None]);
    assert_eq!(ids(&r[1]), [Some(1)]);
    assert_eq!(ids(&r[2]), [Some(1)], "connected to the default database, which is master");
    let erp = ids(&r[3])[0].expect("an id");
    assert!(erp > 4);
    assert_ne!(ids(&r[4])[0], Some(erp));
    assert_eq!(ids(&r[5]), [Some(erp)]);
    // A parameter, and DB_NAME of the id.
    let r = c.query("SELECT DB_ID(@P1), DB_NAME(@P2), DB_NAME(1), DB_NAME(424242)", &[&"DenevCloudERP", &erp]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(r[0].get::<i32, _>(0), Some(erp));
    assert_eq!(r[0].get::<&str, _>(1), Some("DenevCloudERP"));
    assert_eq!(r[0].get::<&str, _>(2), Some("master"));
    assert_eq!(r[0].get::<&str, _>(3), None);
    // The same id from inside the database, after dropping another.
    batch(&mut c, "DROP DATABASE [Other]").await.unwrap();
    // From inside it, after USE and on a login naming it.
    let r = batch(&mut c, "USE [DENEVCLOUDERP]; SELECT DB_NAME()").await.unwrap();
    assert_eq!(texts(r.last().unwrap()), [Some("DenevCloudERP".to_string())]);
    let r = batch(&mut c, "SELECT DB_ID()").await.unwrap();
    assert_eq!(ids(&r[0]), [Some(erp)]);
    drop(c);
    let mut c = connect_to(&s, "denevclouderp").await;
    let r = batch(&mut c, "SELECT DB_NAME()").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("DenevCloudERP".to_string())]);
    batch(&mut c, "CREATE TABLE [P] ([Id] int PRIMARY KEY); CREATE TABLE [K] ([Id] int PRIMARY KEY, [PId] int NOT NULL, \
                   CONSTRAINT [FK_K_P] FOREIGN KEY ([PId]) REFERENCES [P] ([Id]))")
        .await
        .unwrap();
    let e = batch(&mut c, "INSERT INTO [K] VALUES (1, 9)").await.err().expect("refused");
    assert!(e.to_string().contains("in database \"DenevCloudERP\""), "{e}");
    drop(c);
    // Dropped, it is gone from the list.
    let mut c = connect(&s).await;
    // The session dropped above is counted until the server reads its
    // close: on the Windows ARM runner the DROP got there first ("is being
    // accessed by 1 other session(s)").
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match batch(&mut c, "DROP DATABASE [DenevCloudERP]").await {
            Ok(_) => break,
            Err(e) if e.to_string().contains("is being accessed") && std::time::Instant::now() < deadline => {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            Err(e) => panic!("DROP DATABASE: {e}"),
        }
    }
    let r = batch(&mut c, "SELECT name FROM sys.databases WHERE name = N'denevclouderp'").await.unwrap();
    assert!(r[0].is_empty());
}

/// `--mssql-unique-index-error 2627`: a unique index's duplicate reported
/// as a constraint's, for applications that test that number only.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_unique_index_error_setting() {
    let s = start_config(true, 2627);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE [U] ([Id] int PRIMARY KEY, [Code] nvarchar(9) NOT NULL); CREATE UNIQUE INDEX [IX_U_Code] ON [U] ([Code]); \
                   INSERT INTO [U] VALUES (1, N'a')")
        .await
        .unwrap();
    let e = batch(&mut c, "INSERT INTO [U] VALUES (2, N'A')").await.err().expect("refused");
    let tiberius::error::Error::Server(t) = &e else { panic!("{e}") };
    assert_eq!(t.code(), 2627, "{e}");
    assert!(t.message().contains("with unique index 'IX_U_Code'"), "{e}");
}

/// A database made before names were recorded: sp_rdb_record_names reads
/// the script that made it (EF Core's idempotent one: IF … BEGIN … END,
/// EXEC(N'…'), sp_rename, GO) and records the names without running it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_record_names_from_a_script() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    let script = "IF NOT EXISTS (SELECT * FROM [__EFMigrationsHistory] WHERE [MigrationId] = N'1')
BEGIN
    CREATE TABLE [DenevCloud.ERP.Units] ([Id] int NOT NULL IDENTITY, [ShortName] nvarchar(10) NOT NULL, [Old] int NULL,
        CONSTRAINT [PK_DenevCloud.ERP.Units] PRIMARY KEY ([Id]));
END;
GO
IF NOT EXISTS (SELECT * FROM [__EFMigrationsHistory] WHERE [MigrationId] = N'2')
BEGIN
    EXEC sp_rename N'[DenevCloud.ERP.Units].[Old]', N'Factor', 'COLUMN';
    ALTER TABLE [DenevCloud.ERP.Units] ADD [Code] nvarchar(5) NULL;
    EXEC(N'CREATE UNIQUE INDEX [IX_DenevCloud.ERP.Units_Code] ON [DenevCloud.ERP.Units] ([Code]) WHERE [Code] IS NOT NULL');
END;
GO";
    // The database as an older build left it: made, its names not kept.
    // Made over PostgreSQL, which records none (the names catalogue is the
    // front end's own: a client cannot empty it).
    let (pg, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=rasterized password={PASSWORD} dbname=postgres", s.pg_port),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(conn);
    pg.batch_execute(
        "CREATE TABLE \"denevcloud\u{2024}erp\u{2024}units\" (id serial NOT NULL, shortname varchar(10) COLLATE rdb_ci NOT NULL, factor integer NULL, \
         code varchar(5) COLLATE rdb_ci NULL, CONSTRAINT \"pk_denevcloud\u{2024}erp\u{2024}units\" PRIMARY KEY (id)); \
         CREATE UNIQUE INDEX \"denevcloud\u{2024}erp\u{2024}units__ix_denevcloud\u{2024}erp\u{2024}units_code\" ON \"denevcloud\u{2024}erp\u{2024}units\" (code); \
         INSERT INTO \"denevcloud\u{2024}erp\u{2024}units\" (shortname, code) VALUES ('kg', 'K')",
    )
    .await
    .unwrap();
    // A client reads and writes no catalogue of the front end's.
    assert!(batch(&mut c, "DELETE FROM __rdb_tds_names").await.is_err());
    async fn names(c: &mut Client<Compat<tokio::net::TcpStream>>) -> Vec<String> {
        let mut q = c.simple_query("SELECT * FROM [DenevCloud.ERP.Units]").await.unwrap();
        let got = q.columns().await.unwrap().unwrap_or_default().iter().map(|c| c.name().to_string()).collect();
        q.into_results().await.unwrap();
        got
    }
    assert_eq!(names(&mut c).await, ["id", "shortname", "factor", "code"]);
    // Nothing in the script runs: no table, no history row.
    let q = format!("EXEC sp_rdb_record_names @script = N'{}'", script.replace('\'', "''"));
    batch(&mut c, &q).await.unwrap();
    assert_eq!(names(&mut c).await, ["Id", "ShortName", "Factor", "Code"]);
    let r = batch(&mut c, "SELECT name FROM sys.tables WHERE name LIKE N'denevcloud%'; SELECT COUNT(*) FROM [DenevCloud.ERP.Units]").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("DenevCloud.ERP.Units".to_string())]);
    assert_eq!(int(&r[1]), [1]);
    let e = batch(&mut c, "INSERT INTO [DenevCloud.ERP.Units] ([ShortName], [Code]) VALUES (N'g', N'k')").await.err().expect("refused");
    assert!(e.to_string().contains("with unique index 'IX_DenevCloud.ERP.Units_Code'"), "{e}");
}

/// INFORMATION_SCHEMA.COLUMNS has SQL Server's columns: tools build a
/// column's type as `DATA_TYPE + ISNULL('(' + CAST(DATETIME_PRECISION AS
/// varchar) + ')', '')`, which failed for want of DATETIME_PRECISION. And
/// a CAST to a character type without a length keeps 30 characters.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_information_schema_columns() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [DenevCloud.ERP.Orders] ([Id] int NOT NULL PRIMARY KEY, [Total] decimal(18,2) NOT NULL, \
         [Created] datetime2 NOT NULL, [Note] nvarchar(40) NULL, [Body] nvarchar(max) NULL, [Code] varchar(10) COLLATE Latin1_General_BIN2 NULL)",
    )
    .await
    .unwrap();
    let r = batch(
        &mut c,
        "SELECT DATA_TYPE + ISNULL('(' + CAST(DATETIME_PRECISION AS varchar) + ')','') FROM INFORMATION_SCHEMA.COLUMNS \
         WHERE TABLE_NAME='DenevCloud.ERP.Orders' AND COLUMN_NAME='Created'",
    )
    .await
    .unwrap();
    assert_eq!(texts(&r[0]), [Some("datetime2(6)".to_string())]);
    let r = batch(
        &mut c,
        "SELECT COLUMN_NAME, NUMERIC_PRECISION, NUMERIC_SCALE, CHARACTER_MAXIMUM_LENGTH, CHARACTER_OCTET_LENGTH, COLLATION_NAME \
         FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = N'DenevCloud.ERP.Orders' ORDER BY ORDINAL_POSITION",
    )
    .await
    .unwrap();
    let got: Vec<(String, Option<i32>, Option<i32>, Option<i32>, Option<i32>, Option<String>)> = r[0]
        .iter()
        .map(|r| {
            (
                r.get::<&str, _>(0).unwrap().to_string(),
                r.get::<i32, _>(1),
                r.get::<i32, _>(2),
                r.get::<i32, _>(3),
                r.get::<i32, _>(4),
                r.get::<&str, _>(5).map(str::to_string),
            )
        })
        .collect();
    let ci = Some("SQL_Latin1_General_CP1_CI_AS".to_string());
    assert_eq!(
        got,
        [
            ("Id".into(), Some(10), Some(0), None, None, None),
            ("Total".into(), Some(18), Some(2), None, None, None),
            ("Created".into(), None, None, None, None, None),
            ("Note".into(), None, None, Some(40), Some(80), ci.clone()),
            ("Body".into(), None, None, Some(-1), Some(-1), ci),
            ("Code".into(), None, None, Some(10), Some(20), Some("Latin1_General_BIN2".to_string())),
        ]
    );
    let long = "x".repeat(40);
    let r = batch(&mut c, &format!("SELECT CAST(N'{long}' AS nvarchar), CONVERT(varchar, N'{long}'), CAST(N'{long}' AS nvarchar(max))")).await.unwrap();
    assert_eq!(r[0][0].get::<&str, _>(0).map(str::len), Some(30));
    assert_eq!(r[0][0].get::<&str, _>(1).map(str::len), Some(30));
    assert_eq!(r[0][0].get::<&str, _>(2).map(str::len), Some(40));
}

/// A `uniqueidentifier` orders as SQL Server's: its last six bytes first,
/// then bytes 8-9, 7-6, 5-4, 3-0 (`--mssql-guid-order sqlserver`). It
/// ordered by its bytes, and ORDER BY, keyset paging, min/max came out in
/// another order than SQL Server's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_guid_order() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    // In SQL Server's order: b < c < a < d (byte 10 outranks byte 15, which
    // outranks byte 9, which outranks byte 0).
    let (a, b, cc, d) = (
        "00000000-0000-0000-0000-000000000001",
        "01000000-0000-0000-0000-000000000000",
        "00000000-0000-0000-0001-000000000000",
        "00000000-0000-0000-0000-010000000000",
    );
    batch(
        &mut c,
        &format!(
            "CREATE TABLE [G] ([Id] uniqueidentifier NOT NULL PRIMARY KEY, [ParentId] uniqueidentifier NULL, [N] int NOT NULL); \
             CREATE INDEX [IX_G_ParentId] ON [G] ([ParentId]); \
             INSERT INTO [G] VALUES ('{a}', NULL, 1), ('{b}', '{a}', 2), ('{cc}', '{a}', 3), ('{d}', NULL, 4)"
        ),
    )
    .await
    .unwrap();
    let order = |r: &[tiberius::Row]| int(r);
    let r = batch(&mut c, "SELECT [N] FROM [G] ORDER BY [Id]").await.unwrap();
    assert_eq!(order(&r[0]), [2, 3, 1, 4]);
    let r = batch(&mut c, "SELECT [N] FROM [G] ORDER BY [Id] DESC").await.unwrap();
    assert_eq!(order(&r[0]), [4, 1, 3, 2]);
    // Keyset paging: the page after b.
    let r = c
        .query("SELECT TOP 2 [N] FROM [G] WHERE [Id] > @P1 ORDER BY [Id]", &[&uuid::Uuid::parse_str(b).unwrap()])
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(order(&r), [3, 1]);
    let r = batch(&mut c, &format!("SELECT [N] FROM [G] WHERE [Id] BETWEEN '{cc}' AND '{d}' ORDER BY [Id]")).await.unwrap();
    assert_eq!(order(&r[0]), [3, 1, 4]);
    let r = batch(&mut c, "SELECT CAST(MIN([Id]) AS nvarchar(36)), CAST(MAX([Id]) AS nvarchar(36)) FROM [G]").await.unwrap();
    assert_eq!(r[0][0].get::<&str, _>(0), Some(b));
    assert_eq!(r[0][0].get::<&str, _>(1), Some(d));
    // Equality, joins, foreign-key shapes and SELECT * are the value's.
    let r = batch(&mut c, &format!("SELECT [N] FROM [G] WHERE [Id] = '{cc}'; SELECT [N] FROM [G] WHERE [ParentId] = '{a}' ORDER BY [Id]")).await.unwrap();
    assert_eq!(order(&r[0]), [3]);
    assert_eq!(order(&r[1]), [2, 3]);
    let r = batch(&mut c, "SELECT k.[N] FROM [G] k JOIN [G] p ON k.[ParentId] = p.[Id] ORDER BY k.[Id] DESC").await.unwrap();
    assert_eq!(order(&r[0]), [3, 2]);
    let mut q = c.simple_query("SELECT * FROM [G]").await.unwrap();
    let cols: Vec<String> = q.columns().await.unwrap().unwrap_or_default().iter().map(|c| c.name().to_string()).collect();
    q.into_results().await.unwrap();
    assert_eq!(cols, ["Id", "ParentId", "N"]);
    let e = batch(&mut c, &format!("INSERT INTO [G] VALUES ('{a}', NULL, 9)")).await.err().expect("a duplicate");
    let tiberius::error::Error::Server(t) = &e else { panic!("{e}") };
    assert_eq!(t.code(), 2627, "{e}");
}

/// A declared fractional-second precision rounds as SQL Server's does
/// (half away from zero): `datetime2(3)`, `datetimeoffset(2)`, `time(0)`
/// kept six digits whatever was declared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_time_precision() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [T] ([Id] int PRIMARY KEY, [A] datetime2(3) NOT NULL, [B] datetimeoffset(2) NOT NULL, [C] time(0) NOT NULL, [D] datetime2 NOT NULL); \
         INSERT INTO [T] VALUES (1, '2026-03-23 15:03:07.0429169', '2026-03-23 15:03:07.0451 +00:00', '15:03:07.5', '2026-03-23 15:03:07.0429169')",
    )
    .await
    .unwrap();
    let r = batch(
        &mut c,
        "SELECT CONVERT(varchar(30), [A], 121), CAST([C] AS varchar(20)) FROM [T]; \
         SELECT COUNT(*) FROM [T] WHERE [A] = '2026-03-23 15:03:07.043' AND [B] = '2026-03-23 15:03:07.05 +00:00' AND [C] = '15:03:08'; \
         SELECT COLUMN_NAME, DATETIME_PRECISION FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = N'T' AND DATETIME_PRECISION IS NOT NULL ORDER BY ORDINAL_POSITION",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<&str, _>(0), Some("2026-03-23 15:03:07.043"));
    assert!(r[0][0].get::<&str, _>(1).is_some_and(|t| t.starts_with("15:03:08")), "{:?}", r[0][0].get::<&str, _>(1));
    assert_eq!(int(&r[1]), [1]);
    let got: Vec<(String, Option<i32>)> = r[2].iter().map(|r| (r.get::<&str, _>(0).unwrap().to_string(), r.get::<i32, _>(1))).collect();
    assert_eq!(got, [("A".into(), Some(3)), ("B".into(), Some(2)), ("C".into(), Some(0)), ("D".into(), Some(6))]);
}

/// `datetime2(7)` (EF Core's DateTime), `datetimeoffset(7)`, `time(7)` keep
/// their seventh fractional digit (100 ns): the engine keeps microseconds,
/// and a value copied or written by an application came back a digit short,
/// so `WHERE Created = @value` with the value it had written matched
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_hundred_nanoseconds() {
    use chrono::{NaiveDate, NaiveDateTime};
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [O] ([Id] int PRIMARY KEY, [Created] datetime2 NOT NULL, [T] time(7) NULL, [Six] datetime2(6) NULL)",
    )
    .await
    .unwrap();
    let at = |nanos: u32| -> NaiveDateTime { NaiveDate::from_ymd_opt(2026, 3, 23).unwrap().and_hms_nano_opt(15, 3, 7, nanos).unwrap() };
    // A literal, a parameter, and EF Core's batched MERGE.
    batch(&mut c, "INSERT INTO [O] ([Id], [Created], [T], [Six]) VALUES (1, '2026-03-23 15:03:07.0429169', '15:03:07.9999999', '2026-03-23 15:03:07.0429169')")
        .await
        .unwrap();
    c.execute("INSERT INTO [O] ([Id], [Created]) VALUES (@P1, @P2)", &[&2i32, &at(42_916_500)]).await.unwrap();
    batch(
        &mut c,
        "MERGE [O] USING (VALUES (3, '2026-03-23 15:03:07.0429161', 0), (4, '2026-03-23 15:03:07.9999995', 1)) AS i ([Id], [Created], _Position) ON 1=0 \
         WHEN NOT MATCHED THEN INSERT ([Id], [Created]) VALUES (i.[Id], i.[Created]) OUTPUT INSERTED.[Id], i._Position;",
    )
    .await
    .unwrap();
    let created = |r: &[tiberius::Row]| -> Vec<NaiveDateTime> { r.iter().map(|r| r.get::<NaiveDateTime, _>(0).unwrap()).collect() };
    let r = batch(&mut c, "SELECT [Created] FROM [O] ORDER BY [Id]").await.unwrap();
    assert_eq!(created(&r[0]), [at(42_916_900), at(42_916_500), at(42_916_100), at(999_999_500)]);
    // SELECT *, an alias, a derived table, a join.
    let r = batch(
        &mut c,
        "SELECT * FROM [O] WHERE [Id] = 1; \
         SELECT [o].[Created] AS [When] FROM [O] AS [o] WHERE [o].[Id] = 1; \
         SELECT [x].[Created] FROM (SELECT TOP 1 [o].[Created] FROM [O] AS [o] ORDER BY [o].[Id]) AS [x]; \
         SELECT [b].[Created] FROM [O] AS [a] JOIN [O] AS [b] ON [a].[Id] = [b].[Id] WHERE [a].[Id] = 1",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<NaiveDateTime, _>(1), Some(at(42_916_900)));
    assert_eq!(r[0][0].get::<chrono::NaiveTime, _>(2), Some(chrono::NaiveTime::from_hms_nano_opt(15, 3, 7, 999_999_900).unwrap()));
    // datetime2(6) keeps six, as declared.
    assert_eq!(r[0][0].get::<NaiveDateTime, _>(3), Some(at(42_917_000)));
    assert_eq!(r[1][0].columns()[0].name(), "When");
    assert_eq!(created(&r[1]), [at(42_916_900)]);
    assert_eq!(created(&r[2]), [at(42_916_900)]);
    assert_eq!(created(&r[3]), [at(42_916_900)]);
    // Equality with the value written finds it, and only it: ids 1-3 share
    // their microsecond.
    let ids = |r: &[tiberius::Row]| int(r);
    for (nanos, want) in [(42_916_900u32, vec![1]), (42_916_500, vec![2]), (42_916_100, vec![3]), (42_916_200, vec![])] {
        let r = c
            .query("SELECT [Id] FROM [O] WHERE [Created] = @P1 ORDER BY [Id]", &[&at(nanos)])
            .await
            .unwrap()
            .into_first_result()
            .await
            .unwrap();
        assert_eq!(ids(&r), want, "{nanos}");
    }
    let r = c.query("SELECT [Id] FROM [O] WHERE [Created] > @P1 ORDER BY [Created]", &[&at(42_916_500)]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(ids(&r), [1, 4]);
    let r = c.query("SELECT [Id] FROM [O] WHERE [Created] <= @P1 ORDER BY [Created] DESC", &[&at(42_916_500)]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(ids(&r), [2, 3]);
    let r = batch(&mut c, "SELECT [Id] FROM [O] ORDER BY [Created], [Id]").await.unwrap();
    assert_eq!(ids(&r[0]), [3, 2, 1, 4]);
    // An UPDATE writes the digit too.
    c.execute("UPDATE [O] SET [Created] = @P1 WHERE [Id] = 4", &[&at(42_916_300)]).await.unwrap();
    let r = batch(&mut c, "SELECT [Created] FROM [O] WHERE [Id] = 4").await.unwrap();
    assert_eq!(created(&r[0]), [at(42_916_300)]);
    // The digit stays out of sight.
    let r = batch(&mut c, "SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = N'O'").await.unwrap();
    assert_eq!(int(&r[0]), [4]);
    // datetimeoffset(7) too, its value in UTC.
    batch(
        &mut c,
        "CREATE TABLE [Z] ([Id] int PRIMARY KEY, [At] datetimeoffset NOT NULL); \
         INSERT INTO [Z] ([Id], [At]) VALUES (1, '2026-03-23 15:03:07.1234567 +00:00')",
    )
    .await
    .unwrap();
    let r = batch(&mut c, "SELECT [At] FROM [Z]").await.unwrap();
    let got = r[0][0].get::<chrono::DateTime<chrono::FixedOffset>, _>(0).unwrap();
    assert_eq!(got.naive_utc(), at(123_456_700));
}

/// Every way a statement reads a `datetime2(7)` column gives SQL Server's
/// answer, or is refused: `=` reading the seventh digit while IN, BETWEEN
/// or an UPDATE's WHERE compared to the microsecond would be two answers to
/// one question. Values 1-3 share their microsecond; 4 is a year's last
/// 100 ns, which the engine's microsecond rounds into the next year.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_hundred_nanoseconds_everywhere() {
    use chrono::{NaiveDate, NaiveDateTime};
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [E] ([Id] int PRIMARY KEY, [At] datetime2 NOT NULL, [Copy] datetime2 NULL); \
         INSERT INTO [E] ([Id], [At]) VALUES (1, '2026-03-23 15:03:07.0429169'), (2, '2026-03-23 15:03:07.0429165'), \
         (3, '2026-03-23 15:03:07.0429161'), (4, '2026-12-31 23:59:59.9999999')",
    )
    .await
    .unwrap();
    let at = |nanos: u32| -> NaiveDateTime { NaiveDate::from_ymd_opt(2026, 3, 23).unwrap().and_hms_nano_opt(15, 3, 7, nanos).unwrap() };
    let ids = |r: &[tiberius::Row]| int(r);
    async fn q(c: &mut Client<Compat<tokio::net::TcpStream>>, sql: &str, p: Vec<NaiveDateTime>) -> Vec<tiberius::Row> {
        let params: Vec<&dyn tiberius::ToSql> = p.iter().map(|v| v as &dyn tiberius::ToSql).collect();
        c.query(sql, &params).await.unwrap().into_first_result().await.unwrap()
    }
    let (v1, v2, v3) = (at(42_916_900), at(42_916_500), at(42_916_100));
    assert_eq!(ids(&q(&mut c, "SELECT [Id] FROM [E] WHERE [At] IN (@P1, @P2) ORDER BY [Id]", vec![v1, v3]).await), [1, 3]);
    assert_eq!(ids(&q(&mut c, "SELECT [Id] FROM [E] WHERE [At] NOT IN (@P1) AND [Id] < 4 ORDER BY [Id]", vec![v2]).await), [1, 3]);
    assert_eq!(ids(&q(&mut c, "SELECT [Id] FROM [E] WHERE [At] BETWEEN @P1 AND @P2 ORDER BY [Id]", vec![v3, v2]).await), [2, 3]);
    assert_eq!(ids(&q(&mut c, "SELECT [Id] FROM [E] WHERE @P1 = [At]", vec![v2]).await), [2]);
    assert_eq!(ids(&q(&mut c, "SELECT [Id] FROM [E] WHERE @P1 < [At] AND [Id] < 4", vec![v2]).await), [1]);
    let r = q(&mut c, "SELECT CASE WHEN [At] = @P1 THEN 1 ELSE 0 END FROM [E] ORDER BY [Id]", vec![v2]).await;
    assert_eq!(ids(&r), [0, 1, 0, 0]);
    // EF's tracked UPDATE/DELETE and ExecuteUpdate/ExecuteDelete.
    c.execute("UPDATE [E] SET [Copy] = [At] WHERE [At] = @P1", &[&v2]).await.unwrap();
    c.execute("DELETE FROM [E] WHERE [At] = @P1", &[&v3]).await.unwrap();
    let r = batch(&mut c, "SELECT [Id] FROM [E] WHERE [Copy] IS NOT NULL; SELECT COUNT(*) FROM [E]").await.unwrap();
    assert_eq!(ids(&r[0]), [2]);
    assert_eq!(int(&r[1]), [3]);
    let r = batch(&mut c, "SELECT [Copy] FROM [E] WHERE [Id] = 2").await.unwrap();
    assert_eq!(r[0][0].get::<NaiveDateTime, _>(0), Some(v2));
    // What reads a coarser unit reads the value's own: the year's last
    // 100 ns is still that year, that day.
    let r = batch(
        &mut c,
        "SELECT YEAR([At]), DATEPART(second, [At]), CONVERT(varchar(10), CAST([At] AS date), 23) FROM [E] WHERE [Id] = 4; \
         SELECT CAST([At] AS varchar(30)), CONVERT(varchar(30), [At], 126) FROM [E] WHERE [Id] = 1; \
         SELECT MAX([At]), MIN([At]) FROM [E] WHERE [Id] < 4; \
         SELECT DATEADD(day, 1, [At]) FROM [E] WHERE [Id] = 4; \
         SELECT COUNT(*) FROM (SELECT DISTINCT [At] FROM [E]) AS [t]; \
         SELECT [At], COUNT(*) FROM [E] GROUP BY [At] ORDER BY [At]",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<i32, _>(0), Some(2026));
    assert_eq!(r[0][0].get::<i32, _>(1), Some(59));
    assert_eq!(r[0][0].get::<&str, _>(2), Some("2026-12-31"));
    assert_eq!(r[1][0].get::<&str, _>(0), Some("2026-03-23 15:03:07.0429169"));
    assert_eq!(r[1][0].get::<&str, _>(1), Some("2026-03-23T15:03:07.0429169"));
    assert_eq!(r[2][0].get::<NaiveDateTime, _>(0), Some(v1));
    assert_eq!(r[2][0].get::<NaiveDateTime, _>(1), Some(v2));
    let next = NaiveDate::from_ymd_opt(2027, 1, 1).unwrap().and_hms_nano_opt(23, 59, 59, 999_999_900).unwrap();
    assert_eq!(r[3][0].get::<NaiveDateTime, _>(0), Some(next));
    assert_eq!(int(&r[4]), [3]);
    assert_eq!(r[5].len(), 3);
    assert_eq!(r[5][0].get::<NaiveDateTime, _>(0), Some(v2));
    // What cannot read the digit yet is refused, not answered to the
    // microsecond.
    for sql in [
        "SELECT ISNULL([At], [Copy]) FROM [E]",
        "SELECT [Id] FROM [E] WHERE DATEADD(day, 1, [At]) > SYSDATETIME()",
        "INSERT INTO [E] ([Id], [At]) SELECT 9, [At] FROM [E] WHERE [Id] = 1",
        "SELECT [Id] FROM [E] WHERE [At] IN (SELECT [Copy] FROM [E])",
        "SELECT DATEDIFF(nanosecond, [At], [Copy]) FROM [E]",
        "SELECT COUNT(DISTINCT [At]) FROM [E]",
    ] {
        let e = batch(&mut c, sql).await.err().unwrap_or_else(|| panic!("{sql} was answered"));
        let tiberius::error::Error::Server(t) = &e else { panic!("{e}") };
        assert!(t.message().contains("seventh digit"), "{sql}: {e}");
    }
}

/// A grouped or DISTINCT query sorted by a uniqueidentifier sorts in SQL
/// Server's order too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_guid_order_grouped() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    // In SQL Server's order: b < a.
    let (a, b) = ("00000000-0000-0000-0000-000000000001", "01000000-0000-0000-0000-000000000000");
    batch(
        &mut c,
        &format!(
            "CREATE TABLE [L] ([Id] int PRIMARY KEY, [G] uniqueidentifier NOT NULL); \
             INSERT INTO [L] VALUES (1, '{a}'), (2, '{b}'), (3, '{a}')"
        ),
    )
    .await
    .unwrap();
    let r = batch(
        &mut c,
        "SELECT [G], COUNT(*) FROM [L] GROUP BY [G] ORDER BY [G]; \
         SELECT DISTINCT [G] FROM [L] ORDER BY [G]",
    )
    .await
    .unwrap();
    let grouped: Vec<(String, i32)> = r[0].iter().map(|r| (r.get::<uuid::Uuid, _>(0).unwrap().to_string(), r.get::<i32, _>(1).unwrap())).collect();
    assert_eq!(grouped, [(b.to_string(), 1), (a.to_string(), 2)]);
    let g: Vec<String> = r[1].iter().map(|r| r.get::<uuid::Uuid, _>(0).unwrap().to_string()).collect();
    assert_eq!(g, [b, a]);
    // A nullable one: NULL first, then SQL Server's order, through the
    // engine's DISTINCT-then-sort and a derived table's alias.
    batch(&mut c, &format!("CREATE TABLE [N] ([Id] int PRIMARY KEY, [G] uniqueidentifier NULL); INSERT INTO [N] VALUES (1, '{a}'), (2, '{b}'), (3, NULL)"))
        .await
        .unwrap();
    let r = batch(
        &mut c,
        "SELECT DISTINCT [G] FROM [N] ORDER BY [G]; SELECT [x].[K] FROM (SELECT [G] AS [K] FROM [N]) AS [x] ORDER BY [x].[K] DESC",
    )
    .await
    .unwrap();
    let g = |r: &[tiberius::Row]| -> Vec<Option<String>> { r.iter().map(|r| r.get::<uuid::Uuid, _>(0).map(|u| u.to_string())).collect() };
    assert_eq!(g(&r[0]), [None, Some(b.to_string()), Some(a.to_string())]);
    assert_eq!(g(&r[1]), [Some(a.to_string()), Some(b.to_string()), None]);
    // Over a join, grouped and DISTINCT: refused before, as their output
    // sorted by the bytes.
    batch(&mut c, "CREATE TABLE [Line] ([Id] int PRIMARY KEY, [LId] int NOT NULL, [Qty] int NOT NULL); INSERT INTO [Line] VALUES (1, 1, 5), (2, 2, 7), (3, 3, 1), (4, 1, 2)")
        .await
        .unwrap();
    let r = batch(
        &mut c,
        "SELECT [l].[G], SUM([x].[Qty]) FROM [L] AS [l] INNER JOIN [Line] AS [x] ON [l].[Id] = [x].[LId] GROUP BY [l].[G] ORDER BY [l].[G]; \
         SELECT DISTINCT [l].[G] FROM [L] AS [l] INNER JOIN [Line] AS [x] ON [l].[Id] = [x].[LId] ORDER BY [l].[G] DESC",
    )
    .await
    .unwrap();
    let grouped: Vec<(String, i32)> = r[0].iter().map(|r| (r.get::<uuid::Uuid, _>(0).unwrap().to_string(), r.get::<i32, _>(1).unwrap())).collect();
    assert_eq!(grouped, [(b.to_string(), 7), (a.to_string(), 8)]);
    assert_eq!(g(&r[1]), [Some(a.to_string()), Some(b.to_string())]);
}

/// EF Core's split query: the parent (a derived table with select-list
/// subqueries, LEFT JOINed to each product's first image) and its child (the
/// same products INNER JOINed to their images) come in the same
/// uniqueidentifier order, SQL Server's. EF Core pairs the two by position.
/// The parent's derived table lost the column's order in its copy (its
/// subqueries make its body a join) and came sorted by the bytes: the
/// children went to the wrong parents, with no error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_split_query_parent_and_child_agree_on_guid_order() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    // SQL Server's order is ascending `k`; the bytes' is descending.
    let id = |k: u32| format!("{:08x}-0000-0000-0000-{k:012}", 0xff00 - k);
    batch(
        &mut c,
        "CREATE TABLE [P] ([Id] uniqueidentifier NOT NULL PRIMARY KEY, [Name] nvarchar(50) NOT NULL, [N] int NOT NULL); \
         CREATE TABLE [Price] ([Id] int PRIMARY KEY, [ProductId] uniqueidentifier NOT NULL, [Price] int NOT NULL); \
         CREATE TABLE [Image] ([Id] int PRIMARY KEY, [ProductId] uniqueidentifier NOT NULL, [ListingOrder] int NOT NULL, [Url] nvarchar(50) NOT NULL)",
    )
    .await
    .unwrap();
    const N: u32 = 8;
    let products: Vec<String> = (1..=N).map(|k| format!("('{}', N'Name{k}', {k})", id(k))).collect();
    let prices: Vec<String> = (1..=N).map(|k| format!("({k}, '{}', {})", id(k), k * 10)).collect();
    let images: Vec<String> = (1..=N * 2).map(|i| format!("({i}, '{}', {}, N'u{i}')", id((i + 1) / 2), i % 2)).collect();
    batch(
        &mut c,
        &format!(
            "INSERT INTO [P] VALUES {}; INSERT INTO [Price] VALUES {}; INSERT INTO [Image] VALUES {}",
            products.join(", "),
            prices.join(", "),
            images.join(", ")
        ),
    )
    .await
    .unwrap();
    let r = batch(
        &mut c,
        "SELECT [d6].[Id], [d6].[N], [d6].[c], [d8].[Url] FROM (\
             SELECT TOP(10) [d].[Id], [d].[N], (SELECT TOP(1) [d3].[Price] FROM [Price] AS [d3] WHERE [d].[Id] = [d3].[ProductId]) AS [c], \
             (SELECT COUNT(*) FROM [Image] AS [d4] WHERE [d].[Id] = [d4].[ProductId]) AS [c0] FROM [P] AS [d] WHERE [d].[N] > 2) AS [d6] \
         LEFT JOIN (SELECT [d7].[Url], [d7].[ProductId] FROM (SELECT [d2].[Url], [d2].[ProductId], \
             ROW_NUMBER() OVER(PARTITION BY [d2].[ProductId] ORDER BY [d2].[ListingOrder]) AS [row] FROM [Image] AS [d2]) AS [d7] \
             WHERE [d7].[row] <= 1) AS [d8] ON [d6].[Id] = [d8].[ProductId] ORDER BY [d6].[Id]; \
         SELECT [d14].[Url], [d11].[Id], [d14].[Id] FROM (SELECT TOP(10) [d].[Id] FROM [P] AS [d] WHERE [d].[N] > 2) AS [d11] \
         INNER JOIN (SELECT [d10].[Url], [d10].[Id], [d10].[ListingOrder], [d10].[ProductId] FROM [Image] AS [d10]) AS [d14] \
             ON [d11].[Id] = [d14].[ProductId] ORDER BY [d11].[Id], [d14].[ListingOrder]; \
         SELECT [q].[N] FROM (SELECT [d].[N], [d].[Name], (SELECT TOP(1) [d3].[Price] FROM [Price] AS [d3] WHERE [d].[Id] = [d3].[ProductId]) AS [c] \
             FROM [P] AS [d]) AS [q] WHERE [q].[Name] = N'NAME5'",
    )
    .await
    .unwrap();
    let want: Vec<String> = (3..=N).map(id).collect();
    let parents: Vec<String> = r[0].iter().map(|r| r.get::<uuid::Uuid, _>(0).unwrap().to_string()).collect();
    assert_eq!(parents, want);
    for (row, k) in r[0].iter().zip(3..=N) {
        assert_eq!(row.get::<i32, _>(1), Some(k as i32));
        assert_eq!(row.get::<i32, _>(2), Some(k as i32 * 10));
        assert_eq!(row.get::<&str, _>(3), Some(format!("u{}", k * 2).as_str()));
    }
    // The child's parents, in the order they come: the parent's.
    let mut of_children: Vec<String> = r[1].iter().map(|r| r.get::<uuid::Uuid, _>(1).unwrap().to_string()).collect();
    assert_eq!(of_children.len(), 2 * want.len());
    of_children.dedup();
    assert_eq!(of_children, parents);
    // And a text column of such a derived table compares as its table's
    // does (case-insensitively here).
    assert_eq!(r[2].iter().map(|r| r.get::<i32, _>(0).unwrap()).collect::<Vec<_>>(), [5]);
}

/// A set operation's branch in parentheses, and a row assignment mixing an
/// aggregate with a plain value: the engine rewrites both through a derived
/// table it names itself. Named `__rdb_…`, the role guard took the alias
/// for a catalogue and refused the client's statement ("permission denied:
/// "__rdb_branch0" is a system catalog").
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_engine_named_aliases_pass_the_catalogue_guard() {
    let s = start();
    let mut c = connect(&s).await;
    let r = batch(&mut c, "(SELECT 1 UNION SELECT 2) INTERSECT SELECT 2; SELECT 2 INTERSECT (SELECT 1 UNION SELECT 2)").await.unwrap();
    for rows in &r {
        assert_eq!(rows.iter().map(|r| r.get::<i32, _>(0).unwrap()).collect::<Vec<_>>(), [2]);
    }
    batch(&mut c, "CREATE TABLE [G] ([Id] int PRIMARY KEY, [N] int NULL, [V] nvarchar(20) NULL); INSERT INTO [G] VALUES (1, 5, N'a'), (2, 9, N'b')")
        .await
        .unwrap();
    let r = batch(&mut c, "UPDATE [G] SET [N] = (SELECT MAX([x].[N]) FROM [G] AS [x]) WHERE [Id] = 1; SELECT [N] FROM [G] ORDER BY [Id]").await.unwrap();
    assert_eq!(r.last().unwrap().iter().map(|r| r.get::<i32, _>(0).unwrap()).collect::<Vec<_>>(), [9, 9]);
}

/// A `datetime2(7)` selected beside a correlated subquery over several
/// rows keeps its seventh digit. The subquery is joined to a copy of the
/// outer rows, and the copy was made of the visible columns alone: the
/// statement failed with `column d.__t7_at does not exist`. With TOP, where
/// the rows the limit keeps are copied first, and without; and through a
/// join whose operand is computed, which copies its relation the same way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_datetime2_beside_a_correlated_subquery() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [Ev] ([Id] int PRIMARY KEY, [At] datetime2(7) NOT NULL, [Until] datetime2(7) NULL, [Name] nvarchar(20) NOT NULL); \
         CREATE TABLE [Hit] ([Id] int PRIMARY KEY, [EvId] int NOT NULL, [N] int NOT NULL); \
         INSERT INTO [Ev] VALUES (1, '2026-01-02 03:04:05.1234567', '2026-02-02 00:00:00.0000001', N'a'), \
             (2, '2026-01-02 03:04:05.7654321', NULL, N'b'), (3, '2026-01-02 03:04:05.0000009', '2026-03-03 00:00:00.9999999', N'c'); \
         INSERT INTO [Hit] VALUES (1, 1, 10), (2, 1, 5), (3, 3, 7)",
    )
    .await
    .unwrap();
    let text = |r: &tiberius::Row, at: usize| r.get::<chrono::NaiveDateTime, _>(at).map(|t| {
        use chrono::Timelike;
        format!("{}.{:07}", t.format("%Y-%m-%d %H:%M:%S"), t.nanosecond() / 100)
    });
    let want = [
        (1, Some("2026-01-02 03:04:05.1234567"), Some("2026-02-02 00:00:00.0000001"), Some(15), 2),
        (2, Some("2026-01-02 03:04:05.7654321"), None, None, 0),
        (3, Some("2026-01-02 03:04:05.0000009"), Some("2026-03-03 00:00:00.9999999"), Some(7), 1),
    ];
    for sql in [
        "SELECT [d].[Id], [d].[At], [d].[Until], (SELECT SUM([h].[N]) FROM [Hit] AS [h] WHERE [h].[EvId] = [d].[Id]) AS [Total], \
             (SELECT COUNT(*) FROM [Hit] AS [h] WHERE [h].[EvId] = [d].[Id]) AS [Hits] FROM [Ev] AS [d] ORDER BY [d].[Id]",
        "SELECT TOP(3) [d].[Id], [d].[At], [d].[Until], (SELECT SUM([h].[N]) FROM [Hit] AS [h] WHERE [h].[EvId] = [d].[Id]) AS [Total], \
             (SELECT COUNT(*) FROM [Hit] AS [h] WHERE [h].[EvId] = [d].[Id]) AS [Hits] FROM [Ev] AS [d] WHERE [d].[Id] > 0 ORDER BY [d].[Id]",
    ] {
        let r = batch(&mut c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let got: Vec<_> = r[0]
            .iter()
            .map(|r| (r.get::<i32, _>(0).unwrap(), text(r, 1), text(r, 2), r.get::<i32, _>(3), r.get::<i32, _>(4).unwrap()))
            .collect();
        let want: Vec<_> = want.iter().map(|(id, at, until, total, hits)| (*id, at.map(str::to_string), until.map(str::to_string), *total, *hits)).collect();
        assert_eq!(got, want, "{sql}");
    }
    // TOP keeps the first two by the time, seventh digit and all.
    let r = batch(
        &mut c,
        "SELECT TOP(2) [d].[Id], [d].[At], (SELECT COUNT(*) FROM [Hit] AS [h] WHERE [h].[EvId] = [d].[Id]) AS [Hits] FROM [Ev] AS [d] ORDER BY [d].[At]",
    )
    .await
    .unwrap();
    let got: Vec<_> = r[0].iter().map(|r| (r.get::<i32, _>(0).unwrap(), text(r, 1), r.get::<i32, _>(2).unwrap())).collect();
    assert_eq!(got, [(3, Some("2026-01-02 03:04:05.0000009".to_string()), 1), (1, Some("2026-01-02 03:04:05.1234567".to_string()), 2)]);
    // A join on a computed operand copies its relation too.
    let r = batch(
        &mut c,
        "SELECT [d].[Id], [d].[At], [h].[N] FROM [Ev] AS [d] INNER JOIN [Hit] AS [h] ON [d].[Id] + 0 = [h].[EvId] ORDER BY [h].[Id]",
    )
    .await
    .unwrap();
    let got: Vec<_> = r[0].iter().map(|r| (r.get::<i32, _>(0).unwrap(), text(r, 1), r.get::<i32, _>(2).unwrap())).collect();
    assert_eq!(
        got,
        [
            (1, Some("2026-01-02 03:04:05.1234567".to_string()), 10),
            (1, Some("2026-01-02 03:04:05.1234567".to_string()), 5),
            (3, Some("2026-01-02 03:04:05.0000009".to_string()), 7)
        ]
    );
}

/// What the ERP application's pages and writes sent that a query pass had
/// not: a string `+` in a WHERE (every such WHERE failed with "unexpected
/// character '|'", the tables all having case-insensitive and
/// uniqueidentifier columns), EF Core's date-part equality written as
/// `~CAST(a ^ b AS bit)` (SQL Server's XOR and the NOT of a bit), a
/// ROW_NUMBER over joined tables inside a derived table, and an unknown
/// column, which is error 207.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_application_findings() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [Co] ([Id] uniqueidentifier NOT NULL PRIMARY KEY, [Name] nvarchar(50) NOT NULL, [Users] nvarchar(max) NULL, [Placed] datetime2(7) NULL); \
         INSERT INTO [Co] VALUES ('00000000-0000-0000-0000-000000000001', N'Acme', NULL, '2026-03-05 10:00:00.1234567'), \
             ('00000000-0000-0000-0000-000000000002', N'Bolt', N'u1', '2026-04-05 10:00:00'), \
             ('00000000-0000-0000-0000-000000000003', N'Core', N'U9;u2', NULL)",
    )
    .await
    .unwrap();
    // The application's own UPDATE: append a user once, with parameters.
    let append = "UPDATE [Co] SET [Users] = COALESCE([Users] + N';', N'') + @P1 WHERE [Id] = @P2 AND (COALESCE([Users], N'') NOT LIKE N'%' + @P1 + N'%')";
    for (id, times) in [("00000000-0000-0000-0000-000000000001", 2), ("00000000-0000-0000-0000-000000000003", 1)] {
        for _ in 0..times {
            c.execute(append, &[&"u9", &uuid::Uuid::parse_str(id).unwrap()]).await.unwrap();
        }
    }
    let r = batch(&mut c, "SELECT [Users] FROM [Co] ORDER BY [Name]").await.unwrap();
    let users: Vec<Option<String>> = r[0].iter().map(|r| r.get::<&str, _>(0).map(str::to_string)).collect();
    // Core already holds 'U9' (case-insensitively): not appended again.
    assert_eq!(users, [Some("u9".to_string()), Some("u1".to_string()), Some("U9;u2".to_string())]);
    let r = batch(
        &mut c,
        "SELECT [Name] FROM [Co] WHERE [Name] = N'AC' + N'ME'; \
         SELECT [Name] FROM [Co] WHERE [Name] + N'!' = N'bolt!'; \
         SELECT [Name] FROM [Co] WHERE [Users] LIKE N'%' + N'U' + N'%' ORDER BY [Name]",
    )
    .await
    .unwrap();
    let names = |rows: &[tiberius::Row]| -> Vec<String> { rows.iter().map(|r| r.get::<&str, _>(0).unwrap().to_string()).collect() };
    assert_eq!(names(&r[0]), ["Acme"]);
    assert_eq!(names(&r[1]), ["Bolt"]);
    assert_eq!(names(&r[2]), ["Acme", "Bolt", "Core"]);
    // EF Core's `x.Placed.Value.Month == 3`, and `^`, `&`, `|`, `~` over
    // integers.
    let r = batch(
        &mut c,
        "SELECT COUNT(*) FROM [Co] AS [d] WHERE CASE WHEN [d].[Placed] IS NOT NULL THEN ~CAST(DATEPART(month, CONVERT(date, [d].[Placed])) ^ 3 AS bit) ELSE CAST(0 AS bit) END = CAST(1 AS bit) \
             AND CASE WHEN [d].[Placed] IS NOT NULL THEN ~CAST(DATEPART(year, CONVERT(date, [d].[Placed])) ^ DATEPART(year, CONVERT(date, [d].[Placed])) AS bit) ELSE CAST(0 AS bit) END = CAST(1 AS bit); \
         SELECT 6 ^ 3, 6 & 3, 6 | 3, ~6, CAST(6 ^ 6 AS bit), CAST(6 ^ 5 AS bit); \
         SELECT [d].[Name] FROM [Co] AS [d] WHERE DATEPART(month, [d].[Placed]) ^ 4 = 0",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<i32, _>(0), Some(1));
    assert_eq!((0..4).map(|i| r[1][0].get::<i32, _>(i).unwrap()).collect::<Vec<_>>(), [5, 2, 7, -7]);
    assert_eq!((r[1][0].get::<bool, _>(4), r[1][0].get::<bool, _>(5)), (Some(false), Some(true)));
    assert_eq!(names(&r[2]), ["Bolt"]);
    // ROW_NUMBER over joined tables inside a derived table, ordered by the
    // uniqueidentifier keys of both.
    batch(
        &mut c,
        "CREATE TABLE [Li] ([Id] uniqueidentifier NOT NULL PRIMARY KEY, [CoId] uniqueidentifier NOT NULL, [N] int NOT NULL); \
         INSERT INTO [Li] VALUES ('00000000-0000-0000-0000-00000000000b', '00000000-0000-0000-0000-000000000001', 20), \
             ('00000000-0000-0000-0000-00000000000a', '00000000-0000-0000-0000-000000000001', 10), \
             ('00000000-0000-0000-0000-00000000000c', '00000000-0000-0000-0000-000000000002', 30)",
    )
    .await
    .unwrap();
    let r = batch(
        &mut c,
        "SELECT [s].[Name], [s].[N] FROM (SELECT [d7].[Name], [d8].[N], ROW_NUMBER() OVER(PARTITION BY [d7].[Id] ORDER BY [d7].[Id], [d8].[Id]) AS [row] \
             FROM [Co] AS [d7] INNER JOIN [Li] AS [d8] ON [d7].[Id] = [d8].[CoId]) AS [s] WHERE [s].[row] <= 1 ORDER BY [s].[Name]",
    )
    .await
    .unwrap();
    let got: Vec<(String, i32)> = r[0].iter().map(|r| (r.get::<&str, _>(0).unwrap().to_string(), r.get::<i32, _>(1).unwrap())).collect();
    assert_eq!(got, [("Acme".to_string(), 10), ("Bolt".to_string(), 30)]);
    // An unknown column is SQL Server's 207, alone and in a join.
    for sql in [
        "SELECT [c].[Nope] FROM [Co] AS [c]",
        "SELECT [c].[Id], [c].[Nope] FROM [Co] AS [c] INNER JOIN [Li] AS [l] ON [c].[Id] = [l].[CoId]",
    ] {
        let e = batch(&mut c, sql).await.err().unwrap_or_else(|| panic!("{sql} was answered"));
        assert_eq!(number(&e), Some(207), "{sql}: {e}");
    }
}

/// The engine's `PARTITION BY HASH` through this front end: on CREATE TABLE
/// (it was dropped with the storage clauses, and a plain table reported as
/// made), and as `ALTER TABLE … PARTITION BY HASH` for a table that has
/// rows. A uniqueidentifier key partitions (its SQL Server order is only an
/// order). What there is no such thing as here is refused, not ignored: a
/// partition scheme, RANGE.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_partition_by_hash() {
    // On disk, and bounded: removed when the test is done.
    let dir = std::env::temp_dir().join(format!("rdb_tds_partition_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    struct Remove(std::path::PathBuf);
    impl Drop for Remove {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let s = start_at(true, 2601, Some(dir.clone()));
    let _remove = Remove(dir);
    let mut c = connect(&s).await;
    let (pg, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=rasterized password={PASSWORD} dbname=postgres", s.pg_port),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(conn);
    let partitions = |rows: Vec<tokio_postgres::SimpleQueryMessage>| rows.iter().filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_))).count();
    batch(
        &mut c,
        "CREATE TABLE [PtNew] ([Id] uniqueidentifier NOT NULL, [CompanyId] uniqueidentifier NOT NULL, [Name] nvarchar(50) NULL, [At] datetime2(7) NULL, \
             CONSTRAINT [PK_PtNew] PRIMARY KEY ([Id], [CompanyId])) PARTITION BY HASH ([CompanyId]) PARTITIONS 4; \
         CREATE TABLE [PtOld] ([Id] uniqueidentifier NOT NULL, [CompanyId] uniqueidentifier NOT NULL, [Name] nvarchar(50) NULL, [N] int NOT NULL, \
             CONSTRAINT [PK_PtOld] PRIMARY KEY ([Id], [CompanyId])) ON [PRIMARY]",
    )
    .await
    .unwrap();
    assert_eq!(partitions(pg.simple_query("SHOW PARTITIONS ptnew").await.unwrap()), 4);
    assert!(pg.simple_query("SHOW PARTITIONS ptold").await.is_err(), "a plain table");
    let (a, b) = ("11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222");
    for table in ["PtNew", "PtOld"] {
        let extra = if table == "PtNew" { "'2026-01-02 03:04:05.1234567'" } else { "7" };
        batch(
            &mut c,
            &format!(
                "INSERT INTO [{table}] VALUES ('00000000-0000-0000-0000-000000000001', '{a}', N'Alpha', {extra}), \
                 ('00000000-0000-0000-0000-000000000002', '{a}', N'beta', {extra}), ('01000000-0000-0000-0000-000000000000', '{b}', N'Gamma', {extra})"
            ),
        )
        .await
        .unwrap();
    }
    // A table with rows, converted in place.
    batch(&mut c, "ALTER TABLE [PtOld] PARTITION BY HASH ([CompanyId]) PARTITIONS 8").await.unwrap();
    assert_eq!(partitions(pg.simple_query("SHOW PARTITIONS ptold").await.unwrap()), 8);
    for table in ["PtNew", "PtOld"] {
        let r = batch(
            &mut c,
            &format!(
                "SELECT [Name] FROM [{table}] WHERE [CompanyId] = '{a}' AND [Name] = N'ALPHA'; \
                 SELECT [Name] FROM [{table}] ORDER BY [Id]; \
                 SELECT COUNT(*) FROM [{table}]"
            ),
        )
        .await
        .unwrap();
        let names = |rows: &[tiberius::Row]| -> Vec<String> { rows.iter().map(|r| r.get::<&str, _>(0).unwrap().to_string()).collect() };
        assert_eq!(names(&r[0]), ["Alpha"], "{table}");
        // SQL Server's uniqueidentifier order, across partitions.
        assert_eq!(names(&r[1]), ["Gamma", "Alpha", "beta"], "{table}");
        assert_eq!(r[2][0].get::<i32, _>(0), Some(3), "{table}");
    }
    let at = batch(&mut c, "SELECT [At] FROM [PtNew] WHERE [CompanyId] = '11111111-1111-1111-1111-111111111111' AND [Name] = N'beta'").await.unwrap();
    assert_eq!(
        at[0][0].get::<chrono::NaiveDateTime, _>(0),
        Some(chrono::NaiveDate::from_ymd_opt(2026, 1, 2).unwrap().and_hms_nano_opt(3, 4, 5, 123_456_700).unwrap())
    );
    for (sql, what) in [
        ("CREATE TABLE [PtR] ([Id] int NOT NULL PRIMARY KEY, [At] datetime2 NOT NULL) PARTITION BY RANGE ([At])", "only by HASH"),
        ("CREATE TABLE [PtS] ([Id] int NOT NULL PRIMARY KEY, [At] datetime2 NOT NULL) ON psMonth([At])", "partition scheme"),
        ("ALTER TABLE [PtOld] PARTITION BY LIST ([CompanyId])", "only by HASH"),
    ] {
        let e = batch(&mut c, sql).await.err().unwrap_or_else(|| panic!("{sql} was accepted"));
        let tiberius::error::Error::Server(t) = &e else { panic!("{e}") };
        assert!(t.message().contains(what), "{sql}: {e}");
    }
}

/// A grouped query sorted by an aggregate that is not in its select list
/// (EF Core's `GroupBy(…).OrderByDescending(g => g.Count()).Select(g =>
/// g.Key)`): refused as "ORDER BY term 'count(*)' is not in the SELECT
/// list". And what SQL Server's index catalogue says of a table: its
/// indexes once each under the names they were declared with, and their
/// columns (`sys.index_columns` was empty, `filter_definition` unknown, the
/// primary key listed twice).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_grouped_order_and_index_catalogue() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [Note] ([Id] int NOT NULL, [UserId] nvarchar(40) NOT NULL, [Kind] int NOT NULL, [Email] nvarchar(60) NULL, CONSTRAINT [PK_Note] PRIMARY KEY ([Id])); \
         CREATE INDEX [IX_Note_UserId_Kind] ON [Note] ([UserId], [Kind]); \
         CREATE UNIQUE INDEX [EmailIndex] ON [Note] ([Email]) WHERE [Email] IS NOT NULL; \
         INSERT INTO [Note] VALUES (1, N'ann', 1, N'a@x'), (2, N'Bob', 1, NULL), (3, N'bob', 2, N'b@x'), (4, N'BOB', 2, NULL), (5, N'cy', 1, NULL), (6, N'ann', 3, NULL)",
    )
    .await
    .unwrap();
    let r = batch(
        &mut c,
        "SELECT TOP(1) [UserId] FROM [Note] GROUP BY [UserId] ORDER BY COUNT(*) DESC; \
         SELECT [UserId] FROM [Note] GROUP BY [UserId] ORDER BY COUNT(*) DESC, [UserId]; \
         SELECT [n].[Kind], COUNT(*) AS [c] FROM [Note] AS [n] GROUP BY [n].[Kind] ORDER BY MAX([n].[Id]) DESC; \
         SELECT COUNT(*) FROM [Note] GROUP BY [Kind] ORDER BY [Kind] DESC",
    )
    .await
    .unwrap();
    let text = |rows: &[tiberius::Row]| -> Vec<String> { rows.iter().map(|r| r.get::<&str, _>(0).unwrap().to_lowercase()).collect() };
    assert_eq!(text(&r[0]), ["bob"]);
    assert_eq!(text(&r[1]), ["bob", "ann", "cy"]);
    let kinds: Vec<(i32, i32)> = r[2].iter().map(|r| (r.get::<i32, _>(0).unwrap(), r.get::<i32, _>(1).unwrap())).collect();
    assert_eq!(kinds, [(3, 1), (1, 3), (2, 2)]);
    assert_eq!(r[3].iter().map(|r| r.get::<i32, _>(0).unwrap()).collect::<Vec<_>>(), [1, 2, 3]);

    let r = batch(
        &mut c,
        "SELECT [i].[name], [i].[type_desc], [i].[is_unique], [i].[is_primary_key], [i].[filter_definition] FROM [sys].[indexes] AS [i] \
             WHERE [i].[object_id] = OBJECT_ID(N'Note') ORDER BY [i].[index_id]; \
         SELECT [i].[name], [c].[name], [ic].[key_ordinal], [ic].[is_included_column] FROM [sys].[indexes] AS [i] \
             INNER JOIN [sys].[index_columns] AS [ic] ON [i].[object_id] = [ic].[object_id] AND [i].[index_id] = [ic].[index_id] \
             INNER JOIN [sys].[columns] AS [c] ON [ic].[object_id] = [c].[object_id] AND [ic].[column_id] = [c].[column_id] \
             WHERE [i].[object_id] = OBJECT_ID(N'Note') ORDER BY [i].[index_id], [ic].[key_ordinal]",
    )
    .await
    .unwrap();
    let indexes: Vec<(String, String, bool, bool)> = r[0]
        .iter()
        .map(|r| (r.get::<&str, _>(0).unwrap().to_string(), r.get::<&str, _>(1).unwrap().to_string(), r.get::<bool, _>(2).unwrap(), r.get::<bool, _>(3).unwrap()))
        .collect();
    assert_eq!(
        indexes,
        [
            ("PK_Note".to_string(), "CLUSTERED".to_string(), true, true),
            ("EmailIndex".to_string(), "NONCLUSTERED".to_string(), true, false),
            ("IX_Note_UserId_Kind".to_string(), "NONCLUSTERED".to_string(), false, false),
        ]
    );
    let columns: Vec<(String, String, i32)> =
        r[1].iter().map(|r| (r.get::<&str, _>(0).unwrap().to_string(), r.get::<&str, _>(1).unwrap().to_string(), i32::from(r.get::<u8, _>(2).unwrap()))).collect();
    assert_eq!(
        columns,
        [
            ("PK_Note".to_string(), "Id".to_string(), 1),
            ("EmailIndex".to_string(), "Email".to_string(), 1),
            ("IX_Note_UserId_Kind".to_string(), "UserId".to_string(), 1),
            ("IX_Note_UserId_Kind".to_string(), "Kind".to_string(), 2),
        ]
    );
}

/// A result of many rows with large `nvarchar(max)` and `varbinary(max)`
/// values, several a row, read whole with TLS and without: every value as
/// it was written. The values cross packets, and each `max` value goes out
/// in chunks that end with their packet (`tds::put_plp`): sent as one chunk
/// across packets, Microsoft.Data.SqlClient failed on a `SELECT *` over
/// such a table after a few hundred rows or waited for ever (it is its
/// reader that the chunking is for; this client reads either).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_large_max_values_stream() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [Big] ([Id] int NOT NULL PRIMARY KEY, [A] nvarchar(max) NULL, [N] int NOT NULL, [B] nvarchar(max) NULL, [Raw] varbinary(max) NULL, [C] nvarchar(max) NOT NULL)",
    )
    .await
    .unwrap();
    const ROWS: i32 = 240;
    // Lengths around a packet's payload and far past it, an empty string, a
    // NULL, and text outside ASCII (two and four bytes of UTF-16 a letter).
    let text = |k: i32, salt: u32| -> String {
        let len = match k % 8 {
            0 => 0,
            1 => 1,
            2 => 3990 + k as usize,
            3 => 4096,
            4 => 9000 + 7 * k as usize,
            5 => 20_001,
            6 => 131,
            _ => 4000 - k as usize,
        };
        (0..len).map(|i| ['a', 'ж', 'é', '😀', 'z'][(i + salt as usize + k as usize) % 5]).collect()
    };
    let raw = |k: i32| -> Option<Vec<u8>> { (k % 5 != 0).then(|| (0..(k as usize * 97) % 11_000).map(|i| (i * 31 + k as usize) as u8).collect()) };
    for chunk in (1..=ROWS).collect::<Vec<_>>().chunks(8) {
        for &k in chunk {
            let a = (k % 7 != 0).then(|| text(k, 1));
            let b = (k % 3 != 0).then(|| text(k + 3, 2));
            c.execute(
                "INSERT INTO [Big] ([Id], [A], [N], [B], [Raw], [C]) VALUES (@P1, @P2, @P3, @P4, @P5, @P6)",
                &[&k, &a, &(k * 3), &b, &raw(k), &text(k + 5, 3)],
            )
            .await
            .unwrap();
        }
    }
    let check = |rows: &[tiberius::Row]| {
        assert_eq!(rows.len(), ROWS as usize);
        for (row, k) in rows.iter().zip(1..=ROWS) {
            assert_eq!(row.get::<i32, _>(0), Some(k));
            assert_eq!(row.get::<&str, _>(1).map(str::to_string), (k % 7 != 0).then(|| text(k, 1)), "A of {k}");
            assert_eq!(row.get::<i32, _>(2), Some(k * 3));
            assert_eq!(row.get::<&str, _>(3).map(str::to_string), (k % 3 != 0).then(|| text(k + 3, 2)), "B of {k}");
            assert_eq!(row.get::<&[u8], _>(4).map(<[u8]>::to_vec), raw(k), "Raw of {k}");
            assert_eq!(row.get::<&str, _>(5), Some(text(k + 5, 3).as_str()), "C of {k}");
        }
    };
    // Under TLS (each packet its own record).
    let r = batch(&mut c, "SELECT * FROM [Big] ORDER BY [Id]").await.unwrap();
    check(&r[0]);
    // And without: the packets back to back on the socket.
    let mut plain = config(&s, PASSWORD, EncryptionLevel::NotSupported);
    plain.database("postgres");
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", s.port)).await.unwrap();
    tcp.set_nodelay(true).unwrap();
    let mut p = Client::connect(plain, tcp.compat_write()).await.expect("a connection without TLS");
    let r = batch(&mut p, "SELECT * FROM [Big] ORDER BY [Id]").await.unwrap();
    check(&r[0]);
    let r = batch(&mut p, "SELECT [C], [Id] FROM [Big] WHERE [Id] % 8 = 5 ORDER BY [Id] DESC; SELECT COUNT(*) FROM [Big]").await.unwrap();
    assert_eq!(r[0].len(), 30);
    assert!(r[0].iter().all(|row| row.get::<&str, _>(0).is_some_and(|c| c.chars().count() == text(row.get::<i32, _>(1).unwrap() + 5, 3).chars().count())));
    assert_eq!(r[1][0].get::<i32, _>(0), Some(ROWS));
}

/// NULLs sort first ascending and last descending, as SQL Server's (NULL is
/// its least value); the engine put them last ascending. And a sort by a
/// nullable `datetime2(7)` then a uniqueidentifier with TOP took the server
/// down: the GUID's key term shifted the sort keys' positions past the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_null_order_and_mixed_keys() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [Ord] ([Id] uniqueidentifier NOT NULL PRIMARY KEY, [Created] datetime2 NULL, [N] int NULL); \
         INSERT INTO [Ord] ([Id], [Created], [N]) VALUES \
         ('00000000-0000-0000-0000-000000000003', NULL, 3), ('00000000-0000-0000-0000-000000000002', '2026-01-01 10:00:00.1234567', 2), \
         ('00000000-0000-0000-0000-000000000001', NULL, NULL), ('01000000-0000-0000-0000-000000000000', '2026-01-01 10:00:00.1234561', 1)",
    )
    .await
    .unwrap();
    let ids = |r: &[tiberius::Row]| -> Vec<String> { r.iter().map(|r| r.get::<uuid::Uuid, _>(0).unwrap().to_string()[..8].to_string() + &r.get::<uuid::Uuid, _>(0).unwrap().to_string()[34..]).collect() };
    let r = batch(&mut c, "SELECT TOP(10) [Id], [Created] FROM [Ord] ORDER BY [Created], [Id]").await.unwrap();
    // NULL first (then by Id in SQL Server's order), then the two by their
    // seventh digit.
    assert_eq!(ids(&r[0]), ["0000000001", "0000000003", "0100000000", "0000000002"]);
    let r = batch(&mut c, "SELECT [N] FROM [Ord] ORDER BY [N]; SELECT [N] FROM [Ord] ORDER BY [N] DESC").await.unwrap();
    let ns = |r: &[tiberius::Row]| -> Vec<Option<i32>> { r.iter().map(|r| r.get::<i32, _>(0)).collect() };
    assert_eq!(ns(&r[0]), [None, Some(1), Some(2), Some(3)]);
    assert_eq!(ns(&r[1]), [Some(3), Some(2), Some(1), None]);
    let r = batch(&mut c, "SELECT [N], ROW_NUMBER() OVER (ORDER BY [N]) FROM [Ord] ORDER BY [N]").await.unwrap();
    assert_eq!(r[0][0].get::<i64, _>(1), Some(1));
    assert_eq!(r[0][0].get::<i32, _>(0), None);
}

/// A catalogue lookup for one table (`WHERE TABLE_NAME = @t`, what EF Core
/// and copy tools send per table) builds only that table's rows: every
/// table's were built and filtered, seconds a lookup with a hundred
/// tables. What reads more than one table still sees them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_catalogue_lookup_for_one_table() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    let mut ddl = String::new();
    for k in 0..60 {
        ddl.push_str(&format!("CREATE TABLE [DenevCloud.ERP.T{k}] ([Id] int PRIMARY KEY, [Name] nvarchar(20) NULL, [At] datetime2 NULL); "));
    }
    batch(&mut c, &ddl).await.unwrap();
    let started = std::time::Instant::now();
    for k in 0..60 {
        let r = c
            .query(
                "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = @P1 AND TABLE_NAME = @P2 ORDER BY ORDINAL_POSITION",
                &[&"dbo", &format!("denevcloud.erp.t{k}")],
            )
            .await
            .unwrap()
            .into_first_result()
            .await
            .unwrap();
        assert_eq!(texts(&r).into_iter().flatten().collect::<Vec<_>>(), ["Id", "Name", "At"]);
    }
    let per_lookup = started.elapsed() / 60;
    assert!(per_lookup < std::time::Duration::from_millis(500), "{per_lookup:?} a lookup");
    // An OR, a lookup by another column, and none: every table's rows.
    let r = batch(
        &mut c,
        "SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = N'DenevCloud.ERP.T1' OR TABLE_NAME = N'DenevCloud.ERP.T2'; \
         SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE COLUMN_NAME = N'Name'; \
         SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES",
    )
    .await
    .unwrap();
    assert_eq!(int(&r[0]), [6]);
    assert_eq!(int(&r[1]), [60]);
    assert_eq!(int(&r[2]), [60]);
}

/// SUM and AVG of an int column are ints, as SQL Server's (AVG cut toward
/// zero): the engine answered a bigint, which EF Core's GetInt32 refuses,
/// and an exact average (3.5 where SQL Server says 3).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_int_sum_and_avg() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [Q] ([Id] int PRIMARY KEY, [G] int NOT NULL, [N] int NOT NULL, [S] smallint NOT NULL, [B] bigint NOT NULL, [D] decimal(10,2) NOT NULL); \
         INSERT INTO [Q] VALUES (1, 1, 5, 5, 5, 1.25), (2, 1, 2, 2, 2, 2.50), (3, 2, -3, -3, -3, 0), (4, 2, -2, -2, -2, 0)",
    )
    .await
    .unwrap();
    let r = batch(
        &mut c,
        "SELECT [G], SUM([N]), AVG([N]), SUM([S]), AVG([S]) FROM [Q] GROUP BY [G] ORDER BY [G]; \
         SELECT SUM([B]), SUM([D]) FROM [Q]",
    )
    .await
    .unwrap();
    let row = |k: usize| -> (i32, i32, i32, i32) {
        let r = &r[0][k];
        (r.get::<i32, _>(1).unwrap(), r.get::<i32, _>(2).unwrap(), r.get::<i32, _>(3).unwrap(), r.get::<i32, _>(4).unwrap())
    };
    assert_eq!(row(0), (7, 3, 7, 3));
    // Toward zero: -2.5 is -2.
    assert_eq!(row(1), (-5, -2, -5, -2));
    // A bigint's SUM stays a bigint, a decimal's a decimal.
    assert_eq!(r[1][0].get::<i64, _>(0), Some(2));
    assert_eq!(r[1][0].get::<rust_decimal::Decimal, _>(1).map(|d| d.to_string()), Some("3.75".to_string()));
}

/// A decimal expression has SQL Server's type, not one its values suggest:
/// EF Core's `COALESCE([WholePrice], 0.0)` over a decimal(19,6) column,
/// sent with typed parameters, came back with scale 1 (0.0 for 0.000000).
/// And `COUNT(DISTINCT x)` is an int: it was refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_decimal_types_and_count_distinct() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [Pr] ([Id] int PRIMARY KEY, [ProductId] uniqueidentifier NOT NULL, [PriceType] int NOT NULL, \
         [WholePrice] decimal(19,6) NULL, [Qty] int NOT NULL); \
         INSERT INTO [Pr] VALUES (1, '3e84a183-b6c9-41da-951f-c2d3bb610290', 100, 0, -3), \
         (2, '3e84a183-b6c9-41da-951f-c2d3bb610290', 200, 12.5, 4), (3, '00000000-0000-0000-0000-000000000001', 100, NULL, 2)",
    )
    .await
    .unwrap();
    let product = uuid::Uuid::parse_str("3e84a183-b6c9-41da-951f-c2d3bb610290").unwrap();
    let r = c
        .query(
            "SELECT TOP(1) COALESCE([d].[WholePrice], 0.0), [d].[WholePrice] + 1, [d].[WholePrice] * 2, SUM([d].[WholePrice]) OVER () \
             FROM [Pr] AS [d] WHERE [d].[ProductId] = @P1 AND [d].[PriceType] = @P2",
            &[&product, &100i32],
        )
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    let dec = |k: usize| r[0].get::<rust_decimal::Decimal, _>(k).map(|d| d.to_string());
    assert_eq!(dec(0), Some("0.000000".to_string()));
    assert_eq!(dec(1), Some("1.000000".to_string()));
    // SQL Server's product type: p1 + p2 + 1 digits, s1 + s2 places (19,6 * 1,0).
    assert_eq!(dec(2), Some("0.000000".to_string()));
    let r = batch(
        &mut c,
        "SELECT COALESCE([WholePrice], 0.0) FROM [Pr] WHERE [Id] = 3; \
         SELECT COUNT(DISTINCT [ProductId]), COUNT(DISTINCT [PriceType]) AS [Types] FROM [Pr]; \
         SELECT SUM([Qty]), MIN([Qty]) FROM [Pr]",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].get::<rust_decimal::Decimal, _>(0).map(|d| d.to_string()), Some("0.000000".to_string()));
    assert_eq!(r[1][0].get::<i32, _>(0), Some(2));
    assert_eq!(r[1][0].get::<i32, _>(1), Some(2));
    assert_eq!(r[1][0].columns()[0].name(), "");
    assert_eq!(r[1][0].columns()[1].name(), "Types");
    // A negative literal in VALUES (written `- 3`, refused).
    assert_eq!(r[2][0].get::<i32, _>(0), Some(3));
    assert_eq!(r[2][0].get::<i32, _>(1), Some(-3));
}

/// Rows tied on a first key are ordered by a uniqueidentifier second key in
/// SQL Server's order, also through a LEFT JOIN and with the first key also
/// selected through a CAST (the product page's variant list differed from
/// Azure's in 11 places).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_guid_tiebreak_through_a_left_join() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    // In SQL Server's order: b < cc < a < d.
    let (a, b, cc, d) = (
        "00000000-0000-0000-0000-000000000001",
        "01000000-0000-0000-0000-000000000000",
        "00000000-0000-0000-0001-000000000000",
        "00000000-0000-0000-0000-010000000000",
    );
    batch(
        &mut c,
        &format!(
            "CREATE TABLE [VT] ([Id] uniqueidentifier NOT NULL PRIMARY KEY, [PublicName] nvarchar(20) NULL); \
             CREATE TABLE [V] ([Id] uniqueidentifier NOT NULL, [VariantTypeId] uniqueidentifier NULL, [ListingOrder] tinyint NOT NULL, \
             [Hidden] bit NOT NULL, [N] int NOT NULL, CONSTRAINT [PK_V] PRIMARY KEY ([Id])); \
             INSERT INTO [VT] VALUES ('{a}', N'Colour'); \
             INSERT INTO [V] VALUES ('{a}', '{a}', 1, 0, 1), ('{b}', NULL, 1, 0, 2), ('{cc}', '{a}', 1, 0, 3), ('{d}', NULL, 0, 0, 4)"
        ),
    )
    .await
    .unwrap();
    let r = batch(
        &mut c,
        "SELECT [d0].[PublicName] AS [TypeName], CAST([d].[ListingOrder] AS int) AS [VariantListingOrder], [d].[N] \
         FROM [V] AS [d] LEFT JOIN [VT] AS [d0] ON [d].[VariantTypeId] = [d0].[Id] \
         WHERE [d].[Hidden] = CAST(0 AS bit) ORDER BY [d].[ListingOrder], [d].[Id]",
    )
    .await
    .unwrap();
    let ns: Vec<i32> = r[0].iter().map(|r| r.get::<i32, _>(2).unwrap()).collect();
    // ListingOrder 0 first (d), then the three tied at 1 by Id: b, cc, a.
    assert_eq!(ns, [4, 2, 3, 1]);
    // With the sort key also selected (`[d].[Id]` in the list): the ORDER BY
    // went out as the output's name, which the join's sort could not trace
    // to the column's order.
    let r = batch(
        &mut c,
        "SELECT CAST([d].[ListingOrder] AS int) AS [VariantListingOrder], [d].[Id], [d].[N] \
         FROM [V] AS [d] LEFT JOIN [VT] AS [d0] ON [d].[VariantTypeId] = [d0].[Id] ORDER BY [d].[ListingOrder], [d].[Id]",
    )
    .await
    .unwrap();
    assert_eq!(r[0].iter().map(|r| r.get::<i32, _>(2).unwrap()).collect::<Vec<_>>(), [4, 2, 3, 1]);
    // The same filtered to the tied rows, as the product page reads them.
    let r = batch(
        &mut c,
        "SELECT [d].[N] FROM [V] AS [d] LEFT JOIN [VT] AS [d0] ON [d].[VariantTypeId] = [d0].[Id] \
         WHERE [d].[ListingOrder] = 1 ORDER BY [d].[ListingOrder], [d].[Id]; \
         SELECT IS_NULLABLE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = N'V' AND COLUMN_NAME = N'ListingOrder'",
    )
    .await
    .unwrap();
    assert_eq!(r[0].iter().map(|r| r.get::<i32, _>(0).unwrap()).collect::<Vec<_>>(), [2, 3, 1]);
    // NOT NULL, reported as such (every column but the key read YES).
    assert_eq!(texts(&r[1]), [Some("NO".to_string())]);
    assert!(batch(&mut c, "INSERT INTO [V] ([Id], [ListingOrder], [Hidden], [N]) VALUES (NEWID(), NULL, 0, 9)").await.is_err());
}

/// EF Core's category page: products joined to their category, the first
/// image a subquery in the select list, `TOP(@p)` over an order of both
/// tables. The subquery ran for every product the category has before the
/// TOP kept nine (432 ms against SQL Server's 40); the rows the TOP keeps
/// are the join's to decide, and are taken first. The answer is the one
/// written: the case-insensitive filter on the joined table, the order by a
/// uniqueidentifier, a product with no image, the joined table's
/// `datetime2(7)` to its seventh digit, and the columns' names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_top_before_a_subquery_through_a_join() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    let guid = |kind: u8, n: u32| format!("{kind:02x}000000-0000-0000-0000-{n:012x}");
    batch(
        &mut c,
        "CREATE TABLE [Cat] ([Id] uniqueidentifier PRIMARY KEY, [Slang] nvarchar(50) NOT NULL, [Made] datetime2(7) NOT NULL); \
         CREATE TABLE [Prod] ([Id] uniqueidentifier PRIMARY KEY, [Name] nvarchar(50) NOT NULL, [CategoryId] uniqueidentifier NULL, \
             [Status] int NOT NULL, [ListingOrder] int NOT NULL, [Price] decimal(18,2) NULL); \
         CREATE TABLE [Img] ([Id] int PRIMARY KEY, [ProductId] uniqueidentifier NOT NULL, [Url] nvarchar(100) NOT NULL, [ListingOrder] int NOT NULL); \
         CREATE INDEX [IX_Img_Product] ON [Img] ([ProductId])",
    )
    .await
    .unwrap();
    batch(
        &mut c,
        &format!(
            "INSERT INTO [Cat] VALUES ('{}', N'phone-cases', '2026-01-02 03:04:05.1234567'), ('{}', N'other', '2026-01-02 03:04:05.7654321')",
            guid(0xc0, 1),
            guid(0xc0, 2)
        ),
    )
    .await
    .unwrap();
    // Forty products: one in four in the other category, one in ten in
    // none, one in seven not on sale. Two images for two products of three,
    // the second listed first.
    let category = |i: u32| if i % 10 == 0 { None } else { Some(if i % 4 == 0 { 2 } else { 1 }) };
    let on_sale = |i: u32| i % 7 != 0;
    let listing = |i: u32| i % 5;
    let products: Vec<String> = (1..=40u32)
        .map(|i| {
            let cat = category(i).map_or("NULL".to_string(), |c| format!("'{}'", guid(0xc0, c)));
            let price = if i % 9 == 0 { "NULL".to_string() } else { format!("{i}.50") };
            format!("('{}', N'p{i}', {cat}, {}, {}, {price})", guid(0xa0, i), u8::from(on_sale(i)), listing(i))
        })
        .collect();
    batch(&mut c, &format!("INSERT INTO [Prod] VALUES {}", products.join(", "))).await.unwrap();
    let images: Vec<String> = (1..=40u32)
        .filter(|i| i % 3 != 0)
        .flat_map(|i| [format!("({}, '{}', N'i{i}a', 2)", i * 2, guid(0xa0, i)), format!("({}, '{}', N'i{i}b', 1)", i * 2 + 1, guid(0xa0, i))])
        .collect();
    batch(&mut c, &format!("INSERT INTO [Img] VALUES {}", images.join(", "))).await.unwrap();

    let mut kept: Vec<u32> = (1..=40).filter(|i| category(*i) == Some(1) && on_sale(*i)).collect();
    kept.sort_by_key(|i| (std::cmp::Reverse(listing(*i)), *i));
    assert!(kept.len() > 9);
    let sql = "SELECT TOP(@P3) [d].[Name], ROUND(COALESCE([d].[Price], 0.0), 2), \
               (SELECT TOP(1) [d1].[Url] FROM [Img] AS [d1] WHERE [d].[Id] = [d1].[ProductId] ORDER BY [d1].[ListingOrder]), \
               [d].[Id], [d0].[Id], [d0].[Made], [d0].[Slang] AS [Category] \
               FROM [Prod] AS [d] LEFT JOIN [Cat] AS [d0] ON [d].[CategoryId] = [d0].[Id] \
               WHERE [d].[Status] = @P1 AND [d0].[Slang] = @P2 \
               ORDER BY [d].[ListingOrder] DESC, [d].[Id], [d0].[Id]";
    for top in [9i32, 3, 100] {
        let r = c.query(sql, &[&1i32, &"PHONE-cases", &top]).await.unwrap().into_first_result().await.unwrap();
        let names: Vec<String> = r[0].columns().iter().map(|c| c.name().to_string()).collect();
        assert_eq!(names[0], "Name");
        assert_eq!(names[3..], ["Id", "Id", "Made", "Category"]);
        let got: Vec<_> = r
            .iter()
            .map(|r| {
                use chrono::Timelike;
                let made = r.get::<chrono::NaiveDateTime, _>(5).unwrap();
                (
                    r.get::<&str, _>(0).unwrap().to_string(),
                    r.get::<&str, _>(2).map(str::to_string),
                    r.get::<uuid::Uuid, _>(3).unwrap().to_string(),
                    r.get::<uuid::Uuid, _>(4).unwrap().to_string(),
                    format!("{}.{:07}", made.format("%Y-%m-%d %H:%M:%S"), made.nanosecond() / 100),
                    r.get::<&str, _>(6).unwrap().to_string(),
                )
            })
            .collect();
        let want: Vec<_> = kept
            .iter()
            .take(top as usize)
            .map(|i| {
                (
                    format!("p{i}"),
                    (i % 3 != 0).then(|| format!("i{i}b")),
                    guid(0xa0, *i),
                    guid(0xc0, 1),
                    "2026-01-02 03:04:05.1234567".to_string(),
                    "phone-cases".to_string(),
                )
            })
            .collect();
        assert_eq!(got, want, "TOP {top}");
    }
}

/// SQL Server's `ROUND` rounds the value and keeps its type: over a
/// `decimal(19,6)` the answer is still one (7.99 comes back 7.990000),
/// where PostgreSQL's `round(x, 2)` is a numeric of two places, and the
/// application read a price of another scale than SQL Server sent. A float
/// stays a float (the statement was refused: PostgreSQL has no
/// `round(double precision, integer)`), an integer an integer. Half away
/// from zero; a third argument that is not 0 truncates.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_round_keeps_the_type() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [Rnd] ([Id] int PRIMARY KEY, [Price] decimal(19,6) NULL, [P2] decimal(18,2) NULL, [F] float NULL, [N] int NULL, [B] bigint NULL); \
         INSERT INTO [Rnd] VALUES (1, 7.99, 7.99, 7.987, 12345, 9876543210), (2, NULL, NULL, NULL, NULL, NULL), \
             (3, 1.234567, 1.23, -2.5, -12355, -15), (4, 2.5, 0.05, 0.125, 7, 5)",
    )
    .await
    .unwrap();
    let dec = |r: &tiberius::Row, i: usize| r.get::<tiberius::numeric::Numeric, _>(i).map(|n| (n.value(), n.scale()));
    // Decimals: the column's scale whatever the places, NULL kept, and a
    // COALESCE under it (EF Core's `ROUND(COALESCE([d].[Price], 0.0), 2)`).
    let r = batch(
        &mut c,
        "SELECT ROUND([Price], 2), ROUND([Price], 0), ROUND([Price], -1), ROUND([P2], 1), ROUND([P2], 4), ROUND([Price], 2, 1), \
             ROUND(COALESCE([Price], 0.0), 2) FROM [Rnd] ORDER BY [Id]",
    )
    .await
    .unwrap();
    let got: Vec<Vec<Option<(i128, u8)>>> = r[0].iter().map(|r| (0..7).map(|i| dec(r, i)).collect()).collect();
    let six = |units: i128| Some((units, 6u8));
    let two = |units: i128| Some((units, 2u8));
    assert_eq!(
        got,
        [
            vec![six(7_990_000), six(8_000_000), six(10_000_000), two(800), two(799), six(7_990_000), six(7_990_000)],
            vec![None, None, None, None, None, None, six(0)],
            vec![six(1_230_000), six(1_000_000), six(0), two(120), two(123), six(1_230_000), six(1_230_000)],
            vec![six(2_500_000), six(3_000_000), six(0), two(10), two(5), six(2_500_000), six(2_500_000)],
        ]
    );
    // Floats and integers, each in its own type.
    let r = batch(
        &mut c,
        "SELECT ROUND([F], 2), ROUND([F], 0), ROUND([F], 1, 1), ROUND([N], -2), ROUND([N], 1), ROUND([B], -1) FROM [Rnd] ORDER BY [Id]",
    )
    .await
    .unwrap();
    let got: Vec<_> = r[0]
        .iter()
        .map(|r| (r.get::<f64, _>(0), r.get::<f64, _>(1), r.get::<f64, _>(2), r.get::<i32, _>(3), r.get::<i32, _>(4), r.get::<i64, _>(5)))
        .collect();
    assert_eq!(
        got,
        [
            (Some(7.99), Some(8.0), Some(7.9), Some(12300), Some(12345), Some(9_876_543_210)),
            (None, None, None, None, None, None),
            (Some(-2.5), Some(-3.0), Some(-2.5), Some(-12400), Some(-12355), Some(-20)),
            (Some(0.13), Some(0.0), Some(0.1), Some(0), Some(7), Some(10)),
        ]
    );
    // Through a join, in its WHERE and its ORDER BY, over a computed value.
    let r = batch(
        &mut c,
        "SELECT [a].[Id], ROUND([a].[Price] * 2, 2), ROUND([b].[P2], 0) FROM [Rnd] AS [a] INNER JOIN [Rnd] AS [b] ON [a].[Id] = [b].[Id] \
         WHERE ROUND([a].[P2], 1) <> 1.2 ORDER BY ROUND([b].[Price], 0) DESC, [a].[Id]",
    )
    .await
    .unwrap();
    let got: Vec<_> = r[0].iter().map(|r| (r.get::<i32, _>(0).unwrap(), dec(r, 1), dec(r, 2))).collect();
    assert_eq!(got, [(1, six(15_980_000), two(800)), (4, six(5_000_000), two(0))]);
}

/// What EF Core's SQL Server provider writes for a byte constant and for a
/// list: `CAST(1 AS tinyint)` ("cast to 'utinyint' is not supported yet")
/// and `OPENJSON(@list)` ("'OPENJSON' is not supported").
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_tinyint_cast_and_openjson() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [State] ([Id] tinyint PRIMARY KEY, [Watermark] bigint NOT NULL); \
         INSERT INTO [State] VALUES (0, 10), (1, 11), (200, 12), (255, 13); \
         CREATE TABLE [Product] ([ProductId] uniqueidentifier PRIMARY KEY, [N] int NOT NULL, [Name] nvarchar(20) NULL); \
         INSERT INTO [Product] VALUES ('00000000-0000-0000-0000-000000000001', 1, N'one'), \
           ('00000000-0000-0000-0000-000000000002', 2, N'two'), ('00000000-0000-0000-0000-000000000003', 3, NULL)",
    )
    .await
    .unwrap();

    // A byte compared with a constant, as EF Core writes it.
    let r = batch(&mut c, "SELECT TOP(2) [d].[Id], [d].[Watermark] FROM [dbo].[State] AS [d] WHERE [d].[Id] = CAST(1 AS tinyint)").await.unwrap();
    assert_eq!(r[0].len(), 1);
    assert_eq!(r[0][0].get::<u8, _>(0), Some(1));
    assert_eq!(r[0][0].get::<i64, _>(1), Some(11));
    let r = batch(&mut c, "SELECT [d].[Watermark] FROM [State] AS [d] WHERE [d].[Id] >= CAST(200 AS tinyint) ORDER BY [d].[Id]").await.unwrap();
    assert_eq!(r[0].iter().map(|r| r.get::<i64, _>(0).unwrap()).collect::<Vec<_>>(), [12, 13]);
    // The cast's own value and type, at both ends of the range.
    let r = batch(&mut c, "SELECT CAST(0 AS tinyint), CAST(255 AS tinyint), CAST(N'7' AS tinyint), CAST(1.6 AS tinyint), CAST(NULL AS tinyint)").await.unwrap();
    let got: Vec<Option<u8>> = (0..5).map(|k| r[0][0].get::<u8, _>(k)).collect();
    // A fraction is cut, as SQL Server does, not rounded.
    assert_eq!(got, [Some(0), Some(255), Some(7), Some(1), None]);
    for sql in ["SELECT CAST(N'1.6' AS tinyint)", "SELECT CAST(N'1.6' AS int)"] {
        let e = batch(&mut c, sql).await.expect_err(sql);
        assert_eq!(number(&e), Some(245), "{sql}: {e}");
    }
    // Past it: an overflow, never the low byte.
    for sql in ["SELECT CAST(256 AS tinyint)", "SELECT CAST(-1 AS tinyint)", "SELECT CAST(N'300' AS tinyint)", "SELECT [Id] FROM [State] WHERE [Watermark] = CAST(999 AS tinyint)"] {
        let e = batch(&mut c, sql).await.expect_err(sql);
        assert_eq!(number(&e), Some(8115), "{sql}: {e}");
    }

    // `ids.Contains(p.ProductId)`: the list as a JSON array parameter.
    let contains = "SELECT [d].[N] FROM [Product] AS [d] WHERE [d].[ProductId] IN (SELECT [p].[value] FROM OPENJSON(@P1) WITH ([value] uniqueidentifier '$') AS [p]) ORDER BY [d].[N]";
    let ns = |rows: Vec<tiberius::Row>| rows.iter().map(|r| r.get::<i32, _>(0).unwrap()).collect::<Vec<_>>();
    let list = r#"["00000000-0000-0000-0000-000000000003","00000000-0000-0000-0000-000000000001","00000000-0000-0000-0000-00000000000f"]"#;
    let r = c.query(contains, &[&list]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(ns(r), [1, 3]);
    // Another list through the same text: nothing of the first is kept.
    let r = c.query(contains, &[&r#"["00000000-0000-0000-0000-000000000002"]"#]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(ns(r), [2]);
    // An empty list holds nothing, and everything is outside it; so is a NULL one.
    let r = c.query(contains, &[&"[]"]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(ns(r), [] as [i32; 0]);
    let outside = "SELECT [d].[N] FROM [Product] AS [d] WHERE [d].[N] NOT IN (SELECT [p].[value] FROM OPENJSON(@P1) WITH ([value] int '$') AS [p]) ORDER BY [d].[N]";
    let r = c.query(outside, &[&"[]"]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(ns(r), [1, 2, 3]);
    let r = c.query(outside, &[&Option::<&str>::None]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(ns(r), [1, 2, 3]);
    let r = c.query(outside, &[&"[2, 9]"]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(ns(r), [1, 3]);
    // A NULL in the list: nothing is known to be outside it.
    let r = c.query(outside, &[&"[2, null]"]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(ns(r), [] as [i32; 0]);
    // Strings, with a quote, and an integer list beside another parameter.
    let r = c
        .query(
            "SELECT [d].[N] FROM [Product] AS [d] WHERE [d].[Name] IN (SELECT [n].[value] FROM OPENJSON(@P1) WITH ([value] nvarchar(20) '$') AS [n]) AND [d].[N] > @P2 ORDER BY [d].[N]",
            &[&r#"["one","two","it's"]"#, &1i32],
        )
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(ns(r), [2]);

    // The relation itself: joined, filtered and counted.
    let r = c
        .query(
            "SELECT [d].[N], [p].[value] FROM [Product] AS [d] INNER JOIN OPENJSON(@P1) WITH ([value] int '$') AS [p] ON [d].[N] = [p].[value] ORDER BY [d].[N]",
            &[&"[3, 1, 7]"],
        )
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(r.iter().map(|r| (r.get::<i32, _>(0).unwrap(), r.get::<i32, _>(1).unwrap())).collect::<Vec<_>>(), [(1, 1), (3, 3)]);
    let r = c.query("SELECT COUNT(*) FROM OPENJSON(@P1) WITH ([value] int '$') AS [p]", &[&"[]"]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(r[0].get::<i32, _>(0), Some(0));
    let r = c
        .query("SELECT [d].[N] FROM [Product] AS [d] WHERE EXISTS (SELECT 1 FROM OPENJSON(@P1) WITH ([value] int '$') AS [p] WHERE [p].[value] = [d].[N]) ORDER BY [d].[N]", &[&"[2, 3]"])
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(ns(r), [2, 3]);

    // The bare form: key, value and type of each element, or of each member.
    let r = c
        .query("SELECT [p].[key], [p].[value], [p].[type] FROM OPENJSON(@P1) AS [p] ORDER BY CAST([p].[key] AS int)", &[&r#"["a", 2.5, null, true, [1], {"k": 1}]"#])
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    let got: Vec<(String, Option<String>, i32)> = r
        .iter()
        .map(|r| (r.get::<&str, _>(0).unwrap().to_string(), r.get::<&str, _>(1).map(str::to_string), r.get::<i32, _>(2).unwrap()))
        .collect();
    let row = |k: &str, v: Option<&str>, t: i32| (k.to_string(), v.map(str::to_string), t);
    assert_eq!(
        got,
        [row("0", Some("a"), 1), row("1", Some("2.5"), 2), row("2", None, 0), row("3", Some("true"), 3), row("4", Some("[1]"), 4), row("5", Some(r#"{"k":1}"#), 5)]
    );
    let r = batch(&mut c, r#"SELECT [key], [value] FROM OPENJSON(N'{"b": 1, "a": "x"}') ORDER BY [key]"#).await.unwrap();
    assert_eq!(texts(&r[0]), [Some("a".to_string()), Some("b".to_string())]);
    // The bare form as EF Core joins it, in the list's order.
    let r = c
        .query(
            "SELECT [d].[N] FROM OPENJSON(@P1) AS [i] INNER JOIN [Product] AS [d] ON CAST([i].[value] AS int) = [d].[N] ORDER BY CAST([i].[key] AS int)",
            &[&"[3, 1]"],
        )
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(ns(r), [3, 1]);

    // Objects by column: a default path, a given one, a missing member.
    let r = batch(
        &mut c,
        r#"DECLARE @j nvarchar(max) = N'[{"Id": 2, "Tag": {"Name": "x"}}, {"Id": 5}]';
           SELECT o.[Id], o.[Name] FROM OPENJSON(@j) WITH ([Id] int, [Name] nvarchar(10) '$.Tag.Name') AS o ORDER BY o.[Id]"#,
    )
    .await
    .unwrap();
    let got: Vec<(i32, Option<String>)> = r[0].iter().map(|r| (r.get::<i32, _>(0).unwrap(), r.get::<&str, _>(1).map(str::to_string))).collect();
    assert_eq!(got, [(2, Some("x".to_string())), (5, None)]);

    // Not JSON, and JSON read from a row beside it in a plain join: said, not answered.
    let e = c.query("SELECT [value] FROM OPENJSON(@P1)", &[&"[1,"]).await.err().expect("malformed JSON");
    assert_eq!(number(&e), Some(13609), "{e}");
    let e = batch(&mut c, "SELECT o.[value] FROM [Product] AS [d] INNER JOIN OPENJSON([d].[Name]) AS o ON 1 = 1").await.unwrap_err();
    assert_eq!(number(&e), Some(40000), "{e}");
}

/// `COL_LENGTH('table', 'column')`, which migration scripts guard a column
/// change with: its bytes as SQL Server counts them, NULL for none such.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_col_length() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [dbo].[Widths] ([Id] int PRIMARY KEY, [Name] nvarchar(40) NOT NULL, [Code] nchar(3) NULL, [Body] nvarchar(max) NULL, \
         [Flag] bit NOT NULL, [Tiny] tinyint NULL, [Small] smallint NULL, [Big] bigint NULL, [Price] decimal(18,2) NULL, [Few] decimal(9,2) NULL, \
         [Wide] decimal(38,4) NULL, [Key] uniqueidentifier NULL, [Day] date NULL, [At] datetime2 NULL, [At3] datetime2(3) NULL, \
         [Offset] datetimeoffset NULL, [R] real NULL, [F] float NULL, [Blob] varbinary(max) NULL)",
    )
    .await
    .unwrap();
    let length = async |c: &mut Client<Compat<tokio::net::TcpStream>>, table: &str, column: &str| -> Option<i16> {
        let r = batch(c, &format!("SELECT COL_LENGTH(N'{table}', N'{column}')")).await.unwrap();
        r[0][0].get::<i16, _>(0)
    };
    for (column, want) in [
        ("Id", 4), ("Name", 80), ("Code", 6), ("Body", -1), ("Flag", 1), ("Tiny", 1), ("Small", 2), ("Big", 8), ("Price", 9), ("Few", 5),
        ("Wide", 17), ("Key", 16), ("Day", 3), ("At", 8), ("At3", 7), ("Offset", 10), ("R", 4), ("F", 8), ("Blob", -1),
    ] {
        assert_eq!(length(&mut c, "dbo.Widths", column).await, Some(want), "{column}");
    }
    // The name however it is written, and nothing for what is not there.
    assert_eq!(length(&mut c, "[dbo].[Widths]", "[name]").await, Some(80));
    assert_eq!(length(&mut c, "widths", "NAME").await, Some(80));
    assert_eq!(length(&mut c, "Widths", "Missing").await, None);
    assert_eq!(length(&mut c, "Nowhere", "Id").await, None);
    // As a migration script reads it.
    let r = batch(
        &mut c,
        "IF COL_LENGTH('dbo.Widths', 'Added') IS NULL ALTER TABLE [dbo].[Widths] ADD [Added] nvarchar(10) NULL; \
         IF COL_LENGTH('dbo.Widths', 'Added') IS NULL ALTER TABLE [dbo].[Widths] ADD [Added] nvarchar(10) NULL; \
         DECLARE @t nvarchar(50) = N'dbo.Widths'; SELECT COL_LENGTH(@t, 'Added'), COL_LENGTH(NULL, 'Added')",
    )
    .await
    .unwrap();
    let last = r.last().unwrap();
    assert_eq!((last[0].get::<i16, _>(0), last[0].get::<i16, _>(1)), (Some(20), None));
    let r = c.query("SELECT COL_LENGTH(@P1, @P2)", &[&"Widths", &"Code"]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(r[0].get::<i16, _>(0), Some(6));
}

/// OPENJSON over a row's JSON, as EF Core writes it for a collection kept in
/// a column: after an APPLY, as a subquery's relation, under EXISTS and IN.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_openjson_over_a_column() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        r#"CREATE TABLE [Blog] ([Id] int PRIMARY KEY, [Tags] nvarchar(max) NULL, [Posts] nvarchar(max) NULL);
           INSERT INTO [Blog] VALUES
             (1, N'["a","b","c"]', N'[{"Id": 10, "Title": "x", "Meta": {"Likes": 3}, "Refs": [1,2]}, {"Id": 11, "Title": null}]'),
             (2, N'[]', N'[]'),
             (3, NULL, NULL),
             (4, N'["c", 5, true, null]', N'[{"Id": 12, "Title": "y", "Meta": {"Likes": 9}}]')"#,
    )
    .await
    .unwrap();
    let pairs = |rows: &[tiberius::Row]| -> Vec<(i32, Option<String>)> { rows.iter().map(|r| (r.get::<i32, _>(0).unwrap(), r.get::<&str, _>(1).map(str::to_string))).collect() };
    let some = |id: i32, v: &str| (id, Some(v.to_string()));

    // CROSS APPLY: a row for each element; OUTER APPLY keeps a blog with none.
    let r = batch(&mut c, "SELECT [b].[Id], [t].[value] FROM [Blog] AS [b] CROSS APPLY OPENJSON([b].[Tags]) WITH ([value] nvarchar(max) '$') AS [t] ORDER BY [b].[Id], [t].[value]").await.unwrap();
    assert_eq!(pairs(&r[0]), [some(1, "a"), some(1, "b"), some(1, "c"), (4, None), some(4, "5"), some(4, "c"), some(4, "true")]);
    let r = batch(&mut c, "SELECT [b].[Id], [t].[value] FROM [Blog] AS [b] OUTER APPLY OPENJSON([b].[Tags]) WITH ([value] nvarchar(max) '$') AS [t] WHERE [b].[Id] < 4 ORDER BY [b].[Id], [t].[value]").await.unwrap();
    assert_eq!(pairs(&r[0]), [some(1, "a"), some(1, "b"), some(1, "c"), (2, None), (3, None)]);
    // Columns by path, typed; an object as its text.
    let r = batch(
        &mut c,
        "SELECT [p].[Id], [p].[Title], [p].[Likes], [p].[Refs] FROM [Blog] AS [b] \
         CROSS APPLY OPENJSON([b].[Posts]) WITH ([Id] int, [Title] nvarchar(20), [Likes] int '$.Meta.Likes', [Refs] nvarchar(max) AS JSON) AS [p] ORDER BY [p].[Id]",
    )
    .await
    .unwrap();
    let got: Vec<(i32, Option<String>, Option<i32>, Option<String>)> =
        r[0].iter().map(|r| (r.get::<i32, _>(0).unwrap(), r.get::<&str, _>(1).map(str::to_string), r.get::<i32, _>(2), r.get::<&str, _>(3).map(str::to_string))).collect();
    assert_eq!(
        got,
        [(10, Some("x".to_string()), Some(3), Some("[1, 2]".to_string())), (11, None, None, None), (12, Some("y".to_string()), Some(9), None)]
    );
    // The bare form: key, value, type, in the array's order.
    let r = batch(&mut c, "SELECT [t].[key], [t].[value], [t].[type] FROM [Blog] AS [b] CROSS APPLY OPENJSON([b].[Tags]) AS [t] WHERE [b].[Id] = 4 ORDER BY CAST([t].[key] AS int)").await.unwrap();
    let got: Vec<(String, Option<String>, i32)> = r[0].iter().map(|r| (r.get::<&str, _>(0).unwrap().to_string(), r.get::<&str, _>(1).map(str::to_string), r.get::<i32, _>(2).unwrap())).collect();
    let row = |k: &str, v: Option<&str>, t: i32| (k.to_string(), v.map(str::to_string), t);
    assert_eq!(got, [row("0", Some("c"), 1), row("1", Some("5"), 2), row("2", Some("true"), 3), row("3", None, 0)]);

    // `b.Tags.Contains(x)`, with a literal and with a parameter.
    let ids = |rows: Vec<tiberius::Row>| rows.iter().map(|r| r.get::<i32, _>(0).unwrap()).collect::<Vec<_>>();
    let contains = "SELECT [b].[Id] FROM [Blog] AS [b] WHERE @P1 IN (SELECT [t].[value] FROM OPENJSON([b].[Tags]) WITH ([value] nvarchar(max) '$') AS [t]) ORDER BY [b].[Id]";
    let r = c.query(contains, &[&"c"]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(ids(r), [1, 4]);
    let r = c.query(contains, &[&"it's"]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(ids(r), [] as [i32; 0]);
    let r = batch(&mut c, "SELECT [b].[Id] FROM [Blog] AS [b] WHERE N'b' IN (SELECT [t].[value] FROM OPENJSON([b].[Tags]) WITH ([value] nvarchar(max) '$') AS [t])").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
    // `b.Posts.Any(p => p.Likes > n)`, and its negation (a blog with no posts has none such).
    let any = "SELECT [b].[Id] FROM [Blog] AS [b] WHERE EXISTS (SELECT 1 FROM OPENJSON([b].[Posts]) WITH ([Likes] int '$.Meta.Likes') AS [p] WHERE [p].[Likes] > @P1) ORDER BY [b].[Id]";
    let r = c.query(any, &[&2i32]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(ids(r), [1, 4]);
    let r = c.query(any, &[&5i32]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(ids(r), [4]);
    let r = batch(&mut c, "SELECT [b].[Id] FROM [Blog] AS [b] WHERE NOT EXISTS (SELECT 1 FROM OPENJSON([b].[Tags]) AS [t]) ORDER BY [b].[Id]").await.unwrap();
    assert_eq!(int(&r[0]), [2, 3]);
    // `b.Tags.Count`, in the list and in the filter.
    let r = batch(&mut c, "SELECT [b].[Id], (SELECT COUNT(*) FROM OPENJSON([b].[Tags]) AS [t]) FROM [Blog] AS [b] WHERE (SELECT COUNT(*) FROM OPENJSON([b].[Tags]) AS [t]) > 0 ORDER BY [b].[Id]").await.unwrap();
    let got: Vec<(i32, i32)> = r[0].iter().map(|r| (r.get::<i32, _>(0).unwrap(), r.get::<i32, _>(1).unwrap())).collect();
    assert_eq!(got, [(1, 3), (4, 4)]);

    // NOT IN is not a count (a NULL element makes it unknown): refused.
    let e = batch(&mut c, "SELECT [b].[Id] FROM [Blog] AS [b] WHERE N'c' NOT IN (SELECT [t].[value] FROM OPENJSON([b].[Tags]) WITH ([value] nvarchar(max) '$') AS [t])").await.unwrap_err();
    assert_eq!(number(&e), Some(40000), "{e}");
}

/// EF Core's paging puts the page in a derived table and sorts it again
/// outside (`SELECT … FROM (SELECT … ORDER BY c OFFSET … FETCH …) AS s
/// ORDER BY s.c`): a `datetime2(7)` coming out of a derived table is sorted,
/// compared and taken apart with its seventh digit, as SQL Server does.
/// Rows 1, 2, 3 and 6 share their microsecond. Reported from the DenevCloud
/// ERP, where every paged grid was refused ("whose seventh digit it would
/// not read").
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_datetime2_through_a_derived_table() {
    use chrono::{NaiveDate, NaiveDateTime};
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [dbo].[DenevCloud.ERP.Products] ([Id] int PRIMARY KEY, [Created] datetime2 NOT NULL, [Name] nvarchar(20) NULL); \
         INSERT INTO [dbo].[DenevCloud.ERP.Products] ([Id], [Created], [Name]) VALUES \
         (1, '2026-03-23 15:03:07.0429161', 'a'), (2, '2026-03-23 15:03:07.0429169', 'b'), (3, '2026-03-23 15:03:07.0429165', 'c'), \
         (4, '2026-03-22 10:00:00.0000001', 'd'), (5, '2026-03-24 10:00:00.0000009', 'e'), (6, '2026-03-23 15:03:07.0429160', 'f')",
    )
    .await
    .unwrap();
    let at = |nanos: u32| -> NaiveDateTime { NaiveDate::from_ymd_opt(2026, 3, 23).unwrap().and_hms_nano_opt(15, 3, 7, nanos).unwrap() };
    // Newest first: 5, 2, 3, 1, 6, 4.
    let mut r = Vec::new();
    for sql in [
        "SELECT Id FROM [dbo].[DenevCloud.ERP.Products] ORDER BY Created DESC OFFSET 0 ROWS FETCH NEXT 2 ROWS ONLY",
        "SELECT TOP 2 s.Id FROM (SELECT Id, Created FROM [dbo].[DenevCloud.ERP.Products] ORDER BY Created DESC OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY) s ORDER BY s.Created DESC",
        "SELECT s.Id, s.Created FROM (SELECT Id, Created FROM [dbo].[DenevCloud.ERP.Products] ORDER BY Created DESC OFFSET 1 ROWS FETCH NEXT 4 ROWS ONLY) AS s ORDER BY s.Created",
        "SELECT [s].[Id] FROM (SELECT [p].[Id], [p].[Created] AS [When] FROM [dbo].[DenevCloud.ERP.Products] AS [p]) AS [s] WHERE [s].[When] > '2026-03-23 15:03:07.0429162' ORDER BY [s].[When]",
        "SELECT DATEPART(nanosecond, Created), DATEPART(microsecond, Created), DATEPART(millisecond, Created), DATEPART(second, Created) FROM [dbo].[DenevCloud.ERP.Products] WHERE Id = 2",
        "SELECT DATEPART(nanosecond, Created) FROM [dbo].[DenevCloud.ERP.Products] WHERE Id = 2 AND DATEPART(nanosecond, Created) > 0",
    ] {
        let mut one = batch(&mut c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        r.push(one.remove(0));
    }
    assert_eq!(int(&r[0]), [5, 2]);
    assert_eq!(int(&r[1]), [5, 2], "the page, sorted again outside");
    assert_eq!(int(&r[2]), [6, 1, 3, 2], "ascending outside, the digit deciding within one microsecond");
    assert_eq!(r[2][3].get::<NaiveDateTime, _>(1), Some(at(42_916_900)), "the value keeps its seventh digit");
    assert_eq!(int(&r[3]), [3, 2, 5], "a comparison through an alias reads the digit");
    assert_eq!(int(&r[4]), [42_916_900]);
    assert_eq!(r[4][0].get::<i32, _>(1), Some(42_916), "microsecond: within the second");
    assert_eq!(r[4][0].get::<i32, _>(2), Some(42), "millisecond");
    assert_eq!(r[4][0].get::<i32, _>(3), Some(7));
    assert_eq!(int(&r[5]), [42_916_900], "through WHERE on the same column");
    // Through a derived table the column is its seven-digit value; what
    // cannot read the digit there is refused, not answered to the
    // microsecond.
    let e = batch(&mut c, "SELECT DATEPART(nanosecond, s.Created) FROM (SELECT Id, Created FROM [dbo].[DenevCloud.ERP.Products]) s").await.unwrap_err();
    assert!(e.to_string().contains("nanosecond"), "{e}");
    // A parameter compared through a derived table, as EF Core filters a
    // page: the seventh digit decides.
    let rows = c
        .query(
            "SELECT [s].[Id] FROM (SELECT [p].[Id], [p].[Created] FROM [dbo].[DenevCloud.ERP.Products] AS [p]) AS [s] WHERE [s].[Created] > @P1 ORDER BY [s].[Created]",
            &[&at(42_916_200)],
        )
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(int(&rows), [3, 2, 5]);

    // EF Core's own text, with its parameters.
    let rows = c
        .query(
            "SELECT [p0].[Id], [p0].[Name] FROM (SELECT [p].[Id], [p].[Created], [p].[Name] FROM [dbo].[DenevCloud.ERP.Products] AS [p] \
             ORDER BY [p].[Created] DESC OFFSET @P1 ROWS FETCH NEXT @P2 ROWS ONLY) AS [p0] ORDER BY [p0].[Created] DESC",
            &[&1i32, &3i32],
        )
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    assert_eq!(int(&rows), [2, 3, 1]);
}

/// A SqlBulkCopy-style load into one table of uniqueidentifier and
/// nvarchar(max) columns, in loads of 1,000 rows, keeps the session to the
/// last row. Reported from the cloud, where the session ended after 6,000 to
/// 7,300 rows of `DenevCloud.Core.Redox.Files` (8,746 rows, about 1.5 MB).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_bulk_load_a_text_table_to_the_last_row() {
    use tiberius::{ColumnData, TokenRow, Uuid};
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [dbo].[DenevCloud.Core.Redox.Files] ([Id] uniqueidentifier NOT NULL PRIMARY KEY, [FilePath] nvarchar(max) NULL, \
         [FileName] nvarchar(max) NULL, [FileHash] nvarchar(max) NULL, [WebsiteId] uniqueidentifier NOT NULL)",
    )
    .await
    .unwrap();
    let website = Uuid::new_v4();
    let total = 8_746usize;
    let mut sent = 0;
    while sent < total {
        let n = (total - sent).min(1_000);
        let mut load = c.bulk_insert("[dbo].[DenevCloud.Core.Redox.Files]").await.unwrap_or_else(|e| panic!("after {sent} rows: {e}"));
        for k in sent..sent + n {
            let mut row = TokenRow::new();
            row.push(ColumnData::Guid(Some(Uuid::new_v4())));
            row.push(ColumnData::String(Some(format!("/var/www/sites/{website}/uploads/2026/11/{k:06}/image-{k}.webp").into())));
            row.push(ColumnData::String(Some(format!("image-{k}.webp").into())));
            row.push(ColumnData::String(Some(format!("{:064x}", (k as u128).wrapping_mul(0x9e37_79b9_7f4a_7c15)).into())));
            row.push(ColumnData::Guid(Some(website)));
            load.send(row).await.unwrap_or_else(|e| panic!("row {k}: {e}"));
        }
        load.finalize().await.unwrap_or_else(|e| panic!("the load after {sent} rows: {e}"));
        sent += n;
    }
    let r = batch(&mut c, "SELECT COUNT(*) FROM [dbo].[DenevCloud.Core.Redox.Files]").await.unwrap();
    assert_eq!(int(&r[0]), [total as i32]);
}

/// A value with "similar" in it, written into a table whose name has dots
/// (`DenevCloud.Core.Redox.Files`, kept with `․` in the engine): the scan for
/// `SIMILAR TO` sliced the statement inside that character and panicked,
/// and the session ended (08006). Reported from the cloud on its 7,362nd
/// file, the first named `_SimilarProductsRecommendations.cshtml`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_value_saying_similar_keeps_the_session() {
    use tiberius::{ColumnData, TokenRow, Uuid};
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [dbo].[DenevCloud.Core.Redox.Files] (Id uniqueidentifier NOT NULL, FilePath nvarchar(max) NULL, FileName nvarchar(max) NULL, \
         FileHash nvarchar(max) NULL, WebsiteId uniqueidentifier NOT NULL, CONSTRAINT [PK_DenevCloud.Core.Redox.Files] PRIMARY KEY (Id))",
    )
    .await
    .unwrap();
    // As written in the report.
    batch(
        &mut c,
        "INSERT INTO [dbo].[DenevCloud.Core.Redox.Files] (Id, FilePath, FileName, FileHash, WebsiteId) VALUES ('da18667c-952e-46b9-aa25-da04f7707453', \
         N'Websites/GumeriStoreTest', N'Views\\Products\\Partials\\_SimilarProductsRecommendations.cshtml', N'63DDB17FE55368CC45AA7C62FFDDD859', 'a99251a8-3eb0-4aa2-b963-e8c465888d08')",
    )
    .await
    .unwrap();
    // Parameterized, as SqlClient sends it.
    let website = Uuid::new_v4();
    c.execute(
        "INSERT INTO [dbo].[DenevCloud.Core.Redox.Files] (Id, FilePath, FileName, FileHash, WebsiteId) VALUES (@P1, @P2, @P3, @P4, @P5)",
        &[&Uuid::new_v4(), &"Websites/x", &"Similar\\NOT SIMILAR TO.txt", &"00", &website],
    )
    .await
    .unwrap();
    // A bulk load of such rows.
    let mut load = c.bulk_insert("[dbo].[DenevCloud.Core.Redox.Files]").await.unwrap();
    for k in 0..50 {
        let mut row = TokenRow::new();
        row.push(ColumnData::Guid(Some(Uuid::new_v4())));
        row.push(ColumnData::String(Some(format!("Websites/{k}").into())));
        row.push(ColumnData::String(Some(format!("_SimilarProducts{k}.cshtml").into())));
        row.push(ColumnData::String(Some("ab".into())));
        row.push(ColumnData::Guid(Some(website)));
        load.send(row).await.unwrap();
    }
    load.finalize().await.unwrap();
    let r = batch(
        &mut c,
        "SELECT COUNT(*) FROM [dbo].[DenevCloud.Core.Redox.Files]; \
         SELECT FileName FROM [dbo].[DenevCloud.Core.Redox.Files] WHERE Id = 'da18667c-952e-46b9-aa25-da04f7707453'",
    )
    .await
    .unwrap();
    assert_eq!(int(&r[0]), [52]);
    assert_eq!(texts(&r[1]), [Some("Views\\Products\\Partials\\_SimilarProductsRecommendations.cshtml".to_string())]);
    // And the rows are found by what they say.
    let r = batch(&mut c, "SELECT COUNT(*) FROM [dbo].[DenevCloud.Core.Redox.Files] WHERE FileName LIKE '%Similar%'").await.unwrap();
    assert_eq!(int(&r[0]), [52]);
}

/// DATEPART of the millisecond and the microsecond, over columns that keep
/// no seventh digit and over a value with no table: they were sent one `)`
/// short, and the engine took the statement's FROM for part of the
/// expression ("column … does not exist").
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_datepart_within_the_second() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [Dp] ([Id] int PRIMARY KEY, [A] datetime2(3) NOT NULL, [B] datetime NOT NULL, [C] datetime2(6) NOT NULL); \
         INSERT INTO [Dp] VALUES (1, '2026-03-23 15:03:07.123', '2026-03-23 15:03:07.123', '2026-03-23 15:03:07.123456')",
    )
    .await
    .unwrap();
    let r = batch(
        &mut c,
        "SELECT DATEPART(millisecond, [A]), DATEPART(microsecond, [A]), DATEPART(ms, [B]), DATEPART(mcs, [C]), DATEPART(second, [C]) FROM [Dp] WHERE [Id] = 1; \
         SELECT DATENAME(millisecond, [A]) FROM [Dp]; \
         SELECT [Id] FROM [Dp] WHERE DATEPART(millisecond, [A]) = 123; \
         SELECT DATEPART(millisecond, CAST('2026-01-01 10:00:00.456' AS datetime2(3)))",
    )
    .await
    .unwrap();
    let row = &r[0][0];
    assert_eq!(row.get::<i32, _>(0), Some(123));
    assert_eq!(row.get::<i32, _>(1), Some(123_000));
    assert_eq!(row.get::<i32, _>(2), Some(123));
    assert_eq!(row.get::<i32, _>(3), Some(123_456));
    assert_eq!(row.get::<i32, _>(4), Some(7));
    assert_eq!(texts(&r[1]), [Some("123".to_string())]);
    assert_eq!(int(&r[2]), [1]);
    assert_eq!(int(&r[3]), [456]);
}

/// The catalogue views keep their columns' types with no rows: on an empty
/// database `sys.tables` gave every column as text, and Umbraco's first boot
/// (its index check, below as it sends it) failed with "operator does not
/// exist: text = integer" joining `object_id` to `sys.indexes`'.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_catalogue_joins_on_an_empty_database() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    let umbraco = "select t.name AS TABLE_NAME, i.name AS INDEX_NAME, ac.name AS COLUMN_NAME, \
                   CASE WHEN i.is_unique_constraint = 1 OR i.is_unique = 1 THEN 1 ELSE 0 END AS [UNIQUE] \
                   from sys.tables t inner join sys.indexes i on t.object_id = i.object_id \
                   inner join sys.index_columns ic on ic.object_id = i.object_id and ic.index_id = i.index_id \
                   inner join sys.all_columns ac on ic.object_id = ac.object_id and ic.column_id = ac.column_id \
                   inner join sys.schemas s on t.schema_id = s.schema_id \
                   WHERE s.name = (SELECT 'dbo') AND i.is_primary_key = 0 order by t.name, i.name";
    let r = batch(&mut c, umbraco).await.expect("on an empty database");
    assert!(r[0].is_empty());
    // Gitea's start: whether readers wait for writers (they never do here).
    // In the server's default database, which SQL Server's views call
    // `master`: DB_NAME() agrees with DB_ID() and sys.databases.
    let r = batch(&mut c, "SELECT DB_NAME(), DB_ID(), DB_NAME(DB_ID())").await.unwrap();
    assert_eq!(r[0][0].get::<&str, _>(0), Some("master"));
    assert_eq!(r[0][0].get::<&str, _>(2), Some("master"));
    let r = batch(&mut c, "SELECT is_read_committed_snapshot_on, snapshot_isolation_state FROM sys.databases WHERE name = DB_NAME()").await.unwrap();
    assert_eq!(r[0][0].get::<bool, _>(0), Some(true));
    assert_eq!(r[0][0].get::<u8, _>(1), Some(1));
    let r = batch(&mut c, "SELECT COUNT(*) FROM sys.tables t JOIN sys.all_columns c ON c.object_id = t.object_id WHERE t.is_ms_shipped = 0").await.unwrap();
    assert_eq!(int(&r[0]), [0]);
    batch(&mut c, "CREATE TABLE [umbracoNode] ([id] int NOT NULL PRIMARY KEY, [uniqueId] uniqueidentifier NOT NULL); CREATE UNIQUE INDEX [IX_umbracoNode_UniqueId] ON [umbracoNode] ([uniqueId])").await.unwrap();
    let r = batch(&mut c, umbraco).await.expect("with a table");
    assert_eq!(r[0].len(), 1, "{:?}", r[0]);
    assert_eq!(r[0][0].get::<&str, _>(1), Some("IX_umbracoNode_UniqueId"));
    assert_eq!(r[0][0].get::<&str, _>(2), Some("uniqueId"));
}

/// The INFORMATION_SCHEMA constraint views carry the keys (Umbraco reads
/// `CONSTRAINT_COLUMN_USAGE`), `sysobjects` is there (Gitea), and
/// `sys.all_columns` has `default_object_id` (knex, under Directus).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_constraint_views_sysobjects_and_default_object_id() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    let r = batch(&mut c, "SELECT TABLE_NAME, COLUMN_NAME, CONSTRAINT_NAME FROM INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE").await.expect("empty");
    assert!(r[0].is_empty());
    batch(
        &mut c,
        "CREATE TABLE [umbracoNode] ([id] int NOT NULL, [code] nvarchar(20) NOT NULL, CONSTRAINT [PK_umbracoNode] PRIMARY KEY ([id]), CONSTRAINT [UQ_code] UNIQUE ([code])); \
         CREATE TABLE [umbracoChild] ([id] int NOT NULL PRIMARY KEY, [nodeId] int NOT NULL CONSTRAINT [FK_child_node] REFERENCES [umbracoNode] ([id]) ON DELETE CASCADE, [note] nvarchar(10) NULL DEFAULT 'x')",
    )
    .await
    .unwrap();
    let r = batch(&mut c, "SELECT TABLE_NAME, COLUMN_NAME, CONSTRAINT_NAME FROM INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE ORDER BY CONSTRAINT_NAME").await.unwrap();
    let got: Vec<(String, String, String)> = r[0]
        .iter()
        .map(|row| (row.get::<&str, _>(0).unwrap().into(), row.get::<&str, _>(1).unwrap().into(), row.get::<&str, _>(2).unwrap().into()))
        .collect();
    assert!(got.contains(&("umbracoNode".into(), "id".into(), "PK_umbracoNode".into())), "{got:?}");
    assert!(got.contains(&("umbracoNode".into(), "code".into(), "UQ_code".into())), "{got:?}");
    assert!(got.contains(&("umbracoChild".into(), "nodeId".into(), "FK_child_node".into())), "{got:?}");
    let r = batch(&mut c, "SELECT CONSTRAINT_TYPE FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS WHERE TABLE_NAME = 'umbracoNode' ORDER BY CONSTRAINT_TYPE").await.unwrap();
    let kinds: Vec<&str> = r[0].iter().map(|row| row.get::<&str, _>(0).unwrap()).collect();
    assert_eq!(kinds, ["PRIMARY KEY", "UNIQUE"]);
    let r = batch(&mut c, "SELECT UNIQUE_CONSTRAINT_NAME, DELETE_RULE FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_NAME = 'FK_child_node'").await.unwrap();
    assert_eq!(r[0][0].get::<&str, _>(0), Some("PK_umbracoNode"));
    assert_eq!(r[0][0].get::<&str, _>(1), Some("CASCADE"));
    let r = batch(&mut c, "select name from sysobjects where xtype = 'U' order by name").await.unwrap();
    let names: Vec<&str> = r[0].iter().map(|row| row.get::<&str, _>(0).unwrap()).collect();
    assert_eq!(names, ["umbracoChild", "umbracoNode"]);
    let r = batch(&mut c, "SELECT dc.name FROM sys.all_columns c INNER JOIN sys.tables t ON c.object_id = t.object_id \
                           INNER JOIN sys.default_constraints dc ON c.default_object_id = dc.object_id \
                           WHERE t.name = 'umbracoChild' AND c.name = 'note'").await.unwrap();
    // The default, under the name SQL Server makes for one undeclared.
    assert_eq!(r[0].len(), 1);
    assert!(r[0][0].get::<&str, _>(0).is_some_and(|n| n.starts_with("DF__umbracoCh__note__")), "{:?}", r[0]);
    let r = batch(&mut c, "SELECT COUNT(*) FROM sys.columns WHERE default_object_id <> 0").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
    // Three-part names, as Liquibase and SSMS write them.
    let r = batch(&mut c, "SELECT DB_NAME()").await.unwrap();
    let db = r[0][0].get::<&str, _>(0).unwrap().to_string();
    let r = batch(&mut c, &format!("SELECT o.name FROM [{db}].[sys].[all_objects] o WHERE o.type = 'U' ORDER BY o.name")).await.unwrap();
    assert_eq!(texts(&r[0]), [Some("umbracoChild".to_string()), Some("umbracoNode".to_string())]);
    let r = batch(&mut c, &format!("SELECT COUNT(*) FROM {db}.INFORMATION_SCHEMA.TABLES")).await.unwrap();
    assert_eq!(int(&r[0]), [2]);
    let r = batch(&mut c, "SELECT delayed_durability_desc FROM sys.databases WHERE name = DB_NAME()").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("DISABLED".to_string())]);
    // OBJECT_NAME / OBJECT_SCHEMA_NAME of a column, as Liquibase reads them.
    let r = batch(&mut c, "SELECT object_name(o.object_id), object_schema_name(o.object_id, db_id()), object_name(object_id('dbo.umbracoNode')) FROM sys.objects o WHERE o.name = 'umbracoNode'").await.unwrap();
    assert_eq!(r[0][0].get::<&str, _>(0), Some("umbracoNode"));
    assert_eq!(r[0][0].get::<&str, _>(1), Some("dbo"));
    assert_eq!(r[0][0].get::<&str, _>(2), Some("umbracoNode"));
}

/// T-SQL LIKE bracket wildcards (Orchard's search, EF Core's escapes).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_like_bracket_wildcards() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    let r = batch(
        &mut c,
        "SELECT CASE WHEN N'a2' LIKE N'a[123]' THEN 1 ELSE 0 END, CASE WHEN N'a5' LIKE N'a[^123]' THEN 1 ELSE 0 END, \
         CASE WHEN N'ab' LIKE N'a[a-c]' THEN 1 ELSE 0 END, CASE WHEN N'50%' LIKE N'50[%]' THEN 1 ELSE 0 END, \
         CASE WHEN N'a[1]' LIKE N'a[[]1]' THEN 1 ELSE 0 END, CASE WHEN N'a_b' LIKE N'a[_]b' THEN 1 ELSE 0 END, \
         CASE WHEN N'axb' LIKE N'a[_]b' THEN 1 ELSE 0 END, CASE WHEN N'a.b' LIKE N'a.b' THEN 1 ELSE 0 END",
    )
    .await
    .unwrap();
    let got: Vec<i32> = (0..8).map(|k| r[0][0].get::<i32, _>(k).unwrap()).collect();
    assert_eq!(got, [1, 1, 1, 1, 1, 1, 0, 1]);
    batch(&mut c, "CREATE TABLE posts (id int PRIMARY KEY, t nvarchar(40)); INSERT INTO posts VALUES (1, N'post 11 x'), (2, N'post 12 y'), (3, N'post 14 z')").await.unwrap();
    let r = batch(&mut c, "SELECT COUNT(*) FROM posts WHERE t LIKE N'%post 1[123] %'").await.unwrap();
    assert_eq!(int(&r[0]), [2]);
}

/// Gitea's collation check: `sys.fn_helpcollations()` and the case-sensitive
/// ones by a bracket pattern. It was "Invalid object name".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_fn_helpcollations() {
    let s = start();
    let mut c = connect(&s).await;
    let r = batch(&mut c, "SELECT name FROM sys.fn_helpcollations() WHERE name LIKE '%[_]CS[_]AS%' ORDER BY name").await.unwrap();
    let names: Vec<&str> = r[0].iter().map(|row| row.get::<&str, _>(0).unwrap()).collect();
    assert_eq!(names, ["Latin1_General_100_CS_AS_SC_UTF8", "Latin1_General_CS_AS", "SQL_Latin1_General_CP1_CS_AS"]);
    let r = batch(&mut c, "SELECT COUNT(*) FROM sys.fn_helpcollations() AS h WHERE h.name = 'Latin1_General_BIN2'").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
}

/// mssql-jdbc's getSchemas (Keycloak): `sys.schemas.name` is a column of the
/// FROM item `sys.schemas`, not the view in its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_three_part_column_of_a_catalog_view() {
    let s = start();
    let mut c = connect(&s).await;
    let r = batch(&mut c, "SELECT sys.schemas.name AS TABLE_SCHEM FROM sys.schemas ORDER BY 1").await.unwrap();
    let names: Vec<&str> = r[0].iter().map(|row| row.get::<&str, _>(0).unwrap()).collect();
    // Binary order, as the database's Latin1_General_BIN2 sorts.
    assert_eq!(names, ["INFORMATION_SCHEMA", "dbo", "sys"]);
    batch(&mut c, "CREATE TABLE ed_t5 (id int PRIMARY KEY)").await.unwrap();
    let r = batch(&mut c, "SELECT sys.objects.name FROM sys.objects WHERE sys.objects.type = 'U' AND sys.objects.name = 'ed_t5'").await.unwrap();
    assert_eq!(r[0].len(), 1);
}

/// Gitea's `user` table on SQL Server: a negative default (`INT DEFAULT -1
/// NOT NULL`). It was "Incorrect syntax near '1'".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_negative_default() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "IF NOT EXISTS (SELECT [name] FROM sys.tables WHERE [name] = '[ed_u]' ) CREATE TABLE [ed_u] ([id] BIGINT PRIMARY KEY IDENTITY NOT NULL, [max_repo_creation] INT DEFAULT -1 NOT NULL, [allow] BIT DEFAULT 1 NULL, [f] FLOAT DEFAULT -2.5 NULL)").await.unwrap();
    batch(&mut c, "INSERT INTO [ed_u] ([allow]) VALUES (0)").await.unwrap();
    let r = batch(&mut c, "SELECT [max_repo_creation] FROM [ed_u]").await.unwrap();
    assert_eq!(int(&r[0]), [-1]);
}

/// A legacy `datetime` parameter (1/300 s ticks, what SqlClient sends for a
/// DateTime column): 283 ticks is .943, as the column keeps it. Decoded as
/// .943333 it equalled nothing (Orchard's pager showed a post twice, #60).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_legacy_datetime_parameter_equals_its_stored_value() {
    struct Legacy(tiberius::time::DateTime);
    impl tiberius::ToSql for Legacy {
        fn to_sql(&self) -> tiberius::ColumnData<'_> {
            tiberius::ColumnData::DateTime(Some(self.0))
        }
    }
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ed_dt (id int PRIMARY KEY, at DATETIME NOT NULL); INSERT INTO ed_dt VALUES (1, '2026-01-02 03:04:05.943'), (2, '2026-01-02 03:04:06.000')").await.unwrap();
    let days = (chrono::NaiveDate::from_ymd_opt(2026, 1, 2).unwrap() - chrono::NaiveDate::from_ymd_opt(1900, 1, 1).unwrap()).num_days() as i32;
    let ticks = (3 * 3600 + 4 * 60 + 5) * 300 + 283;
    let p = Legacy(tiberius::time::DateTime::new(days, ticks));
    let eq = c.query("SELECT id FROM ed_dt WHERE at = @P1", &[&p]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(int(&eq), [1]);
    let after = c.query("SELECT id FROM ed_dt WHERE at > @P1", &[&p]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(int(&after), [2]);
}

/// Liquibase's SQL Server column snapshot (Keycloak) reads sys.columns'
/// feature flags; `is_filestream` was "does not exist".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_sys_columns_feature_flags() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ed_sc (id int PRIMARY KEY, n nvarchar(20))").await.unwrap();
    let r = batch(&mut c, "SELECT c.name, CAST(c.is_filestream AS int), CAST(c.is_sparse AS int), c.generated_always_type, c.collation_name FROM sys.columns c WHERE c.object_id = OBJECT_ID('ed_sc') ORDER BY c.column_id").await.unwrap();
    assert_eq!(r[0].len(), 2);
    assert_eq!(r[0][1].get::<&str, _>(4), Some("Latin1_General_BIN2"));
    assert_eq!(r[0][0].get::<&str, _>(4), None);
}

/// Keycloak's first SQL Server changeset: a PRIMARY KEY added by ALTER TABLE
/// over a case-insensitive NVARCHAR, then a FOREIGN KEY referencing it (with
/// and without its column list). It was 42830 "there is no unique
/// constraint matching given keys"; the implicit form was XX000. The keys
/// are listed in sys.key_constraints (it was always empty).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_foreign_key_to_an_added_case_insensitive_primary_key() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    for stmt in [
        "CREATE TABLE ED_A (ID NVARCHAR(36) NOT NULL)",
        "ALTER TABLE ED_A ADD CONSTRAINT ED_PK_A PRIMARY KEY (ID)",
        "CREATE TABLE ED_B (A_ID NVARCHAR(36) NOT NULL)",
        "ALTER TABLE ED_B ADD CONSTRAINT ED_FK_B1 FOREIGN KEY (A_ID) REFERENCES ED_A (ID)",
        "CREATE TABLE ED_C (A_ID NVARCHAR(36) NOT NULL)",
        "ALTER TABLE ED_C ADD CONSTRAINT ED_FK_C1 FOREIGN KEY (A_ID) REFERENCES ED_A",
        "INSERT INTO ED_A VALUES ('abc')",
        "INSERT INTO ED_B VALUES ('ABC')",
    ] {
        batch(&mut c, stmt).await.unwrap_or_else(|e| panic!("{stmt}: {e}"));
    }
    assert!(batch(&mut c, "INSERT INTO ED_A VALUES ('ABC')").await.is_err(), "the key compares case-insensitively");
    assert!(batch(&mut c, "INSERT INTO ED_B VALUES ('zzz')").await.is_err(), "no such parent");
    assert!(batch(&mut c, "INSERT INTO ED_C VALUES ('zzz')").await.is_err(), "no such parent (implicit form)");
    let r = batch(&mut c, "SELECT name, type FROM sys.key_constraints WHERE parent_object_id = OBJECT_ID('ED_A')").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("ED_PK_A".to_string())], "names");
}

/// A string literal into `datetime` is rounded to SQL Server's 1/300 s
/// ticks (`.138` is `.137`, `.135` is `.137`, `.139` is `.140`), into
/// `smalldatetime` to the minute (up from 29.999 s), and INFORMATION_SCHEMA
/// names both as declared. Both were kept as written and shown as datetime2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_datetime_literals_round_as_sql_server() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ed_lt (id int PRIMARY KEY, a DATETIME NULL, s SMALLDATETIME NULL)").await.unwrap();
    batch(
        &mut c,
        "INSERT INTO ed_lt VALUES (1, '2026-01-02 03:04:52.138', '2026-01-02 03:04:29.998'), \
         (2, '2026-01-02 03:04:52.135', '2026-01-02 03:04:30.000'), \
         (3, '2026-01-02 03:04:52.139', '2026-01-02 03:04:59.999'), \
         (4, '2026-01-02 03:04:52.131', '2026-01-02 23:59:45')",
    )
    .await
    .unwrap();
    let r = batch(&mut c, "SELECT DATEPART(millisecond, a), DATEPART(minute, s), DATEPART(second, s), DATEPART(day, s) FROM ed_lt ORDER BY id").await.unwrap();
    let got: Vec<[i32; 4]> = r[0].iter().map(|row| [0, 1, 2, 3].map(|i| row.get::<i32, _>(i).unwrap())).collect();
    assert_eq!(got, [[137, 4, 0, 2], [137, 5, 0, 2], [140, 5, 0, 2], [130, 0, 0, 3]]);
    let r = batch(&mut c, "UPDATE ed_lt SET a = '2026-01-02 03:04:52.002' WHERE id = 1; SELECT DATEPART(millisecond, a) FROM ed_lt WHERE id = 1").await.unwrap();
    assert_eq!(int(r.last().unwrap()), [3]);
    // An existing column re-declared DATETIME takes the rule, its stored
    // values rounded (a table made before the rule kept `.138`).
    batch(&mut c, "CREATE TABLE ed_lt2 (id int PRIMARY KEY, a DATETIME2(3) NULL); INSERT INTO ed_lt2 VALUES (1, '2026-01-02 03:04:52.138')").await.unwrap();
    batch(&mut c, "ALTER TABLE ed_lt2 ALTER COLUMN a DATETIME NULL").await.unwrap();
    let r = batch(&mut c, "SELECT DATEPART(millisecond, a) FROM ed_lt2").await.unwrap();
    assert_eq!(int(&r[0]), [137]);
    // And the column is a datetime after: a value written later rounds too.
    batch(&mut c, "INSERT INTO ed_lt2 VALUES (2, '2026-01-02 03:04:52.124')").await.unwrap();
    let r = batch(&mut c, "SELECT DATEPART(millisecond, a) FROM ed_lt2 WHERE id = 2").await.unwrap();
    assert_eq!(int(&r[0]), [123]);
    let r = batch(&mut c, "SELECT DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'ed_lt2' AND COLUMN_NAME = 'a'").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("datetime".into())]);
    let r = batch(&mut c, "SELECT DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'ed_lt' ORDER BY ORDINAL_POSITION").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("int".into()), Some("datetime".into()), Some("smalldatetime".into())]);
}

/// Keycloak's jpa-changelog-1.3.0: a primary key over case-insensitive
/// NVARCHAR columns dropped and added back. The drop left its companion key
/// (`<table>_<cols>_ci_key`), and the re-add was 42710 "already exists".
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_rekeying_a_case_insensitive_primary_key() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    for stmt in [
        "CREATE TABLE ED_PM (ID NVARCHAR(36) NOT NULL, CONSTRAINT ED_PM_PK PRIMARY KEY (ID))",
        "CREATE TABLE ED_PMC (PROTOCOL_MAPPER_ID NVARCHAR(36) NOT NULL, VALUE NVARCHAR(255), NAME NVARCHAR(255) NOT NULL)",
        "ALTER TABLE ED_PMC ADD CONSTRAINT ED_CONSTRAINT_PMConfig PRIMARY KEY (PROTOCOL_MAPPER_ID, NAME)",
        "ALTER TABLE ED_PMC ADD CONSTRAINT ED_FK_PMConfig FOREIGN KEY (PROTOCOL_MAPPER_ID) REFERENCES ED_PM (ID)",
        "ALTER TABLE ED_PMC DROP CONSTRAINT ED_FK_PMConfig",
        "ALTER TABLE ED_PMC DROP CONSTRAINT ED_CONSTRAINT_PMConfig",
        "ALTER TABLE ED_PMC ADD CONSTRAINT ED_CONSTRAINT_PMCONFIG PRIMARY KEY (PROTOCOL_MAPPER_ID, NAME)",
        "INSERT INTO ED_PMC VALUES ('m1','v','n1')",
    ] {
        batch(&mut c, stmt).await.unwrap_or_else(|e| panic!("{stmt}: {e}"));
    }
    assert!(batch(&mut c, "INSERT INTO ED_PMC VALUES ('M1','v','N1')").await.is_err(), "the key compares case-insensitively");
    let r = batch(&mut c, "SELECT name FROM sys.key_constraints WHERE parent_object_id = OBJECT_ID('ED_PMC')").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("ED_CONSTRAINT_PMCONFIG".to_string())]);
}

/// An explicit case-sensitive or binary COLLATE outranks a case-insensitive
/// column's: it was dropped, and `DELETE … WHERE a = 'X' COLLATE …_CS_AS`
/// deleted `'x'` too. INFORMATION_SCHEMA's DATETIME_PRECISION for datetime
/// and smalldatetime is 3 and 0 (it was NULL).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_explicit_case_sensitive_collate() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ED_COL (ID INT PRIMARY KEY, A NVARCHAR(10)); INSERT INTO ED_COL VALUES (1,'x'),(2,'X'),(3,'y')").await.unwrap();
    let count = |r: &Vec<Vec<tiberius::Row>>| r.last().unwrap()[0].get::<i32, _>(0).unwrap();
    assert_eq!(count(&batch(&mut c, "SELECT COUNT(*) FROM ED_COL WHERE A = 'X'").await.unwrap()), 2);
    assert_eq!(count(&batch(&mut c, "SELECT COUNT(*) FROM ED_COL WHERE A = 'X' COLLATE Latin1_General_CS_AS").await.unwrap()), 1);
    assert_eq!(count(&batch(&mut c, "SELECT COUNT(*) FROM ED_COL WHERE A COLLATE Latin1_General_BIN2 = 'X'").await.unwrap()), 1);
    let r = batch(&mut c, "SELECT ID FROM ED_COL WHERE A = N'X' COLLATE SQL_Latin1_General_CP1_CS_AS").await.unwrap();
    assert_eq!(int(&r[0]), [2]);
    // Where it is no condition's, and would be ignored, it is refused rather
    // than answered without it (SQL Server answers each of these).
    for refused in [
        "SELECT ID FROM ED_COL ORDER BY A COLLATE Latin1_General_BIN2, ID",
        "SELECT COUNT(DISTINCT A COLLATE Latin1_General_CS_AS) FROM ED_COL",
        "SELECT A COLLATE Latin1_General_CS_AS AS g, COUNT(*) FROM ED_COL GROUP BY A COLLATE Latin1_General_CS_AS",
        "SELECT ID FROM ED_COL WHERE A COLLATE Latin1_General_CS_AS > N'X'",
        "SELECT ID FROM ED_COL WHERE A COLLATE Latin1_General_CS_AS BETWEEN N'a' AND N'B'",
        "SELECT a.ID FROM ED_COL a JOIN ED_COL b ON a.A COLLATE Latin1_General_BIN2 = b.A",
        // Inside an expression, a window, or a view's column.
        "SELECT ID, CASE WHEN A COLLATE Latin1_General_CS_AS < N'B' THEN 1 ELSE 0 END FROM ED_COL",
        "SELECT ID, ROW_NUMBER() OVER (ORDER BY A COLLATE Latin1_General_BIN2, ID) AS rn FROM ED_COL",
        "CREATE VIEW ED_COLV AS SELECT ID, A COLLATE Latin1_General_CS_AS AS cv FROM ED_COL",
        "SELECT ID, A COLLATE Latin1_General_CS_AS AS cv INTO ED_COLSI FROM ED_COL",
    ] {
        let e = batch(&mut c, refused).await.expect_err(refused);
        assert!(e.to_string().contains("not supported yet"), "{refused}: {e}");
    }
    // A plain projection is the same value under any collation.
    let r = batch(&mut c, "SELECT A COLLATE Latin1_General_CS_AS FROM ED_COL WHERE ID = 2").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("X".to_string())]);
    batch(&mut c, "DELETE FROM ED_COL WHERE A = 'X' COLLATE Latin1_General_CS_AS").await.unwrap();
    let r = batch(&mut c, "SELECT ID FROM ED_COL ORDER BY ID").await.unwrap();
    assert_eq!(int(&r[0]), [1, 3]);
    batch(&mut c, "CREATE TABLE ed_dp (a DATETIME, d SMALLDATETIME, e DATE)").await.unwrap();
    let r = batch(&mut c, "SELECT CAST(DATETIME_PRECISION AS int) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = N'ed_dp' ORDER BY ORDINAL_POSITION").await.unwrap();
    assert_eq!(int(&r[0]), [3, 0, 0]);
}

/// Liquibase's SQL Server index snapshot (Keycloak's indexExists at
/// 14.0.0): sys.stats joined to sys.indexes by name, and COL_NAME per index
/// column. sys.stats was Msg 208, COL_NAME unsupported.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_liquibase_index_snapshot() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE CLIENT_ATTRIBUTES (CLIENT_ID NVARCHAR(36) NOT NULL, NAME NVARCHAR(255) NOT NULL, VALUE NVARCHAR(255) NULL)").await.unwrap();
    batch(&mut c, "CREATE INDEX IDX_CLIENT_ATT_BY_NAME_VALUE ON CLIENT_ATTRIBUTES (NAME, VALUE)").await.unwrap();
    let q = "SELECT db_name() as TABLE_CAT, object_schema_name(i.object_id) as TABLE_SCHEM, object_name(i.object_id) as TABLE_NAME, CASE is_unique WHEN 1 then 0 else 1 end as NON_UNIQUE, object_name(i.object_id) as INDEX_QUALIFIER, i.name as INDEX_NAME, case i.type when 1 then 1 ELSE 3 end as TYPE, key_ordinal as ORDINAL_POSITION, COL_NAME(c.object_id,c.column_id) AS COLUMN_NAME, case is_descending_key when 0 then 'A' else 'D' end as ASC_OR_DESC, null as CARDINALITY, null as PAGES, i.filter_definition as FILTER_CONDITION, o.type AS INTERNAL_OBJECT_TYPE, i.*, c.*, s.* FROM sys.indexes i join sys.index_columns c on i.object_id=c.object_id and i.index_id=c.index_id join sys.stats s on i.object_id=s.object_id and i.name=s.name join sys.objects o on i.object_id=o.object_id WHERE object_schema_name(i.object_id)='dbo' AND object_name(i.object_id)='CLIENT_ATTRIBUTES' AND i.name='IDX_CLIENT_ATT_BY_NAME_VALUE'ORDER BY i.object_id, i.index_id, c.key_ordinal";
    let r = batch(&mut c, q).await.unwrap();
    let cols: Vec<Option<String>> = r[0].iter().map(|row| row.get::<&str, _>("COLUMN_NAME").map(str::to_string)).collect();
    assert_eq!(cols, [Some("NAME".to_string()), Some("VALUE".to_string())]);
    let r = batch(&mut c, "SELECT COUNT(*) FROM sys.stats s JOIN sys.indexes i ON i.object_id = s.object_id AND i.name = s.name WHERE s.name = 'IDX_CLIENT_ATT_BY_NAME_VALUE'").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
    let r = batch(&mut c, "SELECT COL_NAME(OBJECT_ID('CLIENT_ATTRIBUTES'), 99)").await.unwrap();
    assert_eq!(texts(&r[0]), [None]);
}

/// ORDER BY a case-insensitive column, then another: case variants are ties
/// the next key breaks (SQL Server: a(4), A(7), B(5), b(6), x(1), X(2), y(3)).
/// They were ordered by their bytes first, and the id never decided.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_case_variants_tie_in_order_by() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ec (id int, v nvarchar(10)); INSERT INTO ec VALUES (1,N'x'),(2,N'X'),(3,N'y'),(4,N'a'),(5,N'B'),(6,N'b'),(7,N'A')").await.unwrap();
    let r = batch(&mut c, "SELECT id FROM ec ORDER BY v, id").await.unwrap();
    assert_eq!(int(&r[0]), [4, 7, 5, 6, 1, 2, 3]);
}

/// sys.types as SQL Server lists it: sysname is user type 256, so joining
/// sys.columns to sys.types on user_type_id names each column once (every
/// nvarchar column came back twice); max_length is there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_sys_types_names_each_column_once() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ED_RSP (ID NVARCHAR(36) NOT NULL PRIMARY KEY, NAME NVARCHAR(255))").await.unwrap();
    let r = batch(&mut c, "SELECT t.name FROM sys.columns c JOIN sys.types t ON t.user_type_id = c.user_type_id WHERE c.object_id = OBJECT_ID('ED_RSP') ORDER BY c.column_id").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("nvarchar".to_string()), Some("nvarchar".to_string())]);
    let r = batch(&mut c, "SELECT CAST(user_type_id AS int) FROM sys.types WHERE name = 'sysname'").await.unwrap();
    assert_eq!(int(&r[0]), [256]);
    let r = batch(&mut c, "SELECT CAST(max_length AS int) FROM sys.types WHERE name = 'nvarchar'").await.unwrap();
    assert_eq!(int(&r[0]), [8000]);
}

/// An explicit case-sensitive COLLATE over a table with no case-insensitive
/// column compares as it always did there (by the bytes).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_explicit_collate_over_a_binary_table() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ed_bt (id int PRIMARY KEY, a nvarchar(10)); INSERT INTO ed_bt VALUES (1,'x'),(2,'X')").await.unwrap();
    let r = batch(&mut c, "SELECT id FROM ed_bt WHERE a = 'X' COLLATE Latin1_General_CS_AS ORDER BY a COLLATE Latin1_General_BIN2").await.unwrap();
    assert_eq!(int(&r[0]), [2]);
}

/// A window's ORDER BY over a case-insensitive column: case variants are
/// peers (RANK ties them) and the next term decides (SQL Server 2022's
/// numbers). They were ranked by their bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_window_order_ties_case_variants() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ez (id int, v nvarchar(10)); INSERT INTO ez VALUES (1,N'x'),(2,N'X'),(3,N'y'),(4,N'a'),(5,N'B'),(6,N'b'),(7,N'A')").await.unwrap();
    let pairs = |r: &Vec<Vec<tiberius::Row>>| -> Vec<(i32, i64)> {
        r[0].iter().map(|row| (row.get::<i32, _>(0).unwrap(), row.get::<i64, _>(1).unwrap())).collect()
    };
    let r = batch(&mut c, "SELECT id, ROW_NUMBER() OVER (ORDER BY v, id) AS rn FROM ez ORDER BY id").await.unwrap();
    assert_eq!(pairs(&r), [(1, 5), (2, 6), (3, 7), (4, 1), (5, 3), (6, 4), (7, 2)]);
    let r = batch(&mut c, "SELECT id, RANK() OVER (ORDER BY v) AS rk FROM ez ORDER BY id").await.unwrap();
    assert_eq!(pairs(&r), [(1, 5), (2, 5), (3, 7), (4, 1), (5, 3), (6, 3), (7, 1)]);
}

/// `CREATE VIEW v AS WITH c AS (…) SELECT …` is one statement: it was split
/// at WITH, the view refused (42601) and its CTE run on its own after the
/// error (ODBC: "Invalid cursor state" for the rest of the session).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_a_view_over_a_cte() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ed_vt (a int); INSERT INTO ed_vt VALUES (1)").await.unwrap();
    // Made whole, not split at WITH.
    batch(&mut c, "CREATE VIEW edv AS WITH c AS (SELECT a FROM ed_vt) SELECT a FROM c").await.unwrap();
    let r = batch(&mut c, "SELECT a FROM edv").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
    // A view that fails leaves the session usable: one error, no rows after
    // it (the next batches answer).
    let _ = batch(&mut c, "CREATE VIEW edv2 AS WITH c AS (SELECT nosuch FROM ed_vt) SELECT nosuch FROM c").await;
    let r = batch(&mut c, "SELECT 2 AS after_").await.unwrap();
    assert_eq!(int(&r[0]), [2]);
}

/// An NVARCHAR (case-insensitive) column retyped to tinyint is refused
/// cleanly, its data and the table unchanged (a rebuild moved the column,
/// left a temporary column behind on a failed conversion and dropped its
/// DEFAULT). A collation-only change it cannot apply is refused too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiberius_a_case_insensitive_column_retyped_to_a_number() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ED_RSP (ID NVARCHAR(36) NOT NULL PRIMARY KEY, DS NVARCHAR(20) DEFAULT '7', NAME NVARCHAR(20)); INSERT INTO ED_RSP VALUES ('a','0','x')").await.unwrap();
    // A value that does not convert refuses it, nothing changed.
    batch(&mut c, "INSERT INTO ED_RSP VALUES ('z','nope','q')").await.unwrap();
    assert!(batch(&mut c, "ALTER TABLE ED_RSP ALTER COLUMN DS tinyint").await.is_err());
    let r = batch(&mut c, "SELECT COUNT(*) FROM ED_RSP WHERE DS = 'NOPE'").await.unwrap();
    assert_eq!(int(&r[0]), [1], "still case-insensitive");
    batch(&mut c, "DELETE FROM ED_RSP WHERE ID = 'z'").await.unwrap();
    // Retyped where it stands (Keycloak 21.1.0), its DEFAULT kept.
    batch(&mut c, "ALTER TABLE ED_RSP ALTER COLUMN DS tinyint").await.unwrap();
    assert!(batch(&mut c, "ALTER TABLE ED_RSP ALTER COLUMN NAME nvarchar(20) COLLATE Latin1_General_CS_AS").await.is_err());
    batch(&mut c, "INSERT INTO ED_RSP VALUES ('b', 5, 'y')").await.unwrap();
    batch(&mut c, "INSERT INTO ED_RSP (ID, NAME) VALUES ('c', 'w')").await.unwrap();
    let r = batch(&mut c, "SELECT name FROM sys.columns WHERE object_id = OBJECT_ID('ED_RSP') ORDER BY column_id").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("ID".to_string()), Some("DS".to_string()), Some("NAME".to_string())]);
    let r = batch(&mut c, "SELECT CONCAT(ID, '|', DS, '|', NAME) FROM ED_RSP ORDER BY ID").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("a|0|x".to_string()), Some("b|5|y".to_string()), Some("c|7|w".to_string())]);
    let r = batch(&mut c, "SELECT DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'ED_RSP' AND COLUMN_NAME = 'DS'").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("tinyint".to_string())]);
    // The other text column keeps its collation.
    let r = batch(&mut c, "SELECT COUNT(*) FROM ED_RSP WHERE NAME = 'X'").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
}

/// Keycloak 25.0.0 on SQL Server: `ADD c int CONSTRAINT df DEFAULT 0 WITH
/// VALUES`. Its `WITH VALUES` was split off as a statement of its own, so the
/// column was added and the ALTER reported failed. Without `WITH VALUES` a
/// NULL column leaves the rows already there NULL, and each default is a
/// row of `sys.default_constraints` that `DROP CONSTRAINT` removes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_add_column_default_with_values() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ED_OUS (ID NVARCHAR(36) NOT NULL PRIMARY KEY, DATA NVARCHAR(100)); INSERT INTO ED_OUS VALUES ('s1','a'),('s2','b')").await.unwrap();
    batch(&mut c, "ALTER TABLE ED_OUS ADD VERSION int CONSTRAINT DF_ED_OUS_VERSION DEFAULT 0 WITH VALUES;").await.unwrap();
    batch(&mut c, "ALTER TABLE ED_OUS ADD NOVAL int CONSTRAINT DF_ED_OUS_NOVAL DEFAULT 5").await.unwrap();
    batch(&mut c, "ALTER TABLE ED_OUS ADD NN int NOT NULL DEFAULT 7").await.unwrap();
    // WITH VALUES before NOT NULL, as Keycloak 26.8.0 writes it.
    batch(&mut c, "ALTER TABLE ED_OUS ADD LSRC bigint CONSTRAINT DF_ED_OUS_LSRC DEFAULT 0 WITH VALUES NOT NULL").await.unwrap();
    let r = batch(&mut c, "SELECT COUNT(*) FROM ED_OUS WHERE LSRC = 0").await.unwrap();
    assert_eq!(int(&r[0]), [2]);
    batch(&mut c, "ALTER TABLE ED_OUS DROP CONSTRAINT DF_ED_OUS_LSRC; ALTER TABLE ED_OUS DROP COLUMN LSRC").await.unwrap();
    batch(&mut c, "INSERT INTO ED_OUS (ID, DATA) VALUES ('s3','c')").await.unwrap();
    let r = batch(&mut c, "SELECT CONCAT(ID, '|', VERSION, '|', NOVAL, '|', NN) FROM ED_OUS ORDER BY ID").await.unwrap();
    assert_eq!(
        texts(&r[0]),
        [Some("s1|0||7".to_string()), Some("s2|0||7".to_string()), Some("s3|0|5|7".to_string())]
    );
    let r = batch(&mut c, "SELECT name, definition FROM sys.default_constraints WHERE parent_object_id = OBJECT_ID('ED_OUS') ORDER BY parent_column_id").await.unwrap();
    let names = texts(&r[0]);
    assert_eq!(names[..2], [Some("DF_ED_OUS_VERSION".to_string()), Some("DF_ED_OUS_NOVAL".to_string())]);
    assert!(names[2].as_deref().is_some_and(|n| n.starts_with("DF__ED_OUS__NN__")), "{names:?}");
    let joined = batch(&mut c, "SELECT COUNT(*) FROM sys.columns c JOIN sys.default_constraints d ON d.object_id = c.default_object_id WHERE c.object_id = OBJECT_ID('ED_OUS')").await.unwrap();
    assert_eq!(int(&joined[0]), [3]);
    let defs = batch(&mut c, "SELECT definition FROM sys.default_constraints WHERE name = 'DF_ED_OUS_NOVAL'").await.unwrap();
    assert_eq!(texts(&defs[0]), [Some("((5))".to_string())]);
    // Dropped by its name, as EF Core and Liquibase drop it.
    batch(&mut c, "ALTER TABLE ED_OUS DROP CONSTRAINT DF_ED_OUS_NOVAL").await.unwrap();
    batch(&mut c, "INSERT INTO ED_OUS (ID, DATA) VALUES ('s4','d')").await.unwrap();
    let r = batch(&mut c, "SELECT COUNT(*) FROM ED_OUS WHERE ID = 's4' AND NOVAL IS NULL").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
    // And added back as a table constraint.
    batch(&mut c, "ALTER TABLE ED_OUS ADD CONSTRAINT DF_ED_OUS_NOVAL2 DEFAULT 9 FOR NOVAL").await.unwrap();
    batch(&mut c, "INSERT INTO ED_OUS (ID, DATA) VALUES ('s5','e')").await.unwrap();
    let r = batch(&mut c, "SELECT NOVAL FROM ED_OUS WHERE ID = 's5'").await.unwrap();
    assert_eq!(int(&r[0]), [9]);
    let r = batch(&mut c, "SELECT name FROM sys.default_constraints WHERE parent_object_id = OBJECT_ID('ED_OUS') AND parent_column_id = 4").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("DF_ED_OUS_NOVAL2".to_string())]);
}

/// `ALTER COLUMN v nvarchar(50)` with no NULL / NOT NULL makes the column
/// nullable again, as SQL Server does under ANSI_NULL_DFLT_ON; a key column
/// keeps its NOT NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_alter_column_without_null_clause_is_nullable() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ax (id int NOT NULL PRIMARY KEY, v nvarchar(10), n int)").await.unwrap();
    batch(&mut c, "ALTER TABLE ax ALTER COLUMN v nvarchar(10) NOT NULL").await.unwrap();
    batch(&mut c, "ALTER TABLE ax ALTER COLUMN v nvarchar(50)").await.unwrap();
    batch(&mut c, "ALTER TABLE ax ALTER COLUMN id int").await.unwrap();
    let r = batch(&mut c, "SELECT IS_NULLABLE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = N'ax' ORDER BY ORDINAL_POSITION").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("NO".to_string()), Some("YES".to_string()), Some("YES".to_string())]);
    batch(&mut c, "INSERT INTO ax (id, v) VALUES (1, NULL)").await.unwrap();
}

/// A duplicate on a composite key over a case-insensitive column names the
/// primary key, not the hidden key over its collation companion.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_composite_ci_key_duplicate_names_the_key() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ed_cpk (a nvarchar(10) NOT NULL, b int NOT NULL, CONSTRAINT PK_ed_cpk PRIMARY KEY (a, b)); INSERT INTO ed_cpk VALUES ('x', 1)").await.unwrap();
    let e = batch(&mut c, "INSERT INTO ed_cpk VALUES ('X', 1)").await.expect_err("a duplicate under the collation");
    assert!(e.to_string().contains("PK_ed_cpk"), "{e}");
    assert!(!e.to_string().contains("_ci_key"), "{e}");
}

/// sys.columns and INFORMATION_SCHEMA name a column's collation as it was
/// declared (`Latin1_General_CS_AS` read `Latin1_General_BIN2`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_declared_collation_names() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ed_cn (a nvarchar(10) COLLATE Latin1_General_CI_AS, b nvarchar(10) COLLATE Latin1_General_CS_AS, c nvarchar(10), d nvarchar(10) COLLATE Latin1_General_BIN2)").await.unwrap();
    batch(&mut c, "ALTER TABLE ed_cn ADD e nvarchar(5) COLLATE Latin1_General_CI_AI").await.unwrap();
    let r = batch(&mut c, "SELECT collation_name FROM sys.columns WHERE object_id = OBJECT_ID('ed_cn') ORDER BY column_id").await.unwrap();
    let want = ["Latin1_General_CI_AS", "Latin1_General_CS_AS", "SQL_Latin1_General_CP1_CI_AS", "Latin1_General_BIN2", "Latin1_General_CI_AI"];
    assert_eq!(texts(&r[0]), want.map(|w| Some(w.to_string())));
    let r = batch(&mut c, "SELECT COLLATION_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'ed_cn' ORDER BY ORDINAL_POSITION").await.unwrap();
    assert_eq!(texts(&r[0]), want.map(|w| Some(w.to_string())));
}

/// A DEFAULT named inline in CREATE TABLE keeps its name, read in the same
/// batch as the CREATE (the names were read once per batch), and drops by
/// it; a name another constraint has is refused (Msg 2714), nothing added.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_inline_named_default_and_taken_names() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    let r = batch(
        &mut c,
        "CREATE TABLE ED_DF5 (ID INT PRIMARY KEY, A INT CONSTRAINT DF_ED_INL DEFAULT 1, B INT DEFAULT 2); \
         SELECT name FROM sys.default_constraints WHERE parent_object_id = OBJECT_ID('ED_DF5') ORDER BY parent_column_id",
    )
    .await
    .unwrap();
    let names = texts(r.last().unwrap());
    assert_eq!(names[0].as_deref(), Some("DF_ED_INL"));
    assert!(names[1].as_deref().is_some_and(|n| n.starts_with("DF__ED_DF5__B__")), "{names:?}");
    batch(&mut c, "ALTER TABLE ED_DF5 DROP CONSTRAINT DF_ED_INL; INSERT INTO ED_DF5 (ID) VALUES (1)").await.unwrap();
    let r = batch(&mut c, "SELECT COUNT(*) FROM ED_DF5 WHERE A IS NULL AND B = 2").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
    batch(&mut c, "ALTER TABLE ED_DF5 ADD V int CONSTRAINT DF_ED_V DEFAULT 0 WITH VALUES").await.unwrap();
    let e = batch(&mut c, "ALTER TABLE ED_DF5 ADD BAD2 int CONSTRAINT DF_ED_V DEFAULT 1 WITH VALUES").await.expect_err("a taken name");
    assert!(e.to_string().contains("already an object named"), "{e}");
    let r = batch(&mut c, "SELECT COUNT(*) FROM sys.columns WHERE object_id = OBJECT_ID('ED_DF5') AND name = 'BAD2'").await.unwrap();
    assert_eq!(int(&r[0]), [0]);
    assert!(batch(&mut c, "CREATE TABLE ED_DF6 (X INT CONSTRAINT DF_ED_V DEFAULT 3)").await.is_err());
}

/// A NOT NULL column added with no DEFAULT to a table with rows is SQL
/// Server's 4901, nothing added; a string default on a Unicode column is
/// shown `(N'z')`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_not_null_add_4901_and_unicode_default() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ED_NN (ID int PRIMARY KEY); INSERT INTO ED_NN VALUES (1)").await.unwrap();
    match batch(&mut c, "ALTER TABLE ED_NN ADD X int NOT NULL").await {
        Err(tiberius::error::Error::Server(t)) => assert_eq!(t.code(), 4901, "{t:?}"),
        other => panic!("{other:?}"),
    }
    let r = batch(&mut c, "SELECT COUNT(*) FROM sys.columns WHERE object_id = OBJECT_ID('ED_NN')").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
    batch(&mut c, "ALTER TABLE ED_NN ADD Z nvarchar(5) CONSTRAINT DF_ED_NN_Z DEFAULT N'z'").await.unwrap();
    let r = batch(&mut c, "SELECT definition FROM sys.default_constraints WHERE name = 'DF_ED_NN_Z'").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("(N'z')".to_string())]);
}

/// The in-place retype of a case-insensitive column: refused while an index
/// is over it (it went silently with the companion), to DATETIME declared
/// datetime and rounding new rows; sys.indexes shows the primary key alone,
/// not the keys it keeps on its companions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_ci_retype_index_datetime_and_hidden_keys() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ED_R5 (ID NVARCHAR(10) NOT NULL CONSTRAINT PK_ED_R5 PRIMARY KEY, DS NVARCHAR(20), NAME NVARCHAR(20)); \
                   CREATE INDEX IX_ED_R5_DS ON ED_R5 (DS); INSERT INTO ED_R5 VALUES ('a','1','x'),('b','2','y')").await.unwrap();
    let e = batch(&mut c, "ALTER TABLE ED_R5 ALTER COLUMN DS tinyint").await.expect_err("an index depends on it");
    assert!(e.to_string().contains("IX_ED_R5_DS") || e.to_string().contains("ix_ed_r5_ds"), "{e}");
    let r = batch(&mut c, "SELECT name FROM sys.indexes WHERE object_id = OBJECT_ID('ED_R5') ORDER BY index_id").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("PK_ED_R5".to_string()), Some("IX_ED_R5_DS".to_string())]);
    batch(&mut c, "DROP INDEX IX_ED_R5_DS ON ED_R5").await.unwrap();
    batch(&mut c, "ALTER TABLE ED_R5 ALTER COLUMN DS tinyint").await.unwrap();

    batch(&mut c, "CREATE TABLE at (id int, v nvarchar(30), n int); INSERT at VALUES (1, N'2026-01-01 10:00:00.124', 1), (2, N'2026-03-04', 2)").await.unwrap();
    batch(&mut c, "ALTER TABLE at ALTER COLUMN v datetime").await.unwrap();
    batch(&mut c, "INSERT at VALUES (3, '2026-02-02 10:00:00.998', 3)").await.unwrap();
    let r = batch(&mut c, "SELECT CONVERT(varchar(30), v, 121) FROM at ORDER BY id").await.unwrap();
    assert_eq!(
        texts(&r[0]),
        [Some("2026-01-01 10:00:00.123".to_string()), Some("2026-03-04 00:00:00.000".to_string()), Some("2026-02-02 10:00:00.997".to_string())]
    );
    let r = batch(&mut c, "SELECT DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = N'at' AND COLUMN_NAME = N'v'").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("datetime".to_string())]);
}

/// Foreign keys in sys.foreign_keys / sys.foreign_key_columns and sp_fkeys,
/// also as mssql-jdbc's getImportedKeys runs it (INSERT INTO a table
/// variable EXEC sp_fkeys, joined to sys.foreign_keys COLLATE
/// database_default); and text compared without case where SQL Server
/// compares it so: literals on a case-insensitive server, and a named
/// case-insensitive collation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_foreign_key_catalogue_and_literal_collation() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE ED_FP (ID NVARCHAR(36) NOT NULL CONSTRAINT PK_ED_FP PRIMARY KEY); \
         CREATE TABLE ED_FC (ID NVARCHAR(36) NOT NULL PRIMARY KEY, P_ID NVARCHAR(36)); \
         ALTER TABLE ED_FC ADD CONSTRAINT FK_ED_FC_FP FOREIGN KEY (P_ID) REFERENCES ED_FP (ID) ON DELETE CASCADE",
    )
    .await
    .unwrap();
    let r = batch(&mut c, "SELECT CONCAT(name, '|', OBJECT_NAME(parent_object_id), '|', OBJECT_NAME(referenced_object_id), '|', delete_referential_action) FROM sys.foreign_keys WHERE parent_object_id = OBJECT_ID('ED_FC')").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("FK_ED_FC_FP|ED_FC|ED_FP|1".to_string())]);
    let r = batch(&mut c, "SELECT CONCAT(COL_NAME(parent_object_id, parent_column_id), '|', COL_NAME(referenced_object_id, referenced_column_id)) FROM sys.foreign_key_columns WHERE parent_object_id = OBJECT_ID('ED_FC')").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("P_ID|ID".to_string())]);
    let r = batch(&mut c, "EXEC sp_fkeys @fktable_name = N'ed_fc'").await.unwrap();
    let row = &r[0][0];
    assert_eq!(row.get::<&str, _>(2), Some("ED_FP"));
    assert_eq!(row.get::<&str, _>(6), Some("ED_FC"));
    assert_eq!(row.get::<&str, _>(7), Some("P_ID"));
    assert_eq!(row.get::<&str, _>(11), Some("FK_ED_FC_FP"));
    assert_eq!(row.get::<&str, _>(12), Some("PK_ED_FP"));
    let r = batch(
        &mut c,
        "DECLARE @t table (PKTABLE_QUALIFIER sysname, PKTABLE_OWNER sysname, PKTABLE_NAME sysname, PKCOLUMN_NAME sysname, \
         FKTABLE_QUALIFIER sysname, FKTABLE_OWNER sysname, FKTABLE_NAME sysname, FKCOLUMN_NAME sysname, KEY_SEQ smallint, \
         UPDATE_RULE smallint, DELETE_RULE smallint, FK_NAME sysname, PK_NAME sysname, DEFERRABILITY smallint); \
         INSERT INTO @t EXEC sp_fkeys NULL, NULL, NULL, N'ED_FC', NULL, NULL; \
         SELECT t.FK_NAME, CASE s.delete_referential_action WHEN 1 THEN 0 WHEN 0 THEN 3 WHEN 2 THEN 2 WHEN 3 THEN 4 END AS DELETE_RULE \
         FROM @t t LEFT JOIN sys.foreign_keys s ON t.FK_NAME = s.name COLLATE database_default",
    )
    .await
    .unwrap();
    let last = r.last().unwrap();
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].get::<&str, _>(0), Some("FK_ED_FC_FP"));
    assert_eq!(last[0].get::<i32, _>(1), Some(0));

    let r = batch(
        &mut c,
        "SELECT CASE WHEN N'ABC' = N'abc' THEN 'eq' ELSE 'ne' END, \
                CASE WHEN N'ABC' = N'abc' COLLATE Latin1_General_CI_AS THEN 'eq' ELSE 'ne' END, \
                CASE WHEN N'ABC' = N'abc' COLLATE database_default THEN 'eq' ELSE 'ne' END, \
                CASE WHEN N'ABC' = N'abc' COLLATE Latin1_General_BIN2 THEN 'eq' ELSE 'ne' END, \
                DATABASEPROPERTYEX(DB_NAME(), 'Collation')",
    )
    .await
    .unwrap();
    let row = &r[0][0];
    let got: Vec<Option<&str>> = (0..5).map(|k| row.get::<&str, _>(k)).collect();
    assert_eq!(got, [Some("eq"), Some("eq"), Some("eq"), Some("ne"), Some("SQL_Latin1_General_CP1_CI_AS")]);
    let r = batch(&mut c, "DECLARE @x nvarchar(10); SET @x = N'Admin'; IF @x = N'ADMIN' SELECT 'yes' ELSE SELECT 'no'").await.unwrap();
    assert_eq!(texts(r.last().unwrap()), [Some("yes".to_string())]);
}


/// Round 18: ON DELETE SET NULL over case-insensitive columns (Keycloak
/// 26.8.0's FK_ORG_DOMAIN_IDP; the splitter cut `SET NULL` off), an inline
/// named FOREIGN KEY, foreign keys as objects, sp_fkeys' column names; and
/// literals: varbinary compares bytes, a CS collation on literals is no
/// refusal; the retype's index refusal is 5074 naming the index.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_fk_set_null_objects_and_literal_bytes() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE ED_FQ (ID NVARCHAR(36) NOT NULL CONSTRAINT PK_ED_FQ PRIMARY KEY); \
         CREATE TABLE ED_FC (ID NVARCHAR(36) NOT NULL PRIMARY KEY, Q_ID NVARCHAR(36)); \
         ALTER TABLE ED_FC ADD CONSTRAINT FK_ED_FC_FQ FOREIGN KEY (Q_ID) REFERENCES ED_FQ (ID) ON DELETE SET NULL; \
         INSERT INTO ED_FQ VALUES (N'Q1'), (N'Q2'); INSERT INTO ED_FC VALUES (N'c1', N'q1'), (N'c2', N'Q2')",
    )
    .await
    .unwrap();
    batch(&mut c, "DELETE FROM ED_FQ WHERE ID = N'Q1'").await.unwrap();
    let r = batch(&mut c, "SELECT CONCAT(ID, '|', COALESCE(Q_ID, 'null')) FROM ED_FC ORDER BY ID").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("c1|null".to_string()), Some("c2|Q2".to_string())]);
    // Still a key: a row naming no parent is refused.
    assert!(batch(&mut c, "INSERT INTO ED_FC VALUES (N'c3', N'nope')").await.is_err());
    let r = batch(&mut c, "SELECT delete_referential_action_desc FROM sys.foreign_keys WHERE name = 'FK_ED_FC_FQ'").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("SET_NULL".to_string())]);

    batch(&mut c, "CREATE TABLE ED_JP (ID INT PRIMARY KEY); CREATE TABLE ED_JC (ID INT PRIMARY KEY, P INT CONSTRAINT FK_ED_JC FOREIGN KEY REFERENCES ED_JP (ID))").await.unwrap();
    let r = batch(&mut c, "SELECT name FROM sys.foreign_keys WHERE parent_object_id = OBJECT_ID('ED_JC')").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("FK_ED_JC".to_string())]);
    let r = batch(&mut c, "SELECT CONCAT(name, '|', type) FROM sys.objects WHERE name = 'FK_ED_JC'").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("FK_ED_JC|F".to_string())]);
    let r = batch(&mut c, "SELECT CASE WHEN OBJECT_ID('FK_ED_JC', 'F') IS NOT NULL THEN 'y' ELSE 'n' END, OBJECT_NAME(OBJECT_ID('FK_ED_JC'))").await.unwrap();
    assert_eq!(r[0][0].get::<&str, _>(0), Some("y"));
    assert_eq!(r[0][0].get::<&str, _>(1), Some("FK_ED_JC"));
    let r = batch(&mut c, "SELECT OBJECT_NAME(constraint_object_id) FROM sys.foreign_key_columns WHERE parent_object_id = OBJECT_ID('ED_JC')").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("FK_ED_JC".to_string())]);
    let r = batch(&mut c, "EXEC sp_fkeys @fktable_name = N'ED_JC'").await.unwrap();
    let names: Vec<&str> = r[0][0].columns().iter().map(|col| col.name()).collect();
    assert_eq!(names[0], "PKTABLE_QUALIFIER");
    assert_eq!(names[13], "DEFERRABILITY");

    let r = batch(
        &mut c,
        "SELECT CASE WHEN CAST(N'a' AS varbinary(10)) = CAST(N'A' AS varbinary(10)) THEN 'y' ELSE 'n' END, \
                CASE WHEN N'ABC' = N'abc' COLLATE Latin1_General_CS_AS THEN 'y' ELSE 'n' END, \
                CASE WHEN N'abc' = N'abc' COLLATE Latin1_General_CS_AS THEN 'y' ELSE 'n' END",
    )
    .await
    .unwrap();
    assert_eq!((0..3).map(|k| r[0][0].get::<&str, _>(k)).collect::<Vec<_>>(), [Some("n"), Some("n"), Some("y")]);

    batch(&mut c, "CREATE TABLE ri (id int PRIMARY KEY, v nvarchar(10)); CREATE INDEX ix_ri_v ON ri (v)").await.unwrap();
    match batch(&mut c, "ALTER TABLE ri ALTER COLUMN v int").await {
        Err(tiberius::error::Error::Server(t)) => {
            assert_eq!(t.code(), 5074, "{t:?}");
            assert!(t.message().contains("ix_ri_v") && !t.message().contains("ri__"), "{t:?}");
        }
        other => panic!("{other:?}"),
    }
}

/// SqlBulkCopy's first batch when no schema is named (Umbraco's
/// DocumentUrlRepository): `exec ..sp_tablecollations_100 N'.[t]'` answered
/// "Invalid object name ''". And xorm's column read joins sys.syscomments
/// for a default (Gitea on SQL Server stopped there).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_bulk_copy_probe_and_syscomments() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE [umbracoDocumentUrl] ([id] int NOT NULL PRIMARY KEY, [urlSegment] nvarchar(255) NOT NULL DEFAULT N'x')").await.unwrap();
    let r = batch(
        &mut c,
        "select @@trancount; SET FMTONLY ON select * from [umbracoDocumentUrl] SET FMTONLY OFF exec ..sp_tablecollations_100 N'.[umbracoDocumentUrl]'",
    )
    .await
    .unwrap();
    assert_eq!(r.last().unwrap().len(), 2, "one row per column");
    let r = batch(
        &mut c,
        "select a.name, replace(replace(isnull(c.text,''),'(',''),')','') as vdefault from sys.columns a \
         left join sys.syscomments c on a.default_object_id=c.id where a.object_id=object_id('umbracoDocumentUrl') order by a.column_id",
    )
    .await
    .unwrap();
    assert_eq!(r[0][1].get::<&str, _>(1), Some("N'x'"));
}

/// Round 19: LIKE on literals under the server's collation (and a CS one
/// named on it no refusal), 5074 naming the index as declared, primary keys
/// in sys.objects, and a case-insensitive primary key's duplicate naming
/// the primary key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_literal_like_5074_and_pk_objects() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    let r = batch(
        &mut c,
        "SELECT CASE WHEN N'ABCdef' LIKE N'abc%' THEN 'y' ELSE 'n' END, \
                CASE WHEN N'ABCdef' NOT LIKE N'abc%' THEN 'y' ELSE 'n' END, \
                CASE WHEN N'a' < N'B' COLLATE Latin1_General_BIN2 THEN 'y' ELSE 'n' END, \
                CASE WHEN N'abc' LIKE N'A%' COLLATE Latin1_General_CS_AS THEN 'y' ELSE 'n' END",
    )
    .await
    .unwrap();
    let got: Vec<Option<&str>> = (0..4).map(|k| r[0][0].get::<&str, _>(k)).collect();
    assert_eq!(got, [Some("y"), Some("n"), Some("n"), Some("n")]);

    batch(&mut c, "CREATE TABLE ri (id int PRIMARY KEY, v nvarchar(10)); CREATE INDEX IX_Ri_V ON ri (v)").await.unwrap();
    match batch(&mut c, "ALTER TABLE ri ALTER COLUMN v int").await {
        Err(tiberius::error::Error::Server(t)) => {
            assert_eq!(t.code(), 5074, "{t:?}");
            assert!(t.message().starts_with("The index 'IX_Ri_V' is dependent on column 'v'."), "{t:?}");
        }
        other => panic!("{other:?}"),
    }

    batch(&mut c, "CREATE TABLE fp (id nvarchar(10) NOT NULL CONSTRAINT PK_fp PRIMARY KEY); INSERT INTO fp VALUES (N'a')").await.unwrap();
    let r = batch(&mut c, "SELECT CONCAT(name, '|', type) FROM sys.objects WHERE parent_object_id = OBJECT_ID('fp')").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("PK_fp|PK".to_string())]);
    let e = batch(&mut c, "INSERT INTO fp VALUES (N'A')").await.expect_err("a duplicate under the collation");
    assert!(e.to_string().contains("PRIMARY KEY constraint 'PK_fp'"), "{e}");
}

/// Hibernate's SQL Server paging without a natural order: `ORDER BY (SELECT
/// 0)` sorts nothing (it was read as position 0, 42P10; Keycloak's role
/// members and group delete).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_order_by_a_constant_subquery() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ED_OB (ID INT PRIMARY KEY, NAME NVARCHAR(10)); INSERT INTO ED_OB VALUES (1,'a'),(2,'b'),(3,'c')").await.unwrap();
    let r = batch(&mut c, "SELECT ID FROM ED_OB WHERE NAME <> 'zz' ORDER BY (SELECT 0) OFFSET 0 ROWS FETCH NEXT 2 ROWS ONLY").await.unwrap();
    assert_eq!(r[0].len(), 2);
    let r = batch(&mut c, "SELECT COUNT(*) FROM (SELECT ID FROM ED_OB ORDER BY (SELECT 0) OFFSET 0 ROWS FETCH NEXT 99 ROWS ONLY) x").await.unwrap();
    assert_eq!(int(&r[0]), [3]);
    let r = batch(&mut c, "SELECT ID FROM ED_OB ORDER BY (SELECT NULL), ID DESC OFFSET 0 ROWS FETCH NEXT 2 ROWS ONLY").await.unwrap();
    assert_eq!(int(&r[0]), [3, 2]);
}

/// Round 20: ISNULL / COALESCE of a bit column with a number; PRIMARY KEY
/// and UNIQUE constraints (a column's own UNIQUE, a declared name on a
/// case-insensitive column) in sys.objects and OBJECT_ID; a bracket LIKE
/// on literals under the server collation; a dictionary range refused, not
/// answered by the bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_bit_isnull_key_objects_and_bracket_like() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE bt (id int, b bit); INSERT bt VALUES (1,1),(2,0),(3,NULL)").await.unwrap();
    let r = batch(&mut c, "SELECT CONCAT(id, '|', ISNULL(b, 0), '|', ISNULL(b, 1), '|', COALESCE(b, 0)) FROM bt ORDER BY id").await.unwrap();
    assert_eq!(texts(&r[0]), ["1|1|1|1", "2|0|0|0", "3|0|1|0"].map(|v| Some(v.to_string())));
    let r = batch(&mut c, "SELECT id FROM bt WHERE ISNULL(b, 0) = 0 ORDER BY id").await.unwrap();
    assert_eq!(int(&r[0]), [2, 3]);
    // A NULL among the rest, and a cast to bit first (ed, round 25: both
    // "COALESCE types boolean and integer cannot be matched").
    let r = batch(&mut c, "SELECT CONCAT(id, '|', COALESCE(b, NULL, 5)) FROM bt ORDER BY id").await.unwrap();
    assert_eq!(texts(&r[0]), ["1|1", "2|0", "3|5"].map(|v| Some(v.to_string())));
    let r = batch(&mut c, "SELECT COALESCE(CAST(NULL AS bit), 2)").await.unwrap();
    assert_eq!(int(&r[0]), [2]);
    // The bit after a NULL, and a typed NULL between bit and number (ed,
    // round 26).
    let r = batch(&mut c, "SELECT CONCAT(id, '|', COALESCE(NULL, b, 3), '|', COALESCE(b, CAST(NULL AS int), 3)) FROM bt ORDER BY id").await.unwrap();
    assert_eq!(texts(&r[0]), ["1|1|1", "2|0|0", "3|3|3"].map(|v| Some(v.to_string())));

    batch(&mut c, "CREATE TABLE pko (id int NOT NULL CONSTRAINT PK_pko PRIMARY KEY, v nvarchar(10) CONSTRAINT UQ_pko_v UNIQUE, w int UNIQUE)").await.unwrap();
    let r = batch(&mut c, "SELECT CONCAT(name, '|', type) FROM sys.objects WHERE parent_object_id = OBJECT_ID(N'pko') ORDER BY name").await.unwrap();
    let got = texts(&r[0]);
    assert!(got.contains(&Some("PK_pko|PK".to_string())) && got.contains(&Some("UQ_pko_v|UQ".to_string())) && got.len() == 3, "{got:?}");
    let r = batch(&mut c, "SELECT CASE WHEN OBJECT_ID(N'PK_pko') IS NOT NULL AND OBJECT_ID(N'PK_pko', N'PK') IS NOT NULL AND OBJECT_ID(N'UQ_pko_v', N'UQ') IS NOT NULL THEN 'y' ELSE 'n' END").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("y".to_string())]);

    let r = batch(&mut c, "SELECT CASE WHEN N'abc' LIKE N'[A-C]BC' THEN 'y' ELSE 'n' END, CASE WHEN N'b' LIKE N'[A-C]' COLLATE Latin1_General_BIN2 THEN 'y' ELSE 'n' END").await.unwrap();
    assert_eq!((0..2).map(|k| r[0][0].get::<&str, _>(k)).collect::<Vec<_>>(), [Some("y"), Some("n")]);
    // A dictionary order is not the bytes': refused, not answered.
    assert!(batch(&mut c, "SELECT CASE WHEN N'a' < N'B' COLLATE Latin1_General_CS_AS THEN 1 ELSE 0 END").await.is_err());
}

/// NCHAR / CHAR / UNICODE / ASCII, and a string built with NCHAR in a
/// WHERE (`+` read as concatenation).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_nchar_and_unicode() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    let r = batch(&mut c, "SELECT NCHAR(235), CHAR(65), UNICODE(N'\u{eb}'), ASCII('A')").await.unwrap();
    assert_eq!(r[0][0].get::<&str, _>(0), Some("\u{eb}"));
    assert_eq!(r[0][0].get::<&str, _>(1), Some("A"));
    batch(&mut c, "CREATE TABLE ed_nc (id int, n nvarchar(20)); INSERT INTO ed_nc VALUES (1, N'Zo\u{eb} 10')").await.unwrap();
    let r = batch(&mut c, "SELECT id FROM ed_nc WHERE LOWER(n) = LOWER(N'zo' + NCHAR(235) + N' 10')").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
}

/// xorm's per-table catalogue reads (Gitea's start), built for the one
/// table they name: the same answers, for that table only.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_sys_reads_for_one_table() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ga (id BIGINT PRIMARY KEY IDENTITY NOT NULL, name NVARCHAR(50) DEFAULT 'x' NULL, flag BIT DEFAULT 1 NOT NULL); CREATE INDEX IDX_ga_name ON ga (name); \
                   CREATE TABLE gb (id BIGINT PRIMARY KEY IDENTITY NOT NULL, other INT NULL)").await.unwrap();
    let r = batch(
        &mut c,
        "select a.name as name, b.name as ctype, a.max_length, a.is_nullable as nullable, \
           \"default_is_null\" = (CASE WHEN c.text is null THEN 1 ELSE 0 END), \
           replace(replace(isnull(c.text,''),'(',''),')','') as vdefault, \
           ISNULL(p.is_primary_key, 0), a.is_identity as is_identity \
         from sys.columns a left join sys.types b on a.user_type_id=b.user_type_id \
         left join sys.syscomments c on a.default_object_id=c.id \
         LEFT OUTER JOIN (SELECT i.object_id, ic.column_id, i.is_primary_key FROM sys.indexes i \
           LEFT JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id WHERE i.is_primary_key = 1) as p \
           on p.object_id = a.object_id AND p.column_id = a.column_id \
         where a.object_id=object_id('ga') order by a.column_id",
    )
    .await
    .unwrap();
    let names: Vec<&str> = r[0].iter().map(|row| row.get::<&str, _>(0).unwrap()).collect();
    assert_eq!(names, ["id", "name", "flag"]);
    let pk: Vec<i32> = r[0].iter().map(|row| row.get::<i32, _>(6).unwrap()).collect();
    assert_eq!(pk, [1, 0, 0]);
    assert_eq!(r[0][1].get::<&str, _>(5), Some("N'x'"));
    let r = batch(
        &mut c,
        "SELECT IXS.NAME AS [INDEX_NAME], C.NAME AS [COLUMN_NAME], IXS.is_unique AS [IS_UNIQUE] FROM sys.indexes IXS \
         INNER JOIN sys.index_columns IXCS ON IXS.OBJECT_ID=IXCS.OBJECT_ID AND IXS.INDEX_ID = IXCS.INDEX_ID \
         INNER JOIN sys.columns C ON IXS.OBJECT_ID=C.OBJECT_ID AND IXCS.COLUMN_ID=C.COLUMN_ID \
         WHERE IXS.TYPE_DESC='NONCLUSTERED' and OBJECT_NAME(IXS.OBJECT_ID) = N'ga'",
    )
    .await
    .unwrap();
    assert_eq!(texts(&r[0]), [Some("IDX_ga_name".to_string())]);
}

/// A foreign key over case-insensitive columns names the column, not its
/// companion, in Msg 547.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_fk_error_names_the_column() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ED_IDP (INTERNAL_ID NVARCHAR(36) NOT NULL PRIMARY KEY); \
                   CREATE TABLE ED_DOM (ID INT PRIMARY KEY, IDP_ID NVARCHAR(36) CONSTRAINT FK_ED_DOM_IDP REFERENCES ED_IDP (INTERNAL_ID))").await.unwrap();
    let e = batch(&mut c, "INSERT INTO ED_DOM VALUES (1, N'nope')").await.expect_err("no parent");
    let m = e.to_string();
    assert!(m.contains("column 'INTERNAL_ID'") && !m.contains("__ci_"), "{m}");
}

/// DATALENGTH as SQL Server's storage width (two bytes a character for the
/// NVARCHAR text is here), UNICODE / ASCII of '' NULL, CHAR past 255 NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_datalength_and_char_edges() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ed_dl (id int, v nvarchar(20), n int, b varbinary(10)); INSERT INTO ed_dl VALUES (1, N'Zo\u{eb} 10', 5, 0x0102)").await.unwrap();
    let r = batch(&mut c, "SELECT DATALENGTH(v), DATALENGTH(n), DATALENGTH(b), DATALENGTH(N'Zo\u{eb} ') FROM ed_dl").await.unwrap();
    let got: Vec<Option<i64>> = (0..4).map(|k| r[0][0].try_get::<i64, _>(k).ok().flatten().or_else(|| r[0][0].try_get::<i32, _>(k).ok().flatten().map(i64::from))).collect();
    assert_eq!(got, [Some(12), Some(4), Some(2), Some(8)]);
    let r = batch(&mut c, "SELECT CASE WHEN UNICODE(N'') IS NULL AND ASCII('') IS NULL AND CHAR(300) IS NULL THEN 'y' ELSE 'n' END").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("y".to_string())]);
    // VARCHAR: a byte a character (a single-byte code page); a literal
    // written without N likewise.
    batch(&mut c, "CREATE TABLE ed_dlv (vv varchar(20)); INSERT INTO ed_dlv VALUES ('Zo\u{eb} 10')").await.unwrap();
    let r = batch(&mut c, "SELECT DATALENGTH(vv), DATALENGTH('Zo\u{eb}'), DATALENGTH(N'Zo\u{eb}'), DATALENGTH('it''s') FROM ed_dlv").await.unwrap();
    let got: Vec<Option<i64>> = (0..4).map(|k| r[0][0].try_get::<i64, _>(k).ok().flatten().or_else(|| r[0][0].try_get::<i32, _>(k).ok().flatten().map(i64::from))).collect();
    assert_eq!(got, [Some(6), Some(3), Some(6), Some(4)]);
    // COALESCE keeps the higher-precedence int; ISNULL takes the bit's type.
    batch(&mut c, "CREATE TABLE ed_bc (bitv bit); INSERT INTO ed_bc VALUES (NULL)").await.unwrap();
    let r = batch(&mut c, "SELECT CONCAT(COALESCE(bitv, 2), '|', ISNULL(bitv, 2)) FROM ed_bc").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("2|1".to_string())]);
}

/// NPoco's joins nested without parentheses (Umbraco's content pages):
/// `LEFT JOIN X x INNER JOIN Y y ON c1 ON c2` groups as `LEFT JOIN (X x
/// INNER JOIN Y y ON c1) ON c2`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_nested_joins_without_parentheses() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE na (id int PRIMARY KEY); CREATE TABLE nx (id int PRIMARY KEY, aid int); CREATE TABLE ny (id int PRIMARY KEY, xid int, p int); \
                   CREATE TABLE nl (id int PRIMARY KEY, iso nvarchar(10)); CREATE TABLE nv (id int PRIMARY KEY, aid int, lid int); \
                   INSERT INTO na VALUES (1),(2),(3); INSERT INTO nx VALUES (10,1),(20,2),(30,3); INSERT INTO ny VALUES (100,10,1),(200,20,0); \
                   INSERT INTO nl VALUES (1, N'en-US'); INSERT INTO nv VALUES (7, 1, 1), (8, 2, 2)").await.unwrap();
    let r = batch(
        &mut c,
        "SELECT COUNT(*) FROM (SELECT [na].[id] AS a, [x].[id] AS xx, [y].[id] AS yy, [v].[id] AS vv FROM [na] \
           LEFT JOIN [nx] [x] INNER JOIN [ny] [y] ON (([x].[id] = [y].[xid]) AND [y].[p] = 1) ON ([na].[id] = [x].[aid]) \
           LEFT JOIN [nv] [v] INNER JOIN [nl] [l] ON (([v].[lid] = [l].[id]) AND ([l].[iso] = N'en-US')) ON ([na].[id] = [v].[aid]) \
           WHERE [na].[id] > 0) npoco_tbl",
    )
    .await
    .unwrap();
    assert_eq!(int(&r[0]), [3]);
    let r = batch(
        &mut c,
        "SELECT CONCAT([na].[id], '|', COALESCE([x].[id], 0), '|', COALESCE([y].[id], 0)) FROM [na] \
           LEFT JOIN [nx] [x] INNER JOIN [ny] [y] ON (([x].[id] = [y].[xid]) AND [y].[p] = 1) ON ([na].[id] = [x].[aid]) ORDER BY [na].[id]",
    )
    .await
    .unwrap();
    assert_eq!(texts(&r[0]), ["1|10|100", "2|0|0", "3|0|0"].map(|v| Some(v.to_string())));
}

/// A datetime2 column (with its seventh-digit companion) dropped and added
/// again (Directus's migrations over SQL Server): the companion goes with
/// the column.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_datetime2_column_dropped_and_added_again() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ed_df (id int PRIMARY KEY, uploaded_on datetime2 NULL); INSERT INTO ed_df VALUES (1, '2026-01-01T10:00:00.1234567')").await.unwrap();
    batch(&mut c, "ALTER TABLE ed_df DROP COLUMN uploaded_on").await.unwrap();
    batch(&mut c, "ALTER TABLE ed_df ADD uploaded_on datetime2").await.unwrap();
    batch(&mut c, "INSERT INTO ed_df VALUES (2, '2026-02-02T11:00:00.7654321')").await.unwrap();
    let r = batch(&mut c, "SELECT COUNT(*) FROM ed_df WHERE uploaded_on IS NULL").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
}

/// A datetime2 column renamed with `sp_rename` (as knex renames one), then a
/// column of the old name added (Directus's 20240716A migration over SQL
/// Server): the seventh-digit companion follows the rename, so the new
/// column can take the name and the renamed one keeps its 100 ns digit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_datetime2_column_renamed_and_its_name_reused() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ed_rn (id int PRIMARY KEY, uploaded_on datetime2 NULL); INSERT INTO ed_rn VALUES (1, '2026-01-01T10:00:00.1234567')").await.unwrap();
    batch(&mut c, "exec sp_rename 'ed_rn.uploaded_on', 'created_on', 'COLUMN'").await.unwrap();
    batch(&mut c, "ALTER TABLE ed_rn ADD uploaded_on datetime2").await.unwrap();
    batch(&mut c, "UPDATE ed_rn SET uploaded_on = created_on").await.unwrap();
    let r = batch(&mut c, "SELECT COUNT(*) FROM ed_rn WHERE created_on = '2026-01-01T10:00:00.1234567' AND uploaded_on = created_on").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
}

/// `SELECT … INTO ##t` run through `sp_executesql` (every parameterised
/// query): a global temp table outlives the call and the next statement reads
/// it, while a `#t` made there goes with the call, as in SQL Server
/// (Directus's column inspection over SQL Server, through tedious).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_global_temp_table_outlives_sp_executesql() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE gx (id int PRIMARY KEY); INSERT INTO gx VALUES (1), (2), (3)").await.unwrap();
    c.query("SELECT id INTO ##gx_copy FROM gx WHERE id > @P1", &[&1i32]).await.unwrap().into_results().await.unwrap();
    let r = batch(&mut c, "SELECT COUNT(*) FROM ##gx_copy").await.unwrap();
    assert_eq!(int(&r[0]), [2]);
    batch(&mut c, "DROP TABLE ##gx_copy").await.unwrap();
    c.query("SELECT id INTO #gx_local FROM gx WHERE id > @P1", &[&1i32]).await.unwrap().into_results().await.unwrap();
    assert!(batch(&mut c, "SELECT COUNT(*) FROM #gx_local").await.is_err(), "a #table made in sp_executesql goes with it");
}

/// A batch ends on an error as SQL Server 2022's does (autocommit, XACT_ABORT
/// off; each expectation checked against it): a compile error runs none of
/// the batch; 208, a column of a table the batch itself creates, and 245
/// stop it keeping what ran; 2627 and 8134 fail only their statement. The
/// batch's own transaction (what makes "none of it ran" true) is not the
/// client's; inside the client's, the batch is a savepoint.
#[tokio::test(flavor = "multi_thread")]
async fn tiberius_batch_ends_as_sql_server_ends_it() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE bu (id int PRIMARY KEY)").await.unwrap();
    async fn ids(c: &mut Client<Compat<tokio::net::TcpStream>>) -> Vec<i32> {
        int(&batch(c, "SELECT id FROM bu ORDER BY id").await.unwrap()[0])
    }
    async fn fails(c: &mut Client<Compat<tokio::net::TcpStream>>, sql: &str) {
        batch(c, sql).await.expect_err(sql);
    }

    // a) a missing table fails when its statement runs: 1 stays, 2 never runs.
    fails(&mut c, "INSERT INTO bu VALUES (1); SELECT * FROM nosuch_t; INSERT INTO bu VALUES (2)").await;
    // b) a missing column of a table that exists: nothing runs.
    fails(&mut c, "INSERT INTO bu VALUES (3); SELECT nocol FROM bu; INSERT INTO bu VALUES (4)").await;
    // c) ... of a table the batch creates: deferred, as a).
    fails(&mut c, "CREATE TABLE bu_y (id int); INSERT INTO bu VALUES (5); SELECT nocol FROM bu_y; INSERT INTO bu VALUES (6)").await;
    assert!(batch(&mut c, "SELECT COUNT(*) FROM bu_y").await.is_ok(), "bu_y stays");
    // An unknown function compiles out the batch, its DDL too.
    fails(&mut c, "CREATE TABLE bu_z (id int); INSERT INTO bu VALUES (7); SELECT nosuch_fn(1)").await;
    assert!(batch(&mut c, "SELECT COUNT(*) FROM bu_z").await.is_err(), "bu_z never made");
    // e) a duplicate key fails its statement only.
    fails(&mut c, "INSERT INTO bu VALUES (8); INSERT INTO bu VALUES (1); INSERT INTO bu VALUES (9)").await;
    // f) a conversion error stops the batch, keeping what ran.
    fails(&mut c, "INSERT INTO bu VALUES (10); SELECT CAST('x' AS int); INSERT INTO bu VALUES (11)").await;
    // g) a division by zero fails its statement only.
    fails(&mut c, "INSERT INTO bu VALUES (12); SELECT 1 / 0; INSERT INTO bu VALUES (13)").await;
    // A date that is no date stops the batch as f) does.
    fails(&mut c, "INSERT INTO bu VALUES (14); SELECT CAST('2026-13-45' AS datetime2); INSERT INTO bu VALUES (15)").await;
    // An overflow fails its statement only.
    fails(&mut c, "INSERT INTO bu VALUES (16); SELECT CAST(1e30 AS int); INSERT INTO bu VALUES (17)").await;
    // A table the batch only ALTERs is compiled as it stood: nothing runs.
    fails(&mut c, "ALTER TABLE bu_y ADD b int; INSERT INTO bu VALUES (30); SELECT nocol FROM bu_y; INSERT INTO bu VALUES (31)").await;
    assert!(batch(&mut c, "SELECT b FROM bu_y").await.is_err(), "the ALTER was undone");
    // A name taken (2714) stops it as f) does; nothing after it runs.
    fails(&mut c, "INSERT INTO bu VALUES (18); CREATE TABLE bu_y (id int); INSERT INTO bu VALUES (19)").await;
    let r = batch(&mut c, "CREATE TABLE bu_y (id int); SELECT 'x'").await;
    assert!(r.is_err(), "{r:?}");
    assert_eq!(ids(&mut c).await, [1, 5, 8, 9, 10, 12, 13, 14, 16, 17, 18]);

    // In the client's transaction: 208 stops the batch and the transaction
    // stays open; a compile error runs nothing of the batch; a conversion
    // error rolls the whole transaction back.
    batch(&mut c, "BEGIN TRANSACTION; INSERT INTO bu VALUES (20)").await.unwrap();
    fails(&mut c, "INSERT INTO bu VALUES (21); SELECT * FROM nosuch_t; INSERT INTO bu VALUES (22)").await;
    assert_eq!(int(&batch(&mut c, "SELECT @@TRANCOUNT").await.unwrap()[0]), [1]);
    fails(&mut c, "INSERT INTO bu VALUES (23); SELECT nocol FROM bu").await;
    assert_eq!(int(&batch(&mut c, "SELECT COUNT(*) FROM bu WHERE id IN (20, 21, 22, 23)").await.unwrap()[0]), [2]);
    fails(&mut c, "INSERT INTO bu VALUES (24); SELECT CAST('x' AS int); INSERT INTO bu VALUES (25)").await;
    assert_eq!(int(&batch(&mut c, "SELECT @@TRANCOUNT").await.unwrap()[0]), [0]);
    fails(&mut c, "COMMIT").await;
    // ... and so does a name taken.
    batch(&mut c, "BEGIN TRANSACTION; INSERT INTO bu VALUES (26)").await.unwrap();
    fails(&mut c, "INSERT INTO bu VALUES (27); CREATE TABLE bu_y (id int); INSERT INTO bu VALUES (28)").await;
    assert_eq!(int(&batch(&mut c, "SELECT @@TRANCOUNT").await.unwrap()[0]), [0]);
    fails(&mut c, "COMMIT").await;

    // The batch's own transaction is not the client's.
    let r = batch(&mut c, "INSERT INTO bu VALUES (40); SELECT @@TRANCOUNT").await.unwrap();
    assert_eq!(int(&r[0]), [0]);
    assert_eq!(ids(&mut c).await, [1, 5, 8, 9, 10, 12, 13, 14, 16, 17, 18, 40]);
}

/// A statement's constraint errors read as SQL Server 2022's
/// (rasterizeddb-ed's i33b against it): the duplicate value of a one-column
/// key, a CHECK's constraint/table/column, a NULL's column and table; and a
/// `DROP TABLE IF EXISTS` of nothing sends no info line.
#[tokio::test(flavor = "multi_thread")]
async fn tiberius_constraint_error_texts() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE i33p (id int PRIMARY KEY, nn int NOT NULL, s varchar(3), ck int, CONSTRAINT ck_pos CHECK (ck > 0))",
    )
    .await
    .unwrap();
    batch(&mut c, "INSERT INTO i33p (id, nn) VALUES (1, 1)").await.unwrap();
    let e = batch(&mut c, "INSERT INTO i33p (id, nn) VALUES (1, 2)").await.unwrap_err();
    assert_eq!(number(&e), Some(2627), "{e}");
    assert!(e.to_string().contains("The duplicate key value is (1)."), "{e}");
    let e = batch(&mut c, "INSERT INTO i33p (id, nn, ck) VALUES (2, 2, -1)").await.unwrap_err();
    assert_eq!(number(&e), Some(547), "{e}");
    let t = e.to_string();
    assert!(t.contains("The INSERT statement conflicted with the CHECK constraint \"ck_pos\"."), "{t}");
    assert!(t.contains("table \"dbo.i33p\", column 'ck'."), "{t}");
    let e = batch(&mut c, "INSERT INTO i33p (id, nn) VALUES (3, NULL)").await.unwrap_err();
    assert_eq!(number(&e), Some(515), "{e}");
    let t = e.to_string();
    assert!(t.contains("Cannot insert the value NULL into column 'nn', table '"), "{t}");
    assert!(t.contains(".dbo.i33p'; column does not allow nulls. INSERT fails."), "{t}");
    let e = batch(&mut c, "UPDATE i33p SET nn = NULL WHERE id = 1").await.unwrap_err();
    assert!(e.to_string().contains("column does not allow nulls. UPDATE fails."), "{e}");
    let e = batch(&mut c, "INSERT INTO i33p (id, nn, s) VALUES (4, 4, 'abcd')").await.unwrap_err();
    assert_eq!(number(&e), Some(2628), "{e}");
    assert!(e.to_string().contains("String or binary data would be truncated."), "{e}");

    // A name taken, named as SQL Server names it.
    let e = batch(&mut c, "CREATE TABLE i33p (id int)").await.unwrap_err();
    assert_eq!(number(&e), Some(2714), "{e}");
    assert!(e.to_string().contains("There is already an object named 'i33p' in the database."), "{e}");

    // A DROP of nothing succeeds (its info line is not visible to tiberius).
    batch(&mut c, "DROP TABLE IF EXISTS no_such_i33").await.unwrap();
}

/// `1e0` is a float in T-SQL, so `1e0 / 3` divides as floats; and
/// sys.computed_columns exists (Directus's schema reader LEFT JOINs it).
#[tokio::test(flavor = "multi_thread")]
async fn tiberius_exponent_literal_is_float_and_computed_columns_exists() {
    let s = start();
    let mut c = connect(&s).await;
    let r = batch(&mut c, "SELECT 1e0 / 3").await.unwrap();
    let v = r[0][0].get::<f64, _>(0).expect("a float");
    assert!((v - 1.0 / 3.0).abs() < 1e-12, "{v}");
    batch(&mut c, "CREATE TABLE cc_t (id int PRIMARY KEY)").await.unwrap();
    let r = batch(
        &mut c,
        "SELECT c.name, cc.is_computed, cc.definition FROM sys.columns c \
         LEFT JOIN sys.computed_columns AS cc ON cc.object_id = c.object_id AND cc.column_id = c.column_id \
         WHERE c.object_id = OBJECT_ID('cc_t')",
    )
    .await
    .unwrap();
    assert_eq!(r[0].len(), 1);

    // SQL Server's wording for a date that is none and an overflow.
    let e = batch(&mut c, "SELECT CAST('not a date' AS datetime2)").await.unwrap_err();
    assert_eq!(number(&e), Some(241), "{e}");
    assert!(e.to_string().contains("Conversion failed when converting date and/or time from character string."), "{e}");
    let e = batch(&mut c, "SELECT CAST(3000000000 AS int)").await.unwrap_err();
    assert_eq!(number(&e), Some(8115), "{e}");
    assert!(e.to_string().contains("Arithmetic overflow error converting expression to data type int."), "{e}");

    // OBJECT_DEFINITION of a column's default_object_id: its DEFAULT as
    // SQL Server shows it (Directus reads it per column); NULL without one.
    batch(&mut c, "CREATE TABLE od_t (id int PRIMARY KEY, n int DEFAULT 0, s nvarchar(10) DEFAULT N'x', m int)").await.unwrap();
    let r = batch(
        &mut c,
        "SELECT c.name, object_definition(c.default_object_id) AS d FROM sys.columns c \
         WHERE c.object_id = OBJECT_ID('od_t') ORDER BY c.column_id",
    )
    .await
    .unwrap();
    let got: Vec<(String, Option<String>)> = r[0]
        .iter()
        .map(|row| (row.get::<&str, _>(0).unwrap().to_string(), row.get::<&str, _>(1).map(str::to_string)))
        .collect();
    assert_eq!(
        got,
        vec![
            ("id".to_string(), None),
            ("n".to_string(), Some("((0))".to_string())),
            ("s".to_string(), Some("(N'x')".to_string())),
            ("m".to_string(), None),
        ]
    );
}

/// Text and binary convert as in SQL Server 2022 (rasterizeddb-ed's
/// probes): nvarchar's bytes are UTF-16LE, binary read as varchar is its
/// characters, CONVERT styles 1/2 print hex, and HASHBYTES hashes those
/// bytes. The engine's bytea text form (`\x41`) leaked into all of them.
#[tokio::test(flavor = "multi_thread")]
async fn tiberius_binary_conversions_and_hashbytes() {
    let s = start();
    let mut c = connect(&s).await;
    let bytes = |r: &[Vec<tiberius::Row>]| r[0][0].get::<&[u8], _>(0).map(<[u8]>::to_vec);
    let text = |r: &[Vec<tiberius::Row>]| r[0][0].get::<&str, _>(0).map(str::to_string);
    let hex = |b: Option<Vec<u8>>| b.map(|b| b.iter().map(|x| format!("{x:02X}")).collect::<String>());

    let r = batch(&mut c, "SELECT CAST(N'AB' AS varbinary(10))").await.unwrap();
    assert_eq!(bytes(&r), Some(vec![0x41, 0x00, 0x42, 0x00]));
    let r = batch(&mut c, "SELECT CAST('AB' AS varbinary(10))").await.unwrap();
    assert_eq!(bytes(&r), Some(vec![0x41, 0x42]));
    let r = batch(&mut c, "SELECT CAST(0x41 AS varchar(5))").await.unwrap();
    assert_eq!(text(&r).as_deref(), Some("A"));
    let r = batch(&mut c, "SELECT CONVERT(varchar(20), 0x1E2F, 1)").await.unwrap();
    assert_eq!(text(&r).as_deref(), Some("0x1E2F"));
    let r = batch(&mut c, "SELECT CONVERT(varchar(20), 0x1E2F, 2)").await.unwrap();
    assert_eq!(text(&r).as_deref(), Some("1E2F"));
    // A round trip through nvarchar's bytes.
    let r = batch(&mut c, "SELECT CAST(CAST(N'héllo' AS varbinary(40)) AS nvarchar(20))").await.unwrap();
    assert_eq!(text(&r).as_deref(), Some("héllo"));

    let r = batch(&mut c, "SELECT HASHBYTES('SHA2_256', 'pw')").await.unwrap();
    assert_eq!(hex(bytes(&r)).as_deref(), Some("30C952FAB122C3F9759F02A6D95C3758B246B4FEE239957B2D4FEE46E26170C4"));
    let r = batch(&mut c, "SELECT HASHBYTES('SHA2_256', N'pw')").await.unwrap();
    assert_eq!(hex(bytes(&r)).as_deref(), Some("96936E717BB7C5DECA64C3B19D5A1FDA0A45B95386E37BA86ECFD9F0F7D57A8F"));
    let r = batch(&mut c, "SELECT HASHBYTES('MD5', N'pw')").await.unwrap();
    assert_eq!(hex(bytes(&r)).as_deref(), Some("D29E9E1676C2B9D01B1E10ADCE084822"));
    let r = batch(&mut c, "SELECT HASHBYTES('SHA1', 'pw')").await.unwrap();
    assert_eq!(hex(bytes(&r)).as_deref(), Some("1A91D62F7CA67399625A4368A6AB5D4A3BAA6073"));
    // A column: nvarchar's bytes, as .NET schemas declare text.
    batch(&mut c, "CREATE TABLE hb (id int PRIMARY KEY, pw nvarchar(20)); INSERT INTO hb VALUES (1, N'pw')").await.unwrap();
    let r = batch(&mut c, "SELECT HASHBYTES('SHA2_256', pw) FROM hb").await.unwrap();
    assert_eq!(hex(bytes(&r)).as_deref(), Some("96936E717BB7C5DECA64C3B19D5A1FDA0A45B95386E37BA86ECFD9F0F7D57A8F"));

    // Parameters and variables by their declared type: varchar's bytes are
    // single-byte, nvarchar's UTF-16LE.
    const VARCHAR_PW: &str = "30C952FAB122C3F9759F02A6D95C3758B246B4FEE239957B2D4FEE46E26170C4";
    const NVARCHAR_PW: &str = "96936E717BB7C5DECA64C3B19D5A1FDA0A45B95386E37BA86ECFD9F0F7D57A8F";
    for (sql, want) in [
        ("EXEC sp_executesql N'SELECT HASHBYTES(''SHA2_256'', @p)', N'@p varchar(10)', @p = 'pw'", VARCHAR_PW),
        ("EXEC sp_executesql N'SELECT HASHBYTES(''SHA2_256'', @p)', N'@p nvarchar(10)', @p = N'pw'", NVARCHAR_PW),
        ("DECLARE @v varchar(10) = 'pw'; SELECT HASHBYTES('SHA2_256', @v)", VARCHAR_PW),
        ("DECLARE @v nvarchar(10) = N'pw'; SELECT HASHBYTES('SHA2_256', @v)", NVARCHAR_PW),
    ] {
        let r = batch(&mut c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let r: Vec<Vec<tiberius::Row>> = r.into_iter().filter(|rows| !rows.is_empty()).collect();
        assert_eq!(hex(bytes(&r)).as_deref(), Some(want), "{sql}");
    }
    let r = c.query("SELECT HASHBYTES('SHA2_256', @P1)", &[&"pw"]).await.unwrap().into_results().await.unwrap();
    assert_eq!(hex(bytes(&r)).as_deref(), Some(NVARCHAR_PW), "a String parameter is nvarchar");

    // A binary with a length is sent as varbinary(n) (2-byte length, not
    // PLP), beside a max one; a cast to (n) cuts as SQL Server's does.
    let r = batch(&mut c, "SELECT CAST(0x1E AS varbinary(max)), CAST(0x1E AS varbinary(8)), 0x1E2F, CAST(0x010203 AS varbinary(2)), HASHBYTES('MD5', 'pw') AS h, CAST(NULL AS varbinary(4)), CAST(0x1E AS binary(4)), CONVERT(binary(2), 0x0102030405)")
        .await
        .unwrap();
    let row = &r[0][0];
    let cell = |k: usize| row.get::<&[u8], _>(k).map(<[u8]>::to_vec);
    assert_eq!(cell(0), Some(vec![0x1e]));
    assert_eq!(cell(1), Some(vec![0x1e]));
    assert_eq!(cell(2), Some(vec![0x1e, 0x2f]));
    assert_eq!(cell(3), Some(vec![0x01, 0x02]));
    assert_eq!(cell(4).map(|b| b.len()), Some(16));
    assert_eq!(cell(5), None);
    // binary(n) is fixed: padded with zero bytes, or cut.
    assert_eq!(cell(6), Some(vec![0x1e, 0, 0, 0]));
    assert_eq!(cell(7), Some(vec![0x01, 0x02]));
    assert_eq!(row.columns()[4].name(), "h");
    assert_eq!(row.columns()[1].name(), "", "an unaliased expression stays unnamed");
    // ... in the query too, not only as sent (rasterizeddb-ed's SQL Server
    // 2022 values): its length, a comparison, its hex and its hash.
    let r = batch(
        &mut c,
        "SELECT DATALENGTH(CAST(0x1E AS binary(4))), CASE WHEN CAST(0x1E AS binary(4)) = 0x1E000000 THEN 1 ELSE 0 END, \
         CONVERT(varchar(20), CAST(0x1E AS binary(4)), 2), DATALENGTH(CAST(0x1E2F3A AS varbinary(2))), DATALENGTH(CAST('ab' AS binary(4)))",
    )
    .await
    .unwrap();
    let row = &r[0][0];
    let int = |k: usize| row.get::<i32, _>(k).map(i64::from).or_else(|| row.get::<i64, _>(k));
    assert_eq!(int(0), Some(4));
    assert_eq!(int(1), Some(1));
    assert_eq!(row.get::<&str, _>(2), Some("1E000000"));
    assert_eq!(int(3), Some(2));
    assert_eq!(int(4), Some(4));
    let r = batch(&mut c, "SELECT HASHBYTES('MD5', CAST(0x1E AS binary(4)))").await.unwrap();
    assert_eq!(hex(bytes(&r)).as_deref(), Some("8A4125781C9514D730499F0DC44B660C"));
}

/// A point read by primary key over the SQL Server protocol runs on a
/// PostgreSQL-protocol session, whose learned parse the express lane
/// answers (`core::rql::express`): the rows are the table's, a write is
/// seen by the next read, and the engine's count says the lane answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_point_reads_take_the_express_lane() {
    use rasterizeddb_core::pgwire::PGWIRE_EXPRESS;
    use std::sync::atomic::Ordering;
    let s = start();
    let mut c = connect(&s).await;
    c.simple_query("CREATE TABLE [dbo].[LaneMs] ([Id] int NOT NULL, [V] nvarchar(40) NOT NULL, [N] int NOT NULL, CONSTRAINT [PK_LaneMs] PRIMARY KEY ([Id]))")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    let values: Vec<String> = (1..=300).map(|i| format!("({i}, N'value {i}', {})", i * 3)).collect();
    c.simple_query(format!("INSERT INTO [dbo].[LaneMs] ([Id], [V], [N]) VALUES {}", values.join(",")))
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();

    let before = PGWIRE_EXPRESS.load(Ordering::Relaxed);
    for i in (1..=300).map(|i| (i * 37) % 300 + 1) {
        let row = c
            .query("SELECT [V], [N] FROM [dbo].[LaneMs] WHERE [Id] = @P1", &[&i])
            .await
            .unwrap()
            .into_row()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.get::<&str, _>(0), Some(format!("value {i}").as_str()));
        assert_eq!(row.get::<i32, _>(1), Some(i * 3));
    }
    let prepared = PGWIRE_EXPRESS.load(Ordering::Relaxed);
    assert!(prepared > before, "no parameterised point read over TDS took the lane");
    for i in (1..=300).map(|i| (i * 41) % 300 + 1) {
        let row = c
            .simple_query(format!("SELECT [V], [N] FROM [dbo].[LaneMs] WHERE [Id] = {i}"))
            .await
            .unwrap()
            .into_row()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.get::<&str, _>(0), Some(format!("value {i}").as_str()));
        assert_eq!(row.get::<i32, _>(1), Some(i * 3));
    }
    assert!(PGWIRE_EXPRESS.load(Ordering::Relaxed) > prepared, "no batch point read over TDS took the lane");

    for i in 1..=40 {
        c.simple_query(format!("UPDATE [dbo].[LaneMs] SET [V] = N'moved {i}', [N] = {i} WHERE [Id] = {i}"))
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
        let row = c
            .query("SELECT [V], [N] FROM [dbo].[LaneMs] WHERE [Id] = @P1", &[&i])
            .await
            .unwrap()
            .into_row()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.get::<&str, _>(0), Some(format!("moved {i}").as_str()));
        assert_eq!(row.get::<i32, _>(1), Some(i));
    }
}

// ---- what database management tools send ----

/// Every value of `rows` as text, NULL as `NULL`: a catalogue's tinyint and
/// int read alike.
fn cells(rows: &[tiberius::Row]) -> Vec<Vec<String>> {
    use tiberius::ColumnData as D;
    let shown = |v: Option<String>| v.unwrap_or_else(|| "NULL".to_string());
    rows.iter()
        .map(|r| {
            r.cells()
                .map(|(_, d)| match d {
                    D::U8(v) => shown(v.map(|v| v.to_string())),
                    D::I16(v) => shown(v.map(|v| v.to_string())),
                    D::I32(v) => shown(v.map(|v| v.to_string())),
                    D::I64(v) => shown(v.map(|v| v.to_string())),
                    D::Bit(v) => shown(v.map(|v| i32::from(v).to_string())),
                    D::String(v) => shown(v.as_ref().map(|v| v.to_string())),
                    D::DateTime(None) | D::DateTime2(None) | D::DateTimeOffset(None) | D::Binary(None) | D::Numeric(None) => shown(None),
                    other => format!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

/// The last result set of `sql`, as text; panics on an error.
async fn last(c: &mut Client<Compat<tokio::net::TcpStream>>, sql: &str) -> Vec<Vec<String>> {
    let r = batch(c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    r.last().map(|rows| cells(rows)).unwrap_or_default()
}

/// A TDS client on a bare socket: for the attention signal and the reset
/// flag, which tiberius sends neither of.
struct Raw(tokio::net::TcpStream);

impl Raw {
    async fn open(s: &Servers) -> Raw {
        let tcp = tokio::net::TcpStream::connect(("127.0.0.1", s.port)).await.unwrap();
        tcp.set_nodelay(true).unwrap();
        let mut raw = Raw(tcp);
        // PRELOGIN: the version, and no encryption.
        raw.send(0x12, 1, &[0, 0, 11, 0, 6, 1, 0, 17, 0, 1, 0xFF, 16, 0, 0, 0, 0, 0, 2]).await;
        raw.message().await;
        let utf16 = |t: &str| t.encode_utf16().flat_map(u16::to_le_bytes).collect::<Vec<u8>>();
        let password: Vec<u8> = utf16(PASSWORD).into_iter().map(|b| b.rotate_left(4) ^ 0xA5).collect();
        // LOGIN7: 36 fixed bytes, the offsets up to 94, then the texts.
        let mut fixed = Vec::new();
        for v in [0x7400_0004u32, 4096, 7, 1, 0] {
            fixed.extend(v.to_le_bytes());
        }
        fixed.extend([0u8; 4]);
        fixed.extend([0u8; 8]);
        let (mut table, mut data) = (Vec::new(), Vec::new());
        let mut field = |bytes: Vec<u8>| {
            table.extend((94 + data.len() as u16).to_le_bytes());
            table.extend((bytes.len() as u16 / 2).to_le_bytes());
            data.extend(bytes);
        };
        field(utf16("raw"));
        field(utf16("rasterized"));
        field(password);
        field(utf16("raw"));
        field(utf16("server"));
        field(Vec::new());
        field(utf16("raw"));
        field(Vec::new());
        field(utf16("postgres"));
        table.extend([0u8; 6]);
        for _ in 0..3 {
            table.extend((94 + data.len() as u16).to_le_bytes());
            table.extend([0u8; 2]);
        }
        table.extend([0u8; 4]);
        let mut login = ((4 + fixed.len() + table.len() + data.len()) as u32).to_le_bytes().to_vec();
        login.extend(fixed);
        login.extend(table);
        assert_eq!(login.len(), 94);
        login.extend(data);
        raw.send(0x10, 1, &login).await;
        let reply = raw.message().await;
        assert_eq!(done(&reply).0 & 2, 0, "the login failed: {}", String::from_utf8_lossy(&reply));
        raw
    }

    async fn send(&mut self, kind: u8, status: u8, payload: &[u8]) {
        use tokio::io::AsyncWriteExt;
        assert!(payload.len() < 4000);
        let mut packet = vec![kind, status];
        packet.extend((payload.len() as u16 + 8).to_be_bytes());
        packet.extend([0, 0, 1, 0]);
        packet.extend(payload);
        self.0.write_all(&packet).await.unwrap();
    }

    /// `status`: 1, or 9 with the reset a connection pool asks for.
    async fn batch(&mut self, status: u8, sql: &str) {
        let mut payload = Vec::new();
        payload.extend(22u32.to_le_bytes());
        payload.extend(18u32.to_le_bytes());
        payload.extend(2u16.to_le_bytes());
        payload.extend(0u64.to_le_bytes());
        payload.extend(1u32.to_le_bytes());
        payload.extend(sql.encode_utf16().flat_map(u16::to_le_bytes));
        self.send(1, status, &payload).await;
    }

    /// The next message, its packets put together.
    async fn message(&mut self) -> Vec<u8> {
        use tokio::io::AsyncReadExt;
        let mut out = Vec::new();
        loop {
            let mut head = [0u8; 8];
            self.0.read_exact(&mut head).await.unwrap();
            let mut body = vec![0u8; u16::from_be_bytes([head[2], head[3]]) as usize - 8];
            self.0.read_exact(&mut body).await.unwrap();
            out.extend(body);
            if head[1] & 1 != 0 {
                return out;
            }
        }
    }
}

/// The status and row count of the DONE that ends a message.
fn done(message: &[u8]) -> (u16, u64) {
    let d = &message[message.len() - 13..];
    assert_eq!(d[0], 0xFD, "the message does not end in a DONE");
    (u16::from_le_bytes([d[1], d[2]]), u64::from_le_bytes(d[5..].try_into().unwrap()))
}

/// "Estimated plan", NOEXEC and PARSEONLY never run what follows them.
/// Mutation: refusing `SET SHOWPLAN_XML ON` as before, the tool goes on
/// after the error and its DELETE empties the table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_plan_is_shown_without_running() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE [Tri] ([a] int NOT NULL PRIMARY KEY); INSERT INTO [Tri] VALUES (77)").await.unwrap();
    for (on, off) in [
        ("SET SHOWPLAN_XML ON", "SET SHOWPLAN_XML OFF"),
        ("SET SHOWPLAN_ALL ON", "SET SHOWPLAN_ALL OFF"),
        ("SET SHOWPLAN_TEXT ON", "SET SHOWPLAN_TEXT OFF"),
        ("SET NOEXEC ON", "SET NOEXEC OFF"),
        ("SET PARSEONLY ON", "SET PARSEONLY OFF"),
    ] {
        batch(&mut c, on).await.unwrap_or_else(|e| panic!("{on}: {e}"));
        let held = batch(&mut c, "DELETE FROM [Tri] WHERE [a] = 77").await.unwrap_or_else(|e| panic!("{on}: {e}"));
        let e = c.execute("DELETE FROM [Tri] WHERE [a] = @P1", &[&77i32]).await;
        drop(e);
        if on.contains("SHOWPLAN") {
            let text = cells(&held[0])[0][0].clone();
            assert!(text.contains("DELETE FROM [Tri] WHERE [a] = 77"), "{on}: {text}");
            assert_eq!(text.starts_with("<ShowPlanXML"), on.contains("XML"), "{on}: {text}");
        }
        batch(&mut c, off).await.unwrap_or_else(|e| panic!("{off}: {e}"));
        assert_eq!(last(&mut c, "SELECT [a] FROM [Tri]").await, [["77"]], "{on} ran the DELETE");
    }
    // In one batch with other statements the SET is an error, and nothing
    // of the batch runs.
    let e = batch(&mut c, "SET SHOWPLAN_XML ON; DELETE FROM [Tri]").await.unwrap_err();
    assert_eq!(number(&e), Some(1067), "{e}");
    assert_eq!(last(&mut c, "SELECT COUNT(*) AS n FROM [Tri]").await, [["1"]]);
}

/// SET ROWCOUNT stops every result set, and a write past it is undone and
/// refused: never cut silently. Mutation: leaving the limit out of the
/// second query of a batch, or keeping it after SET ROWCOUNT 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_set_rowcount() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE [Cu] ([Id] int NOT NULL PRIMARY KEY); INSERT INTO [Cu] VALUES (1), (2), (3), (4)").await.unwrap();
    let r = batch(&mut c, "SET ROWCOUNT 2; SELECT [Id] FROM [Cu] ORDER BY [Id]; SELECT [Id] FROM [Cu] ORDER BY [Id] DESC; SET ROWCOUNT 0; SELECT [Id] FROM [Cu]")
        .await
        .unwrap();
    assert_eq!(cells(&r[0]), [["1"], ["2"]]);
    assert_eq!(cells(&r[1]), [["4"], ["3"]]);
    assert_eq!(r[2].len(), 4);
    // It stays for the batches that follow, as a driver's setMaxRows needs.
    batch(&mut c, "SET ROWCOUNT 3").await.unwrap();
    assert_eq!(last(&mut c, "SELECT [Id] FROM [Cu]").await.len(), 3);
    assert!(batch(&mut c, "DELETE FROM [Cu]").await.is_err());
    batch(&mut c, "DELETE FROM [Cu] WHERE [Id] = 4").await.unwrap();
    batch(&mut c, "SET ROWCOUNT 0").await.unwrap();
    assert_eq!(last(&mut c, "SELECT [Id] FROM [Cu] ORDER BY [Id]").await, [["1"], ["2"], ["3"]]);

    // A pooled connection's next user has no limit. Mutation: leaving
    // `rowcount_limit` out of the reset.
    let mut raw = Raw::open(&s).await;
    raw.batch(1, "SET ROWCOUNT 1").await;
    raw.message().await;
    raw.batch(1, "SELECT [Id] FROM [Cu]").await;
    assert_eq!(done(&raw.message().await).1, 1);
    raw.batch(9, "SELECT [Id] FROM [Cu]").await;
    assert_eq!(done(&raw.message().await).1, 3);
}

/// A `datetime2` or `datetimeoffset` its DEFAULT filled reads as the time of
/// the insert however it is selected. Mutation: the seventh digit's text
/// without `coalesce(digit, 0)` is NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_time_from_its_default() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [Tm] ([Id] int NOT NULL PRIMARY KEY, [A] datetime2 NOT NULL DEFAULT (sysutcdatetime()), \
         [O] datetimeoffset NOT NULL DEFAULT (sysdatetimeoffset())); INSERT INTO [Tm] ([Id]) VALUES (1)",
    )
    .await
    .unwrap();
    for sql in [
        "SELECT [A], [O] FROM [Tm]",
        "SELECT [t].[A] AS [x], [t].[O] AS [y] FROM [Tm] AS [t]",
        "SELECT [t].[A], [u].[O] FROM [Tm] AS [t] INNER JOIN [Tm] AS [u] ON [u].[Id] = [t].[Id]",
        "SELECT [d].[A], [d].[O] FROM (SELECT [A], [O] FROM [Tm]) AS [d]",
    ] {
        let r = batch(&mut c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let a = r[0][0].get::<chrono::NaiveDateTime, _>(0).unwrap_or_else(|| panic!("{sql}: A is NULL"));
        let o = r[0][0].get::<chrono::DateTime<chrono::Utc>, _>(1).unwrap_or_else(|| panic!("{sql}: O is NULL"));
        let now = chrono::Utc::now();
        assert!((now.naive_utc() - a).num_minutes().abs() < 5, "{sql}: {a}");
        assert!((now - o).num_minutes().abs() < 5, "{sql}: {o}");
    }
}

/// Another session's uncommitted DDL does not keep a connection from
/// opening. Mutation: reading `__rdb_tds_names` at connect without the short
/// lock wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_uncommitted_ddl_lets_others_connect() {
    let s = start();
    let mut a = connect(&s).await;
    batch(&mut a, "CREATE TABLE [Before] ([Id] int)").await.unwrap();
    batch(&mut a, "BEGIN TRAN; CREATE TABLE [Held] ([Id] int)").await.unwrap();
    // A second suffices; more, for a busy machine. It waited for `a` to end.
    let opened = tokio::time::timeout(std::time::Duration::from_secs(4), async {
        let mut b = connect(&s).await;
        last(&mut b, "SELECT 1 AS n").await
    })
    .await
    .expect("the connection waited for another session's transaction");
    assert_eq!(opened, [["1"]]);
    batch(&mut a, "COMMIT").await.unwrap();
    let mut b = connect(&s).await;
    assert_eq!(last(&mut b, "SELECT name FROM sys.tables WHERE name = N'Held'").await, [["Held"]]);
}

/// Cancel (and a command timeout, which is one) stops WAITFOR, a WHILE loop
/// and a long SELECT, and the connection goes on. Mutation: reading the
/// attention only after the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_cancel_stops_what_runs() {
    use std::time::Duration;
    let s = start();
    let mut raw = Raw::open(&s).await;
    for sql in [
        "WAITFOR DELAY '00:01:00'",
        // Two loops: one alone is stopped after a million rounds.
        "DECLARE @i int = 0; WHILE 1 = 1 BEGIN SET @i = 0; WHILE @i < 1000 SET @i = @i + 1 END",
        "SELECT pg_sleep(60)",
    ] {
        raw.batch(1, sql).await;
        // It runs: nothing is answered yet.
        let mut byte = [0u8; 1];
        let early = tokio::time::timeout(Duration::from_millis(400), raw.0.peek(&mut byte)).await;
        assert!(early.is_err(), "{sql} answered before it was cancelled");
        raw.send(6, 1, &[]).await;
        let acknowledged = tokio::time::timeout(Duration::from_secs(10), async {
            while done(&raw.message().await).0 & 0x20 == 0 {}
        })
        .await;
        assert!(acknowledged.is_ok(), "{sql} went on after its cancel");
        raw.batch(1, "SELECT 7 AS n").await;
        let (status, count) = done(&raw.message().await);
        assert_eq!((status & 0x22, count), (0, 1), "after {sql}");
    }

    // Two calls of sp_executesql in one message, cancelled in the first: the
    // second does not run. Mutation: going on with the message's next call,
    // the row is written after the cancel.
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE [After] ([Id] int)").await.unwrap();
    let mut payload = Vec::new();
    for (k, sql) in ["WAITFOR DELAY '00:01:00'", "INSERT INTO [After] VALUES (1)"].into_iter().enumerate() {
        if k > 0 {
            payload.push(0x80);
        }
        // By number (10), no flags; one unnamed nvarchar(4000).
        payload.extend([0xFF, 0xFF, 10, 0, 0, 0, 0, 0, 0xE7]);
        payload.extend(8000u16.to_le_bytes());
        payload.extend([0x09, 0x04, 0xD0, 0x00, 0x34]);
        payload.extend((sql.len() as u16 * 2).to_le_bytes());
        payload.extend(sql.encode_utf16().flat_map(u16::to_le_bytes));
    }
    raw.send(3, 1, &payload).await;
    let mut byte = [0u8; 1];
    let early = tokio::time::timeout(Duration::from_millis(400), raw.0.peek(&mut byte)).await;
    assert!(early.is_err(), "the call answered before it was cancelled");
    raw.send(6, 1, &[]).await;
    let acknowledged = tokio::time::timeout(Duration::from_secs(10), async {
        // The calls' own answer ends in a DONEPROC.
        loop {
            let m = raw.message().await;
            if m[m.len() - 13] == 0xFD && done(&m).0 & 0x20 != 0 {
                break;
            }
        }
    })
    .await;
    assert!(acknowledged.is_ok(), "the calls went on after their cancel");
    assert_eq!(last(&mut c, "SELECT COUNT(*) AS n FROM [After]").await, [["0"]]);
}

/// `WAITFOR DELAY` and `WAITFOR TIME`, with strings and variables. Mutations:
/// reading `'00:00:01:500'` as an hour and a half; a time that is none waited
/// for as 0; waiting under no `statement_timeout`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_waitfor_delay_and_time() {
    use std::time::{Duration, Instant};
    let s = start();
    let mut c = connect(&s).await;
    for sql in [
        "WAITFOR DELAY '00:00:00.300'; SELECT 7 AS n",
        "WAITFOR DELAY '0:0:0:300'; SELECT 7 AS n",
        "DECLARE @d varchar(20) = '00:00:00.300'; WAITFOR DELAY @d; SELECT 7 AS n",
        "BEGIN TRAN; WAITFOR DELAY '00:00:00.300'; COMMIT; SELECT 7 AS n",
        // A second from now, on the server's clock.
        "DECLARE @t datetime = DATEADD(second, 1, GETDATE()); WAITFOR TIME @t; SELECT 7 AS n",
    ] {
        let from = Instant::now();
        assert_eq!(last(&mut c, sql).await, [["7"]], "{sql}");
        let took = from.elapsed();
        assert!(took >= Duration::from_millis(290) && took < Duration::from_secs(20), "{sql} took {took:?}");
    }
    for (sql, want) in [
        ("WAITFOR DELAY '-1'; SELECT 7 AS n", 148),
        ("WAITFOR DELAY '24:00:00'", 148),
        ("WAITFOR TIME '2026-12-23 10:00'", 148),
        ("DECLARE @n int = 5; WAITFOR DELAY @n", 9815),
        ("WAITFOR DELAY", 102),
    ] {
        let e = batch(&mut c, sql).await.unwrap_err();
        assert_eq!(number(&e), Some(want), "{sql}: {e}");
    }
    // A wait of hours stops on the client's cancel, its transaction open.
    let mut raw = Raw::open(&s).await;
    raw.batch(1, "BEGIN TRAN; WAITFOR DELAY '05:00'").await;
    let mut byte = [0u8; 1];
    let early = tokio::time::timeout(Duration::from_millis(400), raw.0.peek(&mut byte)).await;
    assert!(early.is_err(), "answered before it was cancelled");
    raw.send(6, 1, &[]).await;
    let acknowledged = tokio::time::timeout(Duration::from_secs(10), async {
        while done(&raw.message().await).0 & 0x20 == 0 {}
    })
    .await;
    assert!(acknowledged.is_ok(), "went on after its cancel");
    raw.batch(1, "COMMIT; SELECT 7 AS n").await;
    let (status, count) = done(&raw.message().await);
    assert_eq!((status & 0x22, count), (0, 1));
}

/// Tables, columns, views, checks and their definitions as SQL Server lists
/// them. Mutations: precision and scale as the constants 0; the views and
/// checks answered as always empty; a name shown as it is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_the_catalogue_describes_what_exists() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [dbo].[Orders] ([Id] int IDENTITY(1,1) NOT NULL PRIMARY KEY, [Total] decimal(10,2) NOT NULL CONSTRAINT [CK_Total] CHECK ([Total] >= 0), \
         [Note] nvarchar(20) NULL, [N] int NOT NULL DEFAULT (3)); INSERT INTO [Orders] ([Total]) VALUES (1.5)",
    )
    .await
    .unwrap();
    assert_eq!(
        last(
            &mut c,
            "SELECT c.name, TYPE_NAME(c.system_type_id) AS t, c.max_length, c.precision, c.scale FROM sys.columns c \
             WHERE c.object_id = OBJECT_ID('dbo.Orders') ORDER BY c.column_id"
        )
        .await,
        [
            ["Id", "int", "4", "10", "0"],
            ["Total", "decimal", "9", "10", "2"],
            ["Note", "nvarchar", "40", "0", "0"],
            ["N", "int", "4", "10", "0"],
        ]
    );
    assert_eq!(last(&mut c, "SELECT name FROM sys.identity_columns WHERE object_id = OBJECT_ID('dbo.Orders')").await, [["Id"]]);
    assert_eq!(last(&mut c, "SELECT DISTINCT is_hypothetical, is_disabled FROM sys.indexes WHERE object_id = OBJECT_ID('dbo.Orders')").await, [["0", "0"]]);

    // An IDENTITY has no default; a default is in T-SQL's form.
    assert_eq!(
        last(&mut c, "SELECT COLUMN_NAME, COLUMN_DEFAULT FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'Orders' AND COLUMN_NAME IN ('Id', 'N') ORDER BY ORDINAL_POSITION").await,
        [["Id", "NULL"], ["N", "((3))"]]
    );

    // A view whose name has capitals: made, read and listed.
    batch(&mut c, "CREATE VIEW [dbo].[CkVw] AS SELECT [Id] FROM [dbo].[Orders]").await.unwrap();
    assert_eq!(last(&mut c, "SELECT TOP 1 [Id] FROM [dbo].[CkVw]").await, [["1"]]);
    assert_eq!(last(&mut c, "SELECT name FROM sys.views").await, [["CkVw"]]);
    assert_eq!(last(&mut c, "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'VIEW'").await, [["CkVw"]]);
    for sql in [
        "SELECT OBJECT_DEFINITION(OBJECT_ID('dbo.CkVw')) AS d",
        "SELECT definition FROM sys.sql_modules WHERE object_id = OBJECT_ID('dbo.CkVw')",
    ] {
        let text = last(&mut c, sql).await[0][0].clone();
        assert!(text.contains("CREATE VIEW") && text.contains("CkVw"), "{sql}: {text}");
    }
    batch(&mut c, "CREATE OR ALTER VIEW [dbo].[CkVw] AS SELECT [Id], [N] FROM [dbo].[Orders]").await.unwrap();
    assert_eq!(last(&mut c, "SELECT * FROM [CkVw]").await, [["1", "3"]]);
    // ALTER VIEW of a name with a space, its query after a CTE. Mutations:
    // looking the name up as written (208); a statement ended at the SELECT.
    batch(&mut c, "CREATE VIEW [Two Words] AS SELECT [Id] FROM [Orders]").await.unwrap();
    batch(&mut c, "ALTER VIEW [Two Words] AS WITH [c] AS (SELECT [Id] FROM [Orders]) SELECT [Id] FROM [c] WHERE [Id] > 1").await.unwrap();
    assert!(last(&mut c, "SELECT [Id] FROM [Two Words]").await.is_empty());
    batch(&mut c, "DROP VIEW [Two Words]").await.unwrap();

    let check = last(&mut c, "SELECT name, definition FROM sys.check_constraints").await;
    assert_eq!(check.len(), 1, "{check:?}");
    assert_eq!(check[0][0], "CK_Total");
    assert!(check[0][1].to_lowercase().contains("total"), "{check:?}");

    // A name with a space.
    batch(&mut c, "CREATE TABLE [Mixed Case] ([My Col] int); INSERT INTO [Mixed Case] VALUES (5)").await.unwrap();
    assert_eq!(last(&mut c, "SELECT name FROM sys.tables WHERE name LIKE 'Mixed%'").await, [["Mixed Case"]]);
    assert_eq!(last(&mut c, "SELECT name FROM sys.columns WHERE object_id = OBJECT_ID('[Mixed Case]')").await, [["My Col"]]);

    batch(&mut c, "CREATE PROCEDURE [GetOrder] AS SELECT 1 AS a").await.unwrap();
    assert_eq!(last(&mut c, "SELECT name FROM sys.procedures").await, [["GetOrder"]]);
    // From inside a procedure too. Mutation: only the EXEC's text looked at
    // for what to read, the views are missing.
    batch(&mut c, "CREATE PROCEDURE [ListViews] AS SELECT name FROM sys.views").await.unwrap();
    assert_eq!(last(&mut c, "EXEC [ListViews]").await, [["CkVw"]]);
}

/// `SELECT *` names a column as its own table does. Mutation: spellings kept
/// by the column's name alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_column_is_spelled_as_its_table_does() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE [ck_a] ([CkCol] int); CREATE TABLE [ck_b] ([ckcol] int); INSERT INTO [ck_a] VALUES (1); INSERT INTO [ck_b] VALUES (2)",
    )
    .await
    .unwrap();
    for (sql, name) in [("SELECT * FROM [ck_a]", "CkCol"), ("SELECT * FROM [ck_b]", "ckcol")] {
        let r = batch(&mut c, sql).await.unwrap();
        assert_eq!(r[0][0].columns()[0].name(), name, "{sql}");
    }
}

/// `bcp` asks a query's columns, and ODBC and JDBC page by a server's
/// cursor. Mutation: the unknown procedure run as SQL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_describe_and_api_cursors() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE [Cu] ([Id] int NOT NULL PRIMARY KEY); INSERT INTO [Cu] VALUES (1), (2), (3)").await.unwrap();
    let r = batch(&mut c, "EXEC sp_describe_first_result_set N'SELECT 1 AS a, N''x'' AS b'").await.unwrap();
    let names: Vec<_> = r[0].iter().map(|r| r.get::<&str, _>("name").unwrap().to_string()).collect();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(r[0][0].get::<&str, _>("system_type_name"), Some("int"));

    let r = batch(
        &mut c,
        "DECLARE @c int, @s int = 8, @o int = 1, @n int = 0; \
         EXEC sp_cursoropen @c OUTPUT, N'SELECT [Id] FROM [Cu] ORDER BY [Id]', @s OUTPUT, @o OUTPUT, @n OUTPUT; \
         EXEC sp_cursorfetch @c, 2, 0, 2; EXEC sp_cursorfetch @c, 2, 0, 2; EXEC sp_cursorclose @c; SELECT @n AS n",
    )
    .await
    .unwrap();
    let sets: Vec<_> = r.iter().filter(|rows| !rows.is_empty()).map(|rows| cells(rows).into_iter().map(|r| r[0].clone()).collect::<Vec<_>>()).collect();
    assert_eq!(sets, [vec!["1", "2"], vec!["3"], vec!["3"]]);
    let e = batch(&mut c, "EXEC sp_cursorfetch 12345, 2, 0, 1").await.unwrap_err();
    assert_eq!(number(&e), Some(16909), "{e}");
}

/// The functions and procedures tools and scripts use. Each was an error or
/// a wrong value; each line's answer is SQL Server's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_tool_procedures_and_functions() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE [dbo].[ck_r1] ([Id] int NOT NULL CONSTRAINT [PK_ck] PRIMARY KEY, [Name] nvarchar(20) NULL)").await.unwrap();
    // Mutation: arguments read by position alone.
    batch(&mut c, "EXEC dbo.sp_rename @objname=N'[dbo].[ck_r1]', @newname=N'Ck_r2', @objtype=N'OBJECT'").await.unwrap();
    let names = |r: &[tiberius::Row], column: &str| r.iter().map(|r| r.get::<&str, _>(column).unwrap().to_string()).collect::<Vec<_>>();
    let r = batch(&mut c, "EXEC sp_columns 'Ck_r2'").await.unwrap();
    assert_eq!(names(&r[0], "COLUMN_NAME"), ["Id", "Name"]);
    let r = batch(&mut c, "EXEC sp_tables 'Ck_r2'").await.unwrap();
    assert_eq!(names(&r[0], "TABLE_NAME"), ["Ck_r2"]);
    let r = batch(&mut c, "EXEC sp_pkeys 'Ck_r2'").await.unwrap();
    assert_eq!(names(&r[0], "COLUMN_NAME"), ["Id"]);
    batch(&mut c, "CREATE VIEW [Hv] AS SELECT 1 AS a").await.unwrap();
    let r = batch(&mut c, "EXEC sp_helptext 'Hv'").await.unwrap();
    assert!(names(&r[0], "Text").concat().contains("CREATE VIEW"));
    assert!(!batch(&mut c, "EXEC sp_who").await.unwrap()[0].is_empty());

    // A table's description, and none where there is none.
    let list = "SELECT CAST(value AS nvarchar(100)) AS v FROM fn_listextendedproperty('MS_Description', 'SCHEMA', 'dbo', 'TABLE', 'Ck_r2', null, null)";
    assert!(last(&mut c, list).await.is_empty());
    batch(&mut c, "EXEC sp_addextendedproperty @name=N'MS_Description', @value=N'About it', @level0type=N'SCHEMA', @level0name=N'dbo', @level1type=N'TABLE', @level1name=N'Ck_r2'")
        .await
        .unwrap();
    assert_eq!(last(&mut c, list).await, [["About it"]]);

    let r = batch(&mut c, "SELECT DATEADD(day, 5, '1990-01-01') AS d").await.unwrap();
    assert_eq!(r[0][0].get::<chrono::NaiveDateTime, _>(0).unwrap().to_string(), "1990-01-06 00:00:00");
    assert_eq!(last(&mut c, "SELECT value FROM GENERATE_SERIES(1, 3) ORDER BY value").await, [["1"], ["2"], ["3"]]);
    assert_eq!(last(&mut c, "SELECT QUOTENAME('ab', '''') AS a, QUOTENAME('ab') AS b").await, [["'ab'", "[ab]"]]);
    // Mutation: ERROR_LINE() as the constant 1.
    assert_eq!(last(&mut c, "BEGIN TRY\nRAISERROR('no', 16, 1)\nEND TRY\nBEGIN CATCH\nSELECT ERROR_LINE() AS n\nEND CATCH").await, [["2"]]);
}

/// CREATE LOGIN … WITH, GRANT SELECT and what the login then sees: its own
/// tables, no other's view text, and not the server's connections (300).
/// Mutations: a statement ended at WITH or SELECT; a catalogue that shows
/// every role everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_plain_login_sees_its_own() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE [Open1] ([Id] int); CREATE TABLE [Closed1] ([Id] int); INSERT INTO [Open1] VALUES (4)").await.unwrap();
    batch(&mut c, "CREATE VIEW [Secret] AS SELECT [Id] FROM [Closed1]").await.unwrap();
    batch(&mut c, "CREATE PROCEDURE [Peek] AS SELECT name FROM sys.views UNION ALL SELECT name FROM sys.check_constraints").await.unwrap();
    batch(&mut c, "ALTER TABLE [Closed1] ADD CONSTRAINT [CK_Closed] CHECK ([Id] > 0)").await.unwrap();
    batch(&mut c, "CREATE LOGIN plain5 WITH PASSWORD='Pw_12345678'; GRANT SELECT ON dbo.Open1 TO public").await.unwrap();

    let mut cfg = config(&s, PASSWORD, EncryptionLevel::Required);
    cfg.authentication(AuthMethod::sql_server("plain5", "Pw_12345678"));
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", s.port)).await.unwrap();
    let mut p = Client::connect(cfg, tcp.compat_write()).await.expect("the new login");
    assert_eq!(last(&mut p, "SELECT [Id] FROM [Open1]").await, [["4"]]);
    assert!(batch(&mut p, "SELECT [Id] FROM [Closed1]").await.is_err());
    assert!(last(&mut p, "SELECT name FROM sys.views WHERE name = N'Secret'").await.is_empty());
    // Nor through a procedure, whether it may run it or not. Mutation: the
    // catalogue left open when the batch's own text does not name it.
    if let Ok(r) = batch(&mut p, "EXEC [Peek]").await {
        assert!(r.iter().all(|rows| rows.is_empty()), "{:?}", r.iter().map(|rows| cells(rows)).collect::<Vec<_>>());
    }
    let text = batch(&mut p, "SELECT definition FROM sys.sql_modules").await.unwrap();
    assert!(text[0].iter().all(|r| !r.get::<&str, _>(0).unwrap_or("").contains("Closed1")));
    let e = batch(&mut p, "SELECT session_id FROM sys.dm_exec_connections").await.unwrap_err();
    assert_eq!(number(&e), Some(300), "{e}");
}

/// Statements recorded from Management Studio's library (SMO), the VS Code
/// extension's tools service, DbGate and DBeaver as they connect and open
/// the tree: none may fail, and those about features the engine lacks answer
/// no row. Mutation: any view or column of these dropped from the catalogue.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_recorded_tool_statements_run() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE [Customers] ([Id] int IDENTITY(1,1) PRIMARY KEY, [Name] nvarchar(40) NOT NULL, [Balance] decimal(10,2) NOT NULL DEFAULT (0))")
        .await
        .unwrap();
    // One row or more each.
    for sql in [
        "select host_platform from sys.dm_os_host_info",
        "SELECT CONVERT(nvarchar(40), CONNECTIONPROPERTY('net_transport')) AS ConnectionProtocol",
        "SELECT SERVERPROPERTY('EditionID') AS e",
        "SELECT CONVERT(NVARCHAR(36), CONTEXT_INFO())",
        "SELECT @@microsoftversion & 0xffff AS [BuildNumber]",
        "SELECT (@@microsoftversion / 0x1000000) & 0xff AS [VersionMajor]",
        "SELECT (select physical_memory_in_use_kb from sys.dm_os_process_memory) AS [PhysicalMemoryUsageInKB]",
        "SELECT dtb.name AS [Name], CAST(0 AS bit) AS [IsFabricDatabase], dtb.catalog_collation_type AS [CatalogCollation], dtb.collation_name AS [Collation], dtb.database_id AS [ID], CAST(case when dtb.name in ('master','model','msdb','tempdb') then 1 else dtb.is_distributor end AS bit) AS [IsSystemObject], CAST(has_dbaccess(dtb.name) AS bit) AS [IsAccessible], dtb.name AS [DatabaseName2] FROM master.sys.databases AS dtb ORDER BY [Name] ASC",
        "select create_date, user_access, is_distributor from sys.databases",
        "select database_id from sys.master_files",
        "SELECT i.name AS [Name] FROM sys.tables AS tbl INNER JOIN sys.indexes AS i ON (i.index_id > 0 and i.is_hypothetical = 0) AND (i.object_id=tbl.object_id) ORDER BY [Name] ASC",
        "SELECT rl.name AS [Name] FROM sys.database_principals AS rl WHERE (rl.type = 'R') ORDER BY [Name] ASC",
        "SELECT CAST(cast(g.name as varbinary(256)) AS sysname) AS [Name] FROM sys.filegroups AS g ORDER BY [Name] ASC",
        "exec sp_executesql N'SELECT o.*,ep.value as description,t.is_external FROM sys.all_objects o LEFT OUTER JOIN sys.extended_properties ep ON ep.class=1 AND ep.major_id=o.object_id AND ep.minor_id=0 AND ep.name=''MS_Description'' LEFT OUTER JOIN sys.tables t ON t.object_id=o.object_id WHERE o.type IN (''U'',''S'',''V'',''TT'') AND o.schema_id = 1'",
    ] {
        let r = batch(&mut c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(!r.is_empty() && !r[0].is_empty(), "{sql} answered no row");
    }
    // No error.
    for sql in [
        "exec sp_executesql N'SELECT SCHEMA_NAME(tbl.schema_id) AS [Schema], tbl.name AS [Name], tbl.object_id AS [ID], CAST(ISNULL(tbl.ledger_type, 0) AS int) AS [LedgerType], tbl.temporal_type AS [TemporalType] FROM sys.tables AS tbl WHERE (((tbl.temporal_type=@_msparam_0) or (CAST(ISNULL(tbl.ledger_type, 0) AS int)=@_msparam_1))) ORDER BY [Schema] ASC,[Name] ASC',N'@_msparam_0 nvarchar(4000),@_msparam_1 nvarchar(4000)',@_msparam_0=N'1',@_msparam_1=N'1'",
        "SELECT tr.name AS [Name], ~trr.is_disabled AS [IsEnabled] FROM sys.tables AS tbl INNER JOIN sys.objects AS tr ON (tr.type in ('TR', 'TA')) AND (tr.parent_object_id=tbl.object_id) INNER JOIN sys.triggers AS trr ON trr.object_id = tr.object_id ORDER BY [Name] ASC",
        "SELECT u.name AS [Name], CAST(CASE dp.state WHEN N'G' THEN 1 WHEN 'W' THEN 1 ELSE 0 END AS bit) AS [HasDBAccess] FROM sys.database_principals AS u LEFT OUTER JOIN sys.database_permissions AS dp ON dp.grantee_principal_id = u.principal_id and dp.type = N'CO' WHERE (u.type in ('U', 'S', 'G', 'C', 'K' ,'E', 'X')) ORDER BY [Name] ASC",
        "SELECT SCHEMA_NAME(v.schema_id) AS [Schema], v.name AS [Name], CAST(ISNULL(v.ledger_view_type, 0) AS tinyint) AS [LedgerViewType] FROM sys.all_views AS v WHERE (v.type = 'V') ORDER BY [Schema] ASC,[Name] ASC",
        "SELECT param.parameter_id AS [ID], param.name AS [Name] FROM sys.all_objects AS udf INNER JOIN sys.all_parameters AS param ON (param.is_output = 0) AND (param.object_id=udf.object_id) ORDER BY [ID] ASC",
        "SELECT tr.name AS [Name], ~tr.is_disabled AS [IsEnabled] FROM sys.triggers AS tr WHERE (tr.parent_class = 0) ORDER BY [Name] ASC",
        "SELECT log.name AS [Name] FROM sys.server_principals AS log WHERE (log.type in ('U', 'G', 'S', 'C', 'K', 'E', 'X') AND log.principal_id not between 101 and 255 AND log.name <> N'##MS_AgentSigningCertificate##') ORDER BY [Name] ASC",
        "SELECT (SELECT SUM(CAST(df.size as float)) FROM sys.database_files AS df WHERE df.type in ( 0, 2, 4 ) ) AS [DbSize], (SELECT SUM(CAST(df.size as float)) FROM sys.database_files AS df WHERE df.type in (1, 3)) AS [LogSize]",
        "SELECT SUM(CASE When it.internal_type IN (202,204,207,211,212,213,214,215,216) Then 0 When a.type <> 1 Then a.used_pages When p.index_id < 2 Then a.data_pages Else 0 END) AS [DataSpaceUsage] FROM sys.partitions p join sys.allocation_units a on p.partition_id = a.container_id left join sys.internal_tables it on p.object_id = it.object_id",
        "SELECT cfg.name AS [Name], cfg.configuration_id AS [Number], cfg.minimum AS [Minimum], cfg.maximum AS [Maximum], cfg.is_dynamic AS [Dynamic], cfg.is_advanced AS [Advanced], cfg.value AS [ConfigValue], cfg.value_in_use AS [RunValue], cfg.description AS [Description] FROM sys.configurations AS cfg",
        "select case when authenticating_database_id = 1 then 0 else 1 end from sys.dm_exec_sessions where session_id = @@SPID",
        "SELECT srv.name AS [Name] FROM sys.servers AS srv WHERE (srv.server_id != 0) ORDER BY [Name] ASC",
    ] {
        batch(&mut c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // Features the engine lacks: an empty relation.
    for sql in [
        "SELECT asmbl.name AS [Name] FROM sys.assemblies AS asmbl ORDER BY [Name] ASC",
        "SELECT SCHEMA_NAME(tt.schema_id) AS [Schema], tt.name AS [Name] FROM sys.table_types AS tt INNER JOIN sys.schemas AS stt ON stt.schema_id = tt.schema_id ORDER BY [Schema] ASC,[Name] ASC",
        "SELECT satypes.name AS [Schema], atypes.name AS [Name] FROM sys.assembly_types AS atypes INNER JOIN sys.assemblies AS asmbl ON (asmbl.assembly_id = atypes.assembly_id) and (atypes.is_user_defined = 1) INNER JOIN sys.schemas AS satypes ON satypes.schema_id = atypes.schema_id ORDER BY [Schema] ASC,[Name] ASC",
        "SELECT sch.name AS [Schema], xsc.name AS [Name] FROM sys.xml_schema_collections AS xsc INNER JOIN sys.schemas AS sch ON xsc.schema_id = sch.schema_id WHERE ( xsc.schema_id <> 4) ORDER BY [Schema] ASC,[Name] ASC",
        "SELECT eds.name AS [Name] FROM sys.external_data_sources AS eds ORDER BY [Name] ASC",
        "SELECT bp.name AS [Name] FROM sys.conversation_priorities AS bp ORDER BY [Name] ASC",
        "SELECT spf.name AS [Name] FROM sys.partition_functions AS spf ORDER BY [Name] ASC",
        "SELECT sps.name AS [Name] FROM sys.partition_schemes AS sps ORDER BY [Name] ASC",
        "SELECT a.name AS [Name] FROM sys.asymmetric_keys AS a ORDER BY [Name] ASC",
        "SELECT c.name AS [Name] FROM sys.symmetric_keys AS c WHERE (c.symmetric_key_id <> 101) ORDER BY [Name] ASC",
        "SELECT au.name AS [Name] FROM sys.server_audits AS au ORDER BY [Name] ASC",
        "SELECT tr.name AS [Name] FROM master.sys.server_triggers AS tr WHERE (tr.parent_class = 100) ORDER BY [Name] ASC",
        "SELECT o.name AS [Name] FROM sys.backup_devices o ORDER BY [Name] ASC",
    ] {
        assert!(last(&mut c, sql).await.is_empty(), "{sql} answered a row");
    }
}

/// A column whose name is not all ASCII letters, with a case-insensitive
/// key beside it and a DEFAULT. Mutation: `GeneratedColumn` or
/// `ColumnDefault` stored without the name's other characters, every INSERT
/// fails, or the default is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_column_name_with_a_bracket_takes_rows() {
    let s = start_with(true);
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE [ck_m] ([K] int, [Va]]l] nvarchar(20), [N]]o] int NOT NULL DEFAULT (3))").await.unwrap();
    batch(&mut c, "CREATE CLUSTERED INDEX [CX] ON [ck_m]([K])").await.unwrap();
    batch(&mut c, "INSERT INTO [ck_m] ([K], [Va]]l]) VALUES (1, 'x')").await.unwrap();
    assert_eq!(last(&mut c, "SELECT [K], [Va]]l], [N]]o] FROM [ck_m]").await, [["1", "x", "3"]]);
    // A condition on it, over a case-insensitive column.
    assert_eq!(last(&mut c, "SELECT [K] FROM [ck_m] WHERE [Va]]l] = 'X'").await, [["1"]]);
    assert!(last(&mut c, "SELECT [K] FROM [ck_m] WHERE [Va]]l] = 'y'").await.is_empty());
}

/// `ISNULL(d, '')` over a date is no refusal here, though the PostgreSQL
/// protocol refuses `coalesce(d, '')`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_date_beside_an_empty_string() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE ed (id int PRIMARY KEY, d date)").await.unwrap();
    batch(&mut c, "INSERT INTO ed VALUES (1, '2024-01-02'), (2, NULL)").await.unwrap();
    for sql in [
        "SELECT ISNULL(d, '') FROM ed ORDER BY id",
        "SELECT COALESCE(d, '') FROM ed ORDER BY id",
        "SELECT IIF(d IS NULL, '', d) FROM ed ORDER BY id",
        "SELECT NULLIF(d, '') FROM ed ORDER BY id",
    ] {
        let sets = batch(&mut c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(sets[0].len(), 2, "{sql}");
    }
}

/// Rows that wait until the scale of their numbers is known come back whole
/// and in order, also when they are more than are kept in memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_many_rows_of_a_number_without_a_scale() {
    let s = start();
    let mut c = connect(&s).await;
    // A numeric without a scale, which SQL Server's types do not have.
    let (pg, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=rasterized password={PASSWORD} dbname=postgres", s.pg_port),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(connection);
    pg.batch_execute("CREATE TABLE unscaled (id int PRIMARY KEY, n numeric, pad text)").await.unwrap();
    for part in 0..5 {
        // One value has three places, and it is not among the first rows.
        let row = |i: i32| format!("({i}, {}, '{}')", if i == 2400 { "7.125" } else { "1.5" }, format!("{i:04}").repeat(200));
        let rows: Vec<String> = (part * 500..(part + 1) * 500).map(row).collect();
        pg.batch_execute(&format!("INSERT INTO unscaled VALUES {}", rows.join(", "))).await.unwrap();
    }
    let sql = "SELECT id, n, pad FROM unscaled ORDER BY id";
    let sets = batch(&mut c, sql).await.unwrap();
    assert_eq!(sets[0].len(), 2500);
    for (i, row) in sets[0].iter().enumerate() {
        assert_eq!(row.get::<i32, _>(0), Some(i as i32));
        assert_eq!(row.get::<&str, _>(2), Some(format!("{i:04}").repeat(200).as_str()));
    }
    for (i, row) in sets[0].iter().enumerate() {
        let n = row.get::<tiberius::numeric::Numeric, _>(1).unwrap();
        assert_eq!((n.value(), n.scale()), (if i == 2400 { 7125 } else { 1500 }, 3), "row {i}");
    }
}

/// Batches that do not end by themselves.
const ENDLESS: [&str; 6] = [
    "DECLARE @i int = 0; WHILE 1 = 1 BEGIN SET @i = 1 END",
    "WHILE 1 = 1 BEGIN WHILE 1 = 1 BEGIN CONTINUE END END",
    "WHILE 1 = 1 BEGIN BEGIN TRY SELECT pg_sleep(60) END TRY BEGIN CATCH END CATCH END",
    "EXEC sp_executesql N'WHILE 1 = 1 BEGIN CONTINUE END'",
    "WAITFOR DELAY '00:01:00'",
    "BEGIN TRY WAITFOR DELAY '00:01:00' END TRY BEGIN CATCH WAITFOR DELAY '00:01:00' END CATCH",
];

/// The time a statement has ends a loop, a wait and what they are in; no
/// CATCH goes on after it, and the session answers the next batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_batches_end_with_their_time() {
    let wait = std::time::Duration::from_secs(20);
    let s = start();
    let to = format!("host=127.0.0.1 port={} user=rasterized password={PASSWORD} dbname=postgres", s.pg_port);
    let (pg, conn) = tokio_postgres::connect(&to, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    pg.batch_execute("ALTER ROLE rasterized SET statement_timeout = '1s'").await.unwrap();
    let mut c = connect(&s).await;
    for sql in ENDLESS {
        let ended = tokio::time::timeout(wait, batch(&mut c, sql)).await.unwrap_or_else(|_| panic!("did not end: {sql}"));
        let e = ended.err().unwrap_or_else(|| panic!("ended without an error: {sql}"));
        assert_eq!(number(&e), Some(3980), "{sql}: {e}");
        let rows = batch(&mut c, "SELECT 1").await.unwrap();
        assert_eq!(rows[0][0].get::<i32, _>(0), Some(1), "after {sql}");
    }
    // Each statement of a batch has that time, as each has in PostgreSQL.
    let rows = batch(&mut c, "WAITFOR DELAY '00:00:00.6'; WAITFOR DELAY '00:00:00.6'; SELECT 2").await.unwrap();
    assert_eq!(rows.last().unwrap()[0].get::<i32, _>(0), Some(2));
    let e = batch(&mut c, "WAITFOR DELAY '-1'").await.unwrap_err();
    assert_eq!(number(&e), Some(148), "{e}");
}

async fn postgres(s: &Servers) -> tokio_postgres::Client {
    let to = format!("host=127.0.0.1 port={} user=rasterized password={PASSWORD} dbname=postgres", s.pg_port);
    let (pg, conn) = tokio_postgres::connect(&to, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    pg
}

/// The process ids of the sessions in `database`, asked over PostgreSQL. A
/// test counts those of a database of its own: every server of this process
/// lists its sessions in one place.
async fn sessions(pg: &tokio_postgres::Client, database: &str) -> Vec<i32> {
    let sql = format!("SELECT pid FROM pg_stat_activity WHERE datname = '{database}' ORDER BY pid");
    pg.query(sql.as_str(), &[]).await.unwrap().iter().map(|r| r.get(0)).collect()
}

/// Waits until `database` has no session.
async fn sessions_end(pg: &tokio_postgres::Client, database: &str, what: &str) {
    let since = std::time::Instant::now();
    while !sessions(pg, database).await.is_empty() {
        assert!(since.elapsed() < std::time::Duration::from_secs(20), "{what}");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// A client that has gone leaves no batch running, and more loops than the
/// server has threads leave the other sessions their turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_batches_end_with_their_client() {
    let wait = std::time::Duration::from_secs(20);
    let s = start();
    let pg = postgres(&s).await;
    let own = "ms_ends_with_its_client";
    pg.batch_execute(&format!("CREATE DATABASE {own}")).await.unwrap();
    let mut running = Vec::new();
    for sql in ENDLESS {
        let mut c = connect_to(&s, own).await;
        running.push(tokio::spawn(async move { batch(&mut c, sql).await.is_ok() }));
    }
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let there = tokio::time::timeout(wait, sessions(&pg, own)).await.expect("an answer beside the loops");
    assert_eq!(there.len(), ENDLESS.len());
    // Dropped with its task: the connection closes.
    for r in &running {
        assert!(!r.is_finished(), "it runs");
        r.abort();
    }
    sessions_end(&pg, own, "a batch runs on without its client").await;
}

/// `pg_terminate_backend` and `KILL` end a SQL Server client wherever it is:
/// its batch stops, no CATCH goes on, its connection is closed and no
/// session is opened for it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_client_ends_with_its_session() {
    let wait = std::time::Duration::from_secs(20);
    let s = start();
    let pg = postgres(&s).await;
    let own = "ms_ends_with_its_session";
    pg.batch_execute(&format!("CREATE DATABASE {own}")).await.unwrap();
    let mut killer = connect(&s).await;
    let empty = "WHILE 1 = 1 BEGIN BEGIN TRY WHILE 1 = 1 BEGIN CONTINUE END END TRY BEGIN CATCH END CATCH END";
    for (n, sql) in ENDLESS.into_iter().chain([empty]).enumerate() {
        let mut c = connect_to(&s, own).await;
        batch(&mut c, "CREATE TABLE #mine (a int)").await.unwrap();
        let spid: i16 = batch(&mut c, "SELECT CAST(@@SPID AS smallint)").await.unwrap()[0][0].get(0).unwrap();
        let running = tokio::spawn(async move {
            let ended = batch(&mut c, sql).await;
            (ended.err(), c)
        });
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let pids = sessions(&pg, own).await;
        assert_eq!(pids.len(), 1, "{sql}");
        let shown = format!("SELECT state, protocol FROM rdb_sessions WHERE pid = {}", pids[0]);
        let row = pg.query_one(shown.as_str(), &[]).await.unwrap();
        assert_eq!((row.get::<_, &str>(0), row.get::<_, &str>(1)), ("active", "tds"), "{sql}");
        if n % 2 == 0 {
            assert_eq!(pids[0] & 0x7fff, i32::from(spid));
            batch(&mut killer, &format!("KILL {spid}")).await.unwrap();
        } else {
            let end = format!("SELECT pg_terminate_backend({})", pids[0]);
            let ended: bool = pg.query_one(end.as_str(), &[]).await.unwrap().get(0);
            assert!(ended, "{sql}");
        }
        let (e, mut c) = tokio::time::timeout(wait, running).await.unwrap_or_else(|_| panic!("did not end: {sql}")).unwrap();
        let e = e.unwrap_or_else(|| panic!("ended without an error: {sql}"));
        assert!(matches!(number(&e), Some(596) | None), "{sql}: {e}");
        let next = tokio::time::timeout(wait, batch(&mut c, "SELECT 1")).await.expect("an answer");
        assert!(next.is_err(), "{sql}: the connection is closed");
        sessions_end(&pg, own, sql).await;
    }
    // Its own transaction is counted, though its batch is at work.
    for (sql, open) in [("BEGIN TRAN", 1), ("ROLLBACK", 0)] {
        batch(&mut killer, sql).await.unwrap();
        let count = "SELECT open_transaction_count FROM sys.dm_exec_sessions WHERE session_id = @@SPID";
        assert_eq!(batch(&mut killer, count).await.unwrap()[0][0].get::<i32, _>(0), Some(open), "after {sql}");
    }
    let own_id: i16 = batch(&mut killer, "SELECT CAST(@@SPID AS smallint)").await.unwrap()[0][0].get(0).unwrap();
    for (sql, code) in [(format!("KILL {own_id}"), 6104), ("KILL 2000000000".to_string(), 6106)] {
        let e = batch(&mut killer, &sql).await.unwrap_err();
        assert_eq!(number(&e), Some(code), "{sql}: {e}");
    }
}

async fn connect_as(s: &Servers, user: &str, password: &str, database: &str) -> Client<Compat<tokio::net::TcpStream>> {
    let mut c = config(s, password, EncryptionLevel::Required);
    c.authentication(AuthMethod::sql_server(user, password));
    c.database(database);
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", s.port)).await.unwrap();
    tcp.set_nodelay(true).unwrap();
    Client::connect(c, tcp.compat_write()).await.expect("tds connect")
}

async fn spid(c: &mut Client<Compat<tokio::net::TcpStream>>) -> i16 {
    batch(c, "SELECT CAST(@@SPID AS smallint)").await.unwrap()[0][0].get(0).unwrap()
}

/// `KILL` ends a batch wherever it is: waiting for a row, for an application
/// lock, for a client that does not read. No statement after it runs, and
/// what its transaction held is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_kill_ends_the_batch_in_every_wait() {
    let wait = std::time::Duration::from_secs(20);
    let s = start();
    let pg = postgres(&s).await;
    let own = "ms_kill_in_every_wait";
    pg.batch_execute(&format!("CREATE DATABASE {own}")).await.unwrap();
    let to = format!("host=127.0.0.1 port={} user=rasterized password={PASSWORD} dbname={own}", s.pg_port);
    let (mut inside, conn) = tokio_postgres::connect(&to, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    // More than the sockets hold.
    inside
        .batch_execute(
            "CREATE TABLE wide (id INT PRIMARY KEY, t TEXT); \
             INSERT INTO wide SELECT g, repeat('x', 1000) FROM generate_series(1, 60000) AS g; \
             CREATE TABLE held (id INT PRIMARY KEY, n INT); INSERT INTO held VALUES (1, 0), (2, 0); \
             CREATE TABLE after_it (id INT)",
        )
        .await
        .unwrap();
    let mut killer = connect(&s).await;
    let mut locker = connect_to(&s, own).await;
    let lock = "EXEC sp_getapplock @Resource = 'r', @LockMode = 'Exclusive'";
    batch(&mut locker, &format!("BEGIN TRAN; {lock}")).await.unwrap();
    let blocker = inside.transaction().await.unwrap();
    blocker.batch_execute("UPDATE held SET n = 1 WHERE id = 1").await.unwrap();
    for sql in [
        "UPDATE held SET n = 2 WHERE id = 1".to_string(),
        format!("BEGIN TRAN; UPDATE held SET n = 2 WHERE id = 2; {lock}"),
    ] {
        let mut c = connect_to(&s, own).await;
        let id = spid(&mut c).await;
        let text = format!("{sql}; INSERT INTO after_it VALUES (1)");
        let running = tokio::spawn(async move { batch(&mut c, &text).await.err() });
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(!running.is_finished(), "it waits: {sql}");
        batch(&mut killer, &format!("KILL {id}")).await.unwrap();
        let ended = tokio::time::timeout(wait, running).await.unwrap_or_else(|_| panic!("did not end: {sql}")).unwrap();
        let e = ended.unwrap_or_else(|| panic!("ended without an error: {sql}"));
        assert!(matches!(number(&e), Some(596) | None), "{sql}: {e}");
    }

    // Nobody reads its answer.
    let mut c = connect_to(&s, own).await;
    let id = spid(&mut c).await;
    let unread = c
        .simple_query("BEGIN TRAN; UPDATE held SET n = 3 WHERE id = 2; SELECT t FROM wide; INSERT INTO after_it VALUES (1)")
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    batch(&mut killer, &format!("KILL {id}")).await.unwrap();
    let update = tokio::time::timeout(wait, blocker.batch_execute("UPDATE held SET n = n + 5 WHERE id = 2")).await;
    update.expect("the row is let go").unwrap();
    drop(unread);
    blocker.commit().await.unwrap();
    let row = inside.query_one("SELECT (SELECT n FROM held WHERE id = 2), (SELECT count(*) FROM after_it)", &[]).await;
    let row = row.unwrap();
    assert_eq!((row.get::<_, i32>(0), row.get::<_, i64>(1)), (5, 0), "nothing of the ended batches stays");
}

/// What a batch says without a row of an answer reaches the client as it
/// runs: kept to the batch's end, a loop took memory without a limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_messages_are_sent_as_the_batch_runs() {
    use tokio::io::AsyncReadExt;
    let s = start();
    let mut raw = Raw::open(&s).await;
    raw.batch(
        1,
        "DECLARE @i int = 0; WHILE @i < 500 BEGIN PRINT REPLICATE('x', 1000); SET @i = @i + 1 END; WAITFOR DELAY '00:01:00'",
    )
    .await;
    let mut some = vec![0u8; 64 * 1024];
    let read = async {
        let mut got = 0;
        // Two bytes a character; the last packets may still wait.
        while got < 800_000 {
            got += raw.0.read(&mut some).await.unwrap();
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(20), read).await.expect("the messages arrive before the batch ends");
}

/// `KILL` of another customer's session is refused, whoever asks in its own
/// database and whatever the session's protocol; its own database's it takes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_kill_stays_in_its_database() {
    let wait = std::time::Duration::from_secs(20);
    let s = start();
    let pg = postgres(&s).await;
    for database in ["ms_kill_a", "ms_kill_b"] {
        pg.batch_execute(&format!("CREATE DATABASE {database}")).await.unwrap();
        let to = format!("host=127.0.0.1 port={} user=rasterized password={PASSWORD} dbname={database}", s.pg_port);
        let (own, conn) = tokio_postgres::connect(&to, tokio_postgres::NoTls).await.unwrap();
        tokio::spawn(conn);
        own.batch_execute("CREATE ROLE boss LOGIN SUPERUSER PASSWORD 'pw1234'; CREATE ROLE clerk LOGIN PASSWORD 'pw1234'")
            .await
            .unwrap();
    }
    let mut a = connect_as(&s, "boss", "pw1234", "ms_kill_a").await;
    let mut b = connect_as(&s, "boss", "pw1234", "ms_kill_b").await;
    let to = format!("host=127.0.0.1 port={} user=boss password=pw1234 dbname=ms_kill_a", s.pg_port);
    let (other, conn) = tokio_postgres::connect(&to, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    let pid: i32 = other.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0);
    for target in [i32::from(spid(&mut a).await), pid] {
        let e = batch(&mut b, &format!("KILL {target}")).await.unwrap_err();
        assert!(matches!(number(&e), Some(6102 | 6106)), "{target}: {e}");
    }
    assert_eq!(batch(&mut a, "SELECT 1").await.unwrap()[0][0].get::<i32, _>(0), Some(1));
    assert!(other.simple_query("SELECT 1").await.is_ok());

    let mut clerk = connect_as(&s, "clerk", "pw1234", "ms_kill_a").await;
    let id = spid(&mut clerk).await;
    batch(&mut a, &format!("KILL {id}")).await.unwrap();
    let next = tokio::time::timeout(wait, batch(&mut clerk, "SELECT 1")).await.expect("an answer");
    assert!(next.is_err(), "its own database's is closed");
}

/// A connection's `#tables` go with it, in each database it made them in,
/// and when another session holds one: later, without its close waiting.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_temporary_tables_go_with_their_client() {
    let s = start();
    let pg = postgres(&s).await;
    let own = "ms_temporaries";
    pg.batch_execute(&format!("CREATE DATABASE {own}")).await.unwrap();
    let left = |database: &str| {
        let mut names = s.catalog.get(database).unwrap().table_names();
        names.retain(|n| n.starts_with("__rdb_tmp_"));
        names
    };
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE #mine (a int)").await.unwrap();
    batch(&mut c, &format!("USE {own}")).await.unwrap();
    batch(&mut c, "SELECT 1 AS a INTO #second; DECLARE @t TABLE (a int); INSERT INTO @t VALUES (1)").await.unwrap();
    assert_eq!((left("postgres").len(), left(own).len()), (1, 1), "the table variable went with its batch");
    let to = format!("host=127.0.0.1 port={} user=rasterized password={PASSWORD} dbname={own}", s.pg_port);
    let (holder, conn) = tokio_postgres::connect(&to, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    let table = left(own).remove(0);
    holder.batch_execute(&format!("BEGIN; LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE")).await.unwrap();
    c.close().await.unwrap();
    let since = std::time::Instant::now();
    let limit = std::time::Duration::from_secs(20);
    // The holder's alone.
    while sessions(&pg, own).await.len() > 1 || !left("postgres").is_empty() {
        assert!(since.elapsed() < limit, "the close waits for the held table");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(left(own), [table]);
    holder.batch_execute("COMMIT").await.unwrap();
    while !left(own).is_empty() {
        assert!(since.elapsed() < limit, "a held table is left");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// INSERT … SELECT over rows no table holds: GENERATE_SERIES by SQL Server's
/// column and by its alias, a VALUES list, unnest and a CTE that reads itself
/// (T-SQL has no RECURSIVE), into a row and a column-only table. A missing
/// column there is 207; it was 50000.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_insert_select_over_computed_rows() {
    let s = start();
    let pg = postgres(&s).await;
    pg.batch_execute("CREATE TABLE gs_row (a INT); CREATE TABLE gs_col (a INT) USING column_only").await.unwrap();
    let mut c = connect(&s).await;
    let own = "WITH n AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM n WHERE i < 4)";
    for table in ["gs_row", "gs_col"] {
        for (sql, sum) in [
            (format!("INSERT INTO {table} SELECT value FROM GENERATE_SERIES(1, 3)"), 6i64),
            (format!("INSERT INTO {table} SELECT g FROM generate_series(1, 3) g"), 6),
            (format!("INSERT INTO {table} SELECT x FROM (VALUES (1), (2)) v(x)"), 3),
            (format!("INSERT INTO {table} SELECT CAST(u AS int) FROM unnest(string_to_array('4,5', ',')) u"), 9),
            (format!("{own} INSERT INTO {table} SELECT i FROM n"), 10),
        ] {
            batch(&mut c, &sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            let got: i64 = pg.query_one(&format!("SELECT sum(a) FROM {table}"), &[]).await.unwrap().get(0);
            assert_eq!(got, sum, "{sql}");
            pg.batch_execute(&format!("DELETE FROM {table}")).await.unwrap();
        }
    }
    // ORDER BY names the output before the relation.
    batch(&mut c, "INSERT INTO gs_row SELECT TOP (1) 10 - value AS s FROM GENERATE_SERIES(1, 3) AS s ORDER BY s").await.unwrap();
    let got: i32 = pg.query_one("SELECT a FROM gs_row", &[]).await.unwrap().get(0);
    assert_eq!(got, 7);
    let e = batch(&mut c, &format!("{own} INSERT INTO gs_row SELECT i FROM n OPTION (MAXRECURSION 2)")).await.unwrap_err();
    assert_eq!(number(&e), Some(530), "{e}");
    let e = batch(&mut c, "INSERT INTO gs_row SELECT nosuch FROM GENERATE_SERIES(1, 3)").await.unwrap_err();
    assert_eq!(number(&e), Some(207), "{e}");
}

/// A recursive CTE ends after 100 levels past its anchor, or after its
/// statement's MAXRECURSION, with 530; the next statement has its own limit
/// again, and a PostgreSQL client none. Mutations: the option kept for the
/// session, the view's recursion not counted, the anchor counted as a level.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_recursion_stops_at_its_limit() {
    let s = start();
    let pg = postgres(&s).await;
    pg.batch_execute("CREATE TABLE rec_row (a INT); CREATE TABLE rec_col (a INT) USING column_only").await.unwrap();
    let mut c = connect(&s).await;
    // A series to `n` is `n - 1` levels past its anchor.
    let to = |n: u32| format!("WITH c AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM c WHERE i < {n})");
    for (n, option, stops) in [
        (101, "", None),
        (102, "", Some(100)),
        (4, " OPTION (MAXRECURSION 3)", None),
        (5, " OPTION (MAXRECURSION 3)", Some(3)),
        // Nothing of the last one's is left.
        (101, "", None),
        (300, " OPTION (MAXDOP 1, MAXRECURSION 299)", None),
        (102, "", Some(100)),
        (300, " OPTION (MAXRECURSION 0)", None),
        (102, " OPTION (MAXDOP 1)", Some(100)),
    ] {
        let sql = format!("{} SELECT COUNT(*) FROM c{option}", to(n));
        match (batch(&mut c, &sql).await, stops) {
            (Ok(rows), None) => assert_eq!(int(&rows[0]), [n as i32], "{sql}"),
            (Err(e), Some(max)) => {
                assert_eq!(number(&e), Some(530), "{sql}: {e}");
                let said = format!("The maximum recursion {max} has been exhausted before statement completion.");
                assert!(e.to_string().contains(&said), "{sql}: {e}");
            }
            (got, _) => panic!("{sql}: {:?}", got.map(|r| r.len())),
        }
    }
    let e = batch(&mut c, "SELECT 1 OPTION (MAXRECURSION 32768)").await.unwrap_err();
    assert_eq!(number(&e), Some(310), "{e}");

    // The limit of a view's recursion is that of the statement reading it.
    batch(&mut c, &format!("CREATE VIEW rec_view AS {} SELECT i FROM c", to(150))).await.unwrap();
    let e = batch(&mut c, &format!("CREATE VIEW rec_no AS {} SELECT i FROM c OPTION (MAXRECURSION 0)", to(150))).await.unwrap_err();
    assert_eq!(number(&e), Some(156), "{e}");
    let e = batch(&mut c, "SELECT COUNT(*) FROM rec_view").await.unwrap_err();
    assert_eq!(number(&e), Some(530), "{e}");
    let rows = batch(&mut c, "SELECT COUNT(*) FROM rec_view OPTION (MAXRECURSION 149)").await.unwrap();
    assert_eq!(int(&rows[0]), [150]);

    // A write that is stopped writes nothing, in a transaction or not.
    for table in ["rec_row", "rec_col"] {
        batch(&mut c, &format!("INSERT INTO {table} VALUES (1), (2)")).await.unwrap();
        for sql in [
            format!("{} INSERT INTO {table} SELECT i FROM c", to(102)),
            format!("INSERT INTO {table} SELECT i FROM rec_view OPTION (MAXRECURSION 20)"),
            format!("UPDATE {table} SET a = a + 10 WHERE a IN (SELECT i FROM rec_view)"),
            format!("DELETE FROM {table} WHERE a IN (SELECT i FROM rec_view)"),
        ] {
            let e = batch(&mut c, &sql).await.unwrap_err();
            assert_eq!(number(&e), Some(530), "{sql}: {e}");
            let e = batch(&mut c, &format!("BEGIN TRAN; {sql}")).await.unwrap_err();
            assert_eq!(number(&e), Some(530), "{sql}: {e}");
            batch(&mut c, "IF @@TRANCOUNT > 0 ROLLBACK").await.unwrap();
            let got = pg.query_one(&format!("SELECT count(*), sum(a) FROM {table}"), &[]).await.unwrap();
            assert_eq!((got.get::<_, i64>(0), got.get::<_, i64>(1)), (2, 3), "{sql}");
        }
        // The rollback of a transaction does not bring its option back.
        batch(&mut c, "BEGIN TRAN; SELECT COUNT(*) FROM rec_view OPTION (MAXRECURSION 0); ROLLBACK").await.unwrap();
        let e = batch(&mut c, "SELECT COUNT(*) FROM rec_view").await.unwrap_err();
        assert_eq!(number(&e), Some(530), "{e}");
    }
    // (A MERGE sets no column its ON reads: another one.)
    batch(&mut c, "CREATE TABLE rec_merge (a INT, b INT); INSERT INTO rec_merge VALUES (1, 0), (2, 0)").await.unwrap();
    let merge = "MERGE INTO rec_merge AS t USING (SELECT i FROM rec_view) AS s ON t.a = s.i \
                 WHEN MATCHED THEN UPDATE SET b = s.i WHEN NOT MATCHED THEN INSERT (a, b) VALUES (s.i, 0)";
    let e = batch(&mut c, &format!("{merge};")).await.unwrap_err();
    assert_eq!(number(&e), Some(530), "{e}");
    // Its rows, and what it set of the two that were there.
    let held = "SELECT count(*), sum(b) FROM rec_merge";
    let got = pg.query_one(held, &[]).await.unwrap();
    assert_eq!((got.get::<_, i64>(0), got.get::<_, i64>(1)), (2, 0));
    batch(&mut c, &format!("{merge} OPTION (MAXRECURSION 149);")).await.unwrap();
    let got = pg.query_one(held, &[]).await.unwrap();
    assert_eq!((got.get::<_, i64>(0), got.get::<_, i64>(1)), (150, 3));
    let e = batch(&mut c, "SELECT COUNT(*) FROM rec_view").await.unwrap_err();
    assert_eq!(number(&e), Some(530), "{e}");

    let own = "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 1200) SELECT count(*) FROM c";
    assert_eq!(pg.query_one(own, &[]).await.unwrap().get::<_, i64>(0), 1200);
}

/// A query's columns are told however deep it recurses, as SQL Server runs
/// nothing for them. Mutations: a view's columns read under the last
/// statement's limit were listed as nvarchar; described, the query was 530;
/// the limit left off for the statement after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_recursions_columns_are_told_past_its_limit() {
    let s = start();
    let mut c = connect(&s).await;
    let view = |name: &str, n: u32| {
        format!("CREATE VIEW {name} AS WITH c AS (SELECT 1 AS i UNION ALL SELECT i + 1 FROM c WHERE i < {n}) SELECT i FROM c")
    };
    batch(&mut c, &view("rec_deep", 150)).await.unwrap();
    batch(&mut c, &view("rec_low", 5)).await.unwrap();
    let listed = [
        "SELECT DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME IN ('rec_deep', 'rec_low')",
        "SELECT TYPE_NAME(c.system_type_id) FROM sys.columns c \
         WHERE c.object_id IN (OBJECT_ID('dbo.rec_deep'), OBJECT_ID('dbo.rec_low'))",
    ];
    let int = || Some("int".to_string());
    for sql in listed {
        for before in ["SELECT 1", "SELECT 1 OPTION (MAXRECURSION 3)"] {
            batch(&mut c, before).await.unwrap();
            let r = batch(&mut c, sql).await.unwrap();
            assert_eq!(texts(&r[0]), [int(), int()], "{before}; {sql}");
            // In a transaction each read has a savepoint of its own.
            let r = batch(&mut c, &format!("BEGIN TRAN; {before}; {sql}; COMMIT")).await.unwrap();
            assert_eq!(texts(r.iter().rfind(|rows| !rows.is_empty()).unwrap()), [int(), int()], "{before}; {sql}");
            let e = batch(&mut c, "SELECT COUNT(*) FROM rec_deep").await.unwrap_err();
            assert_eq!(number(&e), Some(530), "{e}");
        }
    }
    // Read again within a batch, before the statement that recurses.
    let sql = format!("CREATE TABLE rec_after (a INT); {}; SELECT COUNT(*) FROM rec_deep", listed[0]);
    let e = batch(&mut c, &sql).await.unwrap_err();
    assert_eq!(number(&e), Some(530), "{e}");

    let r = batch(&mut c, "EXEC sp_describe_first_result_set N'SELECT i FROM rec_deep'").await.unwrap();
    assert_eq!(r[0][0].get::<&str, _>("name"), Some("i"));
    assert_eq!(r[0][0].get::<&str, _>("system_type_name"), Some("int"));
    let r = batch(&mut c, "SET FMTONLY ON; SELECT i FROM rec_deep; SET FMTONLY OFF").await.unwrap();
    assert_eq!(r.iter().map(|rows| rows.len()).sum::<usize>(), 0);
    let e = batch(&mut c, "SELECT COUNT(*) FROM rec_deep").await.unwrap_err();
    assert_eq!(number(&e), Some(530), "{e}");
    // An option that is none is refused there too.
    let e = batch(&mut c, "EXEC sp_describe_first_result_set N'SELECT i FROM rec_deep OPTION (MAXRECURSION 32768)'").await.unwrap_err();
    assert_eq!(number(&e), Some(310), "{e}");
}

/// INSERT, UPDATE and DELETE behind a WITH: each was cut in two or sent as
/// T-SQL writes it. What a plain one does (identity, counts, OUTPUT, joins,
/// TOP) is done, and what follows with no semicolon is its own statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_with_in_front_of_a_write() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE Ww (Id int IDENTITY(1,1) PRIMARY KEY, A int, B nvarchar(20)); \
         CREATE TABLE Wn (I int PRIMARY KEY, X int); INSERT INTO Wn VALUES (1, 100), (2, 200)",
    )
    .await
    .unwrap();
    // No INTO, a column list, a UNION, the identity and the count.
    let r = batch(
        &mut c,
        "WITH n AS (SELECT 1 AS i), m (j) AS (SELECT 2) INSERT Ww (A, B) SELECT i, N'x' FROM n UNION ALL SELECT j, N'y' FROM m \
         SELECT @@ROWCOUNT AS n, CAST(SCOPE_IDENTITY() AS int) AS id SELECT A FROM Ww ORDER BY A",
    )
    .await
    .unwrap();
    assert_eq!((r[0][0].get::<i32, _>(0), r[0][0].get::<i32, _>(1)), (Some(2), Some(2)));
    assert_eq!(int(&r[1]), [1, 2]);
    let r = batch(&mut c, "WITH n AS (SELECT 3 AS i) INSERT INTO Ww (A) OUTPUT inserted.Id, inserted.A SELECT i FROM n").await.unwrap();
    assert_eq!((r[0][0].get::<i32, _>("Id"), r[0][0].get::<i32, _>("A")), (Some(3), Some(3)));
    let r = batch(&mut c, "WITH n AS (SELECT 1 AS i) INSERT INTO Ww (A) VALUES (4) SELECT 2").await.unwrap();
    assert_eq!(int(&r[0]), [2]);
    // An UPDATE and a DELETE over a join, the target named by its alias.
    let r = batch(
        &mut c,
        "WITH n AS (SELECT I, X FROM Wn WHERE I < 9) UPDATE a SET a.A = n.X, B = N'set' FROM Ww a JOIN n ON a.Id = n.I \
         SELECT @@ROWCOUNT SELECT A FROM Ww ORDER BY Id",
    )
    .await
    .unwrap();
    assert_eq!(int(&r[0]), [2]);
    assert_eq!(int(&r[1]), [100, 200, 3, 4]);
    // The target second in the FROM clause.
    let r = batch(
        &mut c,
        "WITH n AS (SELECT I, X FROM Wn WHERE I = 2) UPDATE Ww SET A += n.X FROM n JOIN Ww ON Ww.Id = n.I SELECT A FROM Ww ORDER BY Id",
    )
    .await
    .unwrap();
    assert_eq!(int(&r[0]), [100, 400, 3, 4]);
    let r = batch(&mut c, "WITH n AS (SELECT 1 AS i) DELETE a OUTPUT deleted.Id FROM Ww a JOIN n ON a.Id = n.i").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
    // An outer join keeps the rows without a match.
    let r = batch(
        &mut c,
        "WITH n AS (SELECT I FROM Wn) DELETE a FROM Ww a LEFT JOIN n ON a.Id = n.I WHERE n.I IS NULL AND a.Id = 4 \
         SELECT @@ROWCOUNT SELECT Id FROM Ww ORDER BY Id",
    )
    .await
    .unwrap();
    assert_eq!(int(&r[0]), [1]);
    assert_eq!(int(&r[1]), [2, 3]);
    let r = batch(&mut c, "WITH n AS (SELECT 1 AS i) DELETE TOP (1) FROM Ww WHERE Id > (SELECT i FROM n) SELECT COUNT(*) FROM Ww").await.unwrap();
    assert_eq!(int(&r[0]), [1]);
    // A parameter in the CTE and one behind it.
    let n = c
        .execute("WITH n AS (SELECT @P1 AS i) INSERT INTO Ww (A, B) SELECT i, @P2 FROM n", &[&7i32, &"p"])
        .await
        .unwrap();
    assert_eq!(n.total(), 1);
    // Over the limit of SET ROWCOUNT, or refused: nothing is written.
    let before = int(&batch(&mut c, "SELECT COUNT(*) FROM Ww").await.unwrap()[0]);
    assert!(batch(&mut c, "SET ROWCOUNT 1; WITH n AS (SELECT I FROM Wn) INSERT INTO Ww (A) SELECT I FROM n").await.is_err());
    batch(&mut c, "SET ROWCOUNT 0").await.unwrap();
    let e = batch(&mut c, "WITH n AS (SELECT 1 AS i) INSERT INTO n SELECT 1").await.unwrap_err();
    assert_eq!(number(&e), Some(40000), "{e}");
    assert_eq!(int(&batch(&mut c, "SELECT COUNT(*) FROM Ww").await.unwrap()[0]), before);
    // A CTE's name hides the table's; a SELECT and a SELECT INTO go on.
    let r = batch(
        &mut c,
        "WITH Wn AS (SELECT 55 AS I) INSERT INTO Ww (A) SELECT I FROM Wn SELECT A FROM Ww WHERE A = 55; \
         WITH n AS (SELECT I FROM Wn) SELECT I FROM n ORDER BY I; \
         WITH n AS (SELECT I FROM Wn) SELECT I INTO Winto FROM n; SELECT COUNT(*) FROM Winto",
    )
    .await
    .unwrap();
    assert_eq!((int(&r[0]), int(&r[1]), int(&r[2])), (vec![55], vec![1, 2], vec![2]));
}

/// A CTE that is the target of the write: the rows it takes of its table,
/// by the key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_cte_is_the_target_of_a_write() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE Dup (Id int PRIMARY KEY, Email nvarchar(50) NULL, N int NULL, Seen datetime2 NULL); \
         CREATE TABLE Heap (Id int, N int); INSERT INTO Heap VALUES (1, 1), (1, 1)",
    )
    .await
    .unwrap();
    let fill = "DELETE FROM Dup; INSERT INTO Dup (Id, Email, N) VALUES (1, N'a', 1), (2, N'a', 2), (3, N'b', 3), (4, NULL, 4), (5, NULL, NULL), (6, N'a', 6)";
    batch(&mut c, fill).await.unwrap();
    // The de-duplication: NULLs are one group; `*` reads a datetime2(7).
    let r = batch(
        &mut c,
        "WITH c AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY Email ORDER BY Id) AS rn FROM Dup) DELETE FROM c WHERE rn > 1 \
         SELECT @@ROWCOUNT SELECT Id FROM Dup ORDER BY Id",
    )
    .await
    .unwrap();
    assert_eq!(int(&r[0]), [3]);
    assert_eq!(int(&r[1]), [1, 3, 4]);
    batch(&mut c, fill).await.unwrap();
    // The first rows of an order; NULL sorts first.
    let r = batch(&mut c, "WITH c AS (SELECT TOP (2) * FROM Dup ORDER BY N) DELETE FROM c SELECT Id FROM Dup ORDER BY Id").await.unwrap();
    assert_eq!(int(&r[0]), [2, 3, 4, 6]);
    batch(&mut c, fill).await.unwrap();
    // Columns renamed and computed, a NULL and a time assigned.
    let r = batch(
        &mut c,
        "WITH c (k, mail, num, seq) AS (SELECT Id, Email, N, ROW_NUMBER() OVER (ORDER BY Id DESC) FROM Dup) \
         UPDATE c SET num = seq * 10, mail = NULL WHERE k < 3 SELECT @@ROWCOUNT SELECT N FROM Dup WHERE Id < 4 ORDER BY Id \
         SELECT Id FROM Dup WHERE Email IS NULL ORDER BY Id; \
         WITH c AS (SELECT Id, Seen FROM Dup WHERE Id = 1) UPDATE c SET Seen = '2026-01-02T03:04:05.1234567'; \
         SELECT Id FROM Dup WHERE Seen IS NOT NULL",
    )
    .await
    .unwrap();
    assert_eq!(int(&r[0]), [2]);
    assert_eq!(int(&r[1]), [60, 50, 3]);
    assert_eq!(int(&r[2]), [1, 2, 4, 5]);
    assert_eq!(int(&r[3]), [1]);
    // Joined to another CTE, and answered by OUTPUT under the CTE's name.
    let r = batch(
        &mut c,
        "WITH c AS (SELECT Id AS k, N FROM Dup), v AS (SELECT 3 AS i, 33 AS w) UPDATE x SET N = v.w OUTPUT inserted.k, inserted.N FROM c x JOIN v ON x.k = v.i",
    )
    .await
    .unwrap();
    assert_eq!((r[0][0].get::<i32, _>("k"), r[0][0].get::<i32, _>("N")), (Some(3), Some(33)));
    for (sql, want) in [
        ("WITH c AS (SELECT *, ROW_NUMBER() OVER (ORDER BY Id) AS rn FROM Heap) DELETE FROM c WHERE rn > 1", 40000),
        ("WITH c AS (SELECT Email, COUNT(*) AS n FROM Dup GROUP BY Email) DELETE FROM c", 4403),
        ("WITH c AS (SELECT Id, N + 1 AS m FROM Dup) UPDATE c SET m = 1", 4406),
        ("WITH c AS (SELECT d.Id FROM Dup d JOIN Heap h ON h.Id = d.Id) DELETE FROM c", 4405),
    ] {
        let e = batch(&mut c, sql).await.unwrap_err();
        assert_eq!(number(&e), Some(want), "{sql}: {e}");
    }
    let r = batch(&mut c, "SELECT COUNT(*) FROM Dup SELECT COUNT(*) FROM Heap").await.unwrap();
    assert_eq!((int(&r[0]), int(&r[1])), (vec![6], vec![2]));
}

/// A write to a CTE beside a session that changes its rows: what was chosen
/// before the change is not written over it, no two workers take one job, and
/// a row that no longer matches is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_write_to_a_cte_sees_its_rows_as_they_are() {
    let wait = std::time::Duration::from_secs(30);
    let s = start();
    let mut other = connect(&s).await;
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE Cw (Id int PRIMARY KEY, V int, Status int)").await.unwrap();
    let claim = "WITH q AS (SELECT TOP (1) * FROM Cw WITH (ROWLOCK, UPDLOCK, READPAST) WHERE Status = 0 ORDER BY Id) \
                 UPDATE q SET Status = 1 OUTPUT inserted.Id";
    for (held, sql, answer, left) in [
        ("UPDATE Cw SET V = 10 WHERE Id = 1", "WITH x AS (SELECT * FROM Cw WHERE Id = 1) UPDATE x SET V = V + 1 SELECT 0", vec![0], "11 0 0"),
        (claim, claim, vec![2], "0 0 0"),
        ("UPDATE Cw SET V = 500 WHERE Id = 2", "WITH x AS (SELECT * FROM Cw WHERE V < 100) DELETE FROM x WHERE Id = 2 SELECT 0", vec![0], "0 500 0"),
    ] {
        batch(&mut c, "DELETE FROM Cw; INSERT INTO Cw VALUES (1, 0, 0), (2, 0, 0), (3, 0, 0)").await.unwrap();
        batch(&mut other, &format!("BEGIN TRAN; {held}")).await.unwrap();
        let running = tokio::spawn(async move {
            let got = batch(&mut c, sql).await.map(|r| int(&r[0]));
            (got, c)
        });
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(!running.is_finished(), "it waits: {sql}");
        batch(&mut other, "COMMIT").await.unwrap();
        let got;
        (got, c) = tokio::time::timeout(wait, running).await.expect("it goes on").unwrap();
        assert_eq!(got.unwrap_or_else(|e| panic!("{sql}: {e}")), answer, "{sql}");
        let values = int(&batch(&mut c, "SELECT V FROM Cw ORDER BY Id").await.unwrap()[0]);
        assert_eq!(values.iter().map(|v| v.to_string()).collect::<Vec<_>>().join(" "), left, "{sql}");
    }
    // And in a transaction of its own, which goes on.
    batch(&mut c, "UPDATE Cw SET V = 0").await.unwrap();
    batch(&mut other, "BEGIN TRAN; UPDATE Cw SET V = 10 WHERE Id = 1").await.unwrap();
    let running = tokio::spawn(async move {
        let sql = "BEGIN TRAN; UPDATE Cw SET V = 7 WHERE Id = 3; WITH x AS (SELECT * FROM Cw WHERE Id = 1) UPDATE x SET V = V + 1; COMMIT";
        let failed = batch(&mut c, sql).await.err();
        (failed, c)
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    batch(&mut other, "COMMIT").await.unwrap();
    let (failed, mut c) = tokio::time::timeout(wait, running).await.expect("it goes on").unwrap();
    assert!(failed.is_none(), "{failed:?}");
    assert_eq!(int(&batch(&mut c, "SELECT V FROM Cw WHERE Id <> 2 ORDER BY Id").await.unwrap()[0]), [11, 7]);
}

/// UPDATE and DELETE whose FROM is a join in parentheses write the joined
/// rows, not every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_write_over_a_join_in_parentheses() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE Pj (Id int PRIMARY KEY, V int); INSERT INTO Pj VALUES (1, 1), (2, 2), (3, 3); \
         CREATE TABLE Pn (I int PRIMARY KEY); INSERT INTO Pn VALUES (2)",
    )
    .await
    .unwrap();
    let r = batch(
        &mut c,
        "UPDATE Pj SET V = 20 FROM (Pj INNER JOIN Pn ON Pj.Id = Pn.I) SELECT @@ROWCOUNT \
         SELECT V FROM Pj ORDER BY Id; \
         WITH n AS (SELECT 3 AS i) UPDATE a SET V = 30 FROM Pn CROSS JOIN (Pj a JOIN n ON a.Id = n.i) SELECT @@ROWCOUNT; \
         DELETE Pj FROM (Pj JOIN Pn ON Pj.Id = Pn.I) SELECT V FROM Pj ORDER BY Id",
    )
    .await
    .unwrap();
    assert_eq!((int(&r[0]), int(&r[1])), (vec![1], vec![1, 20, 3]));
    assert_eq!((int(&r[2]), int(&r[3])), (vec![1], vec![1, 30]));
    // What else reads the target CTE reads its own columns: one email.
    let r = batch(
        &mut c,
        "CREATE TABLE Pd (Id int PRIMARY KEY, Email nvarchar(20)); INSERT INTO Pd VALUES (1, N'a'), (2, N'a'); \
         WITH c AS (SELECT Email FROM Pd), u AS (SELECT DISTINCT * FROM c) DELETE FROM c WHERE (SELECT COUNT(*) FROM u) > 1; \
         SELECT COUNT(*) FROM Pd",
    )
    .await
    .unwrap();
    assert_eq!(int(&r[0]), [2]);
}

/// A MERGE behind a WITH: its CTEs as the source, inside a derived source
/// and in a condition's subquery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_with_in_front_of_a_merge() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE Wm (Id int PRIMARY KEY, V int); INSERT INTO Wm VALUES (1, 10), (2, 20), (3, 30)").await.unwrap();
    let r = batch(
        &mut c,
        "WITH n AS (SELECT 1 AS i, 11 AS v UNION ALL SELECT 4, 44), gone AS (SELECT 3 AS g) \
         MERGE INTO Wm USING n ON Wm.Id = n.i \
         WHEN MATCHED THEN UPDATE SET V = n.v \
         WHEN NOT MATCHED THEN INSERT (Id, V) VALUES (n.i, n.v) \
         WHEN NOT MATCHED BY SOURCE AND Wm.Id IN (SELECT g FROM gone) THEN DELETE; \
         SELECT @@ROWCOUNT; SELECT V FROM Wm ORDER BY Id",
    )
    .await
    .unwrap();
    assert_eq!(int(&r[0]), [3]);
    assert_eq!(int(&r[1]), [11, 20, 44]);
    // Inside a transaction, from a query over the CTE, with parameters; the
    // tables the CTEs were copied to are gone.
    for _ in 0..2 {
        let n = c
            .execute(
                "BEGIN TRAN; WITH n AS (SELECT @P1 AS i) MERGE Wm AS t USING (SELECT i + 1 AS k FROM n) AS s ON t.Id = s.k \
                 WHEN MATCHED THEN UPDATE SET V = V + @P2; COMMIT",
                &[&1i32, &5i32],
            )
            .await
            .unwrap();
        assert_eq!(n.total(), 1);
    }
    let r = batch(&mut c, "SELECT V FROM Wm WHERE Id = 2 SELECT COUNT(*) FROM sys.tables WHERE name LIKE '%rdb_merge%'").await.unwrap();
    assert_eq!((int(&r[0]), int(&r[1])), (vec![30], vec![0]));
    let e = batch(&mut c, "WITH n AS (SELECT Id FROM Wm) MERGE n USING Wm ON n.Id = Wm.Id WHEN MATCHED THEN DELETE;").await.unwrap_err();
    assert_eq!(number(&e), Some(40000), "{e}");
}

/// A parameter or a variable that is a column of the table a query makes has
/// its declared type there, a NULL too: a MERGE's sources and CTEs, each a
/// table filled first, and SELECT INTO. It was text (`s.k + 1`: 50000).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_parameter_keeps_its_type_in_a_made_table() {
    let s = start();
    let pg = postgres(&s).await;
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE Mp (Id int PRIMARY KEY, V int); INSERT INTO Mp VALUES (1, 10), (2, 20)").await.unwrap();
    let mut want = 20;
    for source in [
        "MERGE Mp AS t USING (SELECT @P1 AS k) AS s ON t.Id = s.k + 1",
        "MERGE Mp AS t USING (VALUES (@P1)) AS s(k) ON t.Id = s.k + 1",
        "MERGE Mp AS t USING (SELECT @P1 AS k UNION ALL SELECT @P1 + 40) AS s ON t.Id = s.k + 1",
        "WITH n AS (SELECT @P1 AS i) MERGE Mp AS t USING (SELECT i + 1 AS k FROM n) AS s ON t.Id = s.k",
    ] {
        let sql = format!("{source} WHEN MATCHED THEN UPDATE SET V = V + @P2;");
        let n = c.execute(sql.as_str(), &[&1i32, &5i32]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(n.total(), 1, "{sql}");
        want += 5;
        let r = batch(&mut c, "SELECT V FROM Mp WHERE Id = 2").await.unwrap();
        assert_eq!(int(&r[0]), [want], "{sql}");
    }
    // A NULL is one of its type: it matches nothing, and fails nothing.
    let n = c
        .execute(
            "MERGE Mp AS t USING (SELECT @P1 AS k) AS s ON t.Id = s.k + 1 WHEN MATCHED THEN UPDATE SET V = 0;",
            &[&Option::<i32>::None],
        )
        .await
        .unwrap();
    assert_eq!(n.total(), 0);

    let names = ["i", "b", "s", "d", "n", "t", "u", "vb", "bi"];
    let types = "@i int, @b bigint, @s smallint, @d decimal(9, 2), @n nvarchar(20), @t datetime2, @u uniqueidentifier, @vb varbinary(8), @bi bit";
    let values = [
        ("5", "6", "7", "1.50", "N'007'", "'2024-01-02 03:04:05.5'", "'6F9619FF-8B86-D011-B42D-00C04FC964FF'", "0x0102", "1"),
        ("NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL", "NULL"),
    ];
    let list = names.map(|n| format!("@{n} AS {n}")).join(", ");
    let made = [
        "integer",
        "bigint",
        "smallint",
        "numeric(9,2)",
        "character varying(20)",
        "timestamp without time zone",
        "uuid",
        "bytea",
        "boolean",
    ];
    for (k, v) in values.iter().enumerate() {
        let v = [v.0, v.1, v.2, v.3, v.4, v.5, v.6, v.7, v.8];
        let given = names.iter().zip(v).map(|(n, v)| format!("@{n} = {v}")).collect::<Vec<_>>().join(", ");
        let declared = types
            .split(", @")
            .zip(v)
            .map(|(d, v)| format!("DECLARE @{} = {v};", d.trim_start_matches('@')))
            .collect::<String>();
        for (table, sql) in [
            (format!("mp_param{k}"), format!("EXEC sp_executesql N'SELECT {list} INTO mp_param{k}', N'{types}', {given}")),
            (format!("mp_var{k}"), format!("{declared} SELECT {list} INTO mp_var{k}")),
        ] {
            batch(&mut c, &sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            let columns = format!(
                "SELECT format_type(atttypid, atttypmod) FROM pg_attribute \
                 WHERE attnum > 0 AND NOT attisdropped AND attrelid = '{table}'::regclass ORDER BY attnum"
            );
            let got: Vec<String> = pg.query(columns.as_str(), &[]).await.unwrap().iter().map(|r| r.get(0)).collect();
            assert_eq!(got, made, "{table}");
        }
    }
    let r = batch(&mut c, "SELECT n FROM mp_param0; SELECT COUNT(*) FROM mp_param1 WHERE i IS NULL AND t IS NULL AND vb IS NULL").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("007".to_string())]);
    assert_eq!(int(&r[1]), [1]);

    // A seventh digit: kept by a MERGE, and refused where the new table's
    // column would not have it.
    let finer = "DECLARE @t datetime2 = '2024-01-01 10:00:00.1234567';";
    batch(&mut c, "CREATE TABLE Mt (Id int PRIMARY KEY, T datetime2)").await.unwrap();
    let sql = format!("{finer} MERGE Mt AS m USING (SELECT 1 AS k, @t AS t) AS s ON m.Id = s.k WHEN NOT MATCHED THEN INSERT (Id, T) VALUES (s.k, s.t);");
    batch(&mut c, &sql).await.unwrap();
    let r = batch(&mut c, "SELECT CONVERT(varchar(30), T, 121) FROM Mt").await.unwrap();
    assert_eq!(texts(&r[0]), [Some("2024-01-01 10:00:00.1234567".to_string())]);
    let e = batch(&mut c, &format!("{finer} SELECT @t AS t INTO mp_finer")).await.unwrap_err();
    assert_eq!(number(&e), Some(40000), "{e}");
}

/// A whole-number parameter has its declared type in what a query answers:
/// `@P1 + 1` over an int is an int (it was a bigint, which GetInt32
/// refuses), and overflows as one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_whole_number_parameter_keeps_its_type() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE Wp (Id int PRIMARY KEY, B bigint); INSERT INTO Wp VALUES (1, 5), (2, 3000000000)").await.unwrap();
    for (sql, want) in [
        ("SELECT @P1", 5),
        ("SELECT @P1 + 1", 6),
        ("SELECT 10-@P1", 5),
        ("SELECT -@P1", -5),
        ("SELECT @P1 / 2", 2),
        ("SELECT @P1 + @P1", 10),
        ("SELECT ISNULL(@P1, 0)", 5),
        ("SELECT COALESCE(@P1, 0) * 2", 10),
        ("SELECT CASE WHEN @P1 > 3 THEN @P1 ELSE 0 END", 5),
        ("SELECT SUM(@P1) FROM Wp", 10),
        ("SELECT AVG(@P1) FROM Wp", 5),
        ("SELECT MAX(@P1) FROM Wp", 5),
        ("SELECT Id + @P1 FROM Wp WHERE Id = 1", 6),
    ] {
        let r = c.query(sql, &[&5i32]).await.unwrap_or_else(|e| panic!("{sql}: {e}")).into_first_result().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(r[0].try_get::<i32, _>(0).unwrap_or_else(|e| panic!("{sql}: {e}")), Some(want), "{sql}");
    }
    // The same statement with other values: negative, and a NULL.
    for v in [Some(-7i32), None, Some(i32::MIN), Some(3)] {
        let r = c.query("SELECT @P1, @P1 + 1, ISNULL(@P1, 0)", &[&v]).await.unwrap().into_first_result().await.unwrap();
        let got: Vec<Option<i32>> = (0..3).map(|k| r[0].try_get::<i32, _>(k).unwrap()).collect();
        assert_eq!(got, [v, v.map(|v| v + 1), v.or(Some(0))], "{v:?}");
    }
    // The other widths.
    let r = c.query("SELECT @P1, @P1 + @P1, @P1 + 1", &[&7i16]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!((r[0].get::<i16, _>(0), r[0].get::<i16, _>(1), r[0].get::<i32, _>(2)), (Some(7), Some(14), Some(8)));
    let r = c.query("SELECT @P1, @P1 + 1", &[&200u8]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!((r[0].get::<u8, _>(0), r[0].get::<i32, _>(1)), (Some(200), Some(201)));
    let r = c.query("SELECT @P1, @P1 * 100000", &[&50000i64]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!((r[0].get::<i64, _>(0), r[0].get::<i64, _>(1)), (Some(50000), Some(5_000_000_000)));
    let r = c.query("SELECT SUM(@P1) FROM Wp", &[&50000i64]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(r[0].get::<i64, _>(0), Some(100_000));
    // Past the type: SQL Server's 8115, not another number.
    for sql in ["SELECT @P1 * 100000", "SELECT @P1 + 2147483647", "SELECT ISNULL(@P1, 0) * 100000"] {
        let e = match c.query(sql, &[&50000i32]).await {
            Ok(rows) => rows.into_first_result().await.expect_err(sql),
            Err(e) => e,
        };
        assert_eq!(number(&e), Some(8115), "{sql}: {e}");
    }
    // Beside a bigint column, compared or added, a bigint.
    let r = c.query("SELECT B + @P1 FROM Wp WHERE B > @P1 ORDER BY B", &[&5i32]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(r.iter().map(|r| r.get::<i64, _>(0)).collect::<Vec<_>>(), [Some(3_000_000_005)]);
    // Beside a variable of a wider type.
    for (sql, by, want) in [
        ("DECLARE @big bigint = 100000; SELECT @big * @P1", 50000i32, 5_000_000_000i64),
        ("DECLARE @big bigint = 1; SELECT @big + @P1", 5, 6),
        ("DECLARE @big bigint = 1; SELECT ISNULL(@P1, 0) + @big", 5, 6),
    ] {
        let r = c.query(sql, &[&by]).await.unwrap_or_else(|e| panic!("{sql}: {e}")).into_first_result().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(r[0].try_get::<i64, _>(0).unwrap_or_else(|e| panic!("{sql}: {e}")), Some(want), "{sql}");
    }
    let r = c.query("DECLARE @i int = 1; SELECT @i + @P1", &[&5i32]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(r[0].get::<i32, _>(0), Some(6));
    // A blank string beside it is 0, whether it is chosen or not.
    for sql in ["SELECT ISNULL(@P1, '')", "SELECT COALESCE(@P1, '')", "SELECT CASE WHEN Id = 1 THEN @P1 ELSE '' END FROM Wp ORDER BY Id"] {
        for v in [Some(5i32), None] {
            let r = c.query(sql, &[&v]).await.unwrap_or_else(|e| panic!("{sql}: {e}")).into_first_result().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            let got: Vec<Option<i32>> = r.iter().map(|r| r.try_get::<i32, _>(0).unwrap_or_else(|e| panic!("{sql}: {e}"))).collect();
            let want = if r.len() == 1 { vec![v.or(Some(0))] } else { vec![v, Some(0)] };
            assert_eq!(got, want, "{sql} {v:?}");
        }
    }
    // sp_executesql's own declarations.
    let r = batch(&mut c, "EXEC sp_executesql N'SELECT @a + 1', N'@a INTEGER', @a = 4").await.unwrap();
    assert_eq!(int(&r[0]), [5]);
}

/// A float, real, decimal or bigint has its declared type wherever it is
/// read: a whole value was written as an int, and `SET F = @f / 2` over 5
/// stored 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_number_keeps_its_declared_type_everywhere() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE Ft (Id int PRIMARY KEY, B bigint, F float, D decimal(10, 2)); \
         INSERT INTO Ft VALUES (1, 500000000000, 2.5, 2.5), (2, 5, 5, 5), (3, -7, -7, -7)",
    )
    .await
    .unwrap();
    let float = |r: &tiberius::Row| r.try_get::<f64, _>(0).unwrap();
    for (sql, by, want) in [
        ("SELECT @P1 / 2", Some(5f64), Some(2.5)),
        ("SELECT @P1 / 2", Some(-5.0), Some(-2.5)),
        ("SELECT @P1 / 2", Some(1e300), Some(5e299)),
        ("SELECT @P1 / 2", None, None),
        ("SELECT @P1", None, None),
        ("SELECT @P1 / 2 FROM Ft WHERE Id = 1", Some(5.0), Some(2.5)),
        ("SELECT CASE WHEN Id = 1 THEN @P1 ELSE 0 END / 2 FROM Ft WHERE Id = 1", Some(5.0), Some(2.5)),
        ("SELECT ISNULL(@P1, 0) / 2", Some(5.0), Some(2.5)),
        ("SELECT F FROM Ft WHERE F = @P1 / 2", Some(5.0), Some(2.5)),
        ("SELECT F FROM Ft WHERE F = @P1", Some(5.0), Some(5.0)),
        ("SELECT F FROM Ft WHERE D = @P1 / 2", Some(5.0), Some(2.5)),
        ("SELECT F FROM Ft WHERE B = @P1", Some(5.0), Some(5.0)),
        ("SELECT F FROM Ft WHERE F IN (99, @P1)", Some(-7.0), Some(-7.0)),
        ("DECLARE @x float = 5; SELECT @x / 2 + @P1", Some(0.0), Some(2.5)),
    ] {
        let r = c.query(sql, &[&by]).await.unwrap_or_else(|e| panic!("{sql}: {e}")).into_first_result().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(r.iter().map(float).collect::<Vec<_>>(), [want], "{sql} {by:?}");
    }
    // (A real and a whole number make a float here, a real in SQL Server.)
    let r = c.query("SELECT @P1 / 2", &[&5f32]).await.unwrap().into_first_result().await.unwrap();
    assert_eq!(float(&r[0]), Some(2.5));

    // Each is 1 where the value has its type.
    for sql in [
        "DECLARE @x float = 5; SELECT CASE WHEN @x / 2 = 2.5 THEN 1 ELSE 0 END",
        "DECLARE @x real = 5; SELECT CASE WHEN @x / 2 = 2.5 THEN 1 ELSE 0 END",
        "DECLARE @y decimal(10, 0) = 5; SELECT CASE WHEN @y / 2 = 2.5 THEN 1 ELSE 0 END",
        "DECLARE @y decimal(10, 0) = 4.6; SELECT CASE WHEN @y = 5 THEN 1 ELSE 0 END",
        "DECLARE @m money = 5; SELECT CASE WHEN @m / 2 = 2.5 THEN 1 ELSE 0 END",
        "DECLARE @x float = 5; DECLARE @y float; SET @y = @x / 2; SELECT CASE WHEN @y = 2.5 THEN 1 ELSE 0 END",
        "DECLARE @x float = 5; IF @x / 2 > 2.4 SELECT 1 ELSE SELECT 0",
        "DECLARE @i int = 5; SELECT @i / 5",
        "DECLARE @i int = 1.9; SELECT @i",
        "EXEC sp_executesql N'SELECT CASE WHEN @a / 2 = 2.5 THEN 1 ELSE 0 END', N'@a float', @a = 5",
        "EXEC sp_executesql N'SELECT CASE WHEN @a / 2 = 2.5 THEN 1 ELSE 0 END', N'@a decimal(10, 0)', @a = 5",
        "DECLARE @b bigint = 5000000; SELECT Id FROM Ft WHERE B = @b * 100000",
        "DECLARE @x float = 5; SELECT Id FROM Ft WHERE F = @x / 2",
        "DECLARE @n bigint = 1; SELECT TOP (@n) Id FROM Ft ORDER BY Id",
        "DECLARE @n bigint = 1; SELECT Id FROM Ft ORDER BY Id OFFSET @n - 1 ROWS FETCH NEXT @n ROWS ONLY",
    ] {
        let r = batch(&mut c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(int(r.last().unwrap()), [1], "{sql}");
    }
    let e = batch(&mut c, "DECLARE @t tinyint = 300; SELECT @t").await.unwrap_err();
    assert_eq!(number(&e), Some(8115), "{e}");

    // What is stored: by a statement, a MERGE and a procedure.
    batch(&mut c, "CREATE PROCEDURE HalfOf @id int, @f float AS UPDATE Ft SET F = @f / 2 WHERE Id = @id").await.unwrap();
    batch(&mut c, "EXEC HalfOf @id = 3, @f = 9").await.unwrap();
    c.execute("UPDATE Ft SET F = @P1 / 2, D = @P1 / 4 WHERE Id = 1", &[&5f64]).await.unwrap();
    c.execute("INSERT INTO Ft (Id, F, D) VALUES (4, @P1 / 2, @P1)", &[&7f64]).await.unwrap();
    c.execute("UPDATE Ft SET B = @P1 * 100000 WHERE Id = 2", &[&5_000_000i64]).await.unwrap();
    batch(
        &mut c,
        "DECLARE @x float = 5; MERGE Ft AS t USING (SELECT 2 AS k) AS s ON t.Id = s.k WHEN MATCHED THEN UPDATE SET F = @x / 2;",
    )
    .await
    .unwrap();
    let r = batch(&mut c, "SELECT F FROM Ft ORDER BY Id; SELECT CAST(D AS float) FROM Ft WHERE Id IN (1, 4) ORDER BY Id; SELECT B FROM Ft WHERE Id = 2")
        .await
        .unwrap();
    assert_eq!(r[0].iter().map(float).collect::<Vec<_>>(), [Some(2.5), Some(2.5), Some(4.5), Some(3.5)]);
    assert_eq!(r[1].iter().map(float).collect::<Vec<_>>(), [Some(1.25), Some(7.0)]);
    assert_eq!(r[2][0].get::<i64, _>(0), Some(500_000_000_000));
}

/// A number that becomes a whole one is cut toward zero, not rounded: cast,
/// stored in an int column, or given where a function takes an int.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_fraction_is_cut_to_an_int() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE Cq (Id int PRIMARY KEY, N int, B bigint, D decimal(10, 2), F float); \
         INSERT INTO Cq VALUES (1, 0, 0, 2.5, 3.5), (2, 0, 0, -2.5, -3.5)",
    )
    .await
    .unwrap();
    batch(
        &mut c,
        "CREATE VIEW Cqv AS SELECT Id, D AS x, CAST(F / 2 AS int) AS half, CAST(1 AS bit) AS flag, \
         CAST(9007199254740993 AS bigint) AS big, 'abc' AS word, '1.5' AS part FROM Cq",
    )
    .await
    .unwrap();
    const VARS: &str = "DECLARE @d decimal(10, 0) = 5; DECLARE @f float = 7; DECLARE @m decimal(10, 0) = -5; DECLARE @g float = -7; ";
    for (sql, want) in [
        ("SELECT CAST(@d / 2 AS int)", 2),
        ("SELECT CAST(@f / 2 AS int)", 3),
        ("SELECT CAST(@m / 2 AS int)", -2),
        ("SELECT CONVERT(int, @g / 2)", -3),
        ("SELECT TRY_CAST(@d / 2 AS int)", 2),
        ("SELECT CAST(D AS int) FROM Cq WHERE Id = 1", 2),
        ("SELECT CAST(x AS int) FROM (SELECT @f / 2 AS x) q", 3),
        ("SELECT CAST(SUM(F) / 2 AS int) FROM Cq WHERE Id = 1", 1),
        ("SELECT CAST(N'7' AS int)", 7),
        // Through a CTE, a view (whose columns are not known), and with no
        // digit or bit lost there.
        ("WITH a AS (SELECT D AS x FROM Cq WHERE Id = 1), b AS (SELECT * FROM a) SELECT CAST(x AS int) FROM b", 2),
        ("SELECT CAST(x AS int) FROM Cqv WHERE Id = 2", -2),
        ("SELECT CAST(half AS int) FROM Cqv WHERE Id = 1", 1),
        ("SELECT CAST(flag AS int) FROM Cqv WHERE Id = 1", 1),
        ("SELECT CASE WHEN CAST(big AS bigint) = 9007199254740993 THEN 1 ELSE 0 END FROM Cqv WHERE Id = 1", 1),
        ("SELECT ISNULL(TRY_CAST(word AS int), -1) FROM Cqv WHERE Id = 1", -1),
        ("SELECT COUNT(*) FROM Cqv WHERE CAST(x AS int) = 2", 1),
        // A text with a fraction is no int, wherever it is read of.
        ("SELECT ISNULL(TRY_CAST(part AS int), -1) FROM Cqv WHERE Id = 1", -1),
        ("SELECT ISNULL(TRY_CAST(x AS int), -1) FROM Cqv WHERE Id = 1", 2),
        ("SELECT ISNULL(SUM(TRY_CAST(value AS int)), -1) FROM OPENJSON('[\"1.5\",\"2\"]')", 2),
        ("SELECT CAST(MAX(x) AS int) FROM Cqv", 2),
        // The engine's SUM of a bigint is a numeric.
        ("SELECT CAST(SUM(q.B) / COUNT(*) AS int) FROM (SELECT B + Id + 1 AS B FROM Cq) q", 2),
        ("SELECT CAST(SUM(B + Id + 1) / COUNT(*) AS int) FROM Cq", 2),
        ("SELECT Id FROM Cq WHERE Id = CAST(@d / 2 AS int)", 2),
        ("SELECT LEN(LEFT('abcde', @d / 2))", 2),
        ("SELECT LEN(SUBSTRING('abcde', 1, @f / 2))", 3),
        ("SELECT LEN(REPLICATE('a', @d / 2))", 2),
        ("SELECT DATEDIFF(hour, '2026-01-01', DATEADD(day, @d / 2, '2026-01-01'))", 48),
        ("SELECT CASE WHEN ROUND(1.23456, @d - 1) = 1.2346 THEN 1 ELSE 0 END", 1),
    ] {
        let r = batch(&mut c, &format!("{VARS}{sql}")).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(int(r.last().unwrap()), [want], "{sql}");
    }
    batch(&mut c, "SELECT CAST(part AS int) FROM Cqv").await.unwrap_err();
    batch(&mut c, "UPDATE t SET N = v.part FROM Cq t JOIN Cqv v ON v.Id = t.Id").await.unwrap_err();
    batch(&mut c, "CREATE TABLE Cqc (Code varchar(9), CHECK (TRY_CAST(Code AS int) IS NOT NULL)); INSERT INTO Cqc VALUES ('2')")
        .await
        .unwrap();
    batch(&mut c, "INSERT INTO Cqc VALUES ('1.5')").await.unwrap_err();
    for (sql, want) in [
        ("UPDATE Cq SET N = @d / 2", [2, 2]),
        ("UPDATE Cq SET N = @g / 2", [-3, -3]),
        ("UPDATE Cq SET N = D", [2, -2]),
        ("UPDATE Cq SET N = 1; UPDATE Cq SET N += @d / 2", [3, 3]),
        ("UPDATE q SET N = s.x FROM Cq q JOIN (SELECT 1 AS k, @f / 2 AS x) s ON q.Id >= s.k", [3, 3]),
        ("MERGE Cq AS t USING (SELECT 1 AS k, @d / 2 AS x) AS s ON t.Id >= s.k WHEN MATCHED THEN UPDATE SET N = s.x;", [2, 2]),
        ("UPDATE t SET N = v.x FROM Cq t JOIN Cqv v ON v.Id = t.Id", [2, -2]),
        ("WITH s AS (SELECT Id AS k, F AS x FROM Cq) UPDATE t SET N = s.x FROM Cq t JOIN s ON s.k = t.Id", [3, -3]),
        ("DELETE FROM Cq; INSERT INTO Cq (Id, N) VALUES (1, @d / 2), (2, @g / 2)", [2, -3]),
        ("DELETE FROM Cq; INSERT INTO Cq (Id, N) SELECT 1, @d / 2 UNION ALL SELECT 2, @m / 2", [2, -2]),
        ("DELETE FROM Cq; INSERT INTO Cq (Id, N) SELECT value, @f / 2 FROM GENERATE_SERIES(1, 2)", [3, 3]),
    ] {
        batch(&mut c, &format!("{VARS}{sql}")).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let r = batch(&mut c, "SELECT N FROM Cq ORDER BY Id").await.unwrap();
        assert_eq!(int(&r[0]), want, "{sql}");
    }
    c.execute("UPDATE Cq SET N = @P1 / 2, B = @P1", &[&7.9f64]).await.unwrap();
    let r = batch(&mut c, "SELECT CAST(N AS int) FROM Cq; SELECT CAST(B AS int) FROM Cq").await.unwrap();
    assert_eq!((int(&r[0]), int(&r[1])), (vec![3, 3], vec![7, 7]));
    c.execute("UPDATE Cq SET N = @P1 / 2", &[&None::<f64>]).await.unwrap();
    let r = batch(&mut c, "SELECT COUNT(*) FROM Cq WHERE N IS NULL").await.unwrap();
    assert_eq!(int(&r[0]), [2]);
}

/// A variable beside a column of the list and its GROUP BY, in a window
/// function, and money as text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_typed_variable_is_taken_where_a_bare_one_was() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE Gv (Id int PRIMARY KEY, F float); INSERT INTO Gv VALUES (1, 2), (2, 2), (3, 7)").await.unwrap();
    for (sql, want) in [
        ("DECLARE @x float; SELECT COUNT(*), ISNULL(@x, F) AS v FROM Gv GROUP BY ISNULL(@x, F) ORDER BY ISNULL(@x, F)", vec![2, 1]),
        ("DECLARE @x float; SELECT COUNT(*), COALESCE(F, @x) AS v FROM Gv GROUP BY COALESCE(F, @x) HAVING COALESCE(F, @x) > 5", vec![1]),
        ("DECLARE @n bigint = 3; SELECT NTILE(@n) OVER (ORDER BY Id) FROM Gv ORDER BY Id", vec![1, 2, 3]),
        ("DECLARE @n bigint = 1; SELECT LAG(Id, @n, @n) OVER (ORDER BY Id) FROM Gv ORDER BY Id", vec![1, 1, 2]),
        ("DECLARE @n decimal(9, 0) = 1; SELECT LEAD(Id, @n, 0) OVER (ORDER BY Id) FROM Gv ORDER BY Id", vec![2, 3, 0]),
    ] {
        let r = batch(&mut c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(int(r.last().unwrap()), want, "{sql}");
    }
    let r = batch(&mut c, "DECLARE @m money = 5.25; SELECT 'Total: ' + CAST(@m AS varchar(20))").await.unwrap();
    assert_eq!(r[0][0].get::<&str, _>(0), Some("Total: 5.25"));
}

/// What drivers and tools SET at connect is taken; a name that is no option
/// is 195 and a value the engine does not work by is refused, where both
/// were passed over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_set_options_are_answered_honestly() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "SET ANSI_NULLS ON; SET ANSI_NULLS OFF; SET ANSI_NULL_DFLT_ON ON; SET ANSI_PADDING ON; SET ANSI_WARNINGS ON; \
         SET ANSI_DEFAULTS ON; SET QUOTED_IDENTIFIER ON; SET QUOTED_IDENTIFIER OFF; SET ARITHABORT ON; \
         SET CONCAT_NULL_YIELDS_NULL ON; SET NUMERIC_ROUNDABORT OFF; SET CURSOR_CLOSE_ON_COMMIT OFF; \
         SET TEXTSIZE 2147483647; SET LOCK_TIMEOUT 5000; SET DATEFORMAT mdy; SET DATEFORMAT dmy; SET DATEFIRST 7; \
         SET LANGUAGE us_english; SET LANGUAGE N'us_english'; SET DEADLOCK_PRIORITY LOW; SET NOCOUNT ON; \
         SET XACT_ABORT OFF; SET IMPLICIT_TRANSACTIONS OFF; SET STATISTICS IO, TIME OFF; \
         SET NOEXEC OFF; SET PARSEONLY OFF; SET ROWCOUNT 0; SET QUERY_GOVERNOR_COST_LIMIT 0; SET NO_BROWSETABLE ON; \
         SET ANSI_NULLS, QUOTED_IDENTIFIER, NOCOUNT ON; SET TRANSACTION ISOLATION LEVEL READ COMMITTED; \
         SET TRAN ISOLATION LEVEL READ COMMITTED",
    )
    .await
    .unwrap();
    for sql in ["SET CONSTRAINTS ALL DEFERRED", "SET CONSTRAINTS u IMMEDIATE", "SET ROLE boss", "SET nosuch ON", "SET ANSI_NULLS, nosuch ON"] {
        let e = batch(&mut c, sql).await.unwrap_err();
        assert_eq!(number(&e), Some(195), "{sql}: {e}");
    }
    for sql in ["SET CONCAT_NULL_YIELDS_NULL OFF", "SET NUMERIC_ROUNDABORT ON", "SET DATEFIRST 1", "SET LANGUAGE French"] {
        let e = batch(&mut c, sql).await.unwrap_err();
        assert_eq!(number(&e), Some(40000), "{sql}: {e}");
    }
    for sql in [
        "CREATE TABLE dk (a int, CONSTRAINT u UNIQUE (a) DEFERRABLE INITIALLY DEFERRED)",
        "CREATE TABLE dk (a int UNIQUE DEFERRABLE)",
    ] {
        let e = batch(&mut c, sql).await.unwrap_err();
        assert_eq!(number(&e), Some(102), "{sql}: {e}");
    }
    assert_eq!(batch(&mut c, "SELECT 1").await.unwrap()[0][0].get::<i32, _>(0), Some(1));
}

/// UPDATE and DELETE over a join write the joined rows alone, however the
/// FROM is written; one that cannot be written so is refused and writes none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_write_over_a_join_writes_the_joined_rows() {
    let s = start();
    let mut c = connect(&s).await;
    batch(
        &mut c,
        "CREATE TABLE Pj (Id int PRIMARY KEY, V int); INSERT INTO Pj VALUES (1, 1), (2, 2), (3, 3), (4, 4); \
         CREATE TABLE Pn (I int PRIMARY KEY); INSERT INTO Pn VALUES (2)",
    )
    .await
    .unwrap();
    for (sql, values) in [
        ("UPDATE Pj SET V = 30 FROM Pn JOIN Pj ON Pj.Id = Pn.I", [1, 30, 3, 4]),
        ("UPDATE a SET V = 40 FROM Pn CROSS JOIN dbo.Pj a WHERE a.Id = Pn.I", [1, 40, 3, 4]),
        ("UPDATE Pj SET V = 50 FROM Pj JOIN (SELECT I FROM Pn) x ON Pj.Id = x.I", [1, 50, 3, 4]),
    ] {
        batch(&mut c, sql).await.unwrap();
        assert_eq!(int(&batch(&mut c, "SELECT V FROM Pj ORDER BY Id").await.unwrap()[0]), values, "{sql}");
    }
    for (sql, expected) in [
        ("UPDATE a SET V = 0 FROM Pj a LEFT JOIN Pn ON a.Id = Pn.I", 40000),
        ("UPDATE Pj SET Pn.V = 0 FROM Pj JOIN Pn ON Pj.Id = Pn.I", 4104),
        ("DELETE FROM Pj JOIN Pn ON Pj.Id = Pn.I", 102),
        ("DELETE FROM Pj, Pn WHERE Pj.Id = Pn.I", 102),
        ("DELETE FROM Pj WHER Id = 1", 102),
        ("DELETE a FROM Pj a TABLESAMPLE (1 PERCENT)", 40000),
        ("DELETE TOP (1) Pj FROM Pj JOIN Pn ON Pj.Id = Pn.I", 40000),
    ] {
        let e = batch(&mut c, sql).await.unwrap_err();
        assert_eq!(number(&e), Some(expected), "{sql}: {e}");
        assert_eq!(int(&batch(&mut c, "SELECT V FROM Pj ORDER BY Id").await.unwrap()[0]), [1, 50, 3, 4], "{sql}");
    }
    for (sql, ids) in [
        ("DELETE a FROM Pj a LEFT JOIN Pn ON a.Id = Pn.I WHERE Pn.I IS NULL AND a.Id = 3", vec![1, 2, 4]),
        ("DELETE Pj FROM (Pj JOIN Pn ON Pj.Id = Pn.I)", vec![1, 4]),
        ("DELETE dbo.Pj FROM Pn JOIN dbo.Pj ON Pj.Id = Pn.I + 2", vec![1]),
        ("DELETE a FROM Pj a CROSS APPLY (SELECT I FROM Pn WHERE Pn.I = a.Id) x", vec![1]),
    ] {
        batch(&mut c, sql).await.unwrap();
        assert_eq!(int(&batch(&mut c, "SELECT Id FROM Pj ORDER BY Id").await.unwrap()[0]), ids, "{sql}");
    }
    // The rows an OPENJSON answers: none for an empty array.
    batch(
        &mut c,
        "CREATE TABLE Po (Id int PRIMARY KEY, J nvarchar(max)); INSERT INTO Po VALUES (1, N'[1, 2]'), (2, N'[]'), (3, N'[3]')",
    )
    .await
    .unwrap();
    batch(&mut c, "DELETE o FROM Po o CROSS APPLY OPENJSON(o.J) j").await.unwrap();
    assert_eq!(int(&batch(&mut c, "SELECT Id FROM Po").await.unwrap()[0]), [2]);
    // By a key of two columns.
    batch(
        &mut c,
        "CREATE TABLE Pl (O int NOT NULL, N int NOT NULL, PRIMARY KEY (O, N)); INSERT INTO Pl VALUES (1, 1), (1, 2), (2, 1), (3, 1); \
         INSERT INTO Pn VALUES (1)",
    )
    .await
    .unwrap();
    for (sql, left) in [
        ("DELETE l FROM Pl l LEFT JOIN Pn ON l.O = Pn.I WHERE Pn.I = 2", vec![11, 12, 31]),
        ("DELETE l FROM Pl l LEFT JOIN Pn ON l.O = Pn.I WHERE Pn.I IS NULL", vec![11, 12]),
        ("DELETE l FROM Pl l LEFT JOIN Pn ON l.O = Pn.I WHERE Pn.I = 1 AND l.N = 2", vec![11]),
    ] {
        batch(&mut c, sql).await.unwrap();
        assert_eq!(int(&batch(&mut c, "SELECT O * 10 + N FROM Pl ORDER BY 1").await.unwrap()[0]), left, "{sql}");
    }
    // An outer join beside a join in parentheses.
    batch(&mut c, "INSERT INTO Pl VALUES (2, 1), (2, 2), (3, 1)").await.unwrap();
    batch(&mut c, "DELETE l FROM (Pl l JOIN Pn ON l.O = Pn.I) LEFT JOIN Pj ON Pj.Id = Pn.I WHERE Pj.Id IS NULL").await.unwrap();
    assert_eq!(int(&batch(&mut c, "SELECT O * 10 + N FROM Pl ORDER BY 1").await.unwrap()[0]), [11, 31]);
}

/// Breaks when a call at the head of an item of an `INSERT … SELECT` without
/// a FROM is stored for the whole item.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_insert_select_without_from_stores_whole_items() {
    let s = start();
    let mut c = connect(&s).await;
    batch(&mut c, "CREATE TABLE Due (Id int PRIMARY KEY, At datetime2, T nvarchar(80))").await.unwrap();
    for sql in [
        "INSERT INTO Due (Id, At) SELECT 1, DATEADD(day, 1, SYSUTCDATETIME())",
        "INSERT INTO Due (Id, At) SELECT 2, DATEADD(day, 1, GETUTCDATE()) WHERE NOT EXISTS (SELECT 1 FROM Due WHERE Id = 2)",
        "INSERT INTO Due (Id, T) SELECT 3, CAST(NEWID() AS nvarchar(36)) + N'abc'",
    ] {
        batch(&mut c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let hours = batch(&mut c, "SELECT DATEDIFF(hour, SYSUTCDATETIME(), At) FROM Due WHERE Id < 3 ORDER BY Id").await.unwrap();
    assert!(int(&hours[0]).iter().all(|h| (23..=24).contains(h)), "{:?}", int(&hours[0]));
    assert_eq!(int(&batch(&mut c, "SELECT LEN(T) FROM Due WHERE Id = 3").await.unwrap()[0]), [39]);
}

/// A write that names a table of another database is refused: it wrote this
/// one's table of that name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_write_stays_in_its_database() {
    let s = start();
    let mut c = connect(&s).await;
    let rows = "CREATE TABLE Od (Id int PRIMARY KEY, V int); INSERT INTO Od VALUES (1, 1), (2, 2)";
    batch(&mut c, rows).await.unwrap();
    batch(&mut c, "CREATE DATABASE [OtherDb]").await.unwrap();
    batch(&mut c, "USE [OtherDb]").await.unwrap();
    batch(&mut c, rows).await.unwrap();
    batch(&mut c, "USE [postgres]").await.unwrap();
    for (sql, expected) in [
        ("UPDATE OtherDb.dbo.Od SET V = 9", 40000),
        ("DELETE FROM [otherdb]..Od", 40000),
        ("INSERT INTO OtherDb.dbo.Od VALUES (3, 3)", 40000),
        ("INSERT INTO Od SELECT Id + 5, V FROM OtherDb.dbo.Od", 40000),
        ("MERGE Od USING OtherDb.dbo.Od AS x ON Od.Id = x.Id WHEN MATCHED THEN DELETE;", 40000),
        ("MERGE OtherDb.dbo.Od AS t USING Od AS x ON t.Id = x.Id + 5 WHEN NOT MATCHED THEN INSERT (Id, V) VALUES (x.Id + 5, 0);", 40000),
        ("UPDATE x SET V = 9 FROM OtherDb.dbo.Od AS x", 40000),
        ("TRUNCATE TABLE OtherDb.dbo.Od", 40000),
        ("DROP TABLE OtherDb.dbo.Od", 40000),
        ("CREATE TABLE OtherDb.dbo.Fresh (Id int)", 40000),
        ("DELETE FROM NoSuchDb.dbo.Od", 208),
        ("DELETE FROM srv.OtherDb.dbo.Od", 7202),
    ] {
        let e = batch(&mut c, sql).await.unwrap_err();
        assert_eq!(number(&e), Some(expected), "{sql}: {e}");
        assert_eq!(int(&batch(&mut c, "SELECT V FROM Od ORDER BY Id").await.unwrap()[0]), [1, 2], "{sql}");
    }
    // Its own database's name, `master` for the default one, and a #table.
    batch(&mut c, "UPDATE postgres.dbo.Od SET V = 5 WHERE Id = 1; UPDATE master..Od SET V = 6 WHERE Id = 2").await.unwrap();
    batch(&mut c, "CREATE TABLE #o (I int); INSERT INTO tempdb..#o VALUES (1); DELETE FROM Od WHERE Id IN (SELECT I FROM tempdb..#o)").await.unwrap();
    assert_eq!(int(&batch(&mut c, "SELECT V FROM Od").await.unwrap()[0]), [6]);
    batch(&mut c, "USE [OtherDb]").await.unwrap();
    batch(&mut c, "UPDATE OTHERDB.dbo.Od SET V = 7 WHERE Id = 1").await.unwrap();
    assert_eq!(int(&batch(&mut c, "SELECT V FROM Od ORDER BY Id").await.unwrap()[0]), [7, 2]);
    // `master` is a database that is there, and a view is no more another's.
    batch(&mut c, "CREATE VIEW Ov AS SELECT V FROM Od").await.unwrap();
    for sql in ["UPDATE master.dbo.Od SET V = 1", "ALTER VIEW postgres.dbo.Ov AS SELECT 1 AS V", "DROP VIEW postgres.dbo.Ov"] {
        let e = batch(&mut c, sql).await.unwrap_err();
        assert_eq!(number(&e), Some(40000), "{sql}: {e}");
        assert_eq!(int(&batch(&mut c, "SELECT V FROM Ov ORDER BY V").await.unwrap()[0]), [2, 7], "{sql}");
    }
}

/// A decimal's or a float's parameter or variable that holds a whole value
/// divides as one, and a fraction is cut where a whole number is made of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_a_number_keeps_its_declared_type_in_a_division() {
    let s = start();
    let mut c = connect(&s).await;
    // Sent as an int or a bigint.
    let whole = |rows: &[tiberius::Row]| -> Vec<i64> {
        rows.iter()
            .map(|r| match r.try_get::<i32, _>(0) {
                Ok(v) => i64::from(v.unwrap()),
                Err(_) => r.get::<i64, _>(0).unwrap(),
            })
            .collect()
    };
    batch(
        &mut c,
        "CREATE TABLE Fr (Id int PRIMARY KEY, N int, B bigint, D decimal(9, 2)); INSERT INTO Fr VALUES (1, 0, 0, 5.40), (2, 0, 0, 5.60)",
    )
    .await
    .unwrap();
    for sql in [
        "SELECT CASE WHEN @P1 / 2 = 2.5 THEN 1 ELSE 0 END",
        "SELECT CASE WHEN ISNULL(@P1, 0) / 2 = 2.5 THEN 1 ELSE 0 END",
        "SELECT COUNT(*) FROM Fr WHERE Id = 1 AND 2.4 < @P1 / 2",
        "SELECT CASE WHEN CAST(@P1 / 2 AS int) = 2 THEN 1 ELSE 0 END",
    ] {
        let r = c.query(sql, &[&5f64]).await.unwrap().into_first_result().await.unwrap();
        assert_eq!(whole(&r), [1], "{sql}");
    }
    for (sql, want) in [
        ("DECLARE @d decimal(9, 2) = 5; SELECT CASE WHEN @d / 2 = 2.5 THEN 1 ELSE 0 END", vec![1]),
        ("DECLARE @f float = 5; UPDATE Fr SET D = @f / 2 WHERE Id = 1; SELECT CASE WHEN D = 2.5 THEN 1 ELSE 0 END FROM Fr WHERE Id = 1", vec![1]),
        ("DECLARE @i int = 2.7; SELECT @i", vec![2]),
        ("DECLARE @i int; SELECT @i = D FROM Fr WHERE Id = 2; SELECT @i", vec![5]),
        ("DECLARE @d decimal(9, 2) = 5; UPDATE Fr SET N = @d / 2; SELECT N FROM Fr ORDER BY Id", vec![2, 2]),
        ("UPDATE Fr SET N = D WHERE Id = 2; SELECT N FROM Fr WHERE Id = 2", vec![5]),
        ("UPDATE Fr SET N += 1.7 WHERE Id = 2; SELECT N FROM Fr WHERE Id = 2", vec![6]),
        ("INSERT INTO Fr (Id, N, D) VALUES (3, 2.7, 2.7), (4, -2.7, 1); SELECT N FROM Fr WHERE Id > 2 ORDER BY Id", vec![2, -2]),
        ("INSERT INTO Fr (Id, N) SELECT Id + 10, D FROM Fr WHERE Id = 2; SELECT N FROM Fr WHERE Id = 12", vec![5]),
        ("SELECT CAST(D AS int) FROM Fr WHERE Id = 2", vec![5]),
        ("SELECT CAST(D AS int), COUNT(*) FROM Fr WHERE Id = 2 GROUP BY CAST(D AS int) ORDER BY 1", vec![5]),
        ("SELECT TRY_CAST(1.5 AS int)", vec![1]),
        // As before: a whole number in, a whole number out.
        ("DECLARE @i int = 5; SELECT @i / 2", vec![2]),
        ("DECLARE @d decimal(9, 2) = 5; SELECT LEN(LEFT('abcdef', @d / 2))", vec![2]),
        ("DECLARE @d decimal(9, 0) = 2; SELECT TOP (@d) Id FROM Fr ORDER BY Id", vec![1, 2]),
    ] {
        let r = batch(&mut c, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(whole(r.last().unwrap()), want, "{sql}");
    }
}

/// A procedure is its maker's to alter and to drop: another login's body ran
/// with the rights of who called it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_procedures_have_an_owner() {
    let s = start_with(true);
    let pg = postgres(&s).await;
    pg.batch_execute("CREATE ROLE maker LOGIN PASSWORD 'pw1234'; CREATE ROLE other LOGIN PASSWORD 'pw1234'; \
         GRANT CREATE ON SCHEMA public TO maker, other").await.unwrap();
    let mut root = connect(&s).await;
    let mut maker = connect_as(&s, "maker", "pw1234", "postgres").await;
    let mut other = connect_as(&s, "other", "pw1234", "postgres").await;
    batch(&mut root, "CREATE PROCEDURE Monthly AS SELECT 1").await.unwrap();
    batch(&mut maker, "CREATE PROCEDURE Mine AS SELECT 2").await.unwrap();
    for sql in [
        "ALTER PROCEDURE Monthly AS SELECT 9",
        "CREATE OR ALTER PROCEDURE Monthly AS SELECT 9",
        "DROP PROCEDURE Monthly",
        "ALTER PROCEDURE Mine AS SELECT 9",
        "DROP PROCEDURE IF EXISTS Mine",
    ] {
        let e = batch(&mut other, sql).await.unwrap_err();
        assert_eq!(number(&e), Some(229), "{sql}: {e}");
    }
    assert_eq!(int(&batch(&mut other, "EXEC Mine").await.unwrap()[0]), [2]);
    batch(&mut maker, "CREATE OR ALTER PROCEDURE Mine AS SELECT 3").await.unwrap();
    batch(&mut maker, "ALTER PROCEDURE Mine AS SELECT 4").await.unwrap();
    assert_eq!(int(&batch(&mut other, "EXEC Mine").await.unwrap()[0]), [4]);
    // Made and altered in one transaction.
    batch(&mut other, "BEGIN TRAN").await.unwrap();
    batch(&mut other, "CREATE PROCEDURE Two AS SELECT 5").await.unwrap();
    batch(&mut other, "ALTER PROCEDURE Two AS SELECT 6").await.unwrap();
    batch(&mut other, "COMMIT").await.unwrap();
    assert!(batch(&mut maker, "DROP PROCEDURE Two").await.is_err());
    batch(&mut other, "DROP PROCEDURE Two").await.unwrap();
    batch(&mut root, "DROP PROCEDURE Mine").await.unwrap();
    // The names of a table are recorded too, whoever's was the first.
    batch(&mut root, "CREATE TABLE Kept (Id int)").await.unwrap();
    batch(&mut maker, "CREATE TABLE Own2 (Id int, Pay int)").await.unwrap();
    batch(&mut maker, "EXEC sp_rename 'Own2', 'Own3'").await.unwrap();
    batch(&mut maker, "DROP TABLE Own3").await.unwrap();
}

/// sp_rdb_record_names writes the names of the login's own tables: another's
/// recorded a DEFAULT's name over a CHECK's, and the owner's DROP CONSTRAINT
/// then dropped the default.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiberius_names_are_recorded_by_the_tables_owner() {
    let s = start_with(true);
    let pg = postgres(&s).await;
    pg.batch_execute(
        "CREATE ROLE maker LOGIN PASSWORD 'pw1234'; CREATE ROLE other LOGIN PASSWORD 'pw1234'; \
         CREATE TABLE q6 (id int, pay int DEFAULT 7, CONSTRAINT ck_q6 CHECK (pay > 0)); ALTER TABLE q6 OWNER TO maker",
    )
    .await
    .unwrap();
    let mut other = connect_as(&s, "other", "pw1234", "postgres").await;
    for script in ["ALTER TABLE q6 ADD CONSTRAINT ck_q6 DEFAULT 5 FOR pay", "EXEC sp_rename ''q6'', ''nowhere''", "CREATE TABLE Q6 (ID int)"] {
        let e = batch(&mut other, &format!("EXEC sp_rdb_record_names N'{script}'")).await.unwrap_err();
        assert_eq!(number(&e), Some(229), "{script}: {e}");
    }
    // Nor of one that is not there yet. (No login here may CREATE in public:
    // the front end's own table is made all the same.)
    batch(&mut other, "EXEC sp_rdb_record_names N'CREATE TABLE Later (PAY int)'").await.unwrap();
    let mut maker = connect_as(&s, "maker", "pw1234", "postgres").await;
    batch(&mut maker, "ALTER TABLE q6 DROP CONSTRAINT ck_q6").await.unwrap();
    batch(&mut maker, "INSERT INTO q6 (id) VALUES (1); INSERT INTO q6 (id, pay) VALUES (2, -1)").await.unwrap();
    assert_eq!(int(&batch(&mut maker, "SELECT pay FROM q6 ORDER BY id").await.unwrap()[0]), [7, -1]);
    // The owner's, through a table's earlier name.
    batch(&mut maker, "EXEC sp_rdb_record_names N'CREATE TABLE Old6 (ID int, Pay int); EXEC sp_rename ''Old6'', ''q6'''").await.unwrap();
    let mut q = maker.simple_query("SELECT * FROM q6").await.unwrap();
    let names: Vec<String> = q.columns().await.unwrap().unwrap_or_default().iter().map(|c| c.name().to_string()).collect();
    assert_eq!(names, ["ID", "Pay"]);
}

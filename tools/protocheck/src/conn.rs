//! One connection to one target, with a single text-level `query` call that
//! every check uses: the answer is rows of optional strings, or the error text.

use anyhow::{Result, bail};
use std::time::Duration;
use tokio_util::compat::{Compat, TokioAsyncReadCompatExt};

/// Where a check sends its statements.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash, PartialOrd, Ord)]
pub enum Target {
    /// RasterizedDB over pgwire.
    RdbPg,
    /// RasterizedDB over its native protocol.
    RdbNative,
    /// RasterizedDB over the MySQL protocol.
    RdbMy,
    /// RasterizedDB over TDS (SQL Server).
    RdbTds,
    /// Real PostgreSQL, the oracle for the pg dialect.
    Pg,
    /// Real MySQL, the oracle for the MySQL dialect.
    My,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Dialect {
    Pg,
    My,
    Ms,
}

impl Target {
    pub fn name(self) -> &'static str {
        match self {
            Target::RdbPg => "rdb-pg",
            Target::RdbNative => "rdb-native",
            Target::RdbMy => "rdb-mysql",
            Target::RdbTds => "rdb-tds",
            Target::Pg => "postgres",
            Target::My => "mysql",
        }
    }
    pub fn parse(s: &str) -> Result<Target> {
        Ok(match s {
            "rdb-pg" | "pg" => Target::RdbPg,
            "rdb-native" | "native" => Target::RdbNative,
            "rdb-mysql" | "mysql" => Target::RdbMy,
            "rdb-tds" | "tds" => Target::RdbTds,
            "postgres" | "oracle-pg" => Target::Pg,
            "oracle-mysql" => Target::My,
            _ => bail!("unknown target {s}"),
        })
    }
    pub fn dialect(self) -> Dialect {
        match self {
            Target::RdbPg | Target::RdbNative | Target::Pg => Dialect::Pg,
            Target::RdbMy | Target::My => Dialect::My,
            Target::RdbTds => Dialect::Ms,
        }
    }
    /// The suffix of this target's own copy of the tables. RasterizedDB's four
    /// front ends share one database, so each writes its own copy; an oracle
    /// uses its twin's suffix so both receive the same text.
    pub fn suffix(self) -> &'static str {
        match self {
            Target::RdbPg | Target::Pg => "pg",
            Target::RdbNative => "nat",
            Target::RdbMy | Target::My => "my",
            Target::RdbTds => "ms",
        }
    }
    pub fn is_rdb(self) -> bool {
        !matches!(self, Target::Pg | Target::My)
    }
}

/// Addresses of everything a check may connect to.
#[derive(Clone, Debug)]
pub struct Endpoints {
    /// Directory holding RasterizedDB's sockets (.s.PGSQL.<port>, rdb.sock, my.sock, tds.sock).
    pub sock_dir: String,
    pub pg_port: u16,
    pub user: String,
    pub password: String,
    /// host:port of a real PostgreSQL (user postgres, trust), if any.
    pub oracle_pg: Option<String>,
    /// host:port of a real MySQL (user root, no password), if any.
    pub oracle_my: Option<String>,
}

pub enum Conn {
    Pg(tokio_postgres::Client, tokio::task::JoinHandle<()>),
    /// The native client opens transactions through its API, not as text.
    Native(rasterizeddb_client::Client, Option<rasterizeddb_client::Transaction>),
    My(sqlx::MySqlConnection),
    Tds(tiberius::Client<Compat<tokio::net::UnixStream>>),
}

pub type Rows = Vec<Vec<Option<String>>>;

/// A statement's outcome as text.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Rows(Rows),
    Error(String),
}

impl Outcome {
    pub fn is_err(&self) -> bool {
        matches!(self, Outcome::Error(_))
    }
}

pub async fn connect(t: Target, e: &Endpoints) -> Result<Conn> {
    let fut = connect_inner(t, e);
    match tokio::time::timeout(Duration::from_secs(20), fut).await {
        Ok(r) => r,
        Err(_) => bail!("{}: connect timed out", t.name()),
    }
}

async fn connect_inner(t: Target, e: &Endpoints) -> Result<Conn> {
    Ok(match t {
        Target::RdbPg => {
            let (c, conn) = tokio_postgres::Config::new()
                .host_path(&e.sock_dir)
                .port(e.pg_port)
                .user(&e.user)
                .password(&e.password)
                .dbname("postgres")
                .connect(tokio_postgres::NoTls)
                .await?;
            let h = tokio::spawn(async move {
                let _ = conn.await;
            });
            Conn::Pg(c, h)
        }
        Target::Pg => {
            let Some(addr) = &e.oracle_pg else { bail!("no --oracle-pg") };
            let (host, port) = addr.rsplit_once(':').unwrap_or((addr, "5432"));
            let (c, conn) = tokio_postgres::Config::new()
                .host(host)
                .port(port.parse()?)
                .user("postgres")
                .password("postgres")
                .dbname("postgres")
                .connect(tokio_postgres::NoTls)
                .await?;
            let h = tokio::spawn(async move {
                let _ = conn.await;
            });
            Conn::Pg(c, h)
        }
        Target::RdbNative => {
            let opts = rasterizeddb_client::Options {
                connections: 1,
                login: rasterizeddb_client::Login::Trust,
                ..Default::default()
            };
            Conn::Native(
                rasterizeddb_client::Client::connect(&format!("unix:{}/rdb.sock", e.sock_dir), opts)
                    .await?,
                None,
            )
        }
        Target::RdbMy => {
            use sqlx::Connection;
            let o = sqlx::mysql::MySqlConnectOptions::new()
                .socket(format!("{}/my.sock", e.sock_dir))
                .username(&e.user)
                .password(&e.password)
                .database("postgres")
                .ssl_mode(sqlx::mysql::MySqlSslMode::Disabled);
            Conn::My(sqlx::MySqlConnection::connect_with(&o).await?)
        }
        Target::My => {
            use sqlx::Connection;
            let Some(addr) = &e.oracle_my else { bail!("no --oracle-my") };
            let (host, port) = addr.rsplit_once(':').unwrap_or((addr, "3306"));
            let o = sqlx::mysql::MySqlConnectOptions::new()
                .host(host)
                .port(port.parse()?)
                .username("root")
                .database("protocheck")
                .ssl_mode(sqlx::mysql::MySqlSslMode::Disabled);
            Conn::My(sqlx::MySqlConnection::connect_with(&o).await?)
        }
        Target::RdbTds => {
            let mut c = tiberius::Config::new();
            c.host("localhost");
            c.authentication(tiberius::AuthMethod::sql_server(&e.user, &e.password));
            c.encryption(tiberius::EncryptionLevel::NotSupported);
            let s = tokio::net::UnixStream::connect(format!("{}/tds.sock", e.sock_dir)).await?;
            Conn::Tds(tiberius::Client::connect(c, s.compat()).await?)
        }
    })
}

pub fn tds_cell(c: &tiberius::ColumnData<'_>) -> Option<String> {
    use tiberius::ColumnData::*;
    match c {
        U8(v) => v.map(|v| v.to_string()),
        I16(v) => v.map(|v| v.to_string()),
        I32(v) => v.map(|v| v.to_string()),
        I64(v) => v.map(|v| v.to_string()),
        F32(v) => v.map(|v| v.to_string()),
        F64(v) => v.map(|v| v.to_string()),
        Bit(v) => v.map(|v| if v { "1".into() } else { "0".into() }),
        String(v) => v.as_ref().map(|v| v.to_string()),
        Guid(v) => v.map(|v| v.to_string()),
        Binary(v) => v
            .as_ref()
            .map(|b| format!("\\x{}", b.iter().map(|b| format!("{b:02x}")).collect::<std::string::String>())),
        // tiberius's Display prints -88.5 as `-88.-500`: formatted here.
        Numeric(v) => v.map(|v| {
            let (val, scale) = (v.value(), v.scale() as u32);
            if scale == 0 {
                return val.to_string();
            }
            let p = 10i128.pow(scale);
            let sign = if val < 0 { "-" } else { "" };
            format!("{sign}{}.{:0width$}", (val / p).abs(), (val % p).abs(), width = scale as usize)
        }),
        other => Some(format!("{other:?}")),
    }
}

impl Conn {
    /// Runs one statement (or, over TDS/MySQL, one batch) and returns every row
    /// of every result as text. Times out after `limit`.
    pub async fn query(&mut self, sql: &str, limit: Duration) -> Outcome {
        match tokio::time::timeout(limit, self.query_inner(sql)).await {
            Ok(Ok(rows)) => Outcome::Rows(rows),
            Ok(Err(e)) => Outcome::Error(format!("{e:#}")),
            Err(_) => Outcome::Error("TIMEOUT".into()),
        }
    }

    async fn query_inner(&mut self, sql: &str) -> Result<Rows> {
        let mut out = Vec::new();
        match self {
            Conn::Pg(c, _) => {
                for m in c.simple_query(sql).await? {
                    if let tokio_postgres::SimpleQueryMessage::Row(r) = m {
                        out.push((0..r.len()).map(|i| r.get(i).map(str::to_string)).collect());
                    }
                }
            }
            Conn::Native(c, tx) => {
                use rasterizeddb_client::Executor;
                let upper = sql.trim().to_ascii_uppercase();
                // `BEGIN ISOLATION LEVEL …` opens the client's transaction
                // at that level (`Client::begin_with`).
                if let Some(level) = upper.strip_prefix("BEGIN ISOLATION LEVEL ") {
                    if tx.is_some() {
                        anyhow::bail!("already in a transaction");
                    }
                    let isolation = match level.trim() {
                        "SERIALIZABLE" => rasterizeddb_client::Isolation::Serializable,
                        "REPEATABLE READ" => rasterizeddb_client::Isolation::RepeatableRead,
                        "READ COMMITTED" => rasterizeddb_client::Isolation::ReadCommitted,
                        other => anyhow::bail!("unknown isolation level {other}"),
                    };
                    let options = rasterizeddb_client::TransactionOptions {
                        isolation: Some(isolation),
                        ..Default::default()
                    };
                    *tx = Some(c.begin_with(options).await?);
                    return Ok(out);
                }
                match upper.as_str() {
                    "BEGIN" => {
                        if tx.is_some() {
                            anyhow::bail!("already in a transaction");
                        }
                        *tx = Some(c.begin().await?);
                        return Ok(out);
                    }
                    "COMMIT" => {
                        match tx.take() {
                            Some(t) => t.commit().await?,
                            None => anyhow::bail!("no transaction"),
                        }
                        return Ok(out);
                    }
                    "ROLLBACK" => {
                        match tx.take() {
                            Some(t) => t.rollback().await?,
                            None => anyhow::bail!("no transaction"),
                        }
                        return Ok(out);
                    }
                    _ => {}
                }
                let rows = match tx {
                    Some(t) => t.run(sql).await?,
                    None => c.run(sql).await?,
                };
                for r in rows.iter() {
                    let vals = r.values()?;
                    out.push(
                        vals.into_iter()
                            .map(|v| if v.is_null() { None } else { Some(v.to_string()) })
                            .collect(),
                    );
                }
            }
            Conn::My(c) => {
                use sqlx::{Decode, Row, ValueRef};
                let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_string())).fetch_all(&mut *c).await?;
                for r in rows {
                    let mut cells = Vec::with_capacity(r.len());
                    for i in 0..r.len() {
                        let v = r.try_get_raw(i)?;
                        if v.is_null() {
                            cells.push(None);
                        } else {
                            let b = <&[u8] as Decode<sqlx::MySql>>::decode(v).map_err(|e| anyhow::anyhow!("{e}"))?;
                            cells.push(Some(String::from_utf8_lossy(b).into_owned()));
                        }
                    }
                    out.push(cells);
                }
            }
            Conn::Tds(c) => {
                let results = c.simple_query(sql).await?.into_results().await?;
                for rs in results {
                    for r in rs {
                        out.push(r.cells().map(|(_, d)| tds_cell(d)).collect());
                    }
                }
            }
        }
        Ok(out)
    }

    /// Whether the connection still answers a trivial statement.
    pub async fn alive(&mut self) -> bool {
        !self.query("SELECT 1", Duration::from_secs(10)).await.is_err()
    }
}

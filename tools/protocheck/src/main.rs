//! protocheck: checks of RasterizedDB across its four front ends.
//!
//!   protocheck diff  [--seed N] [--queries N] [--dml-every N] [--targets a,b] [--out DIR]
//!   protocheck cache [--seed N] [--templates N] [--execs N]  (text vs bound, repeated)
//!   protocheck sql   --targets a,b 'STATEMENT'     (one statement everywhere, «t1» markers allowed)
//!   protocheck chaos [--secs N]                    (connection abuse, then health checks)
//!   protocheck values                              (hard values written by each protocol, read by all)
//!   protocheck race  --mode counter|unique        (lost updates, duplicate keys across protocols)
//!   protocheck bank  [--secs N] [--accounts N]     (transfers over all protocols, invariant + ack log)
//!   protocheck elle  [--secs N] [--keys N] [--isolation serializable|repeatable-read]
//!                                                  (list-append histories checked for G0/G1/G-single/G2)
//!
//! Common: --sock-dir DIR --pg-port N --user U --password P
//!         --oracle-pg HOST:PORT --oracle-my HOST:PORT

mod bank;
mod cache;
mod chaos;
mod conn;
mod crazy;
mod diff;
mod elle;
mod race;
mod sqlgen;
mod values;

use anyhow::{Result, bail};
use conn::{Endpoints, Target};
use std::collections::HashMap;

fn parse_args() -> (String, HashMap<String, String>, Vec<String>) {
    let mut args = std::env::args().skip(1);
    let cmd = args.next().unwrap_or_default();
    let mut flags = HashMap::new();
    let mut rest = Vec::new();
    let v: Vec<String> = args.collect();
    let mut i = 0;
    while i < v.len() {
        if let Some(k) = v[i].strip_prefix("--") {
            flags.insert(k.to_string(), v.get(i + 1).cloned().unwrap_or_default());
            i += 2;
        } else {
            rest.push(v[i].clone());
            i += 1;
        }
    }
    (cmd, flags, rest)
}

fn targets(f: &HashMap<String, String>, default: &str) -> Result<Vec<Target>> {
    f.get("targets").map(String::as_str).unwrap_or(default).split(',').filter(|s| !s.is_empty()).map(Target::parse).collect()
}

#[tokio::main]
async fn main() -> Result<()> {
    let (cmd, f, rest) = parse_args();
    let get = |k: &str, d: &str| f.get(k).cloned().unwrap_or_else(|| d.to_string());
    let ep = Endpoints {
        sock_dir: get("sock-dir", "/var/tmp/pck"),
        pg_port: get("pg-port", "55470").parse()?,
        user: get("user", "rasterized"),
        password: get("password", "Check#2026"),
        oracle_pg: f.get("oracle-pg").cloned(),
        oracle_my: f.get("oracle-my").cloned(),
    };
    match cmd.as_str() {
        "diff" => {
            let mut def = "rdb-pg,rdb-native,rdb-mysql,rdb-tds".to_string();
            if ep.oracle_pg.is_some() {
                def.push_str(",postgres");
            }
            if ep.oracle_my.is_some() {
                def.push_str(",oracle-mysql");
            }
            diff::run(
                diff::Opts {
                    seed: get("seed", "1").parse()?,
                    queries: get("queries", "500").parse()?,
                    dml_every: get("dml-every", "10").parse()?,
                    targets: targets(&f, &def)?,
                    out: get("out", "protocheck-out"),
                    crazy_pct: get("crazy", "0").parse()?,
                },
                ep,
            )
            .await
        }
        "cache" => {
            let mut def = "rdb-pg,rdb-native,rdb-mysql,rdb-tds".to_string();
            if ep.oracle_pg.is_some() {
                def.push_str(",postgres");
            }
            if ep.oracle_my.is_some() {
                def.push_str(",oracle-mysql");
            }
            let ts = targets(&f, &def)?;
            cache::run(get("seed", "1").parse()?, get("templates", "200").parse()?, get("execs", "8").parse()?, ts, ep, get("out", "protocheck-out")).await
        }
        "sql" => {
            let ts = targets(&f, "rdb-pg,rdb-native,rdb-mysql,rdb-tds")?;
            let mut s = diff::Session::open(&ts, &ep).await?;
            for text in rest {
                let st = sqlgen::Stmt { head: String::new(), body: text, limit: None, ordered: false, kind: "adhoc" };
                for (t, sql, o) in s.run_all(&st).await {
                    println!("{:<11} {sql}\n    -> {o:?}", t.name());
                }
            }
            Ok(())
        }
        "chaos" => chaos::run(&ep, get("secs", "60").parse()?, targets(&f, "rdb-pg,rdb-native,rdb-mysql,rdb-tds")?).await,
        "bank" => {
            bank::run(
                &ep,
                bank::Opts {
                    secs: get("secs", "60").parse()?,
                    accounts: get("accounts", "50").parse()?,
                    workers: get("workers", "4").parse()?,
                    targets: targets(&f, "rdb-pg,rdb-native,rdb-mysql,rdb-tds")?,
                    acklog: get("acklog", "bank-acks.txt"),
                    mode: get("mode", "run"),
                },
            )
            .await
        }
        "elle" => {
            elle::run(
                &ep,
                elle::Opts {
                    secs: get("secs", "30").parse()?,
                    keys: get("keys", "8").parse()?,
                    workers: get("workers", "3").parse()?,
                    targets: targets(&f, "rdb-pg,rdb-native,rdb-mysql,rdb-tds")?,
                    serializable: get("isolation", "serializable").eq_ignore_ascii_case("serializable"),
                },
            )
            .await
        }
        "values" => values::run(&ep, targets(&f, "rdb-pg,rdb-native,rdb-mysql,rdb-tds")?).await,
        "race" => race::run(&ep, &get("mode", "counter"), get("secs", "30").parse()?, get("workers", "3").parse()?, targets(&f, "rdb-pg,rdb-native,rdb-mysql,rdb-tds")?).await,
        _ => bail!("usage: protocheck diff|sql|chaos|bank|elle …"),
    }
}

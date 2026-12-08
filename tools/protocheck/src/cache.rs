//! Prepared-statement and learned-template check.
//!
//! A query template with integer slots runs several times with changing (and
//! sometimes repeated) values, each time as literal text and as bound
//! parameters, over every protocol and every oracle. The server caches parsed
//! and "learned" statement shapes per text and per prepared statement; a stale
//! or over-general cache answers a later execution with an earlier one's plan.

use crate::conn::{Conn, Dialect, Endpoints, Outcome, Rows, Target, connect};
use crate::diff::norm_cell;
use crate::sqlgen::{Gen, Stmt};
use anyhow::Result;
use futures_util::future::join_all;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::time::Duration;

/// Text of `«pN»` markers replaced: by literals, or by the dialect's
/// placeholders in textual order (returning the values in that order).
fn bind(sql: &str, vals: &[i64], d: Option<Dialect>) -> (String, Vec<i64>) {
    let mut out = String::new();
    let mut order = Vec::new();
    let mut rest = sql;
    while let Some(i) = rest.find("«p") {
        out.push_str(&rest[..i]);
        let after = &rest[i + "«p".len()..];
        let end = after.find('»').unwrap();
        let n: usize = after[..end].parse().unwrap();
        let v = vals[n - 1];
        rest = &after[end + '»'.len_utf8()..];
        match d {
            None => {
                if v < 0 { let _ = write!(out, "({v})"); } else { let _ = write!(out, "{v}"); }
            }
            Some(d) => {
                order.push(v);
                let k = order.len();
                match d {
                    Dialect::Pg => { let _ = write!(out, "${k}"); }
                    Dialect::My => out.push('?'),
                    Dialect::Ms => { let _ = write!(out, "@P{k}"); }
                }
            }
        }
    }
    out.push_str(rest);
    (out, order)
}

/// Any pg value as text, from the binary format.
struct AnyText(Option<String>);

impl<'a> tokio_postgres::types::FromSql<'a> for AnyText {
    fn from_sql(ty: &tokio_postgres::types::Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        use tokio_postgres::types::Type;
        // A width that is not the type's is a server bug: shown, not decoded.
        let be = |n: usize| -> String {
            if raw.len() != n {
                return format!("<BAD {} of {} bytes>", ty.name(), raw.len());
            }
            let mut v: i64 = if raw[0] & 0x80 != 0 { -1 } else { 0 };
            for b in raw {
                v = (v << 8) | *b as i64;
            }
            v.to_string()
        };
        Ok(AnyText(Some(match *ty {
            Type::INT2 => be(2),
            Type::INT4 => be(4),
            Type::INT8 => be(8),
            Type::BOOL => if raw[0] != 0 { "t".into() } else { "f".into() },
            Type::FLOAT8 if raw.len() == 8 => f64::from_be_bytes(raw[..8].try_into()?).to_string(),
            Type::FLOAT4 if raw.len() == 4 => f32::from_be_bytes(raw[..4].try_into()?).to_string(),
            Type::NUMERIC => numeric_text(raw),
            Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => String::from_utf8_lossy(raw).into_owned(),
            _ => format!("<{}:{}>", ty.name(), raw.iter().map(|b| format!("{b:02x}")).collect::<String>()),
        })))
    }
    fn from_sql_null(_: &tokio_postgres::types::Type) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(AnyText(None))
    }
    fn accepts(_: &tokio_postgres::types::Type) -> bool {
        true
    }
}

fn numeric_text(raw: &[u8]) -> String {
    let rd = |i: usize| i16::from_be_bytes([raw[i], raw[i + 1]]);
    let (ndigits, weight, sign, dscale) = (rd(0) as i64, rd(2) as i64, rd(4) as u16, rd(6) as i64);
    if sign == 0xC000 {
        return "NaN".into();
    }
    let digit = |i: i64| -> i64 { if i < 0 || i >= ndigits { 0 } else { rd(8 + 2 * i as usize) as i64 } };
    let mut s = String::new();
    if sign == 0x4000 {
        s.push('-');
    }
    if weight < 0 {
        s.push('0');
    } else {
        for i in 0..=weight {
            if i == 0 { let _ = write!(s, "{}", digit(i)); } else { let _ = write!(s, "{:04}", digit(i)); }
        }
    }
    if dscale > 0 {
        let mut f = String::new();
        let mut j = 1;
        while (f.len() as i64) < dscale {
            let _ = write!(f, "{:04}", digit(weight + j));
            j += 1;
        }
        f.truncate(dscale as usize);
        s.push('.');
        s.push_str(&f);
    }
    s
}

fn tds_rows(results: Vec<Vec<tiberius::Row>>) -> Rows {
    let mut out = Vec::new();
    for rs in results {
        for r in rs {
            out.push(r.cells().map(|(_, d)| crate::conn::tds_cell(d)).collect());
        }
    }
    out
}

/// Runs `sql` with bound values; a pg statement is prepared once per text.
async fn run_bound(c: &mut Conn, sql: &str, vals: &[i64], pg_cache: &mut HashMap<String, tokio_postgres::Statement>) -> Outcome {
    let fut = async {
        let mut out: Rows = Vec::new();
        match c {
            Conn::Pg(cl, _) => {
                let st = match pg_cache.get(sql) {
                    Some(s) => s.clone(),
                    None => {
                        let types = vec![tokio_postgres::types::Type::INT8; vals.len()];
                        let s = cl.prepare_typed(sql, &types).await?;
                        pg_cache.insert(sql.to_string(), s.clone());
                        s
                    }
                };
                let ps: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vals.iter().map(|v| v as _).collect();
                for r in cl.query(&st, &ps).await? {
                    out.push((0..r.len()).map(|i| r.get::<_, AnyText>(i).0).collect());
                }
            }
            Conn::Native(cl, _) => {
                let ps: Vec<&dyn rasterizeddb_client::ToSql> = vals.iter().map(|v| v as _).collect();
                let rows = cl.query_with(sql, &ps).await?;
                for r in rows.iter() {
                    out.push(r.values()?.into_iter().map(|v| if v.is_null() { None } else { Some(v.to_string()) }).collect());
                }
            }
            Conn::My(cl) => {
                use sqlx::{Decode, Row, TypeInfo, ValueRef};
                let mut q = sqlx::query(sqlx::AssertSqlSafe(sql.to_string()));
                for v in vals {
                    q = q.bind(*v);
                }
                for r in q.fetch_all(&mut *cl).await? {
                    let mut cells = Vec::new();
                    for i in 0..r.len() {
                        let v = r.try_get_raw(i)?;
                        if v.is_null() {
                            cells.push(None);
                            continue;
                        }
                        let name = v.type_info().name().to_string();
                        let e = |e: Box<dyn std::error::Error + Send + Sync>| anyhow::anyhow!("{e}");
                        cells.push(Some(if name.contains("INT") {
                            <i64 as Decode<sqlx::MySql>>::decode(v).map_err(e)?.to_string()
                        } else if name.contains("DOUBLE") || name.contains("FLOAT") {
                            <f64 as Decode<sqlx::MySql>>::decode(v).map_err(e)?.to_string()
                        } else {
                            String::from_utf8_lossy(<&[u8] as Decode<sqlx::MySql>>::decode(v).map_err(e)?).into_owned()
                        }));
                    }
                    out.push(cells);
                }
            }
            Conn::Tds(cl) => {
                let ps: Vec<&dyn tiberius::ToSql> = vals.iter().map(|v| v as _).collect();
                out = tds_rows(cl.query(sql, &ps).await?.into_results().await?);
            }
        }
        anyhow::Ok(out)
    };
    match tokio::time::timeout(Duration::from_secs(60), fut).await {
        Ok(Ok(r)) => Outcome::Rows(r),
        Ok(Err(e)) => Outcome::Error(format!("{e:#}")),
        Err(_) => Outcome::Error("TIMEOUT".into()),
    }
}

fn canon(o: &Outcome, ordered: bool) -> String {
    match o {
        Outcome::Error(_) => "ERROR".into(),
        Outcome::Rows(rows) => {
            let mut lines: Vec<String> = rows.iter().map(|r| r.iter().map(norm_cell).collect::<Vec<_>>().join(" | ")).collect();
            if !ordered {
                lines.sort();
            }
            lines.join("\n")
        }
    }
}

pub async fn run(seed: u64, templates: u64, execs: u64, targets: Vec<Target>, ep: Endpoints, out: String) -> Result<()> {
    std::fs::create_dir_all(&out)?;
    let mut conns: Vec<(Target, Conn, HashMap<String, tokio_postgres::Statement>)> = Vec::new();
    for &t in &targets {
        conns.push((t, connect(t, &ep).await?, HashMap::new()));
    }
    let mut g = Gen::new(seed);
    for st in g.setup() {
        for (t, c, _) in conns.iter_mut() {
            c.query(&st.render(t.dialect(), t.suffix()), Duration::from_secs(60)).await;
        }
    }
    let mut log = String::new();
    let mut trace = String::new();
    let (mut wrong, mut splits, mut runs) = (0u64, 0u64, 0u64);
    for n in 0..templates {
        g.params = Some(Vec::new());
        let st: Stmt = g.query();
        let first = g.params.take().unwrap();
        if first.is_empty() {
            continue;
        }
        let mut history: Vec<Vec<i64>> = vec![first.clone()];
        for e in 0..execs {
            let vals: Vec<i64> = if e == 0 {
                first.clone()
            } else if g.rng.chance(25) {
                g.rng.pick(&history).clone()
            } else {
                first.iter().map(|_| if g.rng.chance(80) { g.rng.range(-9, 9) } else { g.rng.range(10, 999) }).collect()
            };
            history.push(vals.clone());
            let futs = conns.iter_mut().map(|(t, c, cache)| {
                let marked = st.render(t.dialect(), t.suffix());
                let (text, _) = bind(&marked, &vals, None);
                let (psql, order) = bind(&marked, &vals, Some(t.dialect()));
                let t = *t;
                async move {
                    let a = c.query(&text, Duration::from_secs(60)).await;
                    let b = run_bound(c, &psql, &order, cache).await;
                    vec![(format!("{}/text", t.name()), text, a), (format!("{}/bound", t.name()), psql, b)]
                }
            });
            let res: Vec<(String, String, Outcome)> = join_all(futs).await.into_iter().flatten().collect();
            runs += 1;
            // `PCK_TRACE=1`: every execution, not just the splits, to find
            // where a connection first went wrong.
            if std::env::var_os("PCK_TRACE").is_some() {
                let _ = writeln!(trace, "== template {n} exec {e} values {vals:?}");
                for (name, sql, o) in &res {
                    let c = canon(o, st.ordered);
                    let _ = writeln!(trace, "  {name:<20} {sql}\n      -> {}", c.lines().take(3).collect::<Vec<_>>().join(" ; "));
                }
            }
            let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for (name, _, o) in &res {
                groups.entry(canon(o, st.ordered)).or_default().push(name.clone());
            }
            if groups.len() > 1 {
                let kind = if crate::diff::answers_disagree(&groups) { wrong += 1; "WRONG" } else { splits += 1; "ERROR-SPLIT" };
                let _ = writeln!(log, "== template {n} exec {e} {kind} [{}] values {vals:?} (history {:?})", st.kind, &history[..history.len() - 1]);
                for (name, sql, o) in &res {
                    let shown = match o {
                        Outcome::Error(x) => format!("ERROR: {}", x.lines().next().unwrap_or("").chars().take(240).collect::<String>()),
                        Outcome::Rows(r) => {
                            let c = canon(o, st.ordered);
                            format!("{} rows: {}", r.len(), c.lines().take(6).collect::<Vec<_>>().join(" ; "))
                        }
                    };
                    let _ = writeln!(log, "  {name:<20} {sql}\n      -> {shown}");
                }
                let _ = writeln!(log, "  groups: {}", groups.values().map(|v| v.join("+")).collect::<Vec<_>>().join("  /  "));
            }
        }
        if n % 20 == 19 {
            std::fs::write(format!("{out}/cache-report.txt"), &log)?;
        }
    }
    let summary = format!("cache seed {seed}: {runs} executions, wrong {wrong}, error-split {splits}\n");
    log.insert_str(0, &summary);
    std::fs::write(format!("{out}/cache-report.txt"), &log)?;
    if !trace.is_empty() {
        std::fs::write(format!("{out}/cache-trace.txt"), &trace)?;
    }
    print!("{summary}");
    Ok(())
}

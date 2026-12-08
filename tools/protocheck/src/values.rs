//! Value round trips: each protocol writes a row of hard values in its own
//! literal syntax, and every protocol reads every row back. A value that comes
//! back different from what was written, through any pair of protocols, is a
//! corruption a single-protocol test never sees.

use crate::conn::{Dialect, Endpoints, Outcome, Target, connect};
use crate::diff::norm_cell;
use anyhow::{Result, bail};
use std::time::Duration;

fn texts() -> Vec<String> {
    let mut v: Vec<String> = [
        "plain",
        "",
        " leading and trailing ",
        "it's",
        "''",
        "back\\slash",
        "\\\\double",
        "percent % under _ score",
        "tab\there",
        "new\nline",
        "crlf\r\nline",
        "ümlaut éàç",
        "日本語テキスト",
        "emoji 😀🎉 and 𝄞",
        "zero width\u{200b}joiner",
        "right-to-left עברית",
        "semicolon; DROP TABLE x; --",
        "/* not a comment */",
        "$1 ? @P1 :name",
        "\"double quotes\"",
        "`backticks`",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    v.push("x".repeat(70_000));
    v.push("Ж".repeat(300_000)); // 600 kB of 2-byte characters
    v.push((0..200_000).map(|i| char::from(b'a' + (i % 26) as u8)).collect());
    v
}

fn quote(s: &str, d: Dialect) -> String {
    let body = s.replace('\'', "''");
    match d {
        // MySQL reads backslash escapes in literals unless NO_BACKSLASH_ESCAPES.
        Dialect::My => format!("'{}'", body.replace('\\', "\\\\")),
        Dialect::Ms => format!("N'{body}'"),
        Dialect::Pg => format!("'{body}'"),
    }
}

const INTS: &[i64] = &[0, 1, -1, i64::MAX, i64::MIN + 1, 2147483647, -2147483648, 4294967296];
const DECS: &[&str] = &["0", "1.5", "-1.5", "99999999999999.9999", "-99999999999999.9999", "0.0001", "-0.0001", "12345678.9"];

pub async fn run(ep: &Endpoints, targets: Vec<Target>) -> Result<()> {
    let mut setup = connect(Target::RdbPg, ep).await?;
    for s in [
        "DROP TABLE IF EXISTS vals",
        "CREATE TABLE vals (id INT NOT NULL PRIMARY KEY, t TEXT, b BIGINT, d DECIMAL(18,4))",
    ] {
        setup.query(s, Duration::from_secs(30)).await;
    }
    let texts = texts();
    let mut expected: Vec<(i64, String, i64, String)> = Vec::new();
    let mut failures = Vec::new();
    let mut id = 0i64;
    for &t in &targets {
        let mut c = connect(t, ep).await?;
        for (i, text) in texts.iter().enumerate() {
            id += 1;
            let b = INTS[i % INTS.len()];
            let d = DECS[i % DECS.len()];
            let sql = format!("INSERT INTO vals (id, t, b, d) VALUES ({id}, {}, {b}, {d})", quote(text, t.dialect()));
            match c.query(&sql, Duration::from_secs(60)).await {
                Outcome::Rows(_) => expected.push((id, text.clone(), b, d.to_string())),
                Outcome::Error(e) => failures.push(format!(
                    "{} could not write value #{i} ({} chars): {}",
                    t.name(),
                    text.chars().count(),
                    e.lines().next().unwrap_or("").chars().take(200).collect::<String>()
                )),
            }
        }
    }
    for &t in &targets {
        let mut c = connect(t, ep).await?;
        for (id, text, b, d) in &expected {
            let o = c.query(&format!("SELECT t, b, d FROM vals WHERE id = {id}"), Duration::from_secs(60)).await;
            let got = match &o {
                Outcome::Rows(r) if r.len() == 1 => r[0].clone(),
                other => {
                    failures.push(format!("{} reading row {id}: {:?}", t.name(), other_short(other)));
                    continue;
                }
            };
            let want_d = norm_cell(&Some(d.clone()));
            let got_d = norm_cell(&got[2]);
            if got[0].as_deref() != Some(text.as_str()) {
                let g = got[0].clone().unwrap_or_else(|| "<NULL>".into());
                let at = g.chars().zip(text.chars()).position(|(a, b)| a != b);
                failures.push(format!(
                    "{} read row {id} text wrong: {} chars vs {} written, first difference at {at:?}: {:?}",
                    t.name(),
                    g.chars().count(),
                    text.chars().count(),
                    g.chars().take(60).collect::<String>()
                ));
            }
            if got[1].as_deref() != Some(b.to_string().as_str()) {
                failures.push(format!("{} read row {id} bigint {:?}, wrote {b}", t.name(), got[1]));
            }
            if got_d != want_d {
                failures.push(format!("{} read row {id} decimal {got_d}, wrote {want_d}", t.name()));
            }
        }
    }
    println!("values: {} rows written, read through {} protocols, {} problem(s)", expected.len(), targets.len(), failures.len());
    for f in &failures {
        println!("  FAIL {f}");
    }
    if !failures.is_empty() {
        bail!("value round trips failed");
    }
    Ok(())
}

fn other_short(o: &Outcome) -> String {
    match o {
        Outcome::Error(e) => e.lines().next().unwrap_or("").chars().take(200).collect(),
        Outcome::Rows(r) => format!("{} rows", r.len()),
    }
}

//! A device's event spool: rows collected in a column-only table and drained
//! to `.crdb` files, with the process's memory printed as it goes.
//!
//! `cargo run --release --example spool -- ./spool-data 20 2000 8192`
//! (cycles, rows a cycle, rows a row group). Each cycle inserts its rows in
//! batches of 500, then drains the table into a file. The figures are this
//! process's resident memory (`VmRSS`), read from `/proc/self/status`.

use rasterizeddb_client::crdb::Export;
use rasterizeddb_embedded::Builder;

/// A wide table, as an event table is: most columns empty in any one row.
const TEXTS: usize = 60;
const NUMBERS: usize = 60;
const OTHERS: usize = 40;

fn field_mb(name: &str) -> f64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let kb = status
        .lines()
        .find_map(|l| l.strip_prefix(name))
        .and_then(|l| l.split_whitespace().next()?.parse::<f64>().ok())
        .unwrap_or(0.0);
    kb / 1024.0
}

/// Resident memory: all of it, as the system counts it.
fn rss_mb() -> f64 {
    field_mb("VmRSS:")
}

/// The part of it that is the process's own (not pages of mapped files,
/// which the system takes back when it needs them).
fn own_mb() -> f64 {
    field_mb("RssAnon:")
}

fn dir_mb(dir: &str) -> f64 {
    fn walk(path: &std::path::Path) -> u64 {
        std::fs::read_dir(path).map_or(0, |entries| {
            entries.flatten().map(|e| if e.path().is_dir() { walk(&e.path()) } else { e.metadata().map_or(0, |m| m.len()) }).sum()
        })
    }
    walk(std::path::Path::new(dir)) as f64 / (1 << 20) as f64
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let dir = args.next().unwrap_or_else(|| "./spool-data".to_string());
    let cycles: u64 = args.next().and_then(|a| a.parse().ok()).unwrap_or(20);
    let per_cycle: u64 = args.next().and_then(|a| a.parse().ok()).unwrap_or(2000);
    let group_rows: u64 = args.next().and_then(|a| a.parse().ok()).unwrap_or(8192);
    println!("start: {:.1} MiB", rss_mb());

    let mut builder = Builder::open(&dir).low_memory().worker_threads(2).query_threads(2).wal_checkpoint_bytes(16 << 20).config("analytics.row_group_rows", group_rows.to_string());
    if cfg!(not(unix)) {
        builder = builder.password("spool", "change-me");
    }
    let db = builder.start().await?;
    let client = db.connect().await?;
    println!("engine started: {:.1} MiB", rss_mb());

    let mut columns = vec!["seq BIGINT NOT NULL".to_string(), "ts TIMESTAMPTZ NOT NULL".to_string(), "class SMALLINT NOT NULL".to_string(), "device UUID NOT NULL".to_string()];
    columns.extend((0..TEXTS).map(|i| format!("t{i} TEXT")));
    columns.extend((0..NUMBERS).map(|i| format!("n{i} BIGINT")));
    columns.extend((0..OTHERS).map(|i| match i % 4 {
        0 => format!("o{i} BOOLEAN"),
        1 => format!("o{i} DOUBLE PRECISION"),
        2 => format!("o{i} INET"),
        _ => format!("o{i} INTEGER"),
    }));
    client.simple_query("DROP TABLE IF EXISTS spool").await?;
    client.simple_query(&format!("CREATE TABLE spool ({}) USING column_only", columns.join(", "))).await?;
    println!("table of {} columns made: {:.1} MiB", columns.len(), rss_mb());

    let (mut peak, mut bytes, mut rows) = (0f64, 0u64, 0u64);
    let mut seq = 0u64;
    for cycle in 0..cycles {
        let mut left = per_cycle;
        while left > 0 {
            let n = left.min(500);
            // A batch is of one class of event, which fills a handful of
            // the columns and leaves the rest empty.
            let class = (seq / 500) % 12;
            let t = class as usize * 5 % TEXTS;
            let nn = class as usize * 5 % NUMBERS;
            let list = format!("t{t}, t{}, n{nn}, n{}, o0, o2", (t + 1) % TEXTS, (nn + 1) % NUMBERS);
            let mut values = Vec::with_capacity(n as usize);
            for _ in 0..n {
                seq += 1;
                values.push(format!(
                    "({seq}, TIMESTAMPTZ '2026-01-01 00:00:00+00' + INTERVAL '{seq} seconds', {class}, '00000000-0000-4000-8000-0000000000{:02x}', \
                     'process {} started by user{}', '/usr/bin/tool{}', {}, {}, {}, '10.0.{}.{}')",
                    seq % 7,
                    seq % 40,
                    seq % 9,
                    seq % 25,
                    seq * 31 % 100_000,
                    seq % 65_536,
                    seq % 2 == 0,
                    seq % 200,
                    seq % 250,
                ));
            }
            let sql = format!("INSERT INTO spool (seq, ts, class, device, {list}) VALUES {}", values.join(", "));
            client.simple_query(&sql).await?;
            left -= n;
        }
        let filled = rss_mb();
        let path = format!("{dir}/drain-{cycle:04}.crdb");
        let written = client.export_crdb("spool", &path, &Export::new().drain(true).replace(true).meta(format!("cycle {cycle}").into_bytes())).await?;
        let drained = rss_mb();
        peak = peak.max(filled).max(drained);
        bytes += written.bytes;
        rows += written.rows;
        std::fs::remove_file(&path)?;
        println!(
            "cycle {cycle:3}: {} rows -> {} bytes; {filled:.1} MiB filled, {drained:.1} MiB drained ({:.1} MiB its own); {:.1} MiB on disk",
            written.rows,
            written.bytes,
            own_mb(),
            dir_mb(&dir)
        );
    }
    println!("{rows} rows in {bytes} bytes of files ({:.1} bytes a row); peak {peak:.1} MiB", bytes as f64 / rows.max(1) as f64);
    drop(client);
    db.shutdown().await?;
    Ok(())
}

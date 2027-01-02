//! Rows out of a table into a `.crdb` file, and back into another.
//!
//! `RDB_ADDR=unix:/tmp/rdb.sock cargo run --example crdb -- /tmp/events.crdb`

use rasterizeddb_client::crdb::{self, Export, Import};
use rasterizeddb_client::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    let addr = std::env::var("RDB_ADDR").unwrap_or_else(|_| "unix:/run/rdb/rdb.sock".into());
    let path = std::env::args().nth(1).unwrap_or_else(|| "events.crdb".into());
    let client = Client::connect(&addr, Options::default()).await?;

    client.run("DROP TABLE IF EXISTS crdb_events").await?;
    client.run("DROP TABLE IF EXISTS crdb_archive").await?;
    client
        .run("CREATE TABLE crdb_events (id BIGINT NOT NULL, at TIMESTAMPTZ NOT NULL, kind TEXT, amount NUMERIC(12,2)) USING column_only")
        .await?;
    client
        .run(
            "INSERT INTO crdb_events SELECT i, TIMESTAMPTZ '2026-01-01 00:00:00+00' + (i || ' seconds')::interval, \
             'k' || (i % 5), (i % 1000) / 100.0 FROM generate_series(1, 200000) i",
        )
        .await?;

    // Every row into the file, and out of the table once the file is safe.
    // `replace`, for these are made-up rows: a drain does not replace a file
    // otherwise, which may be the only copy of what it holds.
    let written = client
        .export_crdb("crdb_events", &path, &Export::new().drain(true).replace(true).meta(b"batch 1".to_vec()))
        .await?;
    println!("exported {} rows in {} bytes", written.rows, written.bytes);
    let left: i64 = client.fetch_scalar("SELECT count(*) FROM crdb_events", params![]).await?;
    println!("left in the table: {left}");

    // What the file says it is, and that it is whole.
    let info = crdb::info(&path)?;
    println!("file of {:?}: {} rows, {} columns, meta {:?}", info.table, info.rows, info.columns.len(), String::from_utf8_lossy(&info.meta));
    assert_eq!(crdb::verify(&path)?, written.sha256);
    assert_eq!(info.file_id, written.file_id);

    // Into a table with a column the file does not have, each row marked
    // with where it came from; a second import of the same file takes
    // nothing.
    client
        .run(
            "CREATE TABLE crdb_archive (id BIGINT NOT NULL, at TIMESTAMPTZ NOT NULL, kind TEXT, amount NUMERIC(12,2), \
             source TEXT, tenant_id BIGINT, taken_at TIMESTAMPTZ) USING column_only",
        )
        .await?;
    let options = Import::new().once(true).set("source", &"batch 1")?.set("tenant_id", &7i64)?.set_now("taken_at")?;
    let taken = client.import_crdb("crdb_archive", &path, &options).await?;
    println!("imported {} rows", taken.rows);
    let again = client.import_crdb("crdb_archive", &path, &options).await?;
    println!("imported again: {} rows, repeat = {}", again.rows, again.repeat);

    let (rows, total, sources, tenants): (i64, i64, i64, i64) = client
        .fetch_one("SELECT count(*), sum(id), count(DISTINCT source), min(tenant_id) FROM crdb_archive", params![])
        .await?;
    println!("archive: {rows} rows, sum of ids {total}, {sources} source(s), tenant {tenants}");
    assert_eq!((written.rows, left, taken.rows, again.rows, again.repeat), (200_000, 0, 200_000, 0, true));
    assert_eq!((rows, total, sources, tenants), (200_000, 200_000i64 * 200_001 / 2, 1, 7));
    Ok(())
}

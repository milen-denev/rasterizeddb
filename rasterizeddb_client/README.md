# rasterizeddb_client

A client SDK and ORM for [RasterizedDB](https://github.com/milen-denev/rasterizeddb)'s
native protocol, without compiling the engine.

- **SQL**: `$n` parameters rendered safely, typed rows (`fetch_all::<(i64, String)>`),
  every common PostgreSQL type including UUIDs, timestamps, intervals, exact
  decimals, JSON, arrays and pgvector's `vector` (`Vector`).
- **Transactions**: isolation levels up to serializable (SSI, with a
  retrying closure), savepoints, deferred foreign keys.
- **Administration**: S3 and directory stores, table placement, indexes
  (B-tree, hash, GIN, trigram, HNSW for vectors), partitions, roles,
  backups, data verification (`verify_database`, `verify_backup`), change
  data capture (publications and logical slots) and configuration as typed
  calls.
- **ORM**: `#[derive(Model)]`, a typed query builder, inserts and upserts
  that return what was stored, relations loaded without N+1, aggregates,
  keyset pages and streams, optimistic locking, server timestamps, soft
  delete, hooks, partitioned tables, a read-through cache and atomic bulk
  updates, on a client or inside a transaction.
- **Search**: a field marked `#[rdb(search)]` is a `search_text` column;
  `Product::query().search(Search::text("dark knigth").on(Product::title))`
  finds rows as a search box does (typos forgiven, the last word completed,
  best first), and `#[rdb(search = "semantic")]` also finds them by meaning.
- **Migrations**: steps, baselines and rollbacks, with tables kept in sync
  with their structs. They can run when the client connects (`auto_migrate`).
- **Key/value**: the server's Redis-compatible cache, typed, with closure
  queries and models stored as hashes.
- **Sharding**: a `shard::Router` over several servers, the ORM routed by
  `#[rdb(shard_by = "…")]`, fan-out reads merged in order, and the
  `rdb-shard` tool for identity rows and offline tenant moves
  ([docs/sharding-client.md](../docs/sharding-client.md)).

```rust
use rasterizeddb_client::prelude::*;

#[derive(Model, Debug)]
struct Note {
    #[rdb(primary_key, serial)]
    id: i64,
    body: String,
    pinned: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let client = Client::connect("unix:/run/rdb/rdb.sock", Options::default()).await?;
    client.create_table::<Note>().await?;

    let note = client.insert(&Note { id: 0, body: "hello".into(), pinned: true }).await?;
    let pinned = Note::query().filter(Note::pinned.eq(true)).all(&client).await?;

    let hits = client.kv().map::<String, i64>("hits");
    hits.incr_by(&"/".to_string(), 1).await?;
    Ok(())
}
```

The [documentation](https://docs.rs/rasterizeddb_client) has a guide chapter
for each layer. [`examples/`](examples) holds runnable programs:
`RDB_ADDR=unix:/path/to/rdb.sock cargo run --example orm`.

| feature | default | adds |
|---|---|---|
| `derive` | yes | `#[derive(Model)]`, `#[derive(FromRow)]`, `#[derive(SqlEnum)]` |
| `sharding` | yes | `shard::Router`, `ShardedModelExt`, the `rdb-shard` binary; dormant until a router is built |
| `chrono` | | `chrono` date and time types |
| `uuid` | | `uuid::Uuid` |
| `serde_json` | | `serde_json::Value`, `#[rdb(json)]` fields, JSON cache values |

## Testing

`cargo test` runs the unit tests and every documentation example (the
examples use `#[derive(Model)]`, so they need the default features). The
integration tests in `tests/` run against a real server when
`RDB_SERVER_BIN` names a server binary; without it they say so and pass.

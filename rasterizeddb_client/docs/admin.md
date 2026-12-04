# Administration

[`client.admin()`](crate::Client::admin) turns the server's own statements
into typed calls. Each writes the statement the server's grammar reads, with
every value quoted or checked so that it cannot change the statement, and
reads the answer into a struct. Most need a superuser login (the server's
rule); a unix socket under `--rdb-socket-auth trust` is one.

## Key/value stores

A deployment that adds its S3 store on every start:

```rust,no_run
use rasterizeddb_client::admin::{Addressing, Placement, Store};

# struct S3 { endpoint: String, region: String, bucket: String, access_key_id: String, secret_access_key: String }
# async fn demo(client: &rasterizeddb_client::Client, s3: &S3, prefix: &str) -> rasterizeddb_client::Result<()> {
client
    .admin()
    .add_store(
        &Store::s3("telemetry", &s3.endpoint, &s3.bucket)
            .region(&s3.region)
            .prefix(prefix)
            .addressing(Addressing::Virtual)
            .credentials(&s3.access_key_id, &s3.secret_access_key)
            .if_not_exists(), // a no-op on the same definition; credentials still rotate
    )
    .await?;

// Tables go on it before they are created, or move there later.
client.admin().place_table("events", &Placement::kv("telemetry")).await?;
client.admin().move_table("old_events", &Placement::kv("telemetry")).await?;
# Ok(()) }
```

Credentials go to the server's secrets file, never its store catalogue, and
are redacted from its log; this crate's `Debug` for a
[`Store`](crate::admin::Store) redacts them too. A value no store statement
can carry (both quote kinds, a newline) is refused here, without echoing it.

| call | statement |
|---|---|
| [`add_store`](crate::admin::Admin::add_store) | `STORAGE ADD STORE [IF NOT EXISTS] …` |
| [`alter_store`](crate::admin::Admin::alter_store), [`rotate_store_credentials`](crate::admin::Admin::rotate_store_credentials) | `STORAGE ALTER STORE … SET …` |
| [`drop_store`](crate::admin::Admin::drop_store), [`drop_store_if_exists`](crate::admin::Admin::drop_store_if_exists) | `STORAGE DROP STORE …` |
| [`stores`](crate::admin::Admin::stores), [`store`](crate::admin::Admin::store) | `SHOW STORAGE STORES` |
| [`place_table`](crate::admin::Admin::place_table), [`move_table`](crate::admin::Admin::move_table) | `STORAGE PLACE/MOVE TABLE …` |
| [`storage_locations`](crate::admin::Admin::storage_locations), [`storage_stats`](crate::admin::Admin::storage_stats) | `SHOW STORAGE LOCATIONS/STATS` |

## Indexes and partitions

```rust,no_run
use rasterizeddb_client::admin::{Index, IndexMethod, SearchIndex, VectorOps};

# async fn demo(client: &rasterizeddb_client::Client) -> rasterizeddb_client::Result<()> {
let admin = client.admin();
admin.create_index(&Index::on("users", &["email"]).unique().if_not_exists()).await?;
admin.create_index(&Index::on("users", &["team"]).using(IndexMethod::Hash).if_not_exists()).await?;
admin.create_index(&Index::on("docs", &["body"]).using(IndexMethod::GinPathOps)).await?;
// LIKE / ILIKE '%text%' over a text column:
admin.create_index(&Index::on("users", &["name"]).search(SearchIndex::Trigram)).await?;
// ORDER BY embedding <=> $1 LIMIT k over a vector column:
admin.create_index(&Index::on("items", &["embedding"]).search(SearchIndex::Hnsw(VectorOps::Cosine))).await?;
admin.index_checkpoint("users").await?; // seal the indexes so a restart loads them

admin.partition_by_hash("events", &["tenant_id"], Some(64)).await?;
for p in admin.partitions("events").await? {
    println!("{} {}..{} {}", p.pid, p.lo, p.hi, p.total_bytes);
}
# Ok(()) }
```

A vector index is built for one distance and serves only that distance's
operator ([`VectorOps::operator`](crate::admin::VectorOps::operator)): an
index built with `VectorOps::Cosine` answers `<=>`, and a query ordered by
`<->` over the same column is answered exactly, by a scan. `CREATE INDEX`
returns while the graph is built; until then queries are answered exactly.

A table partitioned by range or list is declared, not converted:
`CREATE TABLE … PARTITION BY RANGE (…)` and `CREATE TABLE … PARTITION OF …
FOR VALUES …`, through [`Client::run`](crate::Client::run) (the server's
`docs/declarative-partitioning.md`). `partition_by_hash` converts an
existing table.

## Looking around

```rust,no_run
# async fn demo(client: &rasterizeddb_client::Client) -> rasterizeddb_client::Result<()> {
let admin = client.admin();
for t in admin.tables().await? {
    println!("{}: {} bytes, {} reclaimable", t.name, t.total_bytes, t.reclaimable_bytes);
}
for c in admin.columns("users").await? {
    println!("{} {} nullable={} unique={}", c.name, c.data_type, c.nullable, c.unique);
}
let reclaimed = admin.vacuum(Some("users"), false).await?;
let settings = admin.config().await?;
admin.set_config("vacuum.enabled", "on").await?;
# let _ = (reclaimed, settings); Ok(()) }
```

## Roles, backups, replication

```rust,no_run
use rasterizeddb_client::admin::{RestoreTarget, Role};

# async fn demo(client: &rasterizeddb_client::Client) -> rasterizeddb_client::Result<()> {
let admin = client.admin();
admin.create_role(&Role::user("app").password("s3cret")).await?;
admin.set_role_password("app", Some("rotated")).await?;

let bytes = admin.backup_database().await?;
for b in admin.backups().await? {
    println!("{} {} {}", b.kind, b.id, b.created_at);
}
let report = admin.restore(&RestoreTarget::Latest, "/srv/restore-test").await?;

let peers = admin.replication_peers().await?;
# let _ = (bytes, report, peers); Ok(()) }
```

## Verifying the data

```rust,no_run
use rasterizeddb_client::admin::RestoreTarget;

# async fn demo(client: &rasterizeddb_client::Client) -> rasterizeddb_client::Result<()> {
let admin = client.admin();
// Every value of every table read back; indexes and row checksums checked.
for t in admin.verify_database().await? {
    if !t.is_ok() {
        eprintln!("{}: {}", t.table, t.result);
    }
}
let users = admin.verify_table("users").await?;

// Restore the newest backup into a scratch directory, verify it, remove it.
// Fails when the restore or any table did.
let restored = admin.verify_backup(&RestoreTarget::Latest, None).await?;
# let _ = (users, restored); Ok(()) }
```

All three need a superuser. `verify_database` succeeds when a table fails:
check [`VerifyReport::is_ok`](crate::admin::VerifyReport::is_ok) on each.
Row checksums exist for tables created while the server ran with
`--data-checksums on`.

## Change data capture

A database's committed row changes, for a search index, a cache or a
warehouse to follow (feature `logical_replication`, superuser):

```rust,no_run
# async fn demo(client: &rasterizeddb_client::Client) -> rasterizeddb_client::Result<()> {
let admin = client.admin();
admin.create_publication("orders_pub", &["orders"]).await?;
admin.create_logical_slot("search_index").await?;
// … later, and in a loop:
for change in admin.slot_changes("search_index", true, Some(1_000)).await? {
    // "BEGIN 42", "table public.orders: INSERT: id[bigint]:7 …", "COMMIT 42"
    println!("{} {}", change.lsn, change.data);
}
admin.drop_logical_slot("search_index").await?;
# Ok(()) }
```

A slot lives in the server's memory: it and its backlog are gone when the
server restarts (create it again and copy the tables afresh), and one that
falls more than `--replication-slot-memory-mb` behind is invalidated. A
consumer that speaks PostgreSQL's streaming protocol (`pgoutput`, Debezium)
connects to the PostgreSQL listener instead; see the server's
`docs/logical-replication.md`.

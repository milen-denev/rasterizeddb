# `.crdb` files (preview)

> **Preview**, like the [columnar tables](columnar-tables.md) they come from: read the known
> faults there first. Keep a file until you have checked that its rows arrived.

A `.crdb` file holds a table's rows column by column, encoded as the server's columnar tables
hold them and compressed once more. It carries rows from one database to another, or out of a
database for good. A file checks itself: each column chunk has a checksum and the file ends
with a SHA-256 of everything before it.

Needs a server built with the `columnar` feature (it is in the default build).

## From the Rust client

```rust
use rasterizeddb_client::crdb::{self, Export, Import};

// Every row of `events` into a file. `drain` deletes the rows once the file is on disk.
let written = client
    .export_crdb("events", "events.crdb", &Export::new().drain(true).meta(b"batch 7".to_vec()))
    .await?;

// What a file is, without a server.
let info = crdb::info("events.crdb")?;      // id, rows, columns, the caller's block
let hash = crdb::verify("events.crdb")?;    // reads it all, checks the SHA-256

// Into a table. `once` takes a file id one time per table.
let options = Import::new().once(true).set("tenant_id", &7i64)?.set_now("ingested_at")?;
let taken = client.import_crdb("events", "events.crdb", &options).await?;
```

`export_crdb` writes the file under a temporary name, checks it against its hash, syncs it,
renames it into place, and only then commits. With `drain`, a failure before the commit leaves
the table as it was. If the commit's own answer is lost, the file exists and the rows may
too: import such files with `once`, so a second import of the same file takes nothing. The disk space
of drained rows comes back later, in the background.

**A drain does not replace a file.** The file may be the only copy of its rows, so with `drain` an export
to a path that already has a file fails and deletes nothing. Give each file a name of its own, or allow
it with `replace` (`Export::replace`, `Replace`, `{ replace: true }`). An export without `drain` replaces
the file. Do not number the files from a `SERIAL` column of the table you drain: up to 1.2.9 its counter
starts from the highest id still in the table after a restart, so an emptied table counts from 1 again.
A sequence made with `CREATE SEQUENCE` keeps its place.

The same calls work against the embedded engine (`rasterizeddb_embedded`), which is how a
program writes `.crdb` files without a server: insert into a column-only table, then export
with `drain`.

## From the C# driver

`RasterizedDb.Data`, on a connection that is not in a transaction:

```csharp
var written = await connection.Admin.ExportCrdbAsync("events", "events-2026-01.crdb",
    new RasterizedDbCrdbExport { Drain = true });
var taken = await other.Admin.ImportCrdbAsync("events", "events-2026-01.crdb",
    new RasterizedDbCrdbImport { Once = true }.Set("site", "north").SetNow("taken_at"));

RasterizedDbCrdbInfo info = RasterizedDbCrdbFile.Info("events-2026-01.crdb");   // header only
byte[] sha256 = RasterizedDbCrdbFile.Verify("events-2026-01.crdb");             // reads the whole file
```

`ExportCrdb` and `ImportCrdb` are the same calls with blocking I/O.

## From the JavaScript client

Node.js, Bun and Deno (the file is on disk), from the package's default entry:

```ts
import { connect, exportCrdb, importCrdb, crdbInfo, crdbVerify } from 'rasterizeddb';

const written = await exportCrdb(db, 'events', 'events-2026-01.crdb', { drain: true });
const taken = await importCrdb(other, 'events', 'events-2026-01.crdb',
  { once: true, set: { site: 'north' }, setNow: ['taken_at'] });
const info = await crdbInfo('events-2026-01.crdb');
```

All three clients do the same thing in the same order: the file is written beside its path, checked
against its hash, synced and renamed, and only then does the transaction commit.

## The statements

Any client can do what the Rust client does. The file travels as the rows of an ordinary
table of pieces, numbered from 0:

```sql
CREATE TABLE pieces (seq INTEGER PRIMARY KEY, piece BYTEA NOT NULL);
```

```sql
EXPORT CRDB FROM events INTO pieces [DRAIN] [META '<hex>'] [FILE ID '<hex>'];
IMPORT CRDB INTO events FROM pieces [ONCE] [SET (column = value, …)] [PUBLISH TO topic];
```

`EXPORT` creates the pieces table and fills it; read it with
`SELECT piece FROM pieces ORDER BY seq` and write the bytes one after the other. For `IMPORT`,
create the table and insert the file's bytes in pieces of any size, in order. Dropping the
pieces table is the client's.

| Clause | Meaning |
|---|---|
| `DRAIN` | Deletes the exported rows in the same transaction. Inside `BEGIN … COMMIT`, read the pieces and make the file durable before `COMMIT`. Any table but a plain column-only one is locked against writes (each partition too) until the transaction ends, so writers wait and no change is lost; the drain itself waits for writes already under way, and fails with `40001` if its snapshot is older than one of them. |
| `META '<hex>'` | A block of your own in the file's header, at most 1 MiB, kept byte for byte and never read by the server. |
| `FILE ID '<hex>'` | The file's 16-byte id (a UUID works). A random one otherwise. |
| `ONCE` | A file id is taken once per table. A repeat is answered `IMPORT 0`; psql shows the notice about it only inside a `BEGIN … COMMIT` block. See [What `ONCE` remembers](#what-once-remembers). |
| `SET (…)` | Gives a column one value in every imported row: a number, a quoted string, `TRUE`, `FALSE`, `NULL` (each perhaps with a `::type`), or `now()`. |
| `PUBLISH TO topic` | Sends one broker message to `topic` when the import has committed: a JSON object with `table`, `file_id`, `sha256`, `rows`, `made_at` and `meta`. |

### What `ONCE` remembers

The file's id, for the table, and nothing about the rows: the same rows in a file with
another id are taken again, and other rows under a known id are not taken.

- A table is one table however its name is written (`bill`, `BILL`, `"Bill"`, `public.bill`).
  A rename keeps the memory.
- A partition shares its parent's memory: a file imported into the table by name is not taken
  again into one of its partitions, nor the other way round. A table brings its memory along
  when it is attached as a partition. A detached partition starts with none: a file whose
  rows it already holds would be taken again.
- Dropping the table drops the memory. Dropping a partition (by hand or by `retention`) and
  `TRUNCATE` do not: the files whose rows went are still known, and are not taken again.

## With COPY

`COPY` moves a whole table as one file with no pieces table to manage, so `psql` alone is
enough:

```sql
\copy events to 'events.crdb' (format crdb)
\copy events_copy from 'events.crdb' (format crdb)
```

`COPY table TO STDOUT (FORMAT crdb)` and `COPY table FROM STDIN (FORMAT crdb)` are the same
from any driver that speaks the COPY protocol; the stream is the file's bytes. It takes a
whole table: no column list, no query, and no file on the server's own disk. The options of the
statements above (`DRAIN`, `META`, `ONCE`, `SET`, `PUBLISH TO`) are not available through `COPY`.

## How columns are matched

By name. A column of the file that the table does not have refuses the whole file. A column
of the table that the file does not have takes its default, or NULL; if it is `NOT NULL`
with no default and no `SET`, the file is refused. Types may differ where a cast exists
(`integer` into `bigint`).

## What it costs

A column-only table (`USING column_only`) gives and takes its row groups as they are stored,
with nothing decoded, when the column types match and no `SET` is given. Every other case
(a row table, a columnar table, a partitioned or analytics table, different types, `SET`,
defaults) goes through a column-only table made for the statement and dropped by it, which
costs one extra copy of the rows.

While the database is replicated (a replica, a shard's Raft group or a change stream is
attached), an import sends its rows on as `INSERT` statements of their values, and a drain
as a `DELETE`, so every node and consumer gets them. That path holds the file's rows in
memory as text while it runs and is several times slower.

An export has all rows of another session's statement or none, also from an analytics table that
is being loaded. An export with `DRAIN`, and an import, wait for a `LOCK TABLE` on the table.

An import is all or nothing. A damaged, cut or extended file is refused and nothing of it is
stored.

## Limits

- A JSON or JSONB column of a row table or a columnar table travels as its text: the file says
  `TEXT`. A column-only table writes it as it is stored. Either file goes into a `JSON`, `JSONB` or
  `TEXT` column of any kind of table.
- A file with a `TIME`, `TIMETZ`, `INTERVAL`, `POINT`, `LINE`, `LSEG`, `BOX` or `CIRCLE` column cannot be
  imported into a row table or a columnar table. Import it into a column-only table with the same
  columns and types, without `SET`, then `ALTER TABLE … SET ACCESS METHOD heap`.
- The pieces pass through the write-ahead log like any rows, so for the length of the
  transaction the file is stored a second time.
- A `PUBLISH TO` message is sent after the commit. If the server stops between the two, the
  import stands and the message is missing. A transaction ended with `PREPARE TRANSACTION`
  sends none.
- The role that runs the statement needs `SELECT` on the whole table to export it (and
  `DELETE`, for `DRAIN`), `INSERT` on the whole table to import into it, `SELECT` on the pieces
  table it imports from, and `CREATE` on the schema for the pieces table an export makes, which
  the role then owns. Rights on some columns only are not enough.
- A role that a row-level security policy holds on the table is refused (`0A000`): a file
  carries rows whole, past the policies.

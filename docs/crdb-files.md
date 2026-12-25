# `.crdb` files (preview)

> **Preview**, like the [columnar tables](columnar-tables.md) they come from: read the limits
> there first. Keep a file until you have checked that its rows arrived.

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
the file.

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
pieces table is the client's. `COPY` does the same without a table of pieces: see
[With COPY](#with-copy).

| Clause | Meaning |
|---|---|
| `DRAIN` | Deletes the exported rows in the same transaction. Inside `BEGIN … COMMIT`, read the pieces and make the file durable before `COMMIT`. Any table but a plain column-only one is locked against writes (each partition too) until the transaction ends, so writers wait and no change is lost; the drain itself waits for writes already under way, and fails with `40001` if its snapshot is older than one of them. A column-only table with triggers, that a foreign key references, or on a node that replicates, is locked too. A foreign key does what it does on a `DELETE`: it refuses the drain (`23503`) or acts on the rows that reference. See also [Replication](#replication). |
| `META '<hex>'` | A block of your own in the file's header, at most 1 MiB, kept byte for byte and never read by the server. |
| `FILE ID '<hex>'` | The file's 16-byte id (a UUID works). A random one otherwise. |
| `ONCE` | A file id is taken once per table. A repeat is answered `IMPORT 0`, with a notice that names the file. See [What `ONCE` remembers](#what-once-remembers). |
| `SET (…)` | Gives a column one value in every imported row: a number, a quoted string, `TRUE`, `FALSE`, `NULL` (each perhaps with a `::type`), or `now()`. |
| `PUBLISH TO topic` | Sends one broker message to `topic` when the import has committed: a JSON object with `table`, `file_id`, `sha256`, `rows`, `made_at` and `meta`. The message is stored with the import, so a server that stops right after the commit sends it at its next start, once. An import ended with `PREPARE TRANSACTION` sends it at `COMMIT PREPARED`. A rollback, or a repeat under `ONCE`, sends none. A topic the role may not write to is refused with `42501`, one that does not exist with `42704`. |

### What `ONCE` remembers

The file's id, for the table, and nothing about the rows: the same rows in a file with
another id are taken again, and other rows under a known id are not taken.

- An import without `ONCE` is remembered too (not one into a temporary table). A later import of
  the same file with `ONCE` takes nothing, also when the rows were deleted since. Two imports
  without `ONCE` are two copies.
- When two sessions import the same file with `ONCE` at once, the second waits for the first. It
  answers `IMPORT 0` if the first commits, and takes the file if the first rolls back.
- An import that fails or is rolled back is not remembered.
- A table is one table however its name is written (`bill`, `BILL`, `"Bill"`, `public.bill`).
  A rename keeps the memory.
- A partition shares its parent's memory: a file imported into the table by name is not taken
  again into one of its partitions, nor the other way round. A table brings its memory along
  when it is attached as a partition. A detached partition starts with none: a file whose
  rows it already holds would be taken again.
- Dropping the table drops the memory. Dropping a partition (by hand or by `retention`) and
  `TRUNCATE` do not: the files whose rows went are still known, and are not taken again.

`pg_dump` carries this memory as the rows of a table named `rdb_imported_files`. Restore it with the
rest, and `ONCE` asks that table too. Things to know:

- The table counts when its owner is a superuser or owns the table the file goes into. Otherwise
  the import sends a `WARNING` and takes the file.
- A dump of the schema alone, or of single tables (`pg_dump -t`), does not carry the list.
- If you have a table of your own named `rdb_imported_files`, the list is left out of the dump.

## With COPY

`COPY` moves a whole table as one file with no pieces table to manage, so `psql` alone is
enough:

```sql
\copy events to 'events.crdb' (format crdb)
\copy events_copy from 'events.crdb' (format crdb)
```

`COPY table TO STDOUT (FORMAT crdb)` and `COPY table FROM STDIN (FORMAT crdb)` are the same
from any driver that speaks the COPY protocol; the stream is the file's bytes. The server keeps
no second copy of the file.

The options of the statements above go in the brackets. Two are spelled with an underscore,
`FILE_ID` and `PUBLISH_TO`:

```sql
COPY events TO STDOUT (FORMAT crdb, DRAIN, META '<hex>', FILE_ID '<hex>');
COPY events FROM STDIN (FORMAT crdb, ONCE, SET (site = 'north', taken_at = now()), PUBLISH_TO imports);
```

- **`DRAIN`** runs only inside `BEGIN … COMMIT` (`25P01` otherwise). Commit when the file is on
  your disk; a rollback keeps the rows.
- **`ONCE`** answers a repeat with `COPY 0`.
- **A column list** chooses columns. `COPY events (id, note) TO STDOUT (FORMAT crdb)` writes a file with
  those columns, in that order. `COPY events (id, note) FROM STDIN (FORMAT crdb)` takes those columns
  of the file and skips the others; one the file does not have is refused (`42703`). `DRAIN` takes no
  column list (`0A000`).
- **A query** is refused: `COPY (SELECT …) TO STDOUT (FORMAT crdb)` answers `0A000`. Make a table
  `USING column_only`, insert the query's rows, and copy that table.
- A file on the server's own disk cannot be named, and the options of other formats
  (`DELIMITER`, `HEADER`) are refused (`0A000`).

## How columns are matched

By name. A column of the file that the table does not have refuses the whole file. A column
of the table that the file does not have takes its default, or NULL; if it is `NOT NULL`
with no default and no `SET`, the file is refused. Types may differ where a cast exists
(`integer` into `bigint`).

Imported rows are checked as an `INSERT` checks them: `NOT NULL`, `CHECK`, domain checks and the
table's `INSERT` triggers. A file imported into one partition must hold only rows of that partition
(`23514` otherwise); import it into the parent to have the rows placed. If the file lacks the
partition key and the key has a default, import into the parent or give the key with `SET`.

## What it costs

A column-only table (`USING column_only`) gives its row groups as they are stored, with nothing
decoded. It takes a file's row groups the same way when the column types match, no `SET` is given, no
column that the file lacks has a default, and the table has no `CHECK` constraint, no trigger and is
not a partition. Every other case (a row table, a columnar table, a partitioned or analytics table, and
a `DRAIN` of a column-only table that has triggers or is on a node that replicates) goes through a
column-only table made for the statement and dropped by it, which costs one extra copy of the rows.

An export has all rows of another session's statement or none, also from an analytics table that
is being loaded. An export with `DRAIN`, and an import, wait for a `LOCK TABLE` on the table.

An import is all or nothing. A damaged, cut or extended file is refused (`22P04`) and nothing of it is
stored. So is one whose checksums are right but whose values cannot be read, or are not the ones its
row groups say they hold: an import reads every column chunk once before it is stored.

## Replication

**Change streams.** With a logical replication slot, imports and drains of a column-only table still
move whole row groups, and the stream is told of every row. The changes of one transaction are held
in memory for the stream until it commits.

**Replicas.** On a node that replicates to peers, an import sends its rows on as `INSERT`
statements. On the node itself a file still goes into a column-only table as row groups when nothing
has to be computed or checked for a row. Every other import there, and every import on a shard with
Raft, goes row by row and is several times slower. In all these cases the file's rows are held in memory
until the import commits.

- Import a file on one node. When two nodes import the same file with `ONCE` before either has heard
  of the other, its rows are there once. If one of the two imports is without `ONCE`, there can be two
  copies.
- Do not give two different files the same id. If two nodes import such files with `ONCE`, the
  replication stream between them stops.
- An export with `DRAIN` deletes on the peers exactly the rows that are in the file, by their key.
  It is refused (`0A000`) when the table has no key, has `DELETE` triggers, or has a row with a NULL in
  its key. A column-only table cannot be drained there, with a key or without. Export without `DRAIN`
  and delete the rows with a statement.

## Limits

- A `JSON` or `JSONB` column is in the file as it is declared, and goes into a `JSON`, `JSONB` or `TEXT`
  column of any kind of table. A column that `--json-shadow-tables` keeps in a second table is written
  as `JSONB`. Files that hold documents as `TEXT`, as 1.2.9 writes them from a row table, are still
  taken. A 1.2.9 server run with `--json-shadow-tables` refuses a file with a `JSONB` column.
- The pieces of `EXPORT CRDB` and `IMPORT CRDB` pass through the write-ahead log like any rows, so
  the file is stored a second time until the pieces table is dropped. `COPY` has no pieces.
- An export or import that needs the extra copy described in [What it costs](#what-it-costs) cannot be
  part of a `PREPARE TRANSACTION` (`0A000`). One directly from or into a column-only table can.
- The role that runs the statement needs `SELECT` on the whole table to export it (and
  `DELETE`, for `DRAIN`), `INSERT` on the whole table to import into it, `SELECT` on the pieces
  table it imports from, and `CREATE` on the schema for the pieces table an export makes, which
  the role then owns. Rights on some columns only are not enough,
  except for a `COPY … TO` with a column list, which needs `SELECT` on those columns.
- A role that a row-level security policy holds on the table is refused (`0A000`): a file
  carries rows whole, past the policies.

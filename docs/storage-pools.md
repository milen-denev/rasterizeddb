# Multiple storage directories

Behind the `storage_pools` Cargo feature, which is in the default build. Without it the pool
type is `()`, every question asked of it is a one-line shim that the optimiser
erases, and `DbStorageProvider` has one fewer variant.

A database that has only ever been given one directory behaves identically with
the feature on: its pool holds exactly that directory, no backups, and the
`primary` policy — which is what a single-directory database has always done.

## The model

A pool is an ordered list of locations. The first is the database's own
directory and cannot be removed: it holds the catalogue, the transaction status
log, and the pool file itself.

Each location has a role:

- **primary** — eligible to hold a table's files. A policy decides which primary
  a new table lands in.
- **backup** — receives a mirrored copy of every write. Never chosen for
  placement, so a table is never *only* on a backup.

The roles compose rather than being alternatives. "Primary + backup" is one
primary and one backup. "Balance across four disks, all mirrored to a fifth" is
four primaries and one backup. Neither has a mode switch of its own.

Each location also has a **weight** (multiplies its share under `free-space`)
and an **enabled** flag. A disabled location keeps every table already in it —
those files stay open and readable — and takes no new ones. That is how a disk
is drained before it is removed.

## Policies

| policy | choice |
| --- | --- |
| `primary` | the first enabled primary |
| `round-robin` | the enabled primary holding the fewest tables, ties by declaration order |
| `free-space` | the enabled primary with the greatest `available_bytes × weight` |

Free space comes from `statvfs` through the `libc` already in the tree. On a
platform where it cannot be determined the probe returns "unknown", which
`choose` treats as *not known to be full* — so `free-space` degrades to picking
the first candidate rather than to a wrong answer.

`round-robin` counts tables rather than keeping a rotating cursor. A cursor
would reset to zero at every restart and pile the next several tables into the
first directory; a count is a function of state on disk, so a restart changes
nothing.

`min_free_bytes` (default 256 MiB) is a floor: a location below it is skipped.
If *every* location is below it the floor is ignored and the emptiest is used,
with a warning. Refusing the `CREATE TABLE` is the other option and is worse —
the operator loses a table because a different directory is full.

## Where a table actually is

`db_storage.cfg`, in the database directory, is tab-separated text:

```
# rasterizeddb storage pool. Rewritten by the server; edit while it is stopped.
version	1
policy	free-space
min_free_bytes	4294967296
location	primary	1	enabled	/var/lib/rasterized
location	primary	2	enabled	/mnt/nvme2
location	backup	1	enabled	/mnt/backup
table	/mnt/nvme2	orders
table	/var/lib/rasterized	users
```

Tab-separated rather than a serialisation format: paths contain spaces and
almost never tabs, the file has to stay hand-readable for an operator recovering
a database onto different mount points, and it is a dozen lines of parsing
against a dependency and a derive.

**Placement is recorded, not recomputed.** Recomputing on open would be a
disaster in slow motion: change the policy, or add a disk, and every existing
table would be looked for in a directory its files are not in — reported not as
an error but as an empty table. A table with no `table` line is in the database
directory, which is what every table written before this feature existed is, so
an existing installation opens unchanged.

The file is rewritten through a temporary file and a rename, with the bytes
synced before the rename. A truncated pool file is not a lost setting; it is
every table on a second disk becoming unfindable at the next start-up.

A pool file that cannot be parsed is logged and the database degrades to a
single directory — loud, in a way that inventing placements would not be. A
`table` line naming a directory the pool no longer lists is warned about and
left pointing where it says, because dropping it would make the table resolve to
the root and open as empty.

## Write-ahead logs

Every file this engine writes takes its durability from `wal_for(<its
directory>)`. A table in a directory with no log falls back to an `fsync` per
append — correct, and roughly an order of magnitude slower than the group commit
the root enjoys. So the pool creates each location and opens (and recovers) a
log there when the database starts.

`Database::sync_durable` walks every pool directory, not just the database's
own. A statement that touched a table on a second disk logged that write to
*that* directory's log, and the root's `sync_pending` knows nothing about it —
syncing only the root would report durability for bytes still in the page cache.

## Mirroring

`MirrorStorageProvider` wraps one primary `LocalStorageProvider` and any number
of backup ones. Reads go to the primary; every write goes to all of them. The
catalogue, the row store and the schema are mirrored too, so a backup directory
that held every table but not the list of them cannot happen — that directory
opens as a database.

Every provider receives the same operations in the same order and each file
starts empty, so a record lands at the same offset in all of them. Row pointers
record absolute offsets, so they are valid against any copy. That is what makes
a backup directory directly usable rather than only an archive.

One lock per file keeps that order: a write to the primary and the same write to
each backup are made under it. Before 1.3.0 there was none, and two sessions
writing to one table at once could leave a backup with their records the other
way round, at the same length. See "The first start of 1.3.0" below.

Backup appends always take the immediate path, whatever the caller asked for.
The deferred path stages into a per-file temp buffer that a background task
lands later — a backup would hold bytes in a `.tmp` that the primary already has
in its data file, and the two directories would agree only once that task
happened to run. The `fsync` is still deferred, so this is a write, not a flush.

### What it is not

A **warm copy**, not a synchronous replica. The primary's write is the one a
commit waits on. A write to a backup is made at the same time and flushed with
its own directory's log, by the next statement or the log writer's next round, so
a power cut can leave a backup without the last transactions. It lacks them
whole: which transactions committed is written to the backup's log behind the
rows they wrote.

A copy is repaired when the database starts, not continuously. A file is rebuilt
from the primary when

- a write to it failed, or a crash came between a change to the primary and the
  same change to it: a file `__mirror_behind.<name>` beside it says so. The
  server logs a failed write when it happens;
- its length is not the primary's;
- it was never found the same as the primary byte for byte, and is not.

The last is asked **once per file**, not at every start: a comparison reads both
files end to end, which on a large table costs more than the copy it is trying to
avoid. `__mirror_compared` in the backup location lists the files it is known of.
They are compared again when either file is another one than it was (a restore),
when the location is added, enabled or made a backup again, and when the copy's
record of committed transactions is not the original's, as after a power cut or
after a version before 1.3.0 has written to the database.

A rebuild writes the new copy as `__mirror_new.<name>` and puts it in the old
one's place when it is whole and on disk, so a crash leaves one of the two. The
location needs room for a second copy of the largest file. Without it the old
copy stays as it was, the log says so, and the next start tries again.

A file that is open already is rewritten where it is instead: after a compaction
that replaced the primary's file, for one. `__mirror_incomplete` (below) is there
until that is done and on disk, since a copy cut off in between has neither the
old bytes nor the new ones.

#### The first start of 1.3.0

The first start after the upgrade compares every mirrored file with its copy and
rebuilds those that differ. It takes as long as reading the database twice, and
once. Tables open when they have been compared.

After going back to an older version and up again, delete `__mirror_compared` from
the backup location before the start, if you want to be sure of the comparison:
the older version writes without the lock, and leaves nothing that says so when no
transaction committed.

It is also not a replacement for replication, which ships transactions to
another *process* and survives this machine. A backup location survives the
primary disk. Those are different failures.

### Opening a copy

When the original is gone, its backup location is a database: point `--location`
at it. Since 1.3.0 it holds, besides the files of the mirrored tables and the
catalogue, the record of which transactions committed (`db_transactions.status`),
the mark of the ids in use (`db_transactions.next`) and the on-disk features they
need (`incompat_features`). Indexes that are files are not copied, and are built
again. Not in it, and so not in a database opened from it:

- tables on a key/value store or in memory;
- on an enterprise server, `rdb_ledger`, the ledger's directory with the keys of vaults
  and encrypted columns. Copy it beside the mirror, or their values read as ciphertext;
- `db_storage.cfg`: the settings of the original's locations. The copy starts with
  its own directory alone.

Two kinds of copy are **not opened**. Both are refused before the log is replayed
or anything in the directory is written, and the error says what to do:

- **It holds rows and has no `db_transactions.status`.** Every backup location a
  version before 1.3.0 wrote is one. Opened, each row would read as never
  committed: the tables look empty, and the first vacuum deletes what is in them,
  which is what those versions did. Its rows may also be in another order than
  their pointers say (see above). Stop the original, copy
  `db_transactions.status` and `db_transactions.next` from its directory into the
  copy, and start again. Better, start the original with 1.3.0 once, while it is
  there: it adds both.
- **It has a file `__mirror_incomplete`.** Its files are not of one moment: the
  location was added, enabled or made a backup and the original was not started
  since, a write to it had failed, the original stopped while it was bringing
  the copy up to date at a start or writing one of its files again, or the
  original left a table closed because its location waits to be confirmed, so the
  copy of that table was not checked. The file says which. Starting the original
  once completes it, in the last case after the location is confirmed. If
  there is no original any more, keep a copy of the directory, then remove that
  file to open it as it is: rows may be missing or unreadable.

One window is not covered: while a table is moved between locations or rewritten
(`STORAGE MOVE TABLE`, some forms of `ALTER TABLE`), its
copy is rewritten too. If the original is lost at that moment, the copy can open
with that table incomplete.

Do not start the original again with the location still a backup once the copy has
been opened and written to: the original makes it a copy of itself, and what was
written there is lost. Take the location out first (`STORAGE DROP LOCATION`, or
its line in `db_storage.cfg` while the server is stopped).

A directory copied or moved by hand does have a `db_storage.cfg`, and that names
absolute paths: read as it was it sent every table back to the original's files,
where reads were answered from and writes landed.

An open now checks that one of the file's primary locations is the directory
being opened (the same directory reached through a symlink counts). When none
is, the directory is a copy:

- **One primary location**, every table on it or in memory, no restore aliases:
  the file is rewritten for the copy before anything opens. The tables resolve
  inside it, and backup locations are dropped, since a copy mirroring into the
  original's backup disk would overwrite it. The start logs what changed.
- **Anything else** (tables on a second disk, on a key/value store, behind a
  restore's aliases): the database is **not opened**, and the error names the
  file and why. Which of those files the copy carries cannot be told from the
  file, and guessing wrong would read the original's. `RESTORE` repoints such
  a copy; a hand-made one needs the file edited or removed. Partition maps
  refuse the same way for partitions placed off the root.

Adding a backup location mirrors tables **created or opened afterwards**, so it
is no copy to rely on, and does not open, until the next restart. Tables
already open are mirrored from the next restart — their providers were built
before the location existed and cannot be swapped underneath a live table. The
`STORAGE ADD LOCATION` output says so.

Hash-partitioned tables are not mirrored, and a database with a mirror opens none. So
a database that has one is refused a backup location, whether it is added, turned
into one, enabled or confirmed. Before 1.3.0 it was accepted, and the tables did
not open after the next restart until it was dropped.

## S3 backups

Snapshots and the archived log cover every primary location, not only the
database directory — each location's files are copied flat and its log is
archived as a stream of its own. A restore onto the source directory puts each
location's files back on its own disk (which must be empty); a restore anywhere
else puts them in `pool-location-<hash>` inside the restored directory, because
the source's disks are still the source's. Backup locations are not copied: they
mirror a primary that is. See [s3-backup.md §10.13](s3-backup.md). Snapshots
taken before this (2026-10) hold only the database directory, and their
restores drop the tables on other disks, with a warning naming them.

## Moving tables

`STORAGE MOVE TABLE <name> TO '<spec>'` copies, flips the placement, then
deletes the originals. `<spec>` is a backend, not only a directory — `memory:`
and `kv:<store>` are the others, and the same statement therefore converts a
table between them. See [kv-storage.md](kv-storage.md). Everything below applies
to all of them: the copy is provider to provider and never reads a directory
entry. Every window between those steps leaks rather than loses:

- crash after the copy — the placement still names the old directory, the table
  opens from it unchanged, and the new copies are orphans. `db_storage.cfg` is
  the only thing that decides where a table is, so files it does not name are
  invisible.
- crash after the flip — the table opens from the new directory and the
  originals are the orphans.

The flip is a rename over `db_storage.cfg`, so there is no state in which it is
half-applied. That is the whole reason the pool file is rewritten atomically
rather than appended to.

### What a move used to lose

Two defects, both fixed, both silent, and both leaving a table that reads back
perfectly:

- **Three sidecars were not in the copy list.** `_schema_CHK.db`,
  `_schema_GEN.db` and `_schema_PIX.db` were left behind by every move and every
  rename, so the table arrived without its CHECK constraints, its generated
  columns or its JSON path indexes — and the files stayed under the old name for
  the next table to inherit. The list is guarded by a test that compares it
  against the files a real table produces; the guard missed these because
  several sidecars are only opened when a schema is *loaded*, and it was looking
  at a table that had been created and never reopened.
- **The copy could read another file's bytes.** The per-thread mmap cache in
  `file_sync` was keyed on the address of the provider's mapping handle. An
  address is unique only among the objects alive at one moment, so opening a
  table's files one after another — dropping each before opening the next, which
  is exactly what a copy does — let the allocator hand a new provider the block
  a dropped one had used, and its reads were answered from the dropped
  provider's mapping. The symptom was a sidecar with the right length and
  another sidecar's contents: a moved table whose CHECK constraint no longer
  fired, and no error anywhere.

**If a table was moved or renamed on an earlier build, check it.** The
constraints are gone from that table's schema, not merely unenforced at runtime,
so a restart does not bring them back — re-declare them with `ALTER TABLE`.

The table handle is removed from the map before the files are read, so its
maintenance task stops before the copy starts — a background flush landing
mid-copy would put bytes in the source that the copy has already passed. This is
the same exposure `ALTER TABLE ... RENAME` has, and statements in flight against
the table briefly see it as absent.

A rename does not move a table: the new name inherits the old one's directory,
pinned *before* the copy so that the cleanup of a failed one and the recovery
sweep after a crash both resolve the new name to the directory its files are
actually in.

## Rebalancing

The engine never moves a table on its own. A several-gigabyte copy is not
something to start behind an operator's back, so `STORAGE REBALANCE` is a
statement, and `STORAGE REBALANCE DRY RUN` prints the plan — table, size, from,
to, and why — without moving anything.

The plan, in order:

1. **Evacuation.** Any table in a location that is disabled, or that is no
   longer a primary, is moved out. This is what makes `STORAGE DISABLE LOCATION`
   a drain rather than a freeze.
2. **Policy.** Under `round-robin`, tables move from the fullest location to the
   emptiest — smallest table first, since evening out a count should cost as
   little copying as it can — until the counts differ by at most one. Under
   `free-space`, tables move off any location below the floor, *largest* first,
   since one copy that frees the most beats several that free the same between
   them. Under `primary`, nothing: that policy is a statement that placement is
   manual.

Free space is decremented as the plan is built, so two moves in one plan do not
both aim at the same headroom, and nothing is moved onto a location that would
itself drop below the floor. The plan is sorted deterministically: a dry run
that disagreed with the run after it would be worse than no dry run at all.

Moves run sequentially and a failure stops the run. Each move is individually
atomic, so stopping leaves a consistent database with part of the plan applied,
and the next `STORAGE REBALANCE` re-plans from where it got to.

## Guards

- The database's own directory cannot be dropped from the pool or made a backup.
- A location that still holds tables cannot be dropped; the error names them.
- A location that overlaps an existing one — either direction — is refused.
  Containment is compared per path component, so `/data/db2` is not "inside"
  `/data/db`. A backup nested in the data directory is on the same filesystem as
  the thing it is backing up, and a sweep of the outer directory takes the inner
  with it.
- A relative path is refused: the server's working directory is not part of its
  configuration.
- A new location is created and write-probed on the spot. A location added
  successfully and unusable later is a support call; one that refuses
  immediately names its own problem.
- A location holding tables cannot be turned into a backup — it is written by
  mirroring, and would be overwritten.
- A table cannot be moved into a backup location, for the same reason.
- A directory is one location, whatever it is called. A link to it, another
  spelling or a bind mount is refused as a second one, and the other `STORAGE`
  statements take any of its names. A table is not moved onto the directory it is
  in, nor over a table of the same name that another database has there.

## Paths

A path is taken as it is written between its quotes, single or double, and a
quote inside is doubled: `'/mnt/it''s here'`. A path that begins or ends with a
space or a quote is refused, and so is anything after the path that the statement
does not know: `STORAGE ADD LOCATION '/mnt/b' AS BACKUP` is not
`… WITH (ROLE = 'backup')`.

## Dropping a database

`DROP DATABASE` also deletes the files the database has in its additional
locations: those of its tables placed there, its partitions, and its copies in a
mirror, with the location's log when nothing else is left there. The directory
itself stays, and so does every file that is not known to be the database's.

Nothing there is deleted, and the log names the directory, when:

- another database of the server names it too, or one whose locations cannot be
  read might;
- it is, or was, a database's own directory: a mirror that a server was started
  on;
- it waits for the operator's confirmation (below), or cannot be read.

The names of the files are written to `.rdb_dropped_files` in the data directory
first, and the next start finishes a drop that was interrupted. Until then no
database is given the directory. 1.2.9 and older leave all these files.

## Per-database, not per-catalogue

Each database in a catalogue has its own pool and its own `db_storage.cfg`.
Locations are used verbatim: a non-default database does *not* get an implicit
subdirectory of its own under an added location, because guessing one would put
files somewhere the operator did not name. Give `analytics` its own
`/mnt/nvme2/analytics` if that is what you want.

Adding a location or a key/value store is the operator's: a superuser of the
server's default database. To give another database one, end the statement
with `FOR DATABASE <name>` while connected to the default database:

```sql
STORAGE ADD STORE IF NOT EXISTS archive DIRECTORY
    WITH (PATH = '/mnt/cold/kv', PREFIX = 'analytics') FOR DATABASE analytics;
SHOW STORAGE STORES FOR DATABASE analytics;
```

Every STORAGE statement, `SHOW STORAGE` included, takes the tail; with it,
the statement acts on the named database exactly as if it had been run there,
and it needs the default database's superuser whatever the verb. Two databases
can use one bucket or directory; give each its own `PREFIX`, as a store's
objects are named under it. The named database then places and moves its own
tables onto the store (`STORAGE PLACE|MOVE TABLE`), declared partitions
included: each is an ordinary table, read through its parent wherever it is.

### A table that is not open

A table whose location is missing or not confirmed, whose store is not
configured or whose schema cannot be read is left out when the server starts,
and the log says why. It stays in the catalogue, and opens with the first start
that finds its files. Until then the server keeps the outcomes of old
transactions for it (`forgetting_held_by` in `SHOW DATABASE STATS`).

`DROP TABLE` refuses such a table (55000), with `IF EXISTS` too: it is not gone,
and nobody can look at what it holds. When it is lost for good, give it up with

```sql
DROP TABLE orders FORCE;
```

This takes it out of the catalogue with its grants, policies and triggers, and
deletes the files that can be reached. Files on a disk that is away stay there;
they belong to no table when the disk is back, and `CREATE TABLE` of the name
refuses to take them over until they are moved aside. Foreign keys of other
tables need `CASCADE FORCE`. The statement names one table, does not run in a
transaction block, and refuses a table whose files say that it is a ledger table
or a vault; one whose files cannot be reached is not told apart. Nodes that
replicate from this one drop the table as well.

### Locations the operator has confirmed

On a server that several customers share, a database's pool file does not by
itself vouch for a location. `STORAGE ADD LOCATION` also records it in
`db_operator_locations.cfg`, in the data directory beside the databases, under
the database's identity. A location that is only in the pool file, as every one
added before 1.2.10 is, is **unconfirmed** until the operator adds it again:

```sql
STORAGE ADD LOCATION '/mnt/nvme2/analytics' FOR DATABASE analytics;
```

The location keeps the role, weight and enabled flag it was recorded with. The
default database's locations, and those inside a database's own directory, need
no confirmation. Until then:

- Tables and partitions the database already has there are read and written as
  before. No new table or partition goes there, and no partition file there is
  cleaned up.
- A table recorded there stays closed when its files are not there, or when
  another database records a table of the same name there and it cannot be told
  whose it is. It opens with the first start after the confirmation.
- A location for tables that holds a database's catalogue and does not say
  whose is not opened at all, and its tables wait. A former mirror that was
  made a primary location (`SET ROLE = 'primary'`) is one: confirm it after the
  upgrade if it was this database's, and its tables open with the next start.
- A location where the database has nothing, and every backup location, is not
  used: nothing is written there, so a mirror is not kept up to date.

The server's log names each such location at every start, and `SHOW STORAGE`
marks it. `STORAGE DROP LOCATION` takes out one that is not yours; with tables
recorded there it asks for `STORAGE DROP LOCATION '<path>' FORCE`, which lets
those tables go from this database and deletes no file. Confirming a location
gives the database the files in it, so look whose they are first.

The tables are dropped from the catalogue, on this node only, and what was
granted on their names stays: `DROP TABLE <name> FORCE` for each, before the
location is taken out, removes that too.

Confirm locations before the next backup, branch or promotion: a database with
waiting tables cannot be branched, and a backup lists them as not contained.

On such a server, each location belongs to one database: `ADD LOCATION` refuses
a directory that is another database's or holds its tables or its mirror's
copies, confirmed or not. A line of a pool file for a table that the database
does not have counts for nothing. Where two databases
were given one directory, only one can be confirmed; the other goes on with the
tables it has there until you move them (`STORAGE MOVE TABLE`).
That other one cannot be branched meanwhile: a branch copies whole directories.

Nothing recorded in the pool file is given up: what is not followed stays in it
as `unconfirmed`. When the start leaves a line out in this way, the file as it
was before is kept once, as `db_storage.cfg.as_read`. A location that is followed
because the database has tables there keeps its line, and then there may be no
such file. Versions before 1.2.10 do not read `unconfirmed` lines. So to go back
to one, look for `db_storage.cfg.as_read` in the database's directory: where it
is, stop the server and put it back as `db_storage.cfg` first, with the lines of
tables placed since added to it. Where there is none, there is nothing to do.

A former mirror inside the data directory, beside the databases, counts as a
database and cannot be confirmed. Before the upgrade, move its tables to another
location with `STORAGE MOVE TABLE`.

On every server, partition files are not cleaned up at start in a location that
another database of the server names too. Such a database can leave the location
once its own tables and partitions are moved out; the other's do not count.

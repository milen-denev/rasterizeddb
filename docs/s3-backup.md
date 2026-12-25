# S3 Backup & Point-in-Time Recovery — Design & Operation

Status: **implemented**, Cargo feature `s3_backup` (in the default build). Nothing is
backed up until a bucket is named (`--s3-bucket`).
Target: `rasterizeddb_core::core::backup`, edition 2024.

## 0. What exists

| Component | State |
|---|---|
| `backup::s3` — SigV4 signing, pooled HTTP/1.1, multipart, batch delete | **Done.** §5 |
| `backup::archive` — the snapshot container, CRC per entry | **Done.** §3 |
| `backup::manifest` — the catalogue, recovery-target resolution | **Done.** §4 |
| `backup::restore` — download, unpack, bounded replay, atomic swap-in | **Done.** §6 |
| Log-coverage verification on both sides | **Done.** §10.7 |
| Resumable downloads, orphaned-upload reaping, staging ceiling | **Done.** §10.5–10.7 |
| `Wal::set_archive_dir` — checkpoints stage instead of discarding | **Done.** §2 |
| `Wal::recover_upto` — replay stopping at a commit sequence | **Done.** §6.3 |
| `Wal::scan_commit_range` — label a segment without replaying it | **Done.** §4 |
| `BACKUP` / `RESTORE` / `SHOW BACKUPS` statements | **Done.** §8 |
| CLI flags, including restore-before-open | **Done.** §7 |
| Scheduled snapshots, scheduled archive flush, retention | **Done.** §9 |
| Compaction interlock | **Done.** §10.1 |
| `backup::standby` — a physical log standby of one database, from another server's prefix | **Done.** §14 |
| Changes the log did not describe: logged, or fenced by generation | **Done.** §15 |
| Incremental snapshots: unchanged files, and unchanged pieces of large files, reused | **Done.** §10.15 |
| A full snapshot every N or by age; cleanup after one cut short | **Done.** §10.15 |
| `backup::crypt` — objects and catalogue sealed before upload, key rotation | **Done.** §10.18 |
| `backup::copy` — a verified second copy in another bucket or region | **Done.** §10.19 |

Not done: §13.

## 1. The shape of a backup

Two kinds of object, and one catalogue.

- A **snapshot** is the whole database directory packed into one archive,
  compressed with zstd, and written as a single object.
- A **segment bundle** is the write-ahead log records cut since the last
  bundle, concatenated and compressed the same way.
- `MANIFEST.json` describes every one of them.

Together they answer two different questions: the snapshot says what the
database looked like at some point, and the bundles say everything that
happened after it.

```
s3://bucket/prefix/
    MANIFEST.json
    snapshots/snap-20260820T134737Z-b57e1f06.rdba.zst
    wal/0000000000000000-0000000000000003.wseg.zst
    wal/0000000000000001-000000000000002f.wseg.zst
```

## 2. Why the snapshot may be taken while writes are in flight

Stopping the database to copy it would make every backup a maintenance window,
and the window would grow with the data. Instead the copy is **fuzzy**: files
are read while writers keep appending, so the result is a mix of states that is
not, on its own, consistent.

What makes it consistent is the log. Records are physical redo — "these bytes
belong at this offset in this file" — so replaying one is idempotent, and it
does not matter whether the copy already caught a given write. A snapshot
therefore records the commit sequence at the moment the copy started
(`start_lsn`) and again when it finished (`end_lsn`), and a restore replays the
archived log across that whole window. Below `end_lsn` the copy is not yet
usable; at or above it, it is exactly the database.

This is the same argument PostgreSQL's base backups rest on, and it is why the
log has to be *archived* rather than discarded at a checkpoint.

### 2.1 Staging, not discarding

A checkpoint proves every record is in its data file and then truncates the
log. With an archive directory set, it first copies the log there:

```rust
// Wal::checkpoint, after fsyncing every registered data file
let mut file = self.writer.lock();
self.stage_locked(&mut file)?;   // copy to <db>/wal_archive/<seq>.wseg
self.truncate_locked(&mut file)  // then, and only then, discard
```

The copy happens under the same lock that truncates, or a record appended in
between would be discarded having never been archived. `std::fs::copy` is
served by `copy_file_range` on Linux, so the bytes do not travel through user
space, and on a reflinking filesystem it is close to free.

A failure to stage is logged, not propagated: the data is already in the data
files, so losing the segment costs point-in-time coverage rather than
durability, and failing the checkpoint would let the log grow without bound on
what is most likely a full disk.

## 3. The archive container

Tar spends 512 bytes of header per file on metadata that a restore does not
use, and reading it back means tolerating its historical dialects. A snapshot
is a flat set of files in one directory, so the container carries the two facts
that matter:

```
"RDBA" u32 | version u8 | pad u8 x3 | entry_count u32
per entry: name_len u16 | name utf-8 | data_len u64 | data | crc32 u32
```

Entries stream one after another with no index and no seeking, which is what
lets the archive be produced and uploaded at the same time. Names are validated
on unpack — an archive is a file fetched from a network service, and a name
containing a separator or `..` would otherwise write outside the target
directory.

Each entry's length is taken once and honoured exactly. A file being appended
to during the snapshot is captured at the length it had when its turn came, and
the log supplies everything after that. Reading to EOF instead would record a
length that no longer matched the bytes already declared.

The per-entry CRC is checked on unpack, on top of zstd's frame checksum. A
snapshot is the last copy of the data and is worth doubting twice.

## 4. The catalogue

`ListObjectsV2` returns 1000 keys per request and says nothing about what is in
them, so planning a restore from a listing costs one request per thousand
objects plus a `GET` per segment just to learn its LSN range. A database
archiving for a year would spend hundreds of requests deciding what to
download.

Keeping the catalogue in one object makes planning exactly one `GET`. Each
bundle is labelled with the commit range it covers, computed by
`wal::scan_commit_range`, which walks record headers and skips payloads — so a
64 MiB segment is labelled without a second pass over its data.

The cost is that the manifest is rewritten on every archive flush, which is one
small `PUT` alongside an upload that was happening anyway.

## 5. The S3 client

Hand-rolled rather than an SDK, for two reasons that are the whole point of the
feature: CPU and request count.

- **`UNSIGNED-PAYLOAD`.** Bodies are never hashed for the signature. This is a
  documented SigV4 mode every implementation accepts, and it is the single
  biggest CPU saving in the upload path — otherwise a multi-gigabyte snapshot
  would be read twice, once to compress and once to sign. Integrity does not
  rest on it: TLS covers the wire, and the archive carries a CRC per entry plus
  a zstd frame checksum, both verified on restore.
- **Pooled connections and a cached signing key.** A burst of part uploads pays
  one TLS handshake and one key derivation between them.
- **No hidden retry layer.** Every request is one the backup code chose.

It costs nothing to carry: the transport is `rustls`/`tokio-rustls` and the
signing is `sha2`/`hmac`/`base64`, all of which the pgwire listener already
required. Enabling `s3_backup` adds `zstd` and `webpki-roots` — a compressor and
a root certificate bundle — not a dependency tree.

Plain SigV4 against the REST API, so anything speaking S3 works: AWS, MinIO,
Ceph RGW, Cloudflare R2, Backblaze B2, Wasabi. Use `--s3-path-style` for the
ones that do not do virtual-host buckets.

## 6. Restore

### 6.1 The two halves

Unpacking the snapshot gives a directory that is *nearly* the database. Replay
of the archived log over it is what removes the "nearly".

### 6.2 Why replay runs over one concatenated file

Segments could be replayed one at a time, but a transaction whose records were
written just before a checkpoint and whose commit marker landed just after
would be split across two of them — and per-segment replay, which discards
records belonging to transactions it saw no commit for, would throw it away.
Concatenating first makes that transaction whole again, at the cost of one
sequential write of the log's bytes.

### 6.3 Nothing half-restored is ever visible

The restore is assembled in a sibling directory and moved into place with a
single rename once it is complete. Two things follow, and both matter more than
the rename costs:

- A restore that fails part way leaves nothing behind, so it can simply be run
  again. Without this the partial directory is non-empty, and the emptiness
  check in §6 refuses the retry — a trap rather than a safeguard.
- The target directory never exists in a half-built state, so nothing can open
  it and find a database missing the log records it needed.

A sibling rather than a temp directory, because the rename has to stay on one
filesystem to be atomic and cheap.

### 6.4 Where it stops

`Wal::recover_upto` cuts on the **commit sequence**, so a transaction is either
wholly applied or wholly absent — a record whose transaction commits past the
ceiling is left out even though the record itself was written before it.

`AT TIME` is exact to the millisecond. A commit whose millisecond differs
from the last stamped one is preceded in the log by a 36-byte time record
(framed in the same write as its commit marker, so one clock read per commit
and no extra system call), and every commit's time is that of the last stamp
at or before it. A restore to an instant takes the bundles archived before
it and, past those, every bundle up to the first holding a commit stamped
after it (each archived bundle records its latest stamp), then replays them
leaving out every commit stamped after the instant, never below the
snapshot's window end, which the copy needs to be consistent at all.

Before the stamps, `AT TIME` resolved to the end of the last bundle archived
at or before the instant, which left out commits made before it but archived
after it. That is still what a log without stamps gets: one written by an
older build, or with `--wal-commit-time off`. A bundle without stamps ends
the walk, since its commits cannot be placed in time. A snapshot that keeps
tables on storage locations stops every log at one archived restore point
(`LogCut`), so it keeps that point's granularity. And a generation fence
(a `CREATE DATABASE` over a dropped name, a branch swapped in) committed
after the instant but in the same bundle as a commit before it refuses the
restore; restore to a time before that bundle, or to its LSN.

## 7. Command line

Backups are enabled by naming a bucket.

```sh
rasterizeddb_core --location /var/lib/rasterized \
  --s3-bucket my-backups --s3-region eu-central-1 \
  --s3-prefix prod/orders
```

Credentials come from `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` /
`AWS_SESSION_TOKEN`, or from `--s3-access-key` / `--s3-secret-key`. Prefer the
environment variables: an argument is visible to anything that can read the
process list.

| Flag | Default | Notes |
|---|---|---|
| `--s3-bucket` | — | Setting it enables backups |
| `--s3-prefix` | `""` | One database per prefix; a clash is refused at start-up |
| `--s3-region` | `$AWS_REGION`, else `us-east-1` | |
| `--s3-endpoint` | regional AWS | Point at MinIO/R2/B2/Wasabi |
| `--s3-path-style` | off | Required by MinIO |
| `--s3-snapshot-level` | 12 | zstd, 1..22 |
| `--s3-segment-level` | 6 | zstd, 1..22 |
| `--s3-compression-threads` | 0 | 0 = half the cores, max 8 |
| `--s3-no-long-range` | off | Turns off long-distance matching |
| `--s3-part-size-mb` | 32 | Min 5. Raise beyond ~320 GB |
| `--s3-upload-concurrency` | 3 | Peak memory ≈ this × part size |
| `--s3-max-attempts` | 4 | |
| `--s3-snapshot-interval-secs` | 86400 | 0 = manual only. See §10.9 |
| `--s3-wal-flush-secs` | 300 | The recovery point objective |
| `--s3-wal-bundle-mb` | 64 | Flush early when staging reaches this |
| `--s3-retain-snapshots` | 7 | 0 = keep everything, the snapshots of the next row too |
| `--s3-retain-change-snapshots` | half of the above, at least 1 | Kept beside them: snapshots taken because a change needed one. See below |
| `--s3-rollover-hours` | 0 | Fresh snapshot, then delete every earlier generation. 0 = never |
| `--s3-incremental-min-mb` | 0 | Files of at least this many MiB are stored by content and reused. 0 = every snapshot is one full archive. §10.15 |
| `--s3-incremental-chunk-mb` | 32 | Size of the pieces a large file is stored in |
| `--s3-full-every` | 0 | After this many incremental snapshots, a full one. 0 = never by count |
| `--s3-full-max-age-hours` | 0 | A full one once the last is this old. 0 = never by age |
| `--s3-encryption-key` | — | Key provider; setting it seals every object before upload. §10.18 |
| `--s3-encryption-old-key` | — | A provider used before, asked only to unwrap. May be repeated |
| `--s3-copy-bucket` | — | Setting it keeps a second copy. §10.19 |
| `--s3-copy-prefix`, `-region`, `-endpoint`, `-path-style` | the backup's | Where the second copy is |
| `--s3-copy-access-key`, `--s3-copy-secret-key` | the backup's | Or `RDB_S3_COPY_ACCESS_KEY_ID`, `RDB_S3_COPY_SECRET_ACCESS_KEY`, `RDB_S3_COPY_SESSION_TOKEN` |
| `--s3-copy-manual` | off | Copy only on `BACKUP COPY` |
| `--s3-staging-max-mb` | 4096 | Safety valve; see §10.7. 0 = no ceiling |
| `--s3-backup-now` | off | Snapshot at *every* start, on top of the schedule |
| `--s3-start-offline` | off | Start even when the bucket does not answer; hold the log locally until it does. See §10.6a |

Restore:

| Flag | Notes |
|---|---|
| `--restore-from-s3` | Rebuild `--location` before opening anything, then serve |
| `--restore-to <DIR>` | Restore into `DIR` and exit |
| `--restore-at-lsn <N>` | Exact cut on the commit sequence |
| `--restore-at-time <TS>` | Cut at the last flush at or before `TS` |
| `--restore-at-mark <NAME>` | Exact cut of every database at a mark (`CLUSTER BACKUP MARK`, §8.1) |
| `--restore-snapshot <ID>` | That snapshot, and only enough log to make it consistent |
| `--restore-from-copy` | Read the second copy instead of the backup (§10.19) |
| `--restore-replace` | Allow in-place restore over a non-empty `--location` |

`--restore-replace` **renames** the existing directory to
`<name>.pre-restore-<timestamp>` rather than deleting it. A restore is usually
run because something has already gone wrong, and the directory being replaced
may be the last local copy.

### 7.1 Recovering a lost host

```sh
# Rebuild onto a fresh machine and start serving.
rasterizeddb_core --location /var/lib/rasterized \
  --s3-bucket my-backups --s3-prefix prod/orders \
  --restore-from-s3

# Or rewind past a bad migration, keeping the damaged copy.
rasterizeddb_core --location /var/lib/rasterized \
  --s3-bucket my-backups --s3-prefix prod/orders \
  --restore-from-s3 --restore-replace \
  --restore-at-time '2026-08-20T09:55:00Z'
```

## 8. SQL

```sql
BACKUP DATABASE;                  -- snapshot, then archive, so it is restorable
BACKUP DATABASE TO S3;            -- same; naming the destination reads better
BACKUP DATABASE FULL;             -- reuses nothing an earlier snapshot stored
BACKUP WAL;                       -- point-in-time barrier: archive everything so far
CLUSTER BACKUP MARK 'name';       -- name this point, and archive up to it (§8.1)
CLUSTER BACKUP DROP MARK 'name';  -- forget it; retention may then remove what it needed
SHOW CLUSTER MARKS;               -- one row per mark
SHOW CLUSTER PREPARED;            -- prepared transactions of every database in the backup
BACKUP PRUNE;                     -- apply the retention policy now
BACKUP COPY;                      -- bring the second copy up to date now (§10.19)
BACKUP ROTATE KEY;                -- seal under a new data key from now on (§10.18)
SHOW BACKUPS;                     -- one row per snapshot and per segment bundle

RESTORE DATABASE FROM S3 TO '/var/lib/rasterized-restored';
RESTORE DATABASE FROM S3 TO '/tmp/verify' AT LSN 918273;
RESTORE DATABASE FROM S3 TO '/tmp/verify' AT TIME '2026-08-20T10:00:00Z';
RESTORE DATABASE FROM SNAPSHOT 'snap-20260820T134737Z-b57e1f06' TO '/tmp/verify';
RESTORE DATABASE FROM COPY TO '/tmp/verify';   -- from the second copy; VERIFY BACKUP takes it too
```

`SHOW BACKUPS` answers, per snapshot (`kind` is `snapshot`) and bundle of log
(`wal`): `id`, `created_at`, `start_lsn`, `end_lsn`, `uncompressed_bytes`,
`compressed_bytes` and `detail`, and since 1.2.10 also

| Column | What it says |
|---|---|
| `backup_type` | `full`, `incremental` (it names objects an earlier snapshot stored), or `log` |
| `stored_bytes` | what this backup itself put into the bucket |
| `restored_bytes` | what a restore writes from it, reused objects included |
| `sealed` | whether all its objects are encrypted before upload (§10.18) |
| `in_second_copy` | whether the second copy has all of it (§10.19); NULL without one. A copy that does not answer within a second leaves it NULL too, and `detail` says so |

An `rdb-shard` older than 1.2.10 expects the first eight columns alone: use the
one that came with the server for `backup` and `restore`.

These work over both the rastcp protocol and pgwire, because both route through
the same statement recogniser.

`RESTORE` from SQL always writes to a **new** directory. A statement that
swapped the files underneath the server executing it would leave every open
table reading storage that no longer describes what it thinks it does. In-place
restore is `--restore-from-s3`, which runs before any table is opened.

### 8.1 Marks

A mark is a named point a restore stops at exactly. It records the commit
sequence of every database's log at one moment, where `AT LSN` names only one
log's, and the transactions prepared then. It works on any server with
backups; `rdb-shard backup --mark` takes the same mark on every shard of a
cluster (sharding.md §12).

- `CLUSTER BACKUP MARK 'name'` returns once the logs are archived up to it.
  With `NOWAIT` it returns once the mark is durable on the server, and the next
  log flush archives it. `EPOCH n` refuses on a shard that serves another map
  epoch.
- `SHOW CLUSTER MARKS` answers `name`, `taken_at`, `state` (`pending` or
  `archived`), `restorable`, `shard`, `map_epoch`, `map_digest`, `prepared`,
  `points` and `map`.
- Retention (`BACKUP PRUNE`, `--s3-retain-snapshots`, `--s3-rollover-hours`)
  does not keep a snapshot because of a mark. A mark goes with the last snapshot
  it can be restored from, and until then the bundles it needs are kept.
- Retention waits for whoever reads a snapshot. A restore, on any server or from
  the command line, and a standby's first copy write an object under
  `<prefix>/readers/` that names the snapshot and expires after an hour; they
  renew it every five minutes and delete it at the end. The snapshot and the log
  it needs stay until then. A reader that may not write to the bucket restores
  all the same, with a warning in its log, and is not waited for; neither is one
  older than 1.2.10.
- A table moved to another location, a database restored, branched or taken into
  backups: each needs a snapshot at once, whose id ends in `-change`. They do
  not use up `--s3-retain-snapshots`: that many scheduled ones are kept, and the
  newest that many of any kind, so every point past the oldest of those can be
  restored to. Of the older ones taken for a change,
  `--s3-retain-change-snapshots` are kept too. At most twice
  `--s3-retain-snapshots` plus those, then. Past that, one that only copied new
  databases goes first, then the oldest of the database with the most.
  `BACKUP ROLLOVER` still leaves one snapshot.
- A snapshot that a restore on the same server is reading is kept until a prune
  after the restore, also past these numbers.
- Marks are a list in the catalogue. A catalogue without marks is written as
  before. A server older than 1.2.10 reads one with marks, but drops them when
  it writes it, and its pruning does not know them: do not let an older server
  archive to a prefix whose marks you need.

## 9. What it costs in requests

The design target is that request count scales with **time**, not with write
volume or object count.

| Operation | Requests |
|---|---|
| Snapshot ≤ one part | 1 `PUT` + 1 manifest `PUT` |
| Snapshot, *n* parts | 1 create + *n* parts + 1 complete + 1 manifest |
| Archive flush | 1 `PUT` per bundle + 1 manifest `PUT` |
| Retention prune | 1 manifest `PUT` + 1 batch delete per 1000 objects + 2 lists of `readers/` |
| Restore | 2 manifest `GET` + 1 snapshot `GET` + 1 `GET` per needed bundle + 1 `PUT` and 1 delete under `readers/`, and a `PUT` every 5 minutes |

A database writing ten times as fast makes the same number of requests: the
flush bundles every segment cut since the last one into a single object. At the
defaults — a daily snapshot and a five-minute flush — that is roughly 600
requests a day.

## 10. Interlocks and limits

The engine is MVCC, which the backup inherits rather than participates in: a
row's visibility depends on how its transaction ended, and that outcome lives
in `db_transactions.status`, not in the row. A snapshot that captured the rows
but not that file would restore a database unable to tell a committed row from
a rolled-back one — and the rows would still be physically present, so it would
look fine. The file is an ordinary member of the database directory and is
captured like any other; `transaction_outcomes_survive_a_restore` pins it.

Its neighbour `db_transactions.next` holds the transaction-id reservation: no
id at or above it has been handed out, and an open resumes there. Without it a
restored database could hand out again the id of a writer whose rows the
replay brought back but whose outcome it did not, and its new owner would
adopt those rows. Each raise of the mark is a logged write, so the replay that
restores the rows restores the mark past them;
`a_restore_resumes_transaction_ids_past_every_one_the_window_issued` pins it.
While the mark cannot be raised (a full disk), ids are still handed out so
reads go on, but a transaction that wrote under an id at or above the mark is
refused at commit and rolled back, as `53100 disk_full` when the disk is full
and `58030 io_error` otherwise, until a later `begin` raises it.


### 10.1 Compaction

Compaction moves rows and then shortens the file, and a truncation has no redo
record. Running underneath a fuzzy copy it could produce an archive that no
amount of replay repairs. `backup::compaction_permit` closes that: `Table::compact`
takes the gate shared, a snapshot takes it exclusively for the duration of the
copy. Uncontended it is one atomic, and it is compiled out entirely without the
feature.

### 10.2 Staged appends

`StorageIO::append_data` with `immediate` false stages bytes in a `.tmp`
sidecar which a background task later folds into the main file — neither step
writes a log record. Snapshots capture the sidecars, so staged bytes are
restored and folded in when the restored database is opened. What that does not
survive is a fold landing in the middle of the copy. No write path in the
engine currently stages, so this cannot happen today; rather than leave a trap,
the snapshot compares the sidecars before and after the copy and fails instead
of uploading a lossy backup.

### 10.3 Without the write-ahead log

With `WAL_ENABLED` false there is nothing to archive. Snapshots still work, but
they are only as consistent as a fuzzy copy is on its own, and there is no
point-in-time recovery. The service logs a warning at start-up saying so.

### 10.4 Interrupted downloads

A dropped connection part-way through a restore is resumed with a ranged
request rather than restarted, because the caller has already consumed what
arrived and cannot un-consume it. Without that a single blip fails a whole
restore, and the larger the database the likelier that becomes — exactly
backwards from what a restore needs.

A resumed request that comes back `200` instead of `206` is refused rather than
consumed: the server is sending the whole object again, and appending it would
duplicate everything already delivered. A failed restore is recoverable; a
silently corrupt one is not.

### 10.5 Orphaned multipart uploads

A process killed mid-snapshot leaves its parts in the bucket, and S3 bills for
them until something reaps them. A bucket lifecycle rule is still worth having,
but the service also clears them itself at start-up: by that point the prefix is
known to belong to this database and none of its own uploads can be in flight,
so anything listed is unambiguously an orphan.

This is best-effort — a provider without the call, or credentials without
permission for it, must not stop the database from starting.

Note that the listing is filtered client-side. `prefix` is a documented
parameter of `ListMultipartUploads`, but MinIO echoes it back and then ignores
it, returning nothing; a caller trusting the server-side filter would conclude
there were no orphans and leave every one of them in place.

### 10.6 The staging ceiling

The failure this exists for is an outage, not data loss. Uploads start failing —
expired credentials, a bucket policy change, the network — and every checkpoint
keeps handing segments to a directory nobody is draining. Left alone that fills
the disk, and a full disk stops the database.

Past `--s3-staging-max-mb`, archiving is **suspended**: checkpoints go back to
discarding the log, and the operator is told loudly that point-in-time recovery
is broken from that moment. It resumes on its own once staging drains to half
the ceiling — half rather than the ceiling itself, so a directory hovering at
the limit does not flap once per tick. After a suspension, take a snapshot to
establish a new baseline; the gap in the archived log cannot be filled
retroactively.

Losing point-in-time coverage is bad. Taking the database down to preserve it
is worse.

The ceiling is checked after every flush, failed or not, and by a 10-second
tick whenever a ceiling is set, with or without a bundle trigger. Until
2026-11-16 it was checked only after a flush that *succeeded*. The tick also
checked it only while staging was below the bundle size, because above it the
tick just retried the flush. So the one case it exists for, a bucket that keeps
refusing, never suspended anything, and staging grew until the disk filled.
`SHOW BACKUP STATUS` reports `staged_bytes` against the ceiling, along with
`archiving_suspended` and `last_error`.

A flush that fails part-way publishes the catalogue before it reports the
failure. Each bundle's staged files are deleted as soon as it is in S3, and a
restore finds bundles only through the catalogue. An unpublished catalogue
would leave the bundles uploaded before the failure out of every restore if
the server crashed before the next flush succeeded.

### 10.6a Starting without the bucket

By default a server whose bucket does not answer at boot refuses to start
("could not start backups"). An operator who asked for backups and silently
got none is worse off than one who is told at boot. The cost is that an S3
outage during a reboot keeps the database down.

`--s3-start-offline` trades that for availability. When the catalogue cannot
be read, the server starts on an empty placeholder catalogue and:

- keeps staging the log locally, under the staging ceiling (§10.6), so writes
  made during the outage are archived later rather than lost to point-in-time
  recovery;
- refuses every write to the bucket: snapshot, log flush, prune, rollover and
  publishing the catalogue. The placeholder is empty, and publishing it would
  replace every snapshot and bundle the real catalogue lists. `SHOW BACKUPS`
  refuses too, rather than list the placeholder as "no backups";
- reads the catalogue in the background, starting after 10 s and backing off
  to every 5 minutes. Once it loads, the schedules start as on a normal boot:
  the held log goes up on top of the real catalogue, and a missing base
  snapshot is taken.

`SHOW BACKUP STATUS` reports `catalogue = unreachable` with the time, the
attempt count and the last error. It also shows `last_catalogue_load_attempt_at`
/ `_outcome`, `next_catalogue_load_at`, and `last_error`. While the catalogue is
unreachable it leaves out the rows that would come from the placeholder.

A bucket that *answers* with another database's catalogue, or one this build
cannot read, still refuses the start: that is a misconfiguration, not an
outage, and waiting would not end it. If the bucket comes back like that after
an offline start, backups stop (`catalogue = refused`), nothing is written to
that prefix, and the log stays staged until the ceiling suspends archiving.

### 10.7 A snapshot is only recorded once its log is archived

`Wal::checkpoint` returns `Ok(())` when it *declines* to run: a transaction
with pending in-place writes points into the log for its payload, so truncating
underneath it would strand them. That is right for the log, but it means a
snapshot cannot conclude from a successful call that its window was cut and
staged.

There are **two** such returns, and both look identical to a caller:

1. A cheap early-out at the top of the function.
2. A re-check under the writer lock, after the data files are synced. The
   first check is only advisory — a transaction can register a pending
   overwrite between it and the lock being taken — and records are appended
   under that same lock, so once it is held the answer cannot change.

Staging runs under the lock, *after* (2), so a decline there skips it entirely
and still reports success. This is why the check below tests the condition
rather than the return value, and why simplifying it back to trusting the `Ok`
would be a regression with two ways to bite.
`a_declined_checkpoint_stages_nothing_and_still_reports_success` pins the
behaviour; `a_snapshot_whose_log_cannot_be_archived_is_discarded` pins the
response to it.

Left unchecked, that produces the worst failure this feature has: a snapshot
records an `end_lsn` whose records were never archived, the catalogue entry
looks healthy, and the restore stops short of consistency without saying so.

So the condition is checked rather than inferred. After the closing flush, the
live log must be empty and the staging directory drained; it is retried, since
a pending transaction is usually brief, and if it still does not hold the
snapshot is **discarded** rather than recorded. Losing a snapshot costs a
retry. Recording one that cannot be restored costs whatever depended on it.

The restore side checks the same property from the other end: if the catalogue
does not reach a snapshot's `end_lsn` — retention that pruned too far, an
object deleted by hand — it refuses and says which older snapshot to use
instead, rather than replaying what it has and handing back a database that
opens and answers queries and is wrong.

### 10.8 One database per prefix

Two servers sharing a prefix would overwrite each other's catalogue and leave
both unrestorable. Each database writes a `backup_instance.id` into its
directory, and a server whose id does not match the one in the manifest refuses
to start.

### 10.8a Whose backup it is

A database's name can be used again after a `DROP DATABASE`, and the backups
under it are then of two databases. Each directory has a file `db_identity`
with 16 random bytes, made by `CREATE DATABASE`, or, for a database from before
1.2.10, at the first start with a tenancy policy. It is part of every snapshot.

- Under a tenancy policy a restore refuses a snapshot whose identity is not the
  database's own, for the operator too.
- A snapshot without one is from before the update. Only the operator can
  restore it, and has to check that the point is not from before the database
  was made.
- A branch has the identity of the database it was made from.
- The members of a replicated or Raft group each make their own: a snapshot
  taken by one member is refused on another.
- 1.2.9 leaves the file alone.

### 10.9 The schedule is measured from the catalogue, not from start-up

Every background loop originally slept a whole interval before its first run,
which quietly made each schedule relative to the *process*:

```rust
loop { sleep(interval).await; snapshot().await }   // the bug
```

A server restarted more often than its interval therefore never reached a run
at all. At the default daily snapshot that is any host redeployed during a
working day — and nothing reports it, because the loop is running, the log is
being archived on its own five-minute schedule, and the bucket simply never
gains a snapshot. What accumulates instead is segments with nothing underneath
them, which restore nothing. The manual `BACKUP NOW` was the only thing that
ever produced a base.

Each loop now reads what the catalogue says was last done and waits out the
remainder:

* **Snapshots** measure from the newest `SnapshotEntry.finished_at` of one that
  was scheduled or asked for; one taken for a change does not put the next one
  off. An empty
  catalogue is due *immediately*, whatever `--s3-snapshot-interval-secs` says
  and including `0` — "manual" is a choice about the schedule, not a request to
  keep paying for log that cannot be replayed. A base snapshot that fails is
  retried with a doubling backoff, from a minute up to an hour, rather than
  being left until tomorrow.
* **Archive flushes** measure from the newest `SegmentEntry.archived_at`. A
  restart no longer widens the recovery point objective, and segments a crashed
  run left staged go up at once instead of after another five minutes.
* **Rollovers** measure from `Manifest.last_rollover_at`, which is why that
  field exists: a rollover leaves an ordinary snapshot behind, so nothing else
  in the catalogue distinguishes one after the fact. A catalogue written before
  the field existed reads 0 and falls back to the newest snapshot — otherwise
  the first start after an upgrade would read 1970, roll over immediately, and
  delete every earlier generation. A catalogue with no rollover *and* no
  snapshot waits a full interval, because the snapshot task is already taking
  the base and there is nothing yet to reclaim.

Overdue in either direction is due now: a clock stepped backwards by NTP, or a
manifest stamped by a machine running ahead of this one, would otherwise park a
task centuries out.

### 10.10 Which bundles belong to a snapshot is decided by sequence, not by LSN

The commit sequence lives in the log, and a checkpoint discards the log once
its records are in the data files. A server that stops cleanly therefore leaves
nothing to recover the counter from, and the next process starts it again at
zero. Two things followed from that, and both were seen in a live bucket:

* A snapshot taken before the first commit of a run recorded `start_lsn: 0`.
  Retention kept every bundle whose `last_lsn >= 0` — which is all of them — so
  `BACKUP ROLLOVER` deleted the older snapshots, reported success, and left
  every archived log bundle behind it in the prefix.
* A bundle written *before* a restart carried sequences from the previous run
  of the counter, so it could compare as newer than a snapshot taken after it.
  A restore would then replay records describing file offsets that mean
  something else now, over a copy that already contained the writes they
  describe.

Two changes close it. The counter is now persisted: a truncation records the
sequence in `<log>.lsn` before dropping the log, and an open resumes from it —
written before rather than after, so a crash in between leaves a mark that is
merely ahead of the log, which recovery reconciles by taking the higher of the
two. And a snapshot now records `first_segment_sequence`, the catalogue's
bundle counter at the moment its copy began. Everything its window produces
lands at or above that number, and `manifest::segment_needed_by` — the one rule
both retention and restore ask, so they cannot disagree — compares against it
instead of against a commit sequence.

The bundle counter is a high-water mark on the manifest rather than
`max(sequence) + 1` over the list, because retention deletes from that list: a
counter derived from it alone would rewind after a prune and hand a new bundle
a sequence below a surviving snapshot's floor, where the restore that needs it
would never look.

Catalogues written before the field carry `null` and keep the old
commit-sequence rule, which over-keeps rather than deleting something a restore
would download. The first snapshot taken after an upgrade carries a sequence,
and the first rollover after that clears what they left behind.

### 10.11 Every database has its own log, and each is archived separately

`CREATE DATABASE` makes a subdirectory with a write-ahead log of its own. The
service used to attach only to the log at the location itself, and nothing
re-attached when a database appeared later, so those logs were staged by nobody.
Their checkpoints discarded records that had reached no archive — and since the
snapshot excludes live logs by basename *at every depth*, the same records were
excluded from the copy. They were in neither place, and the backup reported
success. Exposure was bounded by each database's own checkpoint cadence, which
is not something the backup controls.

The logs cannot simply be merged into one. A file id is a hash of a **table
name** (`FileSync::wal_file_id`), so two databases each holding a table called
`users` name it identically. One replay stream over both would write one
database's records into the other's file, and nothing would report it. So the
streams stay separate the whole way:

* **Staging** — `wal_archive/` holds the root's cut segments, exactly where an
  older build left them, and one subdirectory per created database holds
  theirs. Read back from disk rather than from the registry, so a database
  dropped with segments still staged has them uploaded rather than stranded.
* **Bundles** — never concatenated across logs. `SegmentEntry.database` names
  which one a bundle came from, and its key is `wal/<database>/…` (the root
  keeps the flat `wal/…` layout).
* **Sequence** — one counter for the whole installation, so a snapshot's
  `first_segment_sequence` bounds every log at once and §10.10's rule needs no
  per-database variant.
* **Windows** — `SnapshotEntry.windows` carries one `start_lsn`/`end_lsn` per
  log. The old scalar fields still carry the root's, which is what a catalogue
  written before this change holds and what an older build understands.
* **Restore** — one replay per database, into that database's own directory,
  against a resolver built from that directory's files.
* **Attaching** — the WAL registry calls a hook on every install, and the
  service attaches any log inside its location. Routing this through `CREATE
  DATABASE` instead would have covered one path and missed the others, and put
  a backup dependency in the catalogue.

`stream_key` decides what "inside its location" means, and refuses two cases on
purpose: a sibling directory whose path merely starts with the same characters
(`/var/lib/rasterizeddb2` next to `/var/lib/rasterizeddb`), and a storage
location on another disk. The second is still a stream, but under a key of its
own rather than a relative path — see §10.13.

#### What `AT LSN` means with more than one log

Each database counts its own commits, so no single number means the same thing
to all of them. `AT TIME` and `AT SNAPSHOT` translate directly — an instant is
an instant, and a snapshot records every log's window. `AT LSN` names a commit
of the database at the location itself, and reaches the others through the
moment that commit was archived: the same granularity `AT TIME` already has,
for the same reason (§6.4).

### 10.12 A restored copy must not read the directory it was copied from

`db_storage.cfg` is a file in the database directory like any other, so a
snapshot captures it and a restore writes it back out. It names **absolute
paths**: the database's own directory as a storage location, and every table
placed on it. Restored somewhere else, it still named the source — so the
restored database opened the *live* database's files, and its own were never
read at all.

That is the worst shape a backup bug can take. The obvious way to check a
restore is to open it and run a query, and that query passed by consulting the
very database the copy was supposed to be able to replace. On a host where the
source is gone — the case a restore exists for — the same query returns nothing.
And a write against the "clone" would have landed in the original, which is the
one thing §6.3 promises cannot happen.

So `storage::repoint_pool_config` rewrites the file before the restored
directory is ever opened as a database:

* the source root becomes the directory this restore is being published into —
  the final one, not the sibling it is staged in, because the paths have to be
  true after the rename;
* every database created with `CREATE DATABASE` has a pool file of its own,
  naming its own subdirectory by an absolute path, and is rewritten the same
  way — anything under the source root maps to the same place under the
  restore. Until 2026-10 only the root's file was, so a restored sub-database
  read the source's files;
* a storage location the snapshot carried (§10.13) is rewritten to wherever its
  files were restored;
* any other storage location is dropped, along with the tables placed on it: a
  backup location, whose files mirror a primary the snapshot already has, or
  any location of a snapshot taken before locations were copied. A restored
  database that resolves those tables to its own root and reports them missing
  is loud; one that reads the source's disk is not. The restore logs which
  tables those were;
* an **in-place** restore — the CLI's `--restore-from-s3`, landing on the
  directory the backup came from — is left alone. Every path in the file is
  still true there, and rewriting would drop placements that host can still
  serve.

`Manifest.source_location` is what makes the in-place case recognisable; it is
refreshed on every publish, so a database directory that moves does not leave a
restore repointing at a path this installation no longer uses. A catalogue
written before that field falls back to the first `location` line, which
`Pool::render` always writes as the root.

### 10.13 Storage locations on other disks

A table can be placed on a storage location outside the database directory
([storage-pools.md](storage-pools.md)). Until 2026-10 the snapshot walked only
the database directory and the archive took only the logs under it, so such a
table was in neither — and the backup reported success. Now:

* **Which locations.** Every primary location named by a pool file under the
  backed-up directory — the root's and each created database's — plus any
  directory a placement names. Read from the files, so the service still has no
  dependency on a live `Database`. A location shared by two databases is copied
  once. Backup locations are not copied: they mirror a primary that is. A
  location inside the backed-up directory is not listed either; the walk
  already takes it.
* **Keys.** Each is identified by `~loc-` and a hash of its path. That is its
  stream key (staging subdirectory, `SegmentEntry.database`,
  `LogWindow.database`) and the directory its files are named under in the
  archive. Never a relative path, so it cannot collide with a database created
  inside the directory. `SnapshotEntry.locations` maps each key back to the
  path.
* **The copy** is flat: tables sit directly in a location, and a recursive walk
  would take in whatever else is kept beneath it. The whole directory is taken,
  not a list of a table's files — the suffix list has been short twice.
* **The log.** Each location has its own log (§10.11's reasons apply: file ids
  are names), checkpointed around the copy with every other. A location that
  starts holding tables later is attached at the next cut, since the install
  hook only saw its log while it held nothing. A location that appears *while*
  a copy runs fails that snapshot rather than being recorded without it.
* **Restore in place** (`--restore-from-s3` onto the source directory) copies
  each location's files back to its own path — another disk, so a copy, done
  before the root is renamed into place and undone if any fails. The location
  must be empty or absent; a restore never merges into what is there, and says
  so before downloading anything. Move it aside first.
* **Restore elsewhere** puts each location's files in
  `<target>/pool-location-<hash>` and repoints the pool file there. The source's
  location is still the source's, and a clone writing into it would overwrite
  live tables. The clone therefore holds everything on one disk; move tables
  back out with `STORAGE MOVE TABLE` once it is verified.
* **Format.** A catalogue with any such snapshot is written as version 3, which
  an older build refuses: it would unpack the locations into stray directories
  and restore a database whose tables on them read as missing. A catalogue
  without one stays at the version it was, and snapshots taken before this
  restore exactly as they did.

### 10.14 Tables on a key/value store

A table placed on a key/value store ([kv-storage.md](kv-storage.md)) has no
files in any directory and no write-ahead log. Until 2026-10-28 every snapshot
left it out with a warning in the log, `SHOW BACKUPS` looked healthy, and a
restore came back without it. Now each snapshot copies it
(`backup/cold.rs`, `kv/export.rs`):

* **One cut per store.** A second, read-only family is opened over the store,
  which is exactly what a restart would recover: every transaction some batch
  declared committed, nothing else. The live family is paused around it:
  compaction, a truncation's deletes, adopting a scratch generation and a
  dropped file's sweep wait for the whole copy (each would change or delete an
  object the reader listed), and commits wait only while the reader lists and
  fetches the deltas (a listing must see each commit whole). Writes go on
  meanwhile; nothing on a table in a directory waits at all.
* **Inside the window.** The copy is taken after the first log cut and before
  the second, so every transaction it holds is committed in the log a restore
  replays.
* **In the archive** under the names the files would have in their database's
  directory, so a restore needs nothing new to unpack them. A file the walk
  found under the same name — what a move onto the store left behind — is
  replaced by the copy.
* **Restore** removes the table's `kv:` placement from the restored pool file,
  in place and elsewhere, so it opens from the directory. Opened through the
  placement, a clone would read the live server's store and leave the copy
  unread, and its writes would give one prefix two writers. `STORAGE MOVE
  TABLE` puts it back on a store once the copy is verified.
* **As of the copy.** A point-in-time target does not reach these tables: there
  is no log to replay. The restore says so and names the time. Snapshot more
  often to narrow the gap. A table that is in a directory is replayed to the
  target, so a cold table and one that is not can disagree in the restore —
  rows its foreign keys point at, or, with JSON shredding on, the
  `__json_*` shadow tables of a cold table's JSON columns, which are in the
  directory.
* **What waits.** Compaction, truncation, scratch adoption and a dropped
  file's sweep on the store wait for the whole copy; commits only for the
  listing. Writes go on, held in memory until compaction runs again, so a long
  copy under a heavy write load costs memory for its length. The copy is
  staged on the database's own disk first and refused, as uncovered, when that
  disk has not the room.
* **What still cannot be copied** — an in-memory table, a store this server
  cannot reach — is recorded on the snapshot (`SnapshotEntry.uncovered`). Such a
  snapshot is still published, since it protects every other table, but
  `SHOW BACKUPS` leads its detail with `INCOMPLETE:` and the tables, and
  `SHOW BACKUP STATUS` reports `newest_snapshot_complete = false`.
* **Cost.** Every cold byte is read from the store at every snapshot. With
  `incremental_min_bytes` set, a file whose copy hashes the same as the last
  snapshot's is not uploaded again, but it is still read.
* **Format.** A catalogue with any such snapshot is written as version 4: a
  version-3 reader would unpack the files but leave the placement naming the
  store, so an in-place restore would answer from the live store.

### 10.15 Incremental snapshots

Off by default: every snapshot is one self-contained archive. With
`--s3-incremental-min-mb N`, every file of at least N MiB leaves the archive
and is stored as an object of its own, and a later snapshot whose copy of the
file hashes the same (SHA-256 and length) names the earlier object instead of
uploading it again (`Manifest::reusable_objects`).

A file larger than `--s3-incremental-chunk-mb` (default 32; 0 turns it off) is
stored as pieces of that size, each its own object, reused one by one
(`FileObject::pieces`). A table grows at its end and is rewritten in place a
row at a time, so between two snapshots a large table with a modest write rate
changes few of its pieces: a 20 GiB table that took 100 MiB of inserts uploads
about four pieces, not 20 GiB.

* **Cost.** Every byte of every such file is still read and hashed at every
  snapshot: the saving is in the upload and the bucket, not in the read. A
  piece that is not reused is read twice — once to hash it for the lookup and
  once to compress it — and the hash recorded is the second, so the catalogue
  describes each object exactly even if the file changed in between. Both
  reads come after the checkpoint that opens the replay window, so either is a
  valid fuzzy copy (§2); pieces read at different moments are no different
  from one slow sequential read.
* **Restore.** Each piece is checked against its recorded length and hash as
  it is written, and the pieces together against the file's length. A
  mismatch fails the restore rather than producing a database with the wrong
  bytes.
* **Retention.** An object, or a piece, is deleted only when no surviving
  snapshot names it. A snapshot that reused an object retention removed while
  it ran is abandoned, and the next one uploads it again (§10.7).
* **A full one now and then.** `--s3-full-every N` takes a snapshot that
  reuses nothing after N that could, `--s3-full-max-age-hours` once the last
  full one is that old, and `BACKUP DATABASE FULL` at once. A chain of
  incremental snapshots is never replayed — each names all its objects — so
  this is not about restore time: it bounds how many snapshots one damaged
  object can spoil. The catalogue records each snapshot's distance from its
  full one; `SHOW BACKUPS` says how many earlier snapshots it holds objects
  of. Off by default.
* **Cut short.** Only the catalogue makes a snapshot, and it is written last,
  so a restore never sees a partial one. The objects a failed snapshot had
  uploaded are deleted when it fails; those of a server that was stopped, at a
  later start, once they are a day old and no catalogue names them.
* **What it trades.** A restore depends on objects earlier snapshots wrote,
  and files outside the archive lose zstd's long-distance matching against
  each other. Rollovers always take a full snapshot, so a generation never
  depends on the one before it. A customer-keyed database's files stay in the
  sealed archive: an object of their own would name them and record a hash of
  their plaintext.
* **Format.** A catalogue with any object is version 2; with any pieced file,
  version 7. An older build refuses it rather than restoring without the
  pieces.

### 10.16 Ledger and vault files

A ledger keeps files beside a database that the log does not carry: the hash
chain (`chain.log`), each vault's keyring of wrapped data keys
(`vault-<id>.keys`), the vault audit log, the signing key and the anchor marks
(`rdb_ledger/`, or `RDB_LEDGER_DIR`). Every log flush ships what changed in
that directory since the last shipment, beside the bundles it follows, and
every snapshot is followed by a whole copy (`backup/sidecars.rs`,
`Manifest::sidecars`). Appends ship as tails, rewrites (a purge or a rotation
renames a new keyring over the old) ship whole, and removals are recorded.

A restore and a standby's promotion apply **every** shipment of the database's
generation from the snapshot's first sequence on, not only those up to the
target. These files never go back: a keyring only gains keys, except by a
purge, which destroys them for good, and by a rotation, whose new wrapping is
the one the provider still opens; the chain and the audit log are only
appended to. So the newest copy holds every key the restored rows need, lacks
the purged ones, and keeps the audit trail of what happened after the target.
Stopping at the target, as 1.2.3 did, brought a purged key back on a restore
to before the purge, and lost a key whose shipment failed and went out with a
later one.

The chain may then name transactions past the target, which the restored
database never committed. `VERIFY LEDGER` passes over them (their ids read as
aborted), and the database opens with its transaction ids above the highest
one its chain names (`LedgerHooks::highest_chained_tx`,
`TransactionManager::skip_through`, the skipped ids recorded as aborted), so
none is taken again. Before, a restored database reused them, and `VERIFY`
reported its new rows as missing.

Each shipment records the database's generation (§15.2). A restore applies only
its copy's own generation's shipments, a capture under a new generation is
whole, and applying a whole shipment removes the files it does not list, so a
dropped database's keyrings never reach the next database created under its
name. A capture is skipped, and taken at the next flush, when the generation
changes under it or the database's directory is gone. Shipments from a build
before generations carry none; with any of those, a restore stops at the target
as before, until the next snapshot.

### 10.17 The archive at shutdown

At the termination signal the server starts an archive flush while its
listeners drain. After they have drained and the indexes are sealed, it flushes
once more and waits for it, for at most 30 s, before the final checkpoint
(`BackupService::finish_on_shutdown`). Before 1.2.4 only the first flush ran, in
a task nothing waited for: a server that drained first ended the runtime under
it ("segment compressor panicked: task … was cancelled") and the last commits
stayed staged until the next start. A bucket that does not answer within the
limit is logged and the staged segments ship at the next start.

### 10.18 Encryption before upload

With `--s3-encryption-key <provider>` every object is encrypted on this server,
and the catalogue with it: the bucket's owner, and anyone who gets its
credentials, holds ciphertext. Off by default.

The provider is any of those a customer-keyed database takes
([kms-hardening.md](kms-hardening.md)): `file:/path/to/key`, `kms+https://…`,
`okms+https://…`. It holds the key-encryption key and never sees the data.

- **Objects** — archives, pieces, log bundles, sidecar shipments — are sealed
  with AES-256-GCM in 64 KiB chunks, the same envelope customer-keyed databases
  use, each under a key derived for that object from the current *data key*.
  Their name ends in the data key's id, and the name is authenticated with the
  content: an object altered, cut short or put under another's name does not
  open.
- **The catalogue** is sealed too. Around it, in the clear, are the format
  version, the instance id and the data keys, *wrapped* by the provider, with
  each one's id, provider and age. No key is ever written in the clear, to the
  bucket, the log or an error.
- **`BACKUP ROTATE KEY`** makes a new data key for what is uploaded from then
  on, and wraps every data key again under the current provider. No object is
  rewritten: each still names the key it was sealed under. Compromised data keys
  are a reason to follow it with `BACKUP ROLLOVER`, which replaces the objects.
- **Changing the provider**: start with the new one as `--s3-encryption-key` and
  the previous as `--s3-encryption-old-key`, run `BACKUP ROTATE KEY`, and drop
  the old one from the flags.
- **A missing or wrong key** is an error that says so, at start-up and at a
  restore; nothing is written over a catalogue that could not be opened. A key
  service that does not answer is an outage, and retried like the bucket's.
- **Turning it on** for a prefix that already has backups seals what comes next.
  Older objects stay as they are until retention or `BACKUP ROLLOVER` removes
  them, and a sealed snapshot reuses none of them.
- **Turning it off** is not possible in place: use another prefix.

What it does not hide: how many objects there are, their sizes and times, and
the database names in `wal/<database>/…`. And it cannot tell an old but genuine
catalogue, put back by someone who can write to the bucket, from the current
one; bucket versioning with Object Lock is what covers that.

**Losing the key-encryption key loses the backup.** Keep a `file:` key somewhere
other than the machine being backed up.

The catalogue is version 8 when sealed. Older builds refuse it and name the
version. It needs the `tde` feature (default build); without it the flag is
refused.

### 10.19 A second copy

With `--s3-copy-bucket` the server keeps a copy of the prefix somewhere else:
another region, provider or account. After every change to the backup — a
snapshot, a log flush, a prune — and on `BACKUP COPY` it copies what the other
place lacks, then the catalogue.

- **Verified on the way.** Each object is decoded as it passes: decrypted if the
  backup is, decompressed, and compared with the length and hash the catalogue
  has for it. Every request carries the MD5 of its body, so the store refuses
  what arrived damaged. A damaged object in the *backup* stops the copy and is
  named — the copy keeps its last good catalogue.
- **The catalogue goes last**, so a copy cut short is not one a restore could
  pick up: it finds the previous catalogue, whose objects are deleted only after
  the new one is in place.
- **Resumed by object.** What a copy cut short had finished is read back and
  verified, and not sent again. An object is sent whole: a cut inside a large
  one starts that object over.
- **Retention follows.** What the backup no longer names is removed from the
  copy. The copy protects against losing the bucket, not against deleting
  backups; for that, turn on versioning or Object Lock at the destination.
- **Sealed objects stay sealed**, under the same keys (§10.18), so the copy
  needs the same provider to restore.
- **Refused** when it would overlap the backup's own prefix, or when the
  destination already holds another database's backup.

`SHOW BACKUP STATUS` has `copy_destination`, `copy_last_at`, `copy_is_behind`
and the last attempt. A copy that fails is tried again after one minute, then
two, up to an hour; the backup itself goes on.

```sh
rasterizeddb_core --location /var/lib/rasterized \
  --s3-bucket my-backups --s3-region eu-central-1 --s3-prefix prod/orders \
  --s3-copy-bucket my-backups-dr --s3-copy-region eu-west-1 --s3-copy-prefix prod/orders

# The first region is gone.
rasterizeddb_core --location /var/lib/rasterized \
  --s3-bucket my-backups --s3-region eu-central-1 --s3-prefix prod/orders \
  --s3-copy-bucket my-backups-dr --s3-copy-region eu-west-1 --s3-copy-prefix prod/orders \
  --restore-to /var/lib/rasterized-restored --restore-from-copy
```

The copy's catalogue has the marks too, so `--restore-from-copy` takes
`--restore-at-mark`, as it takes every other point.

A restored server should back up to a prefix of its own. The bytes pass through
this server, which reads every new object once more to do it: a full snapshot
costs its size in download and again in upload.

A database sealed under its customer's key is stored inside its own envelope,
which this server may not open; the copy checks the frame around it.

## 11. Tests

| Suite | Covers |
|---|---|
| `core::backup::*` unit tests | Manifest resolution, archive round-trip and corruption, part cutting, bundling, timestamps |
| `core::backup::pitr_tests` | Staging, concatenation, exact-LSN cuts, transactions split across a checkpoint, and the fuzzy-copy-plus-replay claim |
| `core::backup::copies_tests` | Full snapshots by count and age, retention with shared objects, snapshots cut short; sealing, wrong and missing keys, rotation, altered objects; the second copy: resumed, damaged at either end, following retention, restored from. Against the in-process store, no network |
| `tests/s3_backup_minio.rs` | SigV4 against a real server: signing, path escaping, multipart, batch delete, streaming, pooling; plus an opt-in probe of the TLS path against real AWS |
| `tests/s3_backup_end_to_end.rs` | Backup and restore a live database, reopen it, and query it — including under concurrent writes, with a point-in-time target, after retention has pruned, after a corrupted snapshot failed a previous attempt, driven only by the background scheduler, and across a staging suspension |
| `tests/s3_backup_scale.rs` | Opt-in volume test: a many-part multipart upload of incompressible data, restored and compared byte for byte |

The last two are skipped unless `RDB_S3_TEST_ENDPOINT` is set:

```sh
docker run -d --rm -p 19000:9000 \
  -e MINIO_ROOT_USER=testkey -e MINIO_ROOT_PASSWORD=testsecret123 \
  quay.io/minio/minio:latest server /data
curl -s -X PUT --aws-sigv4 "aws:amz:us-east-1:s3" \
  --user testkey:testsecret123 http://127.0.0.1:19000/rdbtest

RDB_S3_TEST_ENDPOINT=http://127.0.0.1:19000 \
RDB_S3_TEST_BUCKET=rdbtest \
AWS_ACCESS_KEY_ID=testkey AWS_SECRET_ACCESS_KEY=testsecret123 \
  cargo test -p rasterizeddb_core --features s3_backup
```

MinIO is reached over plain HTTP, so the encrypted transport is covered
separately by `reaches_real_s3_over_tls`, which is opt-in because it talks to a
third party. It needs no credentials — it uses the published example key, whose
rejection *as a parsed S3 error* is what proves the handshake, virtual-host
addressing and response parsing all worked:

```sh
RDB_S3_TLS_PROBE=1 cargo test -p rasterizeddb_core --features s3_backup \
  --test s3_backup_minio reaches_real_s3_over_tls
```

## 12. Before running this in production

Things the implementation cannot do for you:

- **Set a lifecycle rule for incomplete multipart uploads.** The service aborts
  its own uploads on any error it survives to handle, and reaps orphans from a
  previous run at start-up (§10.5) — but a database that is killed and never
  restarted has nobody to do that for it. A one-line bucket rule covers the
  remainder.
- **Restrict the credentials.** The client needs `s3:PutObject`,
  `s3:GetObject`, `s3:DeleteObject`, `s3:AbortMultipartUpload`,
  `s3:ListBucket` and `s3:ListBucketMultipartUploads` on the prefix, and
  nothing else. The second copy (§10.19) needs the same on its own prefix. A
  server that only restores needs `s3:GetObject`; give it `s3:PutObject` and
  `s3:DeleteObject` on `<prefix>/readers/` too, so that retention waits for it.
- **Verify a restore, on a schedule.** `VERIFY BACKUP` does the whole drill
  in one statement: it restores the newest snapshot and its archived log (or
  `FROM SNAPSHOT '<id>'`, `AT LSN n`, `AT TIME '<t>'`) into a scratch
  directory beside the data directory (or `TO '<dir>'`), reading every
  archive checksum to its end; opens the copy; runs `rdb_verify_database` on
  it (every value of every table read back, every index and the filter
  checked against the rows); and removes the directory. It returns one row
  per table and **fails** if the restore or any table did, so a cron job only
  has to check the exit status. `--s3-verify-hours N` runs it every N hours
  inside the server and reports to the log and `/metrics`
  (`rdb_backup_verify_passed_total`, `_failed_total`, `_last_ok`,
  `_last_timestamp_seconds`). Each run downloads a full snapshot and needs
  its size free on disk, which is why it is off by default. A backup nobody
  has restored is a hypothesis.
- **Decide the recovery point objective.** `--s3-wal-flush-secs` is it: the
  default of 300 means a lost host can lose up to five minutes of write
  history. Lowering it costs two more requests per flush.

### 12.1 Scale

`tests/s3_backup_scale.rs` pushes deliberately incompressible data through the
real upload and download paths and compares the result byte for byte — not by
length, because a multipart upload that assembled its parts out of order
produces an object of exactly the right size. It has been run at 853 MiB across
171 parts.

What that does not cover is duration. A multi-hour snapshot against a remote
endpoint crosses credential expiry, and temporary credentials are refreshed by
the process that supplied them, not by this client. Run a snapshot and a
`--restore-to` against a production-sized copy over your real endpoint before
relying on it.

## 13. Not done

- **Content-defined pieces.** Pieces are cut at fixed offsets (§10.15). A
  table that grows at its end or is rewritten in place keeps its other pieces;
  one whose bytes shift (a compaction rewriting it) uploads all of them again.
- **Resuming a copy inside an object** (§10.19). It resumes at the object.
- **Detecting a rolled-back catalogue** (§10.18).
- **Restoring a single table.** The unit is the database directory.
- **Parallel segment download on restore.** Bundles are fetched in order; a
  restore is bounded by decompression and disk rather than by round-trip
  latency, but a very long archived history would benefit.

## 14. Standby

A standby keeps a closed copy of one database of *another* server — a
database created there with `CREATE DATABASE`, which lives whole in
`<location>/<name>` with a log of its own — continuously current, from that
server's backup prefix alone. The follower reads the prefix with its own
bucket, endpoint, region and credentials (`BackupConfig`); only the prefix is
the source's. The source does not know it is being followed.

It exists for per-database high availability, and it is physical on purpose.
Statement replication runs every statement again on the replica, where
`NOW()` and `RANDOM()` give other answers, and the copies drift. The archive
holds the source's redo log as written, so the copy is byte for byte what the
source committed, up to the last bundle it shipped.

```sql
STANDBY FOLLOW DATABASE shop FROM S3 PREFIX 'shards/shard-07';
SHOW STANDBY STATUS;        -- name, source_prefix, state, applied_lsn,
                            -- primary_lsn, lag_secs, last_round_at, last_error
STANDBY PROMOTE shop;       -- a last round, then `shop` is a database here
STANDBY RESEED shop;        -- throw the copy away, seed it again
STANDBY STOP shop;          -- stop following and remove the copy
```

All five need a superuser of the default database (`pgwire::privileged_statement`
answers `STANDBY` for them, `SHOW STANDBY STATUS` included: it names other
servers' prefixes). They need the server to have a backup destination
(`--s3-bucket`). `FOLLOW` is refused when a database of that name exists here.
`state` is one of `seeding` (replayed short of the snapshot's window end),
`following`, `reseeding` (past a change the log cannot replay, waiting for or
taking the snapshot after it, §15), `needs reseed`, `failed` and `promoted`. `lag_secs` is now less
the `archived_at` of the last bundle applied, so it grows while the source is
idle too; it is empty for a promoted database. Rounds run every
`--s3-standby-round-secs` (5); `STANDBY PROMOTE` always runs one more first.

### 14.1 Seed

From the newest snapshot whose windows name the database: its entries under
`<name>/` (and its incremental objects there) are unpacked, nothing else, and
the bundles that snapshot needs are replayed exactly as a restore replays
them — `segment_needed_by`, the window's `start_lsn` as `copied_at`, the torn
tail cut before the first replay. Refused, before anything is downloaded, for
a snapshot without `first_segment_sequence`, a window the catalogue does not
reach yet, a table the snapshot left out or keeps on a key/value store (no
log to follow), and a database with tables on another storage location (a
log of its own, not followed).

### 14.2 Rounds, and the transaction split across two bundles

Each round reads the catalogue, takes this database's bundles with a sequence
past the last one applied, and replays them. Replay applies a record only
when its transaction's commit marker is in what it replays (§6.2), so a round
ending at bundle N would discard a transaction whose commit is in N+1, and the
next round would never see its records.

A round therefore keeps a **carry**: the log from the first record of the
oldest transaction it left open to the end of what it replayed. The next round
replays the carry and then the new bundles. That is the whole suffix of the log
from that point, in order, so it gives exactly what one replay of everything
since the snapshot would:

* for any byte, the last committed record that writes it is either after the
  carry's start — replayed again, last — or before it, and then nothing the
  round replays writes that byte at all;
* every record before the carry's start belongs to a transaction that
  committed (and was applied) or never will;
* the committed records inside the carry are applied twice, which physical
  redo allows only because everything after them is applied again too. A carry
  of the open transaction's own records would replay them after newer
  committed writes that followed them in the log, and an older write would
  land over a newer one;
* barriers keep their meaning: one that commits in a later round empties its
  file at that round's start (its commit is past `copied_at`), which removes
  what earlier rounds applied before it, as one replay would have voided it.

A transaction that never commits would hold the carry open for ever. One
still open after 64 more bundles, or whose carry would pass 1 GiB, is given up
on: dropped from the carry, its id remembered. A commit for it arriving later
stops the follower with `needs reseed` — the records it needed are gone —
rather than applying part of it.

Each round's progress goes to `<name>.state`, checksummed: the new carry is
written first, the progress file naming it next, the old carry last. A crash
anywhere leaves a progress file whose carry exists, and the next round replays
the same suffix again, which is the same argument as above. A restart resumes;
it never reseeds.

### 14.3 Gaps, and later snapshots

Bundles are found by the catalogue's sequence, never by LSN, so a snapshot the
source takes later changes nothing for the follower. Retention deletes the
bundles below the oldest snapshot it keeps. Each round records the catalogue's
next sequence as it read it; when a later read finds every bundle below some
higher number gone, a bundle the follower never read — possibly this
database's — went with them, and the follower stops with `needs reseed`
instead of replaying around the hole. So is a bundle record that names a file
the copy does not have and whose start the log does not cover (see 14.5).
Reseeding is always explicit.

### 14.4 Promote

A last round; then the same leftovers a restore removes go (the replay file,
the live log name, `wal_archive`, the instance id), and replication's files,
which are the source node's; the log's `.lsn`/`.txn` marks are carried past
what was replayed; the pool file is pointed at `<location>/<name>`; the
restore's incompatibility fence is applied; and the directory is adopted by
the catalogue through `DatabaseCatalog::adopt_directory`, the path `CREATE
BRANCH` publishes a built copy with. It is then discovered by its directory
at every start like any database. A promotion a stop interrupts is finished at
the next start.

### 14.5 Layout and isolation

Everything is under `<location>/.rdb_standby`: the followed set
(`~standby.json`), and per database the copy (`<name>/`), its progress, its
carry and a round's replay file. A leading dot is no database name, so the
catalogue never discovers a copy, and the directory is in the snapshot's
`EXCLUDED` list, so the follower's own snapshots, pool scan and staging walks
skip it. A copy is never opened before its promotion, so no log of it is
registered and the follower's own archive never sees it.

### 14.6 Limits

* Tables on a key/value store or outside the database's directory are refused
  at `FOLLOW`, and at an automatic reseed (the copy is then `failed`).
* `lag_secs` grows while the source is idle.

## 15. Changes the log does not describe

Replay rebuilds a database only from what its log says. A few operations
changed a database's files without saying it, and a point-in-time restore or
a standby that replayed across one came back wrong or without a table, with
no error. Each is now either written to the log, so replay does it, or fenced,
so no replay crosses it.

### 15.1 Replayed

* **Copies** (`RENAME TABLE`, the `ALTER` rewrites' backups and their
  restore, block DDL, `STORAGE MOVE`'s copy): the copy is written as before,
  then `log_copied_file` writes the new file's bytes into its directory's log,
  committed every 64 MiB, before anything writes the file again. A replay
  rebuilds it from byte 0 at that point in log order. (Writing the copy itself
  through logged appends changed what `DROP COLUMN`'s crash recovery found
  on disk and failed its power-cut test, so the copy's own write path is
  untouched.)
* **Truncation** by compaction and by a move emptying a leftover
  destination: `StorageIO::truncate_logged`, a `FLAG_TRUNCATE` record logged
  and synced before the cut, which replay applies as a `set_len` at its place
  in log order. A copy's files end at the source's lengths, and records from
  before the cut no longer grow a file back. Only where everything written
  to the file afterwards is logged too: replay makes the cut and then has only
  the log to rebuild from. A mirror's resync (a cut, then a rewrite around the
  log) keeps the plain `truncate`.
* **`DROP DATABASE` and a database created again under the name**: the new
  database's log begins with a `created` fence (below), and replay crosses it
  by emptying the directory. The dropped log's commit sequence and next
  transaction id are kept under `<location>/.rdb_stream_marks/<name>` and the
  new log resumes past them, so the stream's LSNs never repeat and one
  generation's markers never commit the other's records.

### 15.2 Fenced: generations

Every database directory has a generation, an id in `db_generation`. A
directory gets a new one, and its log a **fence** record (`FLAG_FENCE`,
committed and synced, naming the generation and its kind), whenever its files
change in a way no record describes:

| Event | Kind |
|---|---|
| A database being created (first open of an empty directory) | `created` |
| A directory first opened with no generation (an existing database after the upgrade, a branch, a promoted standby, any adopted directory) | `replaced` |
| `RESET` / `PROMOTE BRANCH` (the swapped-in directories lose their generation) | `replaced` |
| The end of an import's unlogged load | `replaced` |
| `STORAGE MOVE TABLE` | `replaced` |
| A table placed outside the database's directory (another location, a key/value store) | `replaced` |

The fence is written before the file, and both under the relocation gate a
snapshot holds while it copies, so a snapshot copies one generation's files
and records it (`SnapshotEntry.generations`). Each archived bundle's fences
go into the catalogue (`Manifest.fences`, which makes it version 5).

A replay is given the generation of the files it replays onto
(`wal::plan_generations`). It skips everything up to that generation's own
fence and crosses a `created` fence by emptying the directory. It stops at a
`replaced` fence: the records before it describe files that are not there
after it.

* **Restore.** Before anything is downloaded, `Manifest::blocking_fence` asks
  whether a `replaced` fence lies between the chosen snapshot and the target
  in any database. A target past one starts from a snapshot taken after it
  (the usual newest-at-or-before rule finds it when one exists). Otherwise the
  restore is refused, naming the nearest restorable points: the last instant
  before the fence from the same snapshot, and the first snapshot taken after
  it, or that none is taken yet. The replay checks the same thing again and
  refuses rather than stop short.
* **Snapshot.** The backup service takes a snapshot about a second after any
  `replaced` fence in its location (`FENCE_SNAPSHOT_DELAY_MS`), retrying with
  backoff, and at start when a database's current generation is in no
  snapshot. The window in which a point is unrestorable is therefore the
  length of one snapshot.
* **Standby.** A round that reaches a `replaced` fence applies everything
  before it, then goes `reseeding`. It waits for the first snapshot that
  copied the generation the fence started, or a later one, and seeds itself
  from that snapshot with no statement needed. `reseeding` is recorded in the
  followed set, so a follower killed in the middle of that reseed seeds again
  at its next start.

### 15.3 Audit

Every path that writes a database's files around its log, and how it is
covered:

| Path | Cover |
|---|---|
| `copy_files_between` (rename, `ALTER` rewrite backup and its restore, block DDL) | Copied bytes logged after the copy (15.1) |
| `copy_between` (`STORAGE MOVE` and `REBALANCE`, to a directory or a store) | Logged emptying and copied bytes in the destination's log, and a `replaced` fence in the database's own log (the table left this stream) |
| Compaction's tail cut, `copy_between`'s emptying | `truncate_logged`: a `FLAG_TRUNCATE` record |
| A partition map's torn-tail cut, a failed append's cut back | Plain `truncate`, as before: they cut bytes no committed record wrote |
| Rebuilding a file in a backup location | A new file in place of the old one, whose records in that location's log are void; in the file itself, through that log, when it is open elsewhere |
| Barrier-voided deletes (`DROP TABLE`, a rename's old files, rewrites) | Already logged barriers |
| Bulk load (`IMPORT`, `core::bulk_load`) | `replaced` fence at the import's end |
| Branch copy, restore-to-branch, `RESET`/`PROMOTE BRANCH`, start-up's promote recovery | Branch drops the generation file; `attach`/`finish_promote` forget it; the open fences `replaced`. A branch's own replay of its parent's log honours generations too |
| `DatabaseCatalog::adopt_directory` (branch publish, standby promote) | Generation forgotten; the open fences `replaced` |
| `DROP DATABASE` and create again | `created` fence + counters carried (15.1) |
| Pool placement of a new table outside the directory (`STORAGE PLACE`, a location policy) | `replaced` fence at placement |
| Pool, key/value registry, prepared-transaction and shard files rewritten by rename | Configuration, not data: a placement change that moves data is fenced above; the rest is node state |
| Index-store snapshots, paged index runs, durable floors, the lock file | Not in snapshots; rebuilt or derived at open |
| Status-log reservation and settled sidecar | Logged (`log_and_commit`), or a checksummed cache rebuilt when wrong |
| Staged `.tmp` appends | No write path stages; a snapshot refuses a fold during its copy |

Not covered, and refused rather than served wrong: a table on a key/value
store has no log at all, so it comes back as of the snapshot that copied it,
as before, and a standby refuses to follow one.

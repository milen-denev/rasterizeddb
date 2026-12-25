# Running RasterizedDB where data loss is not an option

What the engine guarantees, the settings that turn its best efforts into
guarantees, what to watch, and what it does **not** yet promise. Read the last
section before you sign anything.

The standard here: **no silent loss and no silent wrong answer**. A failure
may stop writes, or fail a statement, or page someone; it may not return
success for something that did not happen.

## 1. What holds by default

- **A commit that returned is on disk.** `synchronous_commit` is on: the
  write-ahead log is fsynced before the client is told. Every log record
  carries a CRC; replay stops at the first one it cannot read whole, so a
  power loss can lose only the tail that was never acknowledged.
- **A failed fsync stops commits.** The kernel drops pages whose write failed,
  so retrying a failed fsync would report success for bytes that are gone. A
  log whose sync fails is *poisoned*: it refuses every later commit until the
  server restarts and replays (`wal_poisoned` in `SHOW STATS`, `/readyz` 503,
  `rdb_wal_poisoned` in `/metrics`). Disk full during a commit is SQLSTATE
  `53100`.
- **Damage in the middle of the log refuses to open** rather than
  truncating history. `--wal-truncate-damaged` exists for a human who has
  decided otherwise.
- **Crash ordering is tested against power loss, not process kills.** The
  power-loss harness (`core/power_loss`) images a directory as a power cut
  could leave it (each file at its last completed sync, unsynced pages kept
  or dropped, directory operations reverted) at named points, and the suites
  open every image.
- **A panic loses one statement, not the server.** A statement that panics
  is rolled back and reported; a background task's panic is caught and
  logged with its backtrace.
- **Backups verify their own checksums to the end** of every archive on
  restore; point-in-time recovery to an LSN or a time.

## 2. The mission-critical profile

Each setting below trades something (named) for a guarantee. All are off or
lenient by default because the default suits development and single nodes.

| Setting | Guarantee | Cost |
|---|---|---|
| `--synchronous-commit on` (default) | an acknowledged commit survives power loss | one log fsync per commit |
| `--replication-mode quorum:N` (N a majority of the other nodes) | a commit is applied on N peers before it returns | a round trip per commit |
| `--replication-strict` | a commit its peers miss **fails** (`08007`) instead of succeeding with a warning; paused peers still count; a node that cannot see N peers refuses writes (`25006`), so the minority side of a clean partition cannot fork history (concurrent writes on connected nodes still can: docs/replication-guarantees.md) | write availability: the minority side of a partition stops writing |
| `--replication-ack-timeout-ms 0` with strict | waits without bound, as PostgreSQL's synchronous replication does; the client never sees success before the peers have it | a lost peer blocks writes until it returns or the mode is changed |
| `--statement-timeout-ms 30000` | a runaway query fails (`57014`) instead of holding locks and memory | long reports must `SET statement_timeout` |
| `--idle-in-transaction-session-timeout 60000` | an abandoned transaction does not hold locks for ever | clients that idle in a transaction are disconnected |
| `--s3-wal-flush-secs 60` | a lost host loses at most a minute of history (RPO) | two S3 requests a minute |
| `--s3-verify-hours 24` | the backup is restored, opened and read back every day | a full snapshot download a day, and its size free on disk |
| `--ops-listen 127.0.0.1:9187` | probes and metrics for the orchestrator and the pager | none until scraped; bind it to a management network |
| `--log-level warn` | warnings reach the log (the default is `error`) | log volume |
| `--data-checksums on` | new tables keep a CRC per row; damage on disk is found by `rdb_verify_*` and `VERIFY BACKUP` | a 16-byte logged write per row written; no in-place column updates on those tables |
| `--write-min-free 1GiB` | the disk never fills under the log: below the floor, INSERT, UPDATE, CREATE TABLE/INDEX and ADD COLUMN fail with `53100` before writing; reads continue, and DELETE, DROP TABLE, TRUNCATE and VACUUM still run to give space back; what peers or the Raft log committed is still applied | writes stop with that much disk left; the disk is read once a second, so a burst can pass the floor by a second of writes |
| `--data-checksums-verify on` | a query never serves a row whose bytes changed on disk: a scan that reads one fails with `XX001` naming the table and row (docs/data-checksums.md) | each row a scan reads is read once more and its CRC computed |
| `--scrub-interval-hours 24` | every row is read back daily and checked; damage and unreadable sectors are found while backups still hold the rows | disk bandwidth up to `--scrub-rate-mb` (32 MiB/s) for the length of a pass, and a CRC per row |
| `--repair-from-peers on` | with replication, a row the scrub finds damaged is rewritten from a peer's copy with the same checksum (docs/data-checksums.md) | for each table with damage, a read of it on the peer and the copies over the link |
| `--vacuum-precise-horizon on` | a long transaction holds back only the versions it can still see, so a report left open does not let updated tables grow for its whole length (docs/mvcc.md) | a copy of each live snapshot while it lives, and a pass over them per version the oldest-snapshot bound would hold |
| `--storage-check refuse` | the start refuses a data directory on a memory file system (tmpfs, ramfs) or mounted with write barriers off (`nobarrier`, `barrier=0`), where an fsync's promise does not hold; cautions (NFS/CIFS/FUSE, ext4 `data=writeback` or `errors=continue`, btrfs `nodatasum`) are logged. The default is `warn`, which logs both | a start on such a mount needs `--storage-check warn` (an explicit acceptance) |
| `--slow-sync-warn-ms 1000` (the default, in no profile) | a log fsync slower than this is counted (`rdb_wal_syncs_slow_total`) and warned about, at most once in ten seconds per log: a disk failing slowly shows before it fails | two clock reads per fsync; `0` turns it off |
| `--memory-limit 90%` | a runaway aggregate, sort or result fails (`53200`) instead of the kernel's out-of-memory killer ending the server and every session: past the limit it first drops the query cache and hands freed pages back, which costs cache misses rather than a statement (and is all it can do when no statement runs); still past it, the client statement holding the most (by what its scans and groups charged) is ended, and a second later every one if memory has not come down | the charge is an estimate taken per scan batch, so a statement whose memory is elsewhere may be missed (the oldest is chosen when none charged); one thread reads the process's memory (without mapped files) ten times a second. Statements of 1 MiB and more, and reads of rows that large, wait for memory under this limit before they start, up to 30 s, then fail with `53200`; `RDB_LARGE_MESSAGE_ROOM=0` turns that off |
| `--memory-guard-drop-caches on` (the default) | past `--memory-limit` the query cache is dropped and freed pages handed back before any statement is ended | queries the cache would have answered scan again until it refills; `off` ends a statement at once instead |
| `--query-cache-bytes SIZE` (default automatic) | the query cache holds at most this; automatic is 256 MiB, or a sixteenth of the memory the process may use when that is less (about 120 MiB on a 2 GB machine) | a smaller cache answers fewer repeated predicates from memory |
| `--statement-memory 1GiB` (not in the profile) | one statement cannot hold more than this: past it, it fails with `53200` before memory runs short for everyone. Per session `SET statement_memory = '256MB'`, per role `ALTER ROLE app SET statement_memory = '256MB'`, per connection `options=-c statement_memory=256MB`; `0` is off | a statement that needs more fails instead of running; the charge is an estimate per scan batch, per 1024 groups and per 256 rows an `UPDATE` or `DELETE` writes |
| `--profile mission-critical` | all of the above at once, where not given explicitly (docs/profiles.md) | the sum of the above |

Example:

```sh
rasterizeddb_core --location /var/lib/rdb \
  --synchronous-commit on \
  --replication --node-id 1 --peer 'two@10.0.0.2:61171' --peer 'three@10.0.0.3:61171' \
  --replication-mode quorum:1 --replication-strict \
  --statement-timeout-ms 30000 --idle-in-transaction-session-timeout 60000 \
  --s3-bucket rdb-backups --s3-wal-flush-secs 60 --s3-verify-hours 24 \
  --ops-listen 127.0.0.1:9187 --log-level warn
```

With three nodes and `quorum:1` + strict, every acknowledged commit is on at
least two machines, and a single node cut off from both others stops taking
writes.

## 3. What to watch

| Signal | Where | Act when |
|---|---|---|
| a log is poisoned | `/readyz` 503, `rdb_wal_poisoned`, `SHOW STATS` | at once: check the disk, then restart (replay recovers) |
| writes refused for missing peers | `/readyz` 503, `rdb_replication_strict_refusals_total` | a peer is down or partitioned |
| commits whose peers missed them | `rdb_replication_ack_timeouts_total`, client `08007` | a peer is slow or gone; those commits are on this node |
| replication lag | `rdb_replication_max_lag_records` | sustained growth |
| apply failures and gaps | `rdb_replication_failures_total`, `_gaps_total` | any |
| backup verification | `rdb_backup_verify_last_ok` = 0, `_last_timestamp_seconds` old | any failure, or none in 2 intervals |
| disk under the write floor | `/readyz` 503, `rdb_write_floor_low` = 1, `rdb_write_floor_free_bytes`, client `53100` | at once: free space or grow the disk; writes resume within a second |
| statements ended for memory | `rdb_memory_guard_cancels_total`, `rdb_memory_resident_bytes` near `rdb_memory_limit_bytes`, client `53200` | any: find the statement in the log and narrow it |
| JavaScript workers ended | `rdb_js_workers_ended_total{why="crash"}`, client `38000` | any crash: the server log names the function and the database |
| checkpoints failing | `rdb_wal_checkpoints_failed_total` | sustained growth (the log is not shrinking) |
| a panic | server log `panic at …` | any: report it with the backtrace |
| a disk failing slowly | `rdb_wal_syncs_slow_total` growing, `rdb_wal_sync_max_seconds` in seconds, `rdb_wal_sync_seconds_total / rdb_wal_syncs_total` (mean fsync) rising | check the device (smartctl, kernel log) and plan its replacement |
| damaged rows | client `XX001`, `rdb_rows_checksum_failed_total`, `rdb_scrub_damaged_rows_total`, `rdb_scrub_unreadable_rows_total`, `rdb_scrub_last_ok` = 0 | at once: `rdb_verify_table` names the rows; with peers, `rdb_scrub_repaired_rows_total` counts those rewritten from a peer and `rdb_scrub_repair_failed_rows_total` those left to restore from a backup; check the disk |
| storage set up unsafely | `rdb_storage_unsafe_findings` > 0, `storage check:` lines at start | fix the mount before trusting a commit to it |

Liveness probe: `/livez`. Readiness for write traffic: `/readyz`. Since 1.2.10
the port answers from before the databases open to the end of a stop:
`/readyz` is 503 with `starting: ...` until every SQL listener accepts, and 503
with `stopping: ...` once the server was told to stop, while `/livez` stays 200.
Any answer other than 200 is "not ready"; do not take one for a server that is
up.

## 4. Checking the data itself

- `SELECT rdb_verify_database()` (superuser): every value of every table read
  back and decoded, every index and the filter checked against the visible
  rows (a missing entry is rebuilt in place and reported). One row per table;
  a failing table is also an `XX001` notice and an error in the log. Run it
  after an incident, before a major upgrade, and on a schedule against a
  restored copy (which is what `VERIFY BACKUP` does).
- `VERIFY BACKUP` restores the newest snapshot and log into a scratch
  directory, runs the same verification on it, and removes it; the statement
  fails if anything did. `--s3-verify-hours` schedules it.
- `REPLICATION CHECK` compares row counts and checksums of every table
  between nodes, reading large tables in primary-key slices. Run it while the
  nodes are quiet.

## 5. What is not promised yet

Stated plainly so nobody discovers it in production:

1. **Row checksums cover new tables only.** `--data-checksums on` (in the
   profile) gives each new table a CRC per row (docs/data-checksums.md),
   checked by every scan (`--data-checksums-verify`), the daily scrub,
   `rdb_verify_*`, `VERIFY BACKUP` and `VACUUM FULL`. A single-row index
   lookup is not checked on read. Tables created before it keep none until
   rewritten, and memory or key/value tables keep none. A damaged row is
   found and refused; it is repaired only with replication peers holding a
   byte-identical copy (`--repair-from-peers`), otherwise restore it from a
   backup.
2. **Multi-primary replication is not consensus.** Strict mode stops a
   minority from writing, but a commit that returned `08007` on one side is
   not undone, and two nodes that write the same rows while both are
   connected still commit both (docs/replication-guarantees.md). A
   history in which such a pair cannot both commit is certified mode
   (`--raft-mode certified`, docs/certified-replication.md), in the default
   build.
3. **Rolling upgrades are tested one release apart.** The nightly
   correctness run (`tools/compat/mixed_version.py`) replicates between the
   latest release and the current build, both ways, and fails on any
   difference. Replication carries statements, so a newer node can still
   send SQL an older one does not parse; that stops the stream visibly
   rather than diverging. Across more than one release, upgrade a cluster by
   stopping writes, upgrading every node, and starting them together.
4. **Statements replicate, not row images.** A non-deterministic function in
   a write (`now()`, `random()`) is warned about, not refused; keep them out of
   replicated writes or pass values in from the client.
5. **DDL that rewrites a partitioned table is not transactional**; the rest of
   DDL is.
6. **The PostgreSQL 17 differential is reported, not yet gating** in CI
   (`.github/workflows/correctness.yml`). The metamorphic oracles and the
   filter's property suites do gate.

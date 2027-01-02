# Checking a data directory for damage

A disk that lies, a copy taken by hand while the server ran, a file shortened
by something else, or a fault in the server can leave a row's pointer naming
bytes that are not the row. This page says how to look, and what the choices
are when something is found.

## When to look

- The log has a line that names this page: rows of a table overlap, or a rows
  file is longer than what is accounted for.
- A query fails because a row could not be read, or `VACUUM FULL` is refused
  because a row "lies outside" the file or "overlaps the row before it".
- Before you put a directory you do not trust to use: an old copy, a disk that
  had errors, a machine that lost power with write caching on.

Look **before** the table is compacted. A compaction drops the records most
findings rest on. To hold the automatic one off meanwhile:

```sql
SET CONFIG auto_compact.enabled = off;
```

## How to look

```
python3 tools/datacheck/datacheck.py --names /var/lib/rasterizeddb
```

It only reads, and runs beside a server. Its exit status is 0 for no trace of
damage, 1 for a leftover that harms no row, 2 for harmed rows, 3 when it could
not tell. See [tools/datacheck](../tools/datacheck/README.md) for what it cannot
see: exit 0 is not proof that every row is there.

Other checks, each of which sees something else:

- `SELECT rdb_verify_table('t')` reads every row on a running server. A
  failure is meaningful. An `ok` is not proof for a table without
  [checksums](data-checksums.md): a pointer that names another whole row reads
  well.
- Count, or compare by primary key, against what you know from elsewhere: a
  replica, an export, the system the rows came from. This is the only check
  that finds a row nothing is left of.
- `VERIFY BACKUP` proves that a backup can be restored, not that the rows in
  it are right: a backup of a damaged table is a good copy of the damage.

## What the server does by itself

It does not guess at rows. The one repair it makes is of a row that does not
match its checksum, from a peer's copy, where
[that is on](data-checksums.md). Otherwise:

- `VACUUM FULL` and the automatic compaction refuse a table with a row outside
  the file or over another one, and change nothing.
- When a rows file turns out longer than the server has accounted for, the
  extra bytes are left where they are and new rows go after them. Until the
  server is restarted, no row is written there and the table is not compacted
  (`VACUUM FULL` is refused). **After a restart they count as free room**, and
  can be written over, so copy the directory first. A statement that writes
  the table anew, such as some forms of `ALTER TABLE`, leaves them out too.
- In a table whose rows overlap, freed room is not reused, so that new rows are
  not written over bytes an old row may still have there. The file grows until
  the table is mended. With millions of rows scattered over the file, the
  server cannot look at all of them for this; the log says so once, and
  datacheck does look at them.
- Records of a write that was cut short before it committed are not rows. A
  compaction drops them with a warning.

New rows in such a table are stored and read back as usual.

## When rows are harmed

First, whichever way you go on:

1. **Stop the server cleanly**, not with `kill -9`. The next start writes what
   the log holds to the places the pointers name, which may be other rows'.
   A clean stop leaves the files as they are.
2. **Copy the whole directory**, and keep the copy untouched until you are
   done. Try everything on another copy.

Then choose. None of these is right for every case:

| Choice | Gives back | Costs |
| --- | --- | --- |
| Restore to a moment before the damage ([S3 backup](s3-backup.md)) | every row as it was then | what was written since, which you carry over yourself |
| Take the missing rows from a replica or an export, by key | the rows it has | you have to know which rows are missing; a replica made from the damaged files has the damage |
| Keep the readable rows: copy them to a new table, and drop the old one | what can be read; a full read may fail, and then it is copied by ranges of the key | the harmed rows, for good |
| Rebuild rows from the copied files by hand | some of what datacheck lists as `found elsewhere` or `in the log` | work by someone who knows the file format, and no promise; there is no tool for it |

Restore into another directory, not over the damaged one:

```sql
RESTORE DATABASE TO '/var/lib/rasterizeddb-restored' AT TIME '2026-08-20 10:00:00';
```

The moment has to be before the damage, which can be older than the day it was
found. Restore, run datacheck on the result, and go further back if it finds
the same. Snapshots are dropped after a while
(`--s3-retain-snapshots`, 0 keeps all): raise it until you are done.

After that, compare by key once more, and make a new backup. Tables that matter
can be made with [checksums](data-checksums.md), which find a row that is not
what was stored.

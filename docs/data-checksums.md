# Row checksums

`--data-checksums on` (or `--profile mission-critical`) makes every table
created from then on keep a CRC-32 of each row's stored bytes in
`<table>_crc.db`. `rdb_verify_table` / `rdb_verify_database` and
`VERIFY BACKUP` read every visible row whole and compare, so a byte that
changed on disk after it was written (a failing drive, a bad controller, a
stray write) is reported instead of being served as data. Without
checksums, damage that still decodes as a valid value goes unnoticed.

## The file

One 16-byte entry per pointer slot: the row's position, its length and the
CRC of its bytes. An entry is written in the same write-ahead-log transaction
as the row it describes, so a crash keeps both or neither.

An entry is compared only when the slot's pointer still names that position
and length. A row whose entry is missing or describes another row is
reported as **unchecked**, never as damaged. So a file that is lost, left
behind, or not carried by some operation costs coverage, not false alarms.

## What keeps it

| Operation | Entry |
|---|---|
| `INSERT`, relocating `UPDATE`, in-place `UPDATE` | written with the row |
| `VACUUM FULL` | checked before each move, carried to the new place and slot; a row that no longer matches keeps its old CRC and stays reported |
| partition reshape | written with each copied row |
| rename, drop, branch, backup, restore | the file goes with the table (`RENAMED_SUFFIXES`, the partitions' optional suffixes) |

## Costs

- A 16-byte logged write per row written.
- The in-place column update (a fixed-width `UPDATE` that overwrites only its
  columns) is turned off for checksummed tables: they take the general update
  path, which writes the row and its entry together.
- A check reads every visible row whole.

## Limits

- Only tables created while it is on. An existing table keeps none until it is
  rewritten.
- File-backed tables only: memory and key/value tables report "not kept".
- Queries check rows as they read them only with `--data-checksums-verify on`
  (below); otherwise the checks are `rdb_verify_*`, `VERIFY BACKUP` (run it on
  a schedule with `--s3-verify-hours`), `VACUUM FULL` and the background scrub
  (`--scrub-interval-hours`).

## Checking on read

`--data-checksums-verify on` (in the mission-critical profile; `SET CONFIG
data_checksums.verify = on` on a running server) has every scan compare each
row it hands out with its entry before the row is used, and fail the
statement with `XX001 data_corrupted` naming the table, the slot and the
position, instead of serving a row whose bytes changed on disk. A row no entry
describes (written before the table kept checksums, or in flight in an open
transaction) is served unchecked, as `rdb_verify_*` counts it.

- Covered: every scan (`SELECT`, `COUNT`, aggregates, `ORDER BY … LIMIT`,
  joins, `UPDATE`/`DELETE` reading their targets), cached or not.
- Not covered: a lookup that reaches one row through an index without a scan,
  and the prefilter's decisions about which rows to read at all. The scrub and
  `rdb_verify_*` still read those rows.
- A mismatch is read again, entry and row, twice before it is reported, so an
  in-place update caught between writing a row and its entry is not called
  damage.
- Costs: each row a scan hands out is read whole once more and its CRC
  computed, and the batch's entries are read in one read. Counted in
  `rdb_rows_checksum_verified_total` and `rdb_rows_checksum_failed_total`.

## The background scrub

`--scrub-interval-hours N` (the mission-critical profile sets 24) reads every
row of every table back every N hours, at most `--scrub-rate-mb` MiB a second
(default 32), comparing it with its checksum where the table keeps one and
counting rows the disk can no longer read where it does not. Disks lose data in
clusters and silently, and a row nobody reads is found damaged only when the
backups that held it have expired; the scrub finds it while they have not.
Findings are an ERROR in the log per table (a WARN for a table whose damaged
rows were all repaired from a peer) and `rdb_scrub_*` in `/metrics`
(`rdb_scrub_last_ok` = 0 after a pass that found anything, repaired or not:
the disk changed data either way).

## Repair from a peer

With replication peers and `--repair-from-peers on` (the mission-critical
profile sets it; `SET CONFIG scrub.repair_from_peers`), a row the scrub finds
damaged is asked of each peer by what its bytes should be: its length and the
CRC its entry holds. Replication applies the same statements on every node, so
the peer's copy of the row has the same bytes. The peer answers with its rows of
that length and CRC; this node checks each against the entry again.

A CRC is 32 bits, so in a large table some other row can share one. That row is
on this node too, intact, so a copy is used only where the peer holds more
copies of those bytes than this node does: the damaged row's bytes are there
once more, a colliding row's are not. Of what is left, the copy that agrees with
most of the damaged bytes is taken (a lone copy must agree with at least half of
them, unless the damaged bytes are wiped, when only a lone copy is taken). It is
written back through the table's log and read back. A row moved by an update
meanwhile is left alone.

A replicating node writes the values of `random()`, the clock functions and
column defaults into the statement it ships, so every peer stores the same
bytes. A row whose value a peer computed again (a volatile function of your own,
which replication runs as written) has no copy with its CRC, and stays reported:
restore it from a backup.
`rdb_scrub_repaired_rows_total` and `rdb_scrub_repair_failed_rows_total` count
both. The cost is a read of the table on the peer, and one here, for each table
with damage.

For a table made without checksums, and for what to do with damage no peer can
mend, see [Checking a data directory](checking-a-data-directory.md).

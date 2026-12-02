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
- Queries do not check rows as they read them; the checks are `rdb_verify_*`,
  `VERIFY BACKUP` (run it on a schedule with `--s3-verify-hours`) and
  `VACUUM FULL`.

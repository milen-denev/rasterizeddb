# datacheck

`datacheck.py` looks for damaged rows in the files of a data directory. It
needs Python 3 and nothing else.

```
python3 tools/datacheck/datacheck.py --names /var/lib/rasterizeddb
```

It opens every file for reading only, takes no lock and connects to nothing,
so it runs beside a server or on a stopped one. Beside a server it looks twice,
a second apart, and counts only what stood still. It prints counts. `--names`
adds a line for each table with a finding, and `--rows N` the first N slot
numbers of each finding. A value is never printed.

| Exit | Means |
| --- | --- |
| 0 | no trace of damage in the files |
| 1 | slots an earlier compaction emptied that carry a deleter which did not commit; no harmed row |
| 2 | harmed rows |
| 3 | nothing harmed was found, but a table could not be checked, or has equal rows and no key to tell by, or there was no table |

`datacheck.py --help` explains each finding.

**Exit 0 does not prove that no row was ever lost.** It cannot see:

- a row whose pointer record is gone. A compaction (`VACUUM FULL`, or the
  automatic one) drops what other findings rest on, so check before one runs,
  not after;
- a row replaced by another whole row, in a table with no primary key and no
  checksums. Equal rows in such a table are counted, not judged;
- keys of several columns, which are not compared;
- tables on a key/value store or in memory, and column files.

`python3 tools/datacheck/selftest.py` writes small directories, whole and
damaged, and checks what the tool says about each.

What to do with a finding: [docs/checking-a-data-directory.md](../../docs/checking-a-data-directory.md).

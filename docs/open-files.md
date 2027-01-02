# Open files

A server keeps the files of the tables it uses open: two handles for each file in use, and every table has at least three files. With many databases this adds up, and there are two limits it can meet: the process's own (`ulimit -n`, `LimitNOFILE=` in a systemd unit) and, on Linux, the machine's (`/proc/sys/fs/file-max`), which every program shares.

## The budget

Past a budget, the server closes the files of the tables that were not used lately. The next statement that uses such a table opens them again; nothing else changes, and no statement waits or fails because the budget is full. Files in use stay open even past it.

The budget is worked out when the server first opens a table file:

- three quarters of the process's hard open-file limit, less 2,048 kept for connections and logs, and
- at most a quarter of the machine's limit.

| Process limit | Machine limit | Budget |
|---|---|---|
| 524,288 | practically none (the usual systemd default) | 391,168 |
| 524,288 | 524,288 | 131,072 |
| 65,536 | practically none | 47,104 |

Set another at any time, and see the one in effect:

```sql
SET CONFIG storage.max_open_files = 50000;
SET CONFIG storage.max_open_files = 0;      -- worked out again
SHOW CONFIG;
```

The least it takes is 256. A budget smaller than what the busy tables need makes the server open and close files all the time: raise it, or the process's limit.

Partitions have a budget of their own, counted in partitions (`partition.open_budget`, [partitioning.md](partitioning.md)).

## When no file can be opened

If the process or the machine has no handle left, the server first closes a quarter of its table files and tries again. If that is not enough, the statement that needed the file fails with SQLSTATE `53000` (`insufficient resources`) and is rolled back; the server and its other sessions go on. Try the statement again once handles are free. A file that cannot be opened for another reason, such as its permissions or a failing disk, fails the statement with `58030`, and the server log names the file. A server that has no handle left for a table's files while it starts refuses to start and says so, rather than going on without the table.

## Windows

Windows has no limit of this kind, and files stay open there.

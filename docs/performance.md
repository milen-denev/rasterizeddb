# Performance: standard workloads, measured beside PostgreSQL

The README's transport figure (81,000–160,000 requests a second on a unix
socket) is a protocol echo: it measures the connection layer, not the
database. This page reports full workloads instead (TPC-C, TPC-H, YCSB, mixed
reads and writes, concurrency, data larger than memory, and recovery after a
crash). Each runs on the same machine, disk and client against RasterizedDB
and PostgreSQL 18, with the scripts to run it again.

Nothing here is an official TPC result. The TPC-C and TPC-H drivers are
[go-tpc](https://github.com/pingcap/go-tpc). They implement the transactions
and queries of the specifications, but the runs are not audited and skip parts
of the specifications (think times, full ACID tests, pricing). Read the
numbers as a comparison between two databases under the same conditions.

## 1.2.7 (2026-12-14)

The whole set again on the 1.2.7 build, in one session on a machine with
nothing else running. Both servers are faster here than in the 7 December
run below, PostgreSQL by more, so do not mix figures from the two runs: the
ratios in this section are this session's only.

Setup: i9-11900K (8 cores, 16 threads), 46 GB, one SATA SSD on USB 3 shared by
both databases, each server pinned to cores 0–7 and every client to 8–15,
synchronous commit on for both. RasterizedDB is the 1.2.7 build in the
release profile, without the PGO the published binaries have. PostgreSQL is
18.7 (`postgres:18`, glibc, `shared_buffers` 2 GB).

| Workload | RasterizedDB 1.2.7 | PostgreSQL 18.7 | Ratio |
|---|---|---|---|
| Point read as text, 256 connections (PostgreSQL protocol) | 487,000 /s | 92,500 /s | 5.3 |
| Point read prepared, 256 connections (native protocol) | 591,100 /s | 181,500 /s | 3.3 |
| 100-row range prepared, 256 connections (native) | 109,700 /s | 47,900 /s | 2.3 |
| `GROUP BY` over 1M rows, 64 connections | 82 /s | 44 /s | 1.9 |
| YCSB C, reads only, 64 clients | 275,600 ops/s | 314,400 ops/s | 0.88 |
| YCSB C, reads only, 16 clients | 138,200 ops/s | 347,700 ops/s | 0.40 |
| YCSB A, 50% updates, 16 clients | 12,400 ops/s | 94,300 ops/s | 0.13 |
| TPC-B (pgbench), 8 clients | 2,814 tps | 12,177 tps | 0.23 |
| TPC-C, 10 warehouses, 8 threads | 14,759 tpmC | 80,640 tpmC | 0.18 |
| TPC-H SF1, ahead or level | 9 of 22 | 13 of 22 | |

Reads by key and range lead at high connection counts, and by more as
connections grow: from 16 to 256 connections PostgreSQL's point reads fall by
about 40% while RasterizedDB's rise. Update-heavy mixes are behind, by more
than the 7 December ratios showed. No transaction failed on either server in
any cell.

### Reads at 16, 64 and 256 connections

One table of 1M rows (`id BIGINT PRIMARY KEY, name TEXT, score DOUBLE
PRECISION, qty BIGINT`), unix sockets, one client program for both servers
with one task per connection, every answer checked (none wrong). Queries a
second, the mean of two 5-second rounds with the order of the servers
swapped; the two rounds differ by up to about 15%.

| Query | Connections | Native | Over the PostgreSQL protocol | PostgreSQL 18.7 |
|---|---|---|---|---|
| Point read, sent as text | 16 | 168,000 | 236,800 | 165,400 |
| | 64 | 276,500 | 316,400 | 140,600 |
| | 256 | 246,100 | 487,000 | 92,500 |
| Point read, prepared | 16 | 523,300 | 225,200 | 313,000 |
| | 64 | 376,100 | 299,800 | 328,100 |
| | 256 | 591,100 | 485,400 | 181,500 |
| 100-row range, prepared | 16 | 88,500 | 64,900 | 73,100 |
| | 64 | 111,300 | 85,100 | 68,400 |
| | 256 | 109,700 | 65,400 | 47,900 |
| 1000-row range, prepared | 16 | 21,100 | 14,100 | 12,500 |
| | 64 | 18,000 | 13,700 | 9,400 |
| | 256 | 15,000 | 11,300 | 8,400 |
| `GROUP BY` over the table | 16 | 76 | 78 | 43 |
| | 64 | 82 | 80 | 44 |
| Filtered `COUNT` and `SUM` over the table | 16 | 80 | 80 | 92 |
| | 64 | 85 | 88 | 98 |
| | 256 | 94 | 98 | 106 |
| `ORDER BY … LIMIT 10` over the table | 16 | 81 | 82 | 97 |
| | 64 | 82 | 82 | 104 |

PostgreSQL leads on the filtered aggregate and the top-N over the whole
table, and on the prepared point read over the PostgreSQL protocol at 16 and
64 connections. PostgreSQL's whole-table `GROUP BY` and `ORDER BY` at 256
connections are not in the table: the client's warm-up did not finish within
its two-minute limit, so there is no figure.

### YCSB

As below: 1,000,000 rows of ten 100-byte text fields, Zipfian keys, prepared
statements through pgbench, 30 s per cell. One pass of every workload:

| Workload | Clients | RasterizedDB 1.2.7 | PostgreSQL 18.7 |
|---|---|---|---|
| A: 50% read, 50% update | 1 | 5,045 | 7,131 |
| | 16 | 13,859 | 20,648 |
| | 64 | 11,487 | 38,252 |
| B: 95% read, 5% update | 1 | 13,424 | 23,792 |
| | 16 | 47,439 | 171,477 |
| | 64 | 54,201 | 106,074 |
| C: read only | 1 | 36,111 | 55,058 |
| | 16 | 204,758 | 326,529 |
| | 64 | 306,347 | 311,386 |
| E: 95% scan of 1–100 rows, 5% insert | 1 | 3,732 | 10,793 |
| | 16 | 10,955 | 50,517 |
| | 64 | 16,767 | 46,908 |
| F: 50% read, 50% read-modify-write transaction | 1 | 1,619 | 8,450 |
| | 16 | 6,048 | 38,672 |
| | 64 | 5,574 | 33,551 |

That pass ran RasterizedDB first and PostgreSQL straight after its load, and
PostgreSQL's update-heavy cells were still warming up: its workload A at 16
clients read 20,648 here, 47,597 in a second pass and 94,000 to 98,000 once
settled. So A and C were run three more times with the order of the servers
alternating, and the summary uses those medians:

| Workload | Clients | RasterizedDB, three rounds | Median | PostgreSQL, three rounds | Median | Ratio |
|---|---|---|---|---|---|---|
| A | 16 | 17,280 · 12,387 · 12,334 | 12,387 | 36,329 · 94,316 · 98,400 | 94,316 | 0.13 |
| A | 64 | 13,193 · 13,372 · 12,650 | 13,193 | 42,233 · 43,672 · 50,183 | 43,672 | 0.30 |
| C | 16 | 131,350 · 143,014 · 138,202 | 138,202 | 347,734 · 350,270 · 347,677 | 347,734 | 0.40 |
| C | 64 | 275,599 · 271,409 · 283,451 | 275,599 | 314,418 · 317,428 · 304,469 | 314,418 | 0.88 |

Read the B, E and F cells of the single pass with the same caution: they
were not repeated. No operation failed on either server. Loading the million
rows took 74.1 s on RasterizedDB (13,500 rows/s) and 40.3 s on PostgreSQL
(24,800 rows/s, its `VACUUM ANALYZE` included).

### TPC-B and TPC-C

pgbench's built-in transaction at scale 10, one 30-second run per cell, and
go-tpc's TPC-C with 10 warehouses, no think time, one 60-second run.

| | RasterizedDB 1.2.7 | latency | PostgreSQL 18.7 | latency | Failed (both) |
|---|---|---|---|---|---|
| TPC-B, 1 client | 564 tps | 1.77 ms | 4,095 tps | 0.24 ms | 0 |
| TPC-B, 8 clients | 2,814 tps | 2.84 ms | 12,177 tps | 0.66 ms | 0 |
| TPC-B, 64 clients | 2,070 tps | 30.9 ms | 13,420 tps | 4.77 ms | 0 |
| TPC-C, 8 threads | 14,759 tpmC | New-Order p50 18.9, p99 88.1 ms | 80,640 tpmC | p50 1.6, p99 29.4 ms | 0 |

go-tpc's consistency checks reported no failure on either server. Loading
the TPC-C warehouses took 76 s on RasterizedDB and 25 s on PostgreSQL.

1.2.7 makes an autocommit `UPDATE` or `DELETE` by key durable with one log
sync instead of two. TPC-B and TPC-C send their updates inside `BEGIN …
COMMIT`, which that change does not cover, and that is where most of this
gap is.

### TPC-H

Scale factor 1, the same data and query files as below, one client, each
query twice with the order of the servers alternating, the better time kept,
each stopped after 120 seconds. Every answer both servers gave is the same,
numbers to two decimal places (Q11's rows come back in a different order
where values tie, which the query leaves open). Seconds.

| Query | RasterizedDB 1.2.7 | PostgreSQL 18.7 | | Query | RasterizedDB 1.2.7 | PostgreSQL 18.7 |
|---|---|---|---|---|---|---|
| Q1 | 0.56 | 1.14 | | Q12 | 0.32 | 0.35 |
| Q2 | 0.85 | 0.17 | | Q13 | 0.65 | 0.39 |
| Q3 | 0.43 | 0.29 | | Q14 | 0.74 | 0.46 |
| Q4 | 0.94 | 0.12 | | Q15 | 0.17 | 0.27 |
| Q5 | 0.69 | 0.16 | | Q16 | 0.15 | 0.20 |
| Q6 | 0.12 | 0.24 | | Q17 | 1.54 | over 120 |
| Q7 | 1.19 | 0.22 | | Q18 | 0.65 | 1.96 |
| Q8 | 0.66 | 0.21 | | Q19 | 0.32 | 0.35 |
| Q9 | 2.44 | 0.81 | | Q20 | 1.48 | over 120 |
| Q10 | 0.48 | 0.39 | | Q21 | 6.72 | 0.42 |
| Q11 | 0.21 | 0.09 | | Q22 | 0.66 | 0.12 |

RasterizedDB is ahead on seven (Q1, Q6, Q15, Q16, Q17, Q18, Q20) and level,
within a tenth, on two (Q12, Q19). PostgreSQL is ahead on the other
thirteen, by the most on Q21 (16 times), Q4 (8 times) and Q7, Q22 and Q2
(about 5 times). Loading took 338 s on RasterizedDB and 88 s on PostgreSQL.

The sections below are the earlier runs, kept as they were measured.

## Summary (2026-12-07)

| Workload | RasterizedDB | PostgreSQL 18 | Ratio |
|---|---|---|---|
| YCSB C, reads only, 16 clients | 44,880 ops/s | 79,697 ops/s | 0.56 |
| YCSB B, 95% reads, 16 clients | 23,405 ops/s | 70,770 ops/s | 0.33 |
| YCSB A, 50% updates, 16 clients | 8,108 ops/s | 21,456 ops/s | 0.38 |
| TPC-B (pgbench), 8 clients | 1,391 tps | 9,061 tps | 0.15 |
| TPC-C, 10 warehouses, 8 threads | 8,322 tpmC | 50,964 tpmC | 0.16 |
| TPC-H SF1, queries answered | 14 of 22, every answer equal to PostgreSQL's | 20 of 22 within 5 minutes | |
| Crash (SIGKILL under TPC-B load), acknowledged commits lost | 0 in 3 rounds | 0 in 3 rounds | |
| Crash, restart to first answered query | 2.0–2.2 s | 1.3–1.8 s | |

Over its PostgreSQL protocol, on these standard OLTP workloads, RasterizedDB
is behind PostgreSQL. Reads by key reach about 0.6 of PostgreSQL's
throughput. Update-heavy work reaches 0.15–0.4. Durability held: no
acknowledged commit was lost and no transaction landed in part in any crash
round.

This differs from the read benchmark on
[rasterizeddb.com](https://rasterizeddb.com/performance), where RasterizedDB
leads on range reads, aggregates and GROUP BY. That benchmark uses narrow
rows over the native protocol. YCSB reads ten 100-byte text columns per row
over pgwire with prepared statements, and the OLTP mixes are dominated by
single-row UPDATEs. Both sets of numbers are reproducible; they measure
different things. Where the time goes, and what is being done about it, is
in [Where the time goes](#where-the-time-goes).

## YCSB

1,000,000 rows of ten 100-byte text fields (about 1.1 GB). Keys are drawn
Zipfian. Operations a second; 30 s per cell.

| Workload | Clients | RasterizedDB | PostgreSQL 18 |
|---|---|---|---|
| A: 50% read, 50% update | 1 | 3,863 | 14,134 |
| | 16 | 8,108 | 21,456 |
| | 64 | 7,607 | 29,352 |
| B: 95% read, 5% update | 1 | 11,366 | 37,097 |
| | 16 | 23,405 | 70,770 |
| | 64 | 22,236 | 36,856 |
| C: read only | 1 | 26,601 | 46,697 |
| | 16 | 44,880 | 79,697 |
| | 64 | 47,388 | 73,236 |
| E: 95% scan of 1–100 rows, 5% insert | 1 | 3,517 | 9,409 |
| | 16 | 5,089 | 12,765 |
| | 64 | 5,109 | 12,330 |
| F: 50% read, 50% read-modify-write transaction | 1 | 2,902 | 10,911 |
| | 16 | 5,811 | 12,984 |
| | 64 | 5,438 | 20,178 |

No operation failed on either server. Loading the million rows took 46.6 s on
RasterizedDB (21,500 rows/s) and 21.5 s on PostgreSQL (46,600 rows/s, its
`VACUUM ANALYZE` included), through 50,000-row `INSERT … SELECT
generate_series` statements.

## Mixed reads and writes, and concurrent transactions: TPC-B

pgbench's built-in transaction: three UPDATEs, one SELECT and one INSERT, on
rows chosen at random, at scale 10 (1,000,000 accounts). 30 s per cell.
Failed transactions are retried up to 10 times (`--max-tries`); the column
counts those that still failed.

| Clients | RasterizedDB tps | latency | PostgreSQL tps | latency | Failed (both) |
|---|---|---|---|---|---|
| 1 | 708 | 1.41 ms | 3,645 | 0.27 ms | 0 |
| 8 | 1,391 | 5.75 ms | 9,061 | 0.88 ms | 0 |
| 32 | 1,357 | 23.6 ms | 8,671 | 3.69 ms | 0 |
| 64 | 1,159 | 55.2 ms | 7,536 | 8.49 ms | 0 |

Neither server lost a transaction to a serialization failure or a deadlock at
any concurrency. RasterizedDB's throughput stops growing past 8 clients.

## TPC-C

go-tpc's TPC-C, 10 warehouses, no think time, 60 s per cell. tpmC counts
New-Order transactions a minute.

| Threads | RasterizedDB tpmC | New-Order p50 / p99 | PostgreSQL tpmC | New-Order p50 / p99 |
|---|---|---|---|---|
| 1 | 4,289 | 8.9 / 26.2 ms | 30,202 | 1.0 / 4.2 ms |
| 8 | 8,322 | 37.7 / 79.7 ms | 50,964 | 5.2 / 17.8 ms |
| 32 | 8,197 | 151 / 386 ms | 58,373 | 15.7 / 46.1 ms |

No transaction errors on either server. Loading took 111 s on RasterizedDB
and 40 s on PostgreSQL.

After each run go-tpc checks the specification's consistency conditions
(3.3.2.1 to 3.3.2.12). PostgreSQL passed all of them. RasterizedDB passed all
but 3.3.2.5, which it refused to run rather than failed. That was an engine
bug, since fixed (below).

## TPC-H

Scale factor 1 (6 million `lineitem` rows), go-tpc's PostgreSQL forms of the
22 queries, one stream, each query stopped after 5 minutes. Seconds.

| Query | RasterizedDB | PostgreSQL 18 | | Query | RasterizedDB | PostgreSQL 18 |
|---|---|---|---|---|---|---|
| Q1 | 31.6 | 2.45 | | Q12 | 1.17 | 0.64 |
| Q2 | refused | 0.17 | | Q13 | 1.38 | 0.64 |
| Q3 | 0.91 | 0.44 | | Q14 | 1.17 | 0.64 |
| Q4 | 23.4 | 0.23 | | Q15 | 3.25 | 0.44 |
| Q5 | 1.91 | 0.23 | | Q16 | 0.17 | 0.30 |
| Q6 | 0.70 | 0.30 | | Q17 | refused | over 300 |
| Q7 | 3.05 | 0.37 | | Q18 | 0.91 | 3.12 |
| Q8 | refused | 0.64 | | Q19 | refused | 0.50 |
| Q9 | refused | 1.31 | | Q20 | refused | over 300 |
| Q10 | 0.91 | 0.57 | | Q21 | refused | 0.50 |
| Q11 | refused | 0.10 | | Q22 | 1.44 | 0.17 |

**Correctness.** Each of the 14 answers RasterizedDB gives was compared with
PostgreSQL's on the same data, row by row, numbers to two decimal places: all
14 are the same. (go-tpc's own answer check is not usable here. Its expected
answers are TiDB's, and it fails PostgreSQL's correct ones too, over CHAR
padding and date formats.)

**The eight refused queries**, all planner limits rather than wrong answers:

| Queries | Why |
|---|---|
| Q2, Q8, Q9, Q19 | joins of five to eight tables written as comma lists: the join order chosen makes an intermediate result past the memory guard |
| Q17, Q21 | a correlated subquery over more than 100,000 outer rows, past the decorrelation limit |
| Q11 | `HAVING` over a join on an aggregate of an expression |
| Q20 | a correlated subquery inside an `IN` subquery |

PostgreSQL also runs Q17 and Q20 as correlated subqueries, which took 26 and
over 21 minutes in a run without the 5-minute limit.

Loading took 231 s on RasterizedDB and 125 s on PostgreSQL.

### TPC-H in 1.2.5 (2026-12-10)

The table above is 1.2.2's. Since then 1.2.4 made all 22 queries answer, and
1.2.5 put [SIMD kernels](simd-kernels.md) under scans, aggregates, joins
and `IN` subqueries. The same data and query files, server-side times, best
of three, RasterizedDB and PostgreSQL 18.7 run alternately on one machine
that other work shared, so read a difference under about a fifth as level.
Seconds.

| Query | RasterizedDB 1.2.5 | PostgreSQL 18 | | Query | RasterizedDB 1.2.5 | PostgreSQL 18 |
|---|---|---|---|---|---|---|
| Q1 | 2.56 | 7.29 | | Q12 | 0.66 | 0.78 |
| Q2 | 4.53 | 0.50 | | Q13 | 0.93 | 0.57 |
| Q3 | 1.62 | 1.61 | | Q14 | 1.36 | 0.89 |
| Q4 | 1.51 | 0.56 | | Q15 | 0.45 | 0.58 |
| Q5 | 1.22 | 0.67 | | Q16 | 0.23 | 0.34 |
| Q6 | 0.26 | 0.74 | | Q17 | 3.05 | over 60 |
| Q7 | 2.25 | 0.94 | | Q18 | 1.27 | 5.34 |
| Q8 | 1.07 | 0.92 | | Q19 | 0.58 | 0.87 |
| Q9 | 3.37 | 1.98 | | Q20 | 3.53 | over 60 |
| Q10 | 0.78 | 0.76 | | Q21 | 13.9 | 1.36 |
| Q11 | 0.25 | 0.16 | | Q22 | 2.91 | 0.37 |

RasterizedDB is ahead or level on 12 of the 22: the scans and aggregates
(Q1, Q6, Q12, Q15, Q16, Q18, Q19), the two PostgreSQL does not finish in a
minute (Q17, Q20), and Q3, Q8 and Q10. PostgreSQL is ahead on the joins of
many tables (Q5, Q7, Q9) and far ahead on Q21, Q22 and Q2, whose
subqueries RasterizedDB still answers through temporary relations. Q4's
figure is from a later run than the rest, after its `EXISTS` was given the
key cut described in [simd-kernels.md](simd-kernels.md); it was 7.7 s in the
run the other figures come from.

## Recovery after a crash

`crash.sh`: TPC-B at scale 10 from 16 clients. After 20 s the server is
killed with SIGKILL, then restarted. Three rounds per server.

| Round | Server | Restart to first answered query | Commits acknowledged before the kill | Transactions in the history after recovery | Acknowledged but lost | Balances agree |
|---|---|---|---|---|---|---|
| 1 | RasterizedDB | 2,046 ms | 28,782 | 28,783 | 0 | yes |
| 2 | RasterizedDB | 2,217 ms | 14,639 | 14,643 | 0 | yes |
| 3 | RasterizedDB | 2,163 ms | 13,051 | 13,055 | 0 | yes |
| 1 | PostgreSQL | 1,338 ms | 174,412 | 174,415 | 0 | yes |
| 2 | PostgreSQL | 1,464 ms | 204,173 | 204,177 | 0 | yes |
| 3 | PostgreSQL | 1,815 ms | 202,480 | 202,483 | 0 | yes |

"Balances agree" checks that the sums of account, teller and branch balances
and of the history's deltas are equal. Every TPC-B transaction changes all
four by the same amount, so a transaction recovered in part would show here.
A few more transactions are in the history than were acknowledged: they
committed, but the client did not hear so before the kill. That is allowed.
PostgreSQL's restart time includes starting its container.

RasterizedDB's commit rate fell after the first restart (28,782 commits in
the first 20 s, about 14,000 in each later round). This is not yet explained.

SIGKILL is a process crash: the kernel keeps what the server wrote. Power
loss is tested separately, in the engine's test suites. They record every
write and sync of a workload and cut the disk image at each sync point, then
reopen it (`core/power_loss`, docs/mission-critical.md).

## Data larger than memory

`bigdata.sh`: 10,000,000 YCSB rows (12 GB of table data on either server,
plus PostgreSQL's WAL) loaded without a limit. The page cache is then
emptied, and the server restarted with 2 GB of memory: a cgroup with no swap
for RasterizedDB, which counts the page cache its reads pull in, and docker
`--memory` for PostgreSQL (`shared_buffers` 512 MB). 16 clients, 60 s per
workload, run in this order from the cold start.

Two settings of `index_snapshot.index_storage` were measured:

- `rebuild` (the default at the time of these runs) rebuilds every index
  from the rows whenever a table opens;
- `snapshot` writes the indexes into the table's snapshot at shutdown and
  loads them at the next open (docs/persistent-indexes.md).

`snapshot` became the default after these runs, prompted by them.

### On the USB SSD

| Workload | RasterizedDB, `rebuild` | RasterizedDB, `snapshot` | PostgreSQL 18 |
|---|---|---|---|
| Uniform random reads (no hot set) | 232 ops/s | 22,159 ops/s | 27,998 ops/s |
| Zipfian reads | 18,818 ops/s | 38,104 ops/s | 59,717 ops/s |
| YCSB B (95% read, 5% update) | 12,427 ops/s | 12,192 ops/s | 22,511 ops/s |

### On NVMe

A second machine: Intel Core i5-10400 (6 cores, 12 threads), 24 GB, NVMe SSD,
the same 2 GB cap and the same steps.

| Workload | RasterizedDB, `rebuild` | RasterizedDB, `snapshot` | PostgreSQL 18 |
|---|---|---|---|
| Uniform random reads (no hot set) | 858 ops/s | 7,919 ops/s | 20,609 ops/s |
| Zipfian reads | 1,427 ops/s | 82,190 ops/s | 93,098 ops/s |
| YCSB B (95% read, 5% update) | 803 ops/s | 9,253 ops/s | 7,452 ops/s |

Loading the ten million rows took 1,483 s on RasterizedDB (6,741 rows/s) and
1,207 s on PostgreSQL (8,283 rows/s).

No server was killed for memory in any run, on either machine.

### Why `rebuild` collapses

After a restart, `rebuild` reads the whole table (11.5 GB here) to rebuild
the primary-key index, even with no query running. Until the rebuild ends, a
lookup by key falls back to the scan path, and with 2 GB of memory the
rebuild never ends: it evicts what it read before, and so do the scans. A
profile of the idle server showed all of its time in `build_indexes`, and a
read by key cost about 4 MB of disk reads. With enough memory the same
restart takes about 30 s, after which reads run at full speed.

With `snapshot` the restart read 318 MB. Uniform reads under the cap then ran
at 0.8 of PostgreSQL's on the USB disk and 0.4 on NVMe; the update mix ran
above PostgreSQL's on NVMe.

The snapshot is written at a clean shutdown or checkpoint. After a crash, the
open loads the last snapshot and indexes only the rows appended since
("crash delta", docs/persistent-indexes.md). It rebuilds in full only if a
fixed-width column was overwritten in place since the snapshot, or the
table's files no longer match it.

The USB SSD reads ahead 1 MB for every page fault, against 128 KB on the
NVMe drive. RasterizedDB reads table pages through a memory map, so each
cold read pulls in 1 MB around the row. Setting the read-ahead to 128 KB
raised `rebuild`'s uniform reads only from 232 to 620 a second: read-ahead
was not the main cause.

## Restarts under real drivers

`restart.sh`: go-tpc's TPC-C (4 warehouses, 8 threads, Go's `lib/pq`
driver) and, beside it, psql inserting into a table with a full-text GIN
index (`gin (to_tsvector('english', body))`), for 60 s a round. Odd rounds
stop the server cleanly; even rounds SIGKILL it halfway through. After each
restart: go-tpc's TPC-C consistency checks, `rdb_index_check` on every
table, `rdb_verify_database()`, and the full-text match counted against
the same rows chosen without the index. On the NVMe machine, with
`index_storage = snapshot`, twice:

| Round | Stop | Restart | Indexes loaded | of those, extended after the crash | Built from rows | Checks |
|---|---|---|---|---|---|---|
| 1 | clean | 0.42 s | 13 | 0 | 0 | all pass |
| 2 | SIGKILL | 1.17 s | 13 | 9 | 0 | all pass |
| 3 | clean | 0.30 s | 13 | 0 | 0 | all pass |
| 4 | SIGKILL | 1.51 s | 13 | 9 | 0 | all pass |
| 5 | clean | 0.29 s | 13 | 0 | 0 | all pass |
| 6 | SIGKILL | 1.42 s | 13 | 9 | 0 | all pass |

"All pass": no TPC-C consistency condition failed, no index entry was
missing, every table verified, and the full-text count equalled its twin
(625,716 documents by the last round). In the first of the two runs, one
table rebuilt from rows after round 3's clean stop and one after round 4's
kill; the checks passed there too. A rebuild is the always-correct path. A
kill rebuilds a table whose fixed-width column was overwritten in place
since its snapshot. The clean-stop rebuild did not recur in the second run,
whose warning-level log would have named it.

Three pgbench crash rounds followed each run (`crash.sh`, 16 clients,
SIGKILL after 20 s): no acknowledged commit lost and the TPC-B balances
equal in all six. Restarts took 0.6–1.5 s, except one of 7.0 s and one of
8.6 s, which logged no warning. `rdb_index_check` found the four pgbench
tables complete.

The warning-level log showed one known residue: after a restart, the
filter's backfill of TPC-C's `district` table could not decode a few old
row versions whose bytes had been reused. It leaves those slots unpruned,
which costs pruning on that table until the next backfill but no answer.

## Where the time goes

A profile of RasterizedDB under one client running `UPDATE pgbench_accounts
SET abalance = abalance + 1 WHERE aid = :aid`:

- **An UPDATE by key costs about 12 times a SELECT by key** (345 µs against
  29 µs, one client), and the same on a 100-row table as on a
  million-row one. It is a fixed cost of the write path, not of finding the
  row.
- **Two log syncs per UPDATE or DELETE**, where an INSERT has one: the old
  version's pointer is stamped in place, and that stamp is synced before the
  transaction's own commit record. Together the two account for about 37% of
  the UPDATE's server time here. Since 1.2.7 an autocommit UPDATE or DELETE
  with no `RETURNING` and no foreign-key work takes one sync (see `mvcc.md`
  §8). Measured on 14 December 2026 with pgbench (`-M prepared`, scale 10,
  15 s, four interleaved rounds, the same binary with `RDB_COMMIT_AHEAD=0`
  and without): an autocommit UPDATE by primary key about 2,400 → 3,200 tps
  on one client and 9,500 → 13,200 on eight; an INSERT and DELETE pair 1,660
  → 2,000 and 6,600 → 9,000. Runs spread by about 15%, so read these as "about
  a third". pgbench's TPC-B runs in a `BEGIN` block and is not affected; the
  other figures on this page were measured before the change and have not
  been taken again.
- The rest is row lookup through the filter tier, version stamping and
  statement handling.

The disk is not the bottleneck on this machine: `pg_test_fsync` measures 48
µs an `fdatasync`, because the USB bridge acknowledges writes from the drive's
cache. On a disk whose sync takes a millisecond, both databases would be
slower on writes, and RasterizedDB's second sync would cost it more.

## Bugs these workloads found

Running standard drivers against the server surfaced these, all fixed in the
same round:

| Found by | Bug | Fixed |
|---|---|---|
| TPC-H Q1 | `d - INTERVAL '90' DAY` in a select list returned `d`: the field was taken for a column alias. A silent wrong answer | ac62bb9e |
| TPC-H | `date_add`, `date_subtract` and `date(x)` refused | ac62bb9e |
| TPC-H Q6 | `BETWEEN 0.06 - 0.01 AND 0.06 + 0.01` refused | ac62bb9e |
| TPC-C checks | `FROM t,(SELECT …)` with no space refused as a syntax error | ac62bb9e |
| TPC-C check 3.3.2.5 | `JOIN … ON (a = b)` in parentheses planned as a cross join and refused | ffc24d5e |
| JS client benchmark | a non-superuser's statements took a path about 3x slower | 30ca320f |

The numbers above were measured before ffc24d5e. It does not change them:
only the consistency check used the shape.


## Setup

| | |
|---|---|
| Machine | Intel i9-11900K (8 cores, 16 threads, AVX-512), 46 GB RAM, Linux 7.3 |
| Disk | one SATA SSD on USB 3 (ext4, `noatime`), shared by both databases. `pg_test_fsync` measures 48 µs an `fdatasync`: the bridge acknowledges from the drive's write cache, so syncs here are cheaper than on a disk that honours them |
| RasterizedDB | built from `dev` with `--profile profiling` (the release profile plus debug symbols) and `-C target-cpu=x86-64-v3`; no PGO, which the published release binaries have. Default settings: `synchronous_commit` on, indexes in memory |
| PostgreSQL | 18.7, the official `postgres:18` image (glibc). `shared_buffers=2GB`, `max_wal_size=8GB`, otherwise defaults: `synchronous_commit` on, `fsync` on |
| Placement | each server pinned to cores 0–7, every client to 8–15 |
| Transport | pgbench over unix sockets; go-tpc over loopback TCP (its PostgreSQL driver cannot use a socket). The same transport for both databases in each workload |
| Client | pgbench 18.7 and go-tpc 1.0.12, the same binaries against both |

Both servers ran one at a time, so neither took cores or cache from the other.
Each figure is the median of the runs listed with it.

## Rerunning

Everything is in [`tools/workloads/`](../tools/workloads):

```sh
cd tools/workloads
export WORK=/path/on/the/disk/to/test     # both data directories go here
export RDB_BIN=$PWD/../../target/release/rasterizeddb_core

./servers.sh start rdb                    # or pg; stop / kill / wipe likewise
./ycsb.sh rdb load 1000000
./ycsb.sh rdb run 1000000 60 1 16 64      # records, seconds, client counts
./tpcb.sh rdb 10 30 1 8 32 64             # scale, seconds, client counts
./crash.sh rdb 10 16 20 3                 # scale, clients, seconds before the kill, rounds
./tpc.sh rdb tpcc 10 60                   # warehouses, seconds
./tpc.sh rdb tpch 1                       # scale factor
```

`servers.sh` runs PostgreSQL in Docker and RasterizedDB from `RDB_BIN`. pgbench
and psql come from the PostgreSQL image, and go-tpc is installed with
`go install github.com/pingcap/go-tpc/cmd/go-tpc@latest`.

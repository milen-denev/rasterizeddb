# protocheck

Checks of RasterizedDB through all four front ends at once: pgwire, the native
protocol, MySQL and TDS (SQL Server). Each check catches a class of bug that
single-protocol suites miss.

| Check | What it does | What it catches |
|---|---|---|
| `diff` | Random queries and writes from one grammar that every dialect reads the same way, rendered per dialect and run on every front end, plus real PostgreSQL and MySQL as oracles. Each write is followed by a dump of the table. | Wrong answers specific to one front end, translation bugs, writes that change different rows, statements that fail half-way and leave changes behind. |
| `cache` | One query template run repeatedly with changing and repeated values, both as literal text and as bound parameters (pg extended protocol, native params, MySQL binary protocol, TDS `sp_executesql`). | Stale or over-general prepared and learned-template caches: a later execution answered with an earlier one's plan. |
| `chaos` | Clients vanish while holding row locks, after uncommitted inserts, after a failed statement, and in the middle of large answers. Also: raw garbage and half handshakes, pg cancel, and connect churn. | Locks and keys a dead session keeps, uncommitted data that becomes visible, a cancel that is ignored, sessions that leak. |
| `bank` + `crashloop.sh` | Transfers over all four protocols at once, each logged in the same transaction. The server is SIGKILLed and restarted at random moments. | Lost acknowledged commits, half transfers made visible (the total changes), and recovery failures. |
| `bank` with `PCK_SAVEPOINTS=1` | The same transfers over pgwire with each write under its own released savepoint, as the MySQL and TDS front ends run a statement in a block. Readers sum the accounts during the run. | One statement seeing half a committed transaction (released savepoints dropped out of the snapshot's running set; fixed 8f910e2c). |
| `race --mode counter\|unique\|dirty` | Read-then-write increments under row locks, the same keys inserted by every worker, and an uncommitted change held by each protocol while every protocol reads it. | Lost or phantom updates, double inserts, dirty reads, commits not seen. |
| `wirefuzz.py` | Recorded client sessions replayed with mutations: bit flips, huge or negative length fields, truncation, splices, and long runs of one byte. | Panics, hangs, and allocations sized from a client's length field. |

The generator leaves out constructs where the dialects really differ: `/`,
`%`, `||`, `CONCAT` over NULL, `AVG`, floats, NULL ordering, case-varying
string comparison and trailing spaces. A disagreement therefore points to a
bug, not to a dialect difference. Each disagreement is reported with the
targets grouped by answer, so the odd one out stands out. `ERROR-SPLIT` means
that some targets failed and others answered.

## Running

    cargo build                                       # standalone crate, not in the workspace
    ./server.sh start BIN /tmp/pck-data /var/tmp/pck 55470 server.log
    docker run -d --rm --name pck-pg --tmpfs /var/lib/postgresql -e POSTGRES_PASSWORD=postgres -p 127.0.0.1:55901:5432 postgres:18
    docker run -d --rm --name pck-my --tmpfs /var/lib/mysql -e MYSQL_ALLOW_EMPTY_PASSWORD=yes -e MYSQL_DATABASE=protocheck -p 127.0.0.1:33901:3306 mysql:8.4
    O="--oracle-pg 127.0.0.1:55901 --oracle-my 127.0.0.1:33901"
    target/debug/protocheck diff  --seed 1 --queries 2000 $O --out out-1      # out-1/report.txt
    target/debug/protocheck cache --seed 1 --templates 300 $O --out out-1     # out-1/cache-report.txt
    PCK_TRACE=1 target/debug/protocheck cache … --targets rdb-mysql,oracle-mysql   # also out-1/cache-trace.txt: every execution, to find where a connection first went wrong
    target/debug/protocheck chaos --secs 120
    ./crashloop.sh BIN /tmp/pck-crash 20

    # wire fuzzing: record real clients through a proxy, then mutate
    ./wirefuzz.py record /var/tmp/pck /var/tmp/pckp corpus.json 55470 &
    target/debug/protocheck sql --sock-dir /var/tmp/pckp 'SELECT 1' 'SELECT * FROM «t1»'
    kill %1
    ./wirefuzz.py fuzz /var/tmp/pck corpus.json 55470 SERVER_PID 5000 1 server.log

Build the server with `overflow-checks` and `debug-assertions` on, so that
arithmetic bugs become panics that the checks see.

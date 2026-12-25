# Releases

## 1.2.10 (not released)

### Changed behaviour: check before you update

- **An export that drains a table no longer replaces a file** (Rust, C# and JavaScript clients). A program that drains to one fixed path now gets an error when the file from the last time is still there, and no rows are deleted. That file may be the only copy of the rows drained into it. Give each file a new name, or set `replace` (`Export::replace`, `Replace`, `{ replace: true }`) to overwrite as before. An export without `drain` still replaces the file.
- **A session's time zone takes effect.** `SET TIME ZONE`, `SET TimeZone`, the zone a client sends when it connects, and `time_zone` over the MySQL protocol were accepted and ignored, and every session was in UTC. Now a `TIMESTAMPTZ` written without an offset is read in the session's zone and shown in it, and `::date`, `date_trunc`, `extract` and the casts between `TIMESTAMP` and `TIMESTAMPTZ` use it, as in PostgreSQL. **Many drivers send the zone of the machine they run on (the PostgreSQL JDBC driver does)**: such a program now writes and reads other instants than before for times without an offset. Rows already stored do not change. To stay as you were, have the client send `UTC`, or write the offset. An unknown zone at login ends the connection (`22023`). What a table declares (a `DEFAULT`, a `CHECK`, a generated column) reads a time without an offset as UTC in every session.
- **An error message no longer begins with its SQLSTATE.** Some did: `0A000: …`. A client that looked for the code in the text must read the code field. The sharding codes `RDB02` and `RDB03` stay in the message.
- **A row outside a partition's bound is refused with `23514`**, as in PostgreSQL, when an `INSERT`, `COPY` or `UPDATE` names the partition itself. Write through the parent to have rows placed ([docs/declarative-partitioning.md](docs/declarative-partitioning.md#writing-to-a-partition-by-name)).
- **A generated column cannot be a partition key** (`42P17`), as in PostgreSQL. A table made with one earlier keeps working, and every query reads all its partitions.
- **Settling tables on nodes that replicate need `SET CONFIG analytics.settle_here = on`, on one node.** Until it is set, the background job settles nothing there. With replication, a table without a key is not settled ([docs/settling-tables.md](docs/settling-tables.md)).
- **`DROP COLUMN` of a column that a view reads is refused** (`2BP01`; with `CASCADE` the views go too), and so is `ALTER COLUMN … TYPE` (`0A000`), as in PostgreSQL.
- **Older versions refuse to open a data directory** that has an analytics table with a `time_unit`, or a continuous materialized view with `count`, `sum` or `avg` of `DISTINCT` values. Both are new here, so this matters only once you use one and want to go back.
- Table names made of `crdb_stage_`, an optional `p_` and 16 lower-case hexadecimal digits are reserved for the server (`42939`).
- **`bit(n)` and `bit varying(n)` columns keep their length.** A value of another length is refused (`22026`, `22001`), and a cast such as `'1010'::bit(3)` cuts or pads, as in PostgreSQL. `\d`, `information_schema` and `pg_dump` show the length. A column made earlier has no recorded length and takes any: `ALTER TABLE … ALTER COLUMN c TYPE bit(n)` gives it one. A `bit` column without a length is dumped as `"bit"`, which PostgreSQL does not read as `bit(1)`.
- **`ORDER BY sum(x)` of a grouped query sorts by exactly that aggregate, or is refused.** Where only a similar one was selected, the sum of another column or a sum cast to text, the rows came in that one's order. Over the native protocol a sort by an aggregate that is selected only inside another expression is refused (`42601`).
- **MySQL and SQL Server logins need `SELECT` for what a write reads** (`42501`), as PostgreSQL clients do: the columns in `WHERE`, on the right of a `SET`, and in `OUTPUT`, and the key columns of `ON DUPLICATE KEY UPDATE` and `REPLACE`, which also need `UPDATE`. Superusers and owners are not affected, and neither is a plain `INSERT` with the id it reports. Before you update, look for roles that have `INSERT`, `UPDATE` or `DELETE` on a table without `SELECT`, and run `GRANT SELECT` on it, or on the columns alone.
- **`ALTER SEQUENCE` and `DROP SEQUENCE` need the sequence's owner or a superuser** (`42501`), as in PostgreSQL.
- A `boolean` subquery as the value of an integer column is refused, as in PostgreSQL. It stored 1.
- **Digits in quotes are a date.** `'20240101'` as a `timestamp` was read as microseconds since 1970, without an error: a filter such as `ts > '20240215'` took the wrong rows, and an `INSERT` stored a time in 1970. It is that day now, as in PostgreSQL, and so are `'20240101 101500'` and, as a time of day, `'1000'`. Text such as `'2024'` is refused. **Stored rows do not change**: look for times in January 1970 if you wrote dates this way. A `CHECK`, a generated column or a partial index with such a constant now means the day; drop such an index and create it again. Do not run 1.2.9 and 1.2.10 nodes side by side with statements that hold such constants. A number without quotes still counts microseconds.
- **A weekday before a time of day is no time.** `'Mon 10:00'::time` was read as 10:00; it is refused, as in PostgreSQL.
- **`PREPARE` takes a query or a write.** `PREPARE p AS EXPLAIN …`, `EXECUTE …`, `PREPARE …`, `DEALLOCATE …`, `COPY …` and `DECLARE …` are syntax errors (`42601`), as in PostgreSQL. For the plan of a prepared statement use `EXPLAIN EXECUTE p`.
- **A number with a point is no default of a date or a timestamp**: `d date DEFAULT 2024.183` is refused when it is declared. Every `INSERT` that used it was.
- **`SET` refuses a `DateStyle`, `client_encoding` or `work_mem` that is none** (`22023`), as in PostgreSQL, and so does `set_config`. It was acknowledged. Every value PostgreSQL takes is still taken, and still changes nothing here; what a client sends as it connects is not looked at.
- **`json` columns are refused in `GROUP BY`, `DISTINCT`, `ORDER BY`, `UNION`, `count(DISTINCT …)` and a window's keys** (`42883`), as in PostgreSQL, which has no equality for `json`. `jsonb` has one: cast the column, `GROUP BY js::jsonb`, or change its type. `JSON` columns made over the MySQL protocol are `jsonb` and are not affected.
- **`VALUES` columns have PostgreSQL's types.** A quoted text takes the type of its column, a `timestamptz` keeps its zone, each number keeps its own decimals (`2`, not `2.00`), and a list whose types do not match is refused (`42804`).
- **Some output columns without a name have PostgreSQL's**: `EXISTS (…)` is `exists`, `… AT TIME ZONE …` is `timezone`, `B'1010'::int` is `int4`, `tags[1]` is `tags`, `NOT x` is `?column?`. A program that reads such a column by its name must use the new one, or give the column a name with `AS`.
- **A `bit` cast to an integer is the number its bits write**: `B'1010'::int` is ten. It was one thousand and ten. A `bit varying` has no such cast (`42846`).
- `date_trunc` of a `timetz`, a number or a text is refused (`42883`). It answered `NULL`.
- `DISTINCT` inside a window function is refused (`0A000`).
- **Parameters sent without a type are described with PostgreSQL's type in many more places**: arithmetic, functions, `CASE`, `coalesce`, rows, set operations and `LIMIT`. They were described as `text`. A driver that took a string there may now ask for a number or a date.
- **A prepared statement that names a missing table, column or function fails when it is described** (`42P01`, `42703`, `42883`), as in PostgreSQL. It failed when it was executed.
- **Arrays have their own type**: `array_agg(n)` and `ARRAY[n, 1]` are described and sent as `int4[]`, `date[]` and so on, and `information_schema.columns.udt_name` says `_int4`. All were `text[]`.
- **New `json[]` and `jsonb[]` columns hold documents.** They are described as such and refuse an element that is not JSON. Columns declared earlier stay `text[]` until they are declared again.
- **More unnamed columns have PostgreSQL's names**, also in derived tables, `WITH`, views, `CREATE TABLE … AS`, `RETURNING` and the keys of JSON rows: `count(*) OVER ()` is `count`, `id::float8` is `id`, `$1::bool` is `bool`, `RETURNING upper(v)` is `upper`. A second unnamed column is `?column?` too, no longer `?column?2`.
- **A scalar subquery of `json`, `jsonb`, `uuid` or an array is described with that type.** It was `text`.
- **A `date` beside a timestamp counts to the day, and the timestamp to its time.** `'2024-02-15 10:15'::date` kept its time of day, and a timestamp constant beside `ts::date`, or in a date's `IN` list, lost its own. Filters written so may take other rows.
- `json` with a value cast to `text` in a `CASE` or `coalesce` is refused (`42804`), and `DISTINCT ON` with a constant that is no position (`42601`). An `OVER` with an unknown window name reports `42704`, and a JSON function in `FROM` with a document of the wrong shape `22023`.
- **An `ON` that names a table left of a comma is refused** (`42P01`), as in PostgreSQL: a comma binds looser than a join, so `FROM a, b JOIN c ON c.id = a.id` does not reach `a`. It was accepted. Write `FROM a CROSS JOIN b JOIN c ON …`, or put the condition in the `WHERE`.
- **A column joined by `USING` that a table joined later has too is ambiguous without its table's name** (`42702`), as in PostgreSQL: `SELECT id FROM a JOIN b USING (id) JOIN c ON c.x = b.y`, where `c` has an `id`. It was read as `a`'s.
- **`CREATE INDEX CONCURRENTLY`, `DROP INDEX CONCURRENTLY`, `REINDEX CONCURRENTLY` and `DETACH PARTITION … CONCURRENTLY` are refused in a transaction block** (`25001`), in a function or a `DO` block, and in a query string with several statements, as in PostgreSQL. They ran, as part of the block. Run each on its own, or leave `CONCURRENTLY` out. `DROP INDEX CONCURRENTLY` takes one index and no `CASCADE`, and neither it nor `CREATE INDEX CONCURRENTLY` takes a partitioned table's index (`0A000`).
- **A quoted name with punctuation, `"a-b"`, `"a.b"`, `"a""b"`, is stored with `_0x2d_`, `_0x2e_`, `_0x22_` in its place**, as a space already is with `_0x20_`, and shown as you wrote it. The spelling `_0x`, two hexadecimal digits and `_` inside a name is therefore reserved (a digit's, `_0x31_`, only where a name starts). A database made with 1.2.9 or older keeps the names it has: they work, and fail, as before. To give an old column or table the new form, rename it to a plain name, restart the server, and rename it back; or dump and restore.
- **`DROP DATABASE` deletes the database's files in its additional storage locations too.** They stayed there. Files in a directory that another database names, or that are not known to be the dropped database's, are kept, and the log says so ([docs/storage-pools.md](docs/storage-pools.md#dropping-a-database)).
- **A database with partitioned tables is refused a backup location.** It was accepted, and after a restart those tables did not open until the location was dropped.
- **`STORAGE` statements refuse what they do not know after a path**, such as `STORAGE ADD LOCATION '/mnt/b' AS BACKUP`, which added a location for tables. A path is read as it is written: a doubled quote, a space inside double quotes and a no-break space gave another directory or an error. One directory under two names is refused as a second location, as is moving a table onto the directory it is in, which could empty it.
- **`EXCLUDE` constraints are enforced**, as in PostgreSQL (`23P01`), by `CREATE TABLE` and `ALTER TABLE … ADD`. They were accepted, and nothing was kept of them: **a table made with 1.2.9 or older still has none.** Add yours again, for instance `ALTER TABLE booking ADD CONSTRAINT no_overlap EXCLUDE USING gist (room WITH =, during WITH &&)`; if two rows conflict, the statement says which. What is not supported is refused ([docs/postgres-compatibility.md](docs/postgres-compatibility.md)), a column-only table's among it. Older versions refuse to open a data directory that has had one.
- **`NOT NULL a` as a constraint of the table is kept**: `CONSTRAINT c NOT NULL a` in `CREATE TABLE` and `ALTER TABLE … ADD CONSTRAINT c NOT NULL a`, PostgreSQL 18's form, were accepted and the column still took `NULL`. A table made so earlier needs `ALTER TABLE … ALTER COLUMN a SET NOT NULL`. A table constraint of no known kind is a syntax error (`42601`); it was accepted.
- **`ALTER TENANT … SET LIMITS` and the gateway's `PATCH` of a tenant's `limits` change only the limits they name.** The ones not named were taken away, without a word. To take one away write `storage = default`, or `"storage": null` in the `PATCH`; `"limits": null` takes all of them. A program that left a limit out to remove it has to name it now. Update the shards before the gateway: an older shard refuses `default` and still replaces them all.

### Servers and gateways shared by several customers: read this before you update

This release keeps the databases of different customers on one server further apart. Nothing in this section changes a server without a tenancy policy (`tenant_mode strict` in the enterprise configuration), except where it is said.

**Before the update**

- **Name the key providers of existing vaults.** On a server with a tenancy policy, a vault's key provider and a ledger's anchor are the operator's to name, and those from before the update need the operator's approval. Until it is given, statements on such a vault, and on columns encrypted with it, are refused (42501). To have no gap, put a line `vault_key <name> <provider URI>` into the enterprise configuration for each provider you trust, before the update: 1.2.9 reads the line and does nothing with it. Or run `VAULT v ROTATE KEY` as the operator afterwards. `SHOW LEDGER` shows the provider a vault names: read it before you approve it.
- **Look at your connection limits.** A tenant's `connections` limit counts its MySQL, SQL Server, Redis and broker connections too, together with its PostgreSQL ones. Raise it for a tenant that is near it.
- **Reset passwords whose stored form has more than 100,000 SCRAM iterations**, on a server with a tenancy policy. Such a role can no longer log in through a gateway or with the password sent as text, and a statement that sets one is refused (22023). RasterizedDB's own have far fewer; one brought from elsewhere (`PASSWORD 'SCRAM-SHA-256$…'`) may have more.
- **Give a password to roles that have none.** A role without a password can no longer log in over the MySQL and SQL Server ports. This holds on every server.

**The update**

- **Update the shards first and the gateways last.** This is the reverse of the usual order: a 1.2.9 shard refuses a batch that ends in a Flush, which a 1.2.10 gateway passes on. Gateways and shards of 1.2.9 and 1.2.10 otherwise work together in either combination, and open sessions stay open across a shard's restart as before. See [Gateways and shards of different versions](docs/gateway.md#gateways-and-shards-of-different-versions).

**After the update**

- **Take a snapshot of every server.** A customer's `CREATE BRANCH … AS OF` takes only backups made since the update; the operator can still use the older ones.
- **Set new passwords for roles whose password was set over the MySQL port** (`CREATE USER`, `ALTER USER`, `SET PASSWORD`), on a server that several customers share.
- **Approve existing ledger anchors.** Run `ALTER LEDGER TABLE t ADD ANCHOR '<sink>'` again as the operator, with the same sink. Until then the ledger goes on without that anchor, and `SHOW LEDGER` says so. Sinks named by `ledger_anchor` in the configuration are written as before.
- **Confirm the storage locations of customers' databases**, on a server that several customers share. Run `STORAGE ADD LOCATION '<path>' FOR DATABASE name` again for each; the log names them at start, and `SHOW STORAGE FOR DATABASE name` marks them. Until then the tables already there go on working, no new ones are placed there, and a backup location is not mirrored into. See [Locations the operator has confirmed](docs/storage-pools.md#locations-the-operator-has-confirmed).

### Queries

- **A window function over a join takes aliases without `AS`**: `SELECT a.id n, CASE … END c, rank() OVER (…) FROM a JOIN b …`. It was refused, and so was a `CASE … END c` beside a window over an expression or an enum.
- **`id=ANY(ARRAY[1, 2])` works without a space before `ANY`, `SOME` or `ALL`.** It was refused (`0A000`, function 'ANY' is not supported yet).
- **`EXPLAIN EXECUTE name(args)` shows the plan of the prepared statement**, and with `ANALYZE` runs it. It answered `Utility statement: execute`.
- **A search for `c++`, `c#`, `notepad++` or `.net` finds those words.** The punctuation was dropped, so `c++` found every text with a `c`, and `notepad++` every `notepad`. `+` and `#` after a word and a dot before it now count, in a phrase and after a minus too. Indexes and stored columns do not change ([docs/search.md](docs/search.md)).
- **Quoted names may hold any punctuation** (`"a]b"`, `"a.b"`, `"a-b"`, `"a""b"`, `"a'b"`, `"a,b"`, `"a(b"`, `"9a"`, and `a$b` without quotes): columns, tables, indexes, constraints, views, functions, types, sequences. A condition on such a column was refused if the column may be NULL (`unknown identifier '__null_a'`), and some characters were refused everywhere.
- A column name with letters outside ASCII works in a join's `WHERE`, and `RENAME COLUMN` accepts one as the new name.
- **An `UPDATE` or `DELETE` of a partitioned table that reads the same table reads it as it was before the statement**, in every partition, as in PostgreSQL: `UPDATE p SET v = v + (SELECT sum(v) FROM p)` adds one sum to every row. In a conflict with another writer the statement is run again, up to four times, and then fails with 40001.
- **A large result is sent while it is read.** A plain `SELECT` from one table over the PostgreSQL protocol starts sending once 4 MiB of rows are gathered, instead of after the last one: the first rows come sooner and the server does not hold the whole result. It applies to a read whose rows are each finished by themselves, computed columns included (no `ORDER BY`, `LIMIT`, `DISTINCT`, aggregate, window or row lock), from a table without partitions. When a client reads slowly, or a writer waits for the table, the rest is gathered in memory as before. **An error found late in the scan now comes after rows were sent**, as in PostgreSQL. `RDB_RESULT_STREAMING=0` in the server's environment turns it off.
- **`NUMERIC` is computed as exactly in `WHERE`, `GROUP BY` and `HAVING` as in a select list.** Products, quotients and literals with more than nine decimal places were cut or refused in a `WHERE`, and a computed `GROUP BY` key merged values that differ after the ninth place. `HAVING` reads arithmetic, casts and calls over aggregates.
- **Reads go on beside `LOCK TABLE … IN EXCLUSIVE MODE`**, `SHARE ROW EXCLUSIVE` and `SHARE UPDATE EXCLUSIVE`, as in PostgreSQL; they waited. Only `ACCESS EXCLUSIVE` holds them off. `SETTLE TABLE`, `UNSETTLE TABLE` and `EXPORT CRDB … DRAIN` in an open block no longer hold off readers of the table either.
- **`pg_locks` lists table locks and waits for a row**, beside the advisory locks: who holds what (`pid`, `mode`, `relation::regclass`) and who waits (`NOT granted`). A wait for a row is listed once it has lasted a second, as a wait for the transaction that wrote it.
- `ALTER COLUMN … TYPE` whose rounding breaks a `CHECK` fails with `23514`.
- **Equal values are one group.** `GROUP BY`, `DISTINCT` and `count(DISTINCT …)` treat equal intervals, arrays and ranges as one value (`1 day` and `24 hours`), and `count(DISTINCT …)` equal JSON documents.
- **Equal intervals and arrays are one key.** A `UNIQUE` column or key, `ON CONFLICT`, and `UNION`, `INTERSECT` and `EXCEPT` compared their stored bytes, so a `UNIQUE` interval column took `24 hours` beside `1 day`. The second is refused now (`23505`). Rows already stored stay and can be read; to find them, `SELECT iv, count(*) FROM t GROUP BY iv HAVING count(*) > 1`.
- `key IN (CAST('1' AS integer), …)` uses the key's index, as `'1'::integer` did.
- **A number under a cast is the number the cast gives, in an `IN` list and in a row comparison.** `id IN (3.6::integer)` found nothing where PostgreSQL finds 4, `id IN ('99999999999'::integer)` found nothing instead of failing with `22003`, and `s IN ('99999'::integer)` failed on a `smallint` column.
- **`numrange`, `tsrange` and `tstzrange` compare with the kinds of their bounds**: `[1,2)` is not `(1,2)`.
- `INSERT … SELECT` copies ranges, bit strings, geometric shapes and vectors.
- **`RENAME COLUMN` rewrites the views that read the column**, and each view keeps the names of its own columns. It is refused (`0A000`) when a view's text does not say which table the column is of ([docs/postgres-compatibility.md](docs/postgres-compatibility.md#ddl)).
- In `WITH k AS (…) DELETE FROM k`, or an `UPDATE` or `INSERT` of `k`, the table written is the table `k`. A table or a `WITH` item may have the name of another table's column or alias.
- A dump taken with `pg_dump` 16 has no `SET STATISTICS 0` for every column.

- **An `UPDATE … FROM` or `DELETE … USING` beside a writer that never pauses gets its turn.** It could lose the same row at every attempt and end in `40001`. It now locks the rows it lost before it tries again.
- **A subquery inside a query with `JOIN … USING (id)` or `NATURAL JOIN` reads its own `id`.** `WHERE id IN (SELECT id FROM s)` compared the outer `id` with itself, so it held for the wrong rows; `(SELECT max(id) FROM s)` had the same fault. `ORDER BY id` now reads the output column of that name first, `b.id` in `SELECT b.id … ORDER BY id` too.
- **`USING` and `NATURAL JOIN` work in every branch of a `UNION`, `INTERSECT` or `EXCEPT`**, and in the source of an `UPDATE … FROM` or `DELETE … USING`, also with `RETURNING *`. So they do in the query of an `INSERT`, a `CREATE TABLE … AS` and a materialized view.
- `UPDATE … FROM` works without a `WHERE`: each row is written once.
- `SELECT *` works beside a `LATERAL` item, and `CROSS JOIN` before a `RIGHT` or `FULL JOIN` in parentheses.
- **`'today'`, `'now'`, `'epoch'`, `AM`/`PM` and zone names are read in dates and timestamps**, as in PostgreSQL. `'infinity'` can be compared and shown; storing it is refused.
- **`SELECT … FOR UPDATE` or `FOR SHARE` in a `READ ONLY` transaction is refused** (`25006`), as in PostgreSQL. Temporary tables may still be locked there.
- **An unknown condition name in a PL/pgSQL `EXCEPTION` clause is refused** (`42704`) by `CREATE FUNCTION` and `DO`; it was taken and never matched. Functions already stored keep working.
- **PL/pgSQL reads names and values as PostgreSQL does.** A value assigned to a variable is converted to the variable's type, or refused if it cannot be; a name that is both a variable and a column of the statement is refused as ambiguous (`42702`); `SELECT … INTO STRICT` that finds no row or several fails (`P0002`, `P0003`).
- **The length and precision of a routine's parameters and results are ignored**, as in PostgreSQL: a `varchar(2)` parameter or result keeps `'abcd'`, and `RETURNS numeric(10,2)` no longer rounds. Round in the body where you rely on it. JavaScript functions still round. This also applies to functions created by an earlier release.
- **An `EXIT` or a `CONTINUE` with nothing to leave is refused when the body is written** (`42601`), not when it runs.
- **A procedure in SQL is atomic outside a transaction block**: when one of its statements fails, none of them is kept. `COMMIT` and the other transaction statements in its body are refused (`0A000`).
- **`today`, `now`, `tomorrow` and `yesterday` in a view, a policy, a trigger's `WHEN` and a `PREPARE` are the constant they were when it was made**, as in PostgreSQL. `WHERE d = 'today'` in a view answered for the day of each query. Views made earlier keep their text; write `current_date` or `now()` for the time of the query. The body of a function is read at each call, as before.
- `d IN ((doc->>'k')::date)` and `BETWEEN` with a value cast from a document, `LOCK TABLE ONLY`, `ANALYZE ONLY`, and a name without `AS` after an array in a derived table work. `nextval('s') IN (1, 2)` calls `nextval` once.
- `UPDATE ONLY`, `DELETE FROM ONLY`, a column list after the alias of a joined write's source, and `HAVING (c) IS [NOT] TRUE`, `FALSE` or `UNKNOWN` work.
- `coalesce(d, '')` of a date is an error (`22007`) over the PostgreSQL protocol, as there. MySQL's `IFNULL(d, '')` and SQL Server's `ISNULL(d, '')` keep working.
- **A string compared with a number over the MySQL protocol is its leading number**, as in MySQL, when it is written in the statement or in a user variable: `id > @v` with `'100.5'` in `@v`, `id IN ('1.5')`, `id = '12abc'`. Where it was not a number of the column's own type it was "invalid input syntax for type integer".
- **MySQL's `DIV` takes any operand and has the rank of `*` and `/`.** `(a) DIV b`, `(a + 1) DIV b`, `ABS(a) DIV b` and `CASE … END DIV b` were syntax errors, and `a * b DIV c` divided `b` by `c` first: `5 * 3 DIV 2` gave 5 and gives 7.
- **`DECIMAL` variables and parameters of a MySQL procedure are numbers.** They take the precision and scale they are declared with, and compare as numbers after `SELECT … INTO` and `FETCH`: `IF balance < 30` was refused, or compared as text. So do `DOUBLE` and `FLOAT` ones. A function of text (`LENGTH`, `UPPER`, `TRIM`, …) reads a number as it is written.
- **MySQL and SQL Server sessions can be ended like any other**: `pg_terminate_backend`, `KILL` over either protocol and `DROP DATABASE … WITH (FORCE)` stop what the client runs, handlers, `CATCH` blocks and loops included, and close its connection. `SHOW PROCESSLIST` lists the sessions of every protocol, `KILL n` works over the SQL Server protocol, and `rdb_sessions` names these sessions `mysql` and `tds` (`proxied` before).
- **`WAITFOR TIME` works over the SQL Server protocol**, and `WAITFOR DELAY` takes a variable, thousandths, and up to 24 hours (it stopped after one). `statement_timeout` and a cancel end the wait. A time that is none, as `'5'` or `'-1'`, is error 148; `'5'` was read as five seconds.
- **SQL cursors work over the PostgreSQL protocol**: `DECLARE … CURSOR` (with `SCROLL`, `NO SCROLL`, `BINARY` and `WITH HOLD`), `FETCH` and `MOVE` in every direction, `CLOSE`, and the `pg_cursors` view. The query runs in full at the `DECLARE`, and its rows wait in a temporary file in the database's directory. `WHERE CURRENT OF` is not supported ([docs/postgres-compatibility.md](docs/postgres-compatibility.md)).
- **`pg_dump` with `--inserts`, `--column-inserts` or `--rows-per-insert` works.** `pg_dump -j` does not: use one job.
- **An integer column is compared exactly with a decimal number**, also past 9007199254740992: `id = 9007199254740992.5` finds nothing. `0x10`, `0b101` and `1_000` are read as integers beside an integer column in a `WHERE`.
- **A constant is compared by the type of what stands beside it**: a quoted one with a computed value (`ts - iv > '2024-02-01'`, `k - 1 > '0'`), in a correlated subquery, and `'Infinity'::float8` and `'NaN'::float8` everywhere. The length or precision in its cast counts: `'xyz'::varchar(1)` is `'x'`.
- **A parameter sent without a type is read as the type of the column it is compared with.** `WHERE r = $1` on a `real` column finds its row.
- **A subquery's value keeps its type** when a function or an operator reads it, and in `CREATE TABLE … AS SELECT (SELECT …)`. `length((SELECT b …))` of a `bytea` counted the characters of its text.
- **`CREATE TABLE … AS` and `SELECT INTO` keep an enum that is computed**: `max(m)`, `'ok'::mood`, `coalesce(m, …)`, the columns of a `UNION` and those read through `WITH`. They became `text`, which took any value and sorted by its letters. Tables made before stay as they are.
- **A temporary table that has the name of a permanent one is told from it in more statements**: in `t JOIN public.t p USING (id)`, in what `ALTER TYPE`, `ALTER DOMAIN`, `DROP TYPE … CASCADE` and `DROP SEQUENCE … CASCADE` do to the tables that use them, in `ALTER INDEX … RENAME`, in `REFRESH MATERIALIZED VIEW`, and when a `CASCADE` drops a materialized view. These took one table for the other. `CREATE TEMP TABLE … AS` keeps a column that is an array of an enum; it was refused.
- **An enum column of a temporary table goes by the order of its labels** in `ORDER BY`, `<`, `>`, `min`, `max` and window functions. It went by its letters, however the table was made.
- **`EXISTS (…)` is false, not `NULL`,** for a row whose compared column is `NULL`, so `NOT (EXISTS (…))` keeps that row.
- **An expression over aggregates of a join has PostgreSQL's column name**: `SELECT coalesce(max(b.x), 0) FROM a JOIN b …` names its column `coalesce`, as it does over one table; it was `?column?`. Code that reads such a column by the old name needs an alias. `max` and `min` of a `timestamp` over a join are shown without `+00`.
- **A grouped join sorts by the column that `ORDER BY` names**, also when two columns or two calls have one name (`f.k, g.k`; `max(a), max(b)`), so a `LIMIT` keeps the right rows. A `RIGHT` or `FULL JOIN` with a constant false `WHERE` returns no rows.
- **`UNION`, `INTERSECT` and `EXCEPT` match a stored value with an equal computed one** for arrays, `bytea`, bit strings, ranges, `tsvector`, `timestamp` and `cidr`, and sort them as PostgreSQL does.
- **`ROLLUP`, `CUBE` and `GROUPING SETS`** take `boolean` and `jsonb` keys, show a computed key beside its own column, and can be filtered with `HAVING GROUPING(k) = 1`. `GROUP BY mod(a, b)` shows its keys.
- **Window functions**: `bool_and`, `bool_or` and `every`; `lag`, `lead` and `nth_value` of a computed value with an offset; a `timestamp` stays one without a time zone. `DISTINCT ON` takes an enum column, a position, and its keys in any order.
- `extract` and `date_part` read `time` and `timetz`, `date_trunc` reads `interval` and `time`, and `make_interval(days => n)` can stand in a `WHERE`. `@>`, `<@` and `&&` work on computed arrays, and a regular expression on an array element. An aggregate over a join takes `ORDER BY` an expression.
- Correlated subqueries compared on a date or timestamp read their table once, not once for each value.
- **Whole rows as JSON**: `row_to_json(t)`, `to_json(t)`, `to_jsonb(t)`, `json_agg(t)` and `jsonb_agg(t)` of a table, a derived table, a view or a `WITH` query, also in correlated subqueries and `LATERAL`, and `row_to_json(ROW(1, 'a'))`. A row outside JSON (`SELECT t FROM t`) is still refused.
- **A quoted constant in a `UNION`, `INTERSECT` or `EXCEPT` takes the type of the other branch**; the other branch's rows came back empty. `int[]` beside `numeric[]` is compared as numbers, and `timestamp` beside `timestamptz` is `timestamptz`.
- **A `NULL` with a type gives its column that type in a set operation.** `SELECT NULL::bigint UNION ALL SELECT 15` returned `NULL` twice, and a quoted date, `uuid` or array after a typed `NULL` came back empty or wrong. On a column-only table a bare `NULL` beside a number was refused in `CREATE TABLE … AS` and `INSERT … SELECT`.
- **`k IN (5.5, 1 + 1)` finds 2.** An `IN` list with a decimal number and arithmetic took the wrong rows of an integer column.
- **`max(n)::text … ORDER BY max(n)` sorts by the number**, not by its text. `HAVING` compares a `bigint` exactly with a long decimal, and a `real` as a `real`.
- `LIMIT` and `OFFSET` take an expression or a scalar subquery. A constant may stand on the left of `<@` (`3 <@ r`). `WHERE false`, `true` and `NULL` work in a derived table and over a join, and `EXISTS (…)` can be compared with a column. `DISTINCT ON` takes an expression that is selected.
- `lag`, `lead`, `ntile` and `nth_value` take a column or an expression as their count.
- **`UNION`, `INTERSECT` and `EXCEPT` give each branch its own `WHERE` and `WINDOW` clause.** A `LATERAL` item or a function over a column in the first branch was filtered by a later branch, and on columnar tables two windows of one name were taken as the first.
- **A set operation of integer or `NUMERIC` columns with `VALUES`**, or with a window partitioned by an expression, returns its values; they were `NULL`. `VALUES` may be any branch, and window functions over joins work in one. A `timestamp` grouped by an expression over a join stays one without a time zone; it was shown, and stored, shifted in a session outside UTC.
- **A correlated subquery over the optional side of an outer join is answered for rows without a match**: `count(*)` is 0, and `NOT EXISTS` and `NOT IN` keep the row. `x < ALL (SELECT …)` and `x < ANY (SELECT …)` may be correlated.
- **`SELECT DISTINCT` returns one row for `NULL`s**, stored or from a row without a match.
- **`ROLLUP` and `CUBE`** give the right rows in a branch after a bracketed one and over the same column twice, and the right `NUMERIC` keys over a join with a subquery in `HAVING`. An expression over a computed key works: `coalesce(upper(t), 'all')` with `ROLLUP (upper(t))`.
- **An enum compared with a list of labels or inside a row goes by the declared order**: `e < ANY ('{ok,happy}')` and `(e, id) < ('happy', 20)` went by spelling.
- **Interval columns in `WHERE`**: `now() < ts + iv` returned rows it should not. `now() - iv`, `ts + iv` and `now() - ts` work.
- **`(js -> 's')::text = '…'` compares the document's text**; it matched nothing. Documents take subscripts: `js['k']`, `js['k'][0]`.
- **Generated columns read `bytea` and `uuid` as their type**; `length(b)` could be wrong. Rows already stored keep their value until they are updated. Generated columns and `CHECK` compute with dates, intervals, addresses, `jsonb`, arrays, ranges and bit strings.
- `UPDATE … FROM` computes with the source's dates, times and addresses (`SET d = s.d + 1`). `numrange` containment works for numbers with more than nine decimal places.
- **A name without `AS` is read after any expression**, also in nested queries, `INSERT … SELECT`, `WITH` and `CREATE TABLE … AS`: `SELECT 'x' || a v`. Aliases with a dot, a quote, a comma or a parenthesis work, as Hasura and PostgREST write them.
- **More of whole rows**: `count(t)`, `t IS NULL`, `jsonb_agg(DISTINCT t)`, `json_object_agg(k, t ORDER BY …)`, the rows of `USING` and `NATURAL` joins and of functions, `RETURNING t.*, x`, and `json_to_record` and `json_to_recordset`.
- **Untyped parameters of an `INSERT` inside a `WITH`, or after one, take the columns' types.** They were described as `text`, so drivers that send typed values refused a number.
- **asyncpg reads arrays, enums, domains and ranges**, also through SQLAlchemy. Its lookup of a type was answered in types it does not read, so any query with such a column or parameter failed.
- **Drivers**: a cast parameter (`$1::time`, `$1::bytea`, `$1::jsonb`) has its type and binary form everywhere, arrays of enums and `oid[]` are described as arrays, `MOVE`, `FETCH` and `CLOSE` work on a cursor opened through the protocol (asyncpg's `cursor.forward()`), binary `COPY … TO STDOUT` works with psycopg's `copy.rows()`, and `percentile_cont(0.5::float8)` is accepted.
- **`ORDER BY … LIMIT` over a join or a `UNION` keeps only the rows that can be on the page.** Every row of the result was built and held before the sort. The rows and their order, ties included, are as before. `SELECT DISTINCT` over a join, `INTERSECT` and `EXCEPT` still hold them all, and each branch of a `UNION` is still read whole before the next.
- **Long statements are read in one pass**: a chain of `||`, of `+` and `-` or of `*`, `/` and `%`, a `CASE` with many branches under an aggregate or in an `UPDATE`, a `SELECT` with thousands of parentheses (`VALUES` lists, `OR`s of `AND`s). The time grew with the square of their length. A chain of `||` no longer does so for each row either.
- `ARRAY[]::int[] || ARRAY[1, 2]::int[]` answered `{}`: the expression was taken for the empty array it begins with.
- **A derived table, a `LATERAL` item or a `WITH` query may give two columns one name**, as in PostgreSQL: `SELECT * FROM (SELECT a.id, b.id FROM a, b) q` shows both. It was refused, and in a few forms the name read the second. A reference that may mean either is refused (`42702`). `unnest(a, b)` without a list of names calls every column `unnest`.
- `x ISNULL` and `x NOTNULL` work wherever `x IS NULL` and `x IS NOT NULL` do.
- `CREATE VIEW v (a, b)` names the columns of a query that gives a name twice or gives none (`SELECT 1, 2`), which was refused. Without a list, two columns with no name are refused in `CREATE VIEW`, `CREATE TABLE … AS` and `SELECT … INTO` (`42701`), as in PostgreSQL; `SELECT 1, 2` was taken and its second column could not be read by a name.
- `ORDER BY` a position over a join sorts by the item in that place when an earlier item has the same name.
- **A `WITH` may stand before `VALUES` and before a query in parentheses**, in a statement, a view, `CREATE TABLE … AS` and `INSERT INTO t WITH …`: `WITH q AS (…) (VALUES (2))`, `INSERT INTO t (WITH … SELECT …)`, `INSERT INTO t (VALUES …)`. These were syntax errors. `ORDER BY` or `LIMIT` inside and after the same parentheses is refused in a derived table too (`42601`).
- **`MERGE … USING` takes a join, and a subquery without a name**: `MERGE INTO t USING a JOIN b USING (id) ON t.id = a.id …`. Each table's columns are read by its name.
- **`time[]` beside `interval[]` in a `UNION`, `coalesce` or `CASE` is an `interval[]`**, and an `inet[]` cast to `text[]` keeps each address's length (`10.0.0.1/32`), as in PostgreSQL. A `time` beside a `date` or a timestamp reports `42846`, and `unnest(a)::text` is headed `unnest`.
- **An enum column takes no `text`, and a `time` no `date`, without a cast** (`42804`), as in PostgreSQL: `UPDATE t SET mood = name`, `INSERT INTO t (moods) VALUES (ARRAY['ok'::text])`, `a time DEFAULT current_date`. Constants in quotes are read as the column's type as before.
- `ON CONFLICT … DO UPDATE SET j = excluded.b` stores a `jsonb` in a `json` or a text column as `jsonb` writes it.
- The blanks a `varchar` ends in count for nothing beside a `character(n)` in a row comparison, in `IS [NOT] DISTINCT FROM`, and in a subquery that reads the outer row, a join, a view or a derived table, as they did in `=` already.
- `CREATE TABLE … AS` keeps `regclass`, `regtype` and their kin when they are read from the catalogue (`SELECT oid::regclass FROM pg_class`) or grouped by, and names a column of `5::oid` `oid`; `oid::regclass::oid` works over the catalogue.
- A view that joins `pg_class` or another catalogue is described without asking for its own columns again (54001 before).
- A text column cast to `regtype` gives the type's own name: `'int4'` is `integer`.
- A `regclass` made of a text the query computes (`('a' || n)::regclass`) is shown as the relation's name, where it was its number, and one that names no relation is refused (42P01).
- A PL/pgSQL function that returns `regclass`, `regtype` or one of their kin, or rows of them, can be called; it was refused with "cast to 'regclass' is not supported yet".
- `FOR UPDATE` and its kin over an outer join are refused exactly where PostgreSQL refuses them. A condition a row of NULLs passes (`WHERE a.v = 7`, `b.id = 1 OR b.id IS NULL`, `coalesce(b.w, 1) = 5`) let the clause through, and one written another way (`NOT (a.v = 7 OR b.id IS NULL)`) was refused.
- `SELECT … FROM a JOIN b USING (id) … FOR UPDATE` and one over a `NATURAL` join lock their rows; they were refused as a syntax error.
- A field of a row that a set operation or a recursive `WITH` gives, `(q.r).f1` over `SELECT ROW(1, 'a') AS r UNION ALL SELECT ROW(2, 'b')`, is read; it was refused with "function '' is not supported yet".
- The `HAVING` of a join may read a case-insensitive column anywhere (`HAVING a.n = 'B'`, `HAVING count(a.n) > 1`, `HAVING bool_or(a.n = 'B')`); it was refused outside `min`, `max` and their like. `(array_agg(n))[1] = 'b'` over such a column compares under its collation, where it compared the bytes, and `SELECT DISTINCT ON (t COLLATE c) t COLLATE c` is answered.

### Functions, sessions and `DEFERRABLE` keys

- **`CREATE FUNCTION … SET name TO value`, `FROM CURRENT` and `ALTER FUNCTION … SET | RESET`**: a setting holds for the call. `SET search_path = public, pg_temp` keeps a `SECURITY DEFINER` function away from its caller's temporary relations. `pg_proc.proconfig` and `pg_dump` show the settings.
- **PL/pgSQL has cursors** (`DECLARE c CURSOR (a int) FOR …`, `OPEN`, `FETCH`, `MOVE`, `CLOSE`, `FOR r IN c`, `refcursor` results), labels, `ALIAS FOR`, `#variable_conflict`, parameters written `f.a` and `WHEN query_canceled`. A `LANGUAGE sql` body may be several statements, and DDL.
- **`DEFERRABLE` works for `UNIQUE` and `PRIMARY KEY`**, with `INITIALLY DEFERRED` and `SET CONSTRAINTS`: `UPDATE t SET id = id + 1` no longer meets its own rows. The word was ignored before. A key declared so by an earlier version stays checked row by row until it is declared again. `ON CONFLICT` and a foreign key cannot name such a key (`55000`), a `CHECK` cannot be `DEFERRABLE` (`0A000`), and a Raft group, hash-partitioned and column-only tables take none (`0A000`).
- **The sequence of a temporary table's `SERIAL` column has its name**: `nextval('t_id_seq')` and `pg_get_serial_sequence` found none, or the permanent table's of the same name.
- A function that a `DEFAULT` or a `CHECK` calls reads the session's temporary tables first, as in PostgreSQL. Requests sent at once over one `rastcp/2` connection keep each other's temporary tables.

### Functions a table calls

- **A `DEFAULT`, a `CHECK`, a generated column and an expression index call their function as it is now.** They kept the body it had when the table was declared, so `CREATE OR REPLACE FUNCTION` changed nothing for them, and a table with a replaced JavaScript function took no writes after a restart. `pg_dump` and the catalogue show the call as you wrote it.
- **A `DEFAULT` whose function reads a table is worked out at each write**, as in PostgreSQL: `v int DEFAULT price_of(2)` gives a row the value of that moment, in the transaction of the `INSERT`. 1.2.9 worked it out once, when the table was declared, and gave every row that value. `ALTER TABLE … ADD COLUMN` gives the rows there one value. The role that writes needs `SELECT` on what the function reads, unless it is `SECURITY DEFINER`. Refused (0A000): a function whose body has a `WITH` or reads a partitioned table, one that reads a table with row security for the role that writes (through a view or a `SECURITY DEFINER` function too), and a value that may differ for each row (`random()`, or a `VOLATILE` function that reads the table being written) in `SET v = DEFAULT` over many rows and in `ADD COLUMN` on a table with rows. A `CHECK`, a generated column and an index still take no function that reads a table. A query written in the `DEFAULT` itself (`DEFAULT (SELECT 1)`) is refused (0A000), as in PostgreSQL; its value of that moment was kept.
- **A `DEFAULT` that fails fails the `INSERT` or `COPY`.** It stored 0 or an empty text and said nothing.
- **`DROP FUNCTION` is refused while a table calls the function** (2BP01), with `CASCADE` too, and `ALTER FUNCTION … RENAME` as well (0A000). Drop the default, constraint, column or index first. Of several functions with one name, the one with the number of arguments the table's call has is the one kept.
- **`DROP COLUMN` of a column a generated column reads is refused** (2BP01), as in PostgreSQL. With `CASCADE` the generated column goes too. The column went alone, and the table took no more writes. An index over an expression goes with a column it reads.
- **A column named only as an argument counts as read**, also when the function's body does not use it: for `DROP COLUMN`, `ALTER COLUMN … TYPE` and when a generated column is computed again.
- **`UPDATE … SET v = DEFAULT` asks `random()` and a JavaScript function once for each row.** All rows got one value.
- **A role needs `EXECUTE` on the functions its writes and reads call** (42501), as in PostgreSQL: on those of a `DEFAULT` it leaves a column to, and on those in a view it reads. `CREATE TRIGGER` needs `EXECUTE` on the trigger's function. Every role has it unless it was revoked from `PUBLIC`.
- **A PL/pgSQL function with loops, writes, `EXECUTE` or `RAISE EXCEPTION` is refused in a `DEFAULT`, a `CHECK`, a generated column and an index** (0A000). 1.2.9 ran it once, when the table was declared, and used that value for every row. A dump with such a table stops there: write the function in `LANGUAGE sql` or `LANGUAGE javascript`, or set the value in a `BEFORE INSERT` trigger.
- **`__rdb_js` in a statement is refused** (42883). Call a JavaScript function by its name. In a `CREATE TABLE` of a 1.2.9 dump it is read as that call.

### JavaScript functions (preview)

- **They run in worker processes**, one for each database and role that calls them. A crash, an endless loop or too much memory ends one statement and not the server. See [Worker processes](docs/javascript-functions.md#worker-processes).
- **New setting `js.workers`**: the most worker processes at once. 0, the default, is twice the cores, from 4 to 64. A call that finds no free worker in time fails with 53000.
- **On Linux a worker can open no file and no connection.** On macOS and Windows it contains crashes, loops and memory only.
- **systemd units of your own need `OOMPolicy=continue`.** The units we ship have it. For Kubernetes see the page above.
- **An application that embeds the server** and uses JavaScript functions must call `rasterizeddb_embedded::js_worker()` first in `main`. 1.2.9 did not need it.
- **A call that is stopped says why**: 57014 for `statement_timeout` or a cancel request, 40P01 for a deadlock, 53200 for the memory guard. It was 38000.
- **`--memory-limit` counts the workers**, and ends idle ones first.
- **New metrics**: `rdb_js_workers`, `rdb_js_calls_total` and `rdb_js_workers_ended_total`.
- **A quoted parameter name that is no JavaScript name**, such as `"my arg"`, is `$1` in the body and no longer `my_0x20_arg`. `Date` is in UTC.
- **A quoted column name in `RETURNS TABLE` keeps its case and its blanks**, for SQL functions too.
- **A trigger function sees a `timestamptz` with its offset**, so `new Date(NEW.at)` is that instant, and a column it does not change keeps its value to the letter. A number for a `boolean` column is refused (42804).

### Lists in statements

- **`DROP INDEX a, b` drops every index it names**, all or none of them. It dropped the first and answered as if all were gone: look for indexes an earlier migration meant to drop.
- An `INSERT` or a `COPY` that names a column twice is refused (`42701`). It stored one of the values.
- `CREATE VIEW` over a condition that names no column is refused (`42703`), as the select list was. The view was made and failed when it was read.

### Functions and values

- **A year and its day are a date with any mark**: `'2024/183'` and `'2024.183'` as well as `'2024-183'`, and `'2024.7.1'`. The 366th day of a year that has 365 is the first of the next, as in PostgreSQL.
- **Enum types, domains, `oid` and `name` work as a function's parameter and result types.** The call failed. The value is held to the type's labels (22P02) and the domain's checks (23514).
- **A function's argument names the caller's column.** When the function's body read the same table, or an alias of the same name, as the statement that called it, `f(id)` took the body's `id`: every row got one row's answer, and `UPDATE s SET v = f(id)` stored it. **If you have such an `UPDATE`, run it again.** A call whose argument cannot be told apart is refused, and so is an aggregate or a window call as the argument of a function that reads a table.
- **`CALL` takes named arguments**: `CALL p(1, b => 'x')`. A `CALL` that fits no procedure names the argument types it was given, as PostgreSQL does.
- **`'x' || value` writes the value's text for `time`, `timetz`, `interval`, `inet`, `cidr`, `macaddr`, bit strings, geometric types, vectors, ranges and arrays.** It wrote the stored bytes. The same goes for `concat()` and `format()`.
- **`inet::text` has the netmask of a single host**: `10.0.0.1/32`, as in PostgreSQL, also when an `inet` is stored in a text column. The value itself still prints as `10.0.0.1`. A comparison such as `ip::text = '10.0.0.1'` no longer matches: use `host(ip)` or `ip = '10.0.0.1'`. A generated column or an index over `ip::text` keeps the old text for rows already there until they are written again: `UPDATE t SET ip = ip`.
- **`WITH "Name" AS (…)`**: a query may name the part in quotes, `FROM "Name"`. It was "relation does not exist".
- **`ON CONFLICT … DO UPDATE SET note = 'do nothing'` updates the row.** The words in a value were read as `DO NOTHING`, and the row was left as it was without an error.
- **PL/pgSQL runs utility statements**: `SET`, `SET LOCAL`, `RESET`, `LOCK TABLE`, `ANALYZE`, `REINDEX`, `REFRESH MATERIALIZED VIEW`, `DISCARD`, `LISTEN`, `PREPARE`, `SHOW x INTO v` and `EXPLAIN … INTO v` in a `DO` block, a function or a trigger. They were "syntax error in PL/pgSQL". A setting or a lock belongs to the transaction, and a failure undoes the setting. What PostgreSQL refuses there is refused with its code, inside `EXECUTE` too, where some of it ran: `VACUUM`, `REINDEX CONCURRENTLY`, `DISCARD ALL` and `CREATE DATABASE` or `DROP DATABASE` (25001), `COPY` to or from the client, `SAVEPOINT`, and an `EXECUTE` of `BEGIN`, `COMMIT` or `ROLLBACK` (0A000).
- **PL/pgSQL calls procedures, and has `INOUT` and `OUT` parameters of procedures**: `CALL p(1, x)` in a block, a function or another procedure sets the variables it is given, and `CALL` from a client returns the values as a row.
- **PL/pgSQL has every form of `RAISE`**: all levels, `%` in the format, `USING MESSAGE`, `DETAIL`, `HINT`, `ERRCODE` and the rest, `RAISE division_by_zero`, `RAISE SQLSTATE '22012'`, and `RAISE` alone in a handler. Also `ASSERT`, `GET DIAGNOSTICS`, `GET STACKED DIAGNOSTICS`, `FOUND`, block and loop labels, and blocks and branches with nothing in them.
- **A `CASE`, an `IN` list and a `BETWEEN` over `nextval()` or `random()` compute it as often as PostgreSQL does.** `CASE nextval('s') WHEN 1 … WHEN 2 …` drew a number for every `WHEN`, and `CASE (random() * 3)::int WHEN 0 … WHEN 3 …` could reach its `ELSE`.
- **A cast value of a document compares with a column of any numeric type**: `(doc->>'n')::numeric = n` failed on an `integer`, `bigint`, `smallint` or `float8` column, and beside a `numeric(p,s)` column it could find too few rows. A cast with a length, `(doc->>'n')::numeric(5,1)`, and `(doc->'n')::text` work in a `WHERE` too.
- **`x LIKE y IS NULL`, `EXISTS (…) IS TRUE`, `a = 1 IS NOT TRUE`** and the like need no parentheses around the condition, in every clause.
- `'NaN' = 1.5` is false, and `coalesce('1.50', 1.5)` is `1.50`; it printed nine decimal places.
- **A `SECURITY DEFINER` function that sets a parameter gives the session back to its caller.** After one in PL/pgSQL that called `set_config()`, the session went on as the function's owner, with the owner's rights. `SET ROLE` and `SET SESSION AUTHORIZATION` inside such a function are refused (42501), as in PostgreSQL.
- **`LOCK TABLE` asks for a privilege on the table** (42501), as in PostgreSQL: `UPDATE`, `DELETE`, `TRUNCATE` or `MAINTAIN` for any mode, `INSERT` for `ROW EXCLUSIVE` and weaker, `SELECT` for `ACCESS SHARE`. Any role could lock any table. `SET TRANSACTION READ WRITE` in a `READ ONLY` transaction that has run a query is refused (25001).
- **A write in a `WITH` is refused in a read-only transaction** (25006), as every other write is: `WITH x AS (INSERT … RETURNING id) SELECT * FROM x` wrote its rows. `TRUNCATE ONLY` of a partitioned table is refused (42809), as in PostgreSQL; it emptied the partitions.
- **A NUL in an error or a notice no longer breaks the connection.** It is shown as `\0`.
- An address can be moved and measured: `inet + 1`, `inet - 1`, `inet - inet`.
- `make_interval(days := 3)`: `:=` names an argument as `=>` does, for PostgreSQL's functions and your own.
- `bit '1010'` and `bit(3) '1010'` can be written, and a quoted constant in `mod()` and `round()` takes the type of the value beside it.

### `COPY` and sequences

- **`COPY … FROM` follows `FORCE_NULL` and `FORCE_NOT_NULL`** in CSV, in the older spelling too (`CSV FORCE NOT NULL a, b`), and `COPY … TO` follows `CSV FORCE QUOTE a, b`. They were accepted and did nothing, so a quoted null string was stored as text. If you load files with `FORCE_NULL`, look at the rows loaded earlier.
- A sequence `OWNED BY` a table or a column that does not exist is refused (`42P01`, `42703`), and one owned by a view (`42809`). It was made.

### Triggers

- **`ALTER TABLE … DISABLE TRIGGER` and `ENABLE TRIGGER` take effect**, for one trigger, `ALL` or `USER`. They were accepted and did nothing: a script that switches triggers off, as `pg_dump --disable-triggers` writes, now loads without firing them. `ALTER TABLE … INHERIT` is refused (`0A000`); it did nothing either.
- In a trigger `FOR EACH STATEMENT`, `OLD` and `NEW` are `NULL`, as in PostgreSQL. They were an error.
- What an `INSTEAD OF` trigger raises reaches the client also when the write has a `RETURNING`.
- **Foreign key actions fire the triggers of the table they write**: `ON DELETE` and `ON UPDATE` with `CASCADE`, `SET NULL` or `SET DEFAULT`, over the native protocol too, and after an `ON CONFLICT … DO UPDATE` that moves a referenced key. They fired none.
- **`INSERT … ON CONFLICT` works on a table with triggers.** `DO UPDATE` fires the `UPDATE` triggers for each row it changes, and the statement-level ones of `INSERT` and `UPDATE` once. It was refused (0A000) with `INSERT` triggers, and fired nothing with `UPDATE` triggers only. `AFTER … FOR EACH ROW` triggers run right after their row; PostgreSQL runs them after the last row.
- **Statement-level triggers mind `WHEN (…)` and `UPDATE OF`.** They fired for every write.
- **Writes in a `WITH` fire triggers**, and so does **every table a `TRUNCATE` empties**, those that `CASCADE` reaches included.
- **A part of a `WITH` may have a `WITH` of its own before or inside its write**: `x AS (WITH y AS (…) INSERT INTO t …)`. It was refused.
- **Statement-level triggers fire once for each table and event of a statement**, also when a foreign key's action reaches the table once for each parent row.
- **A `BEFORE INSERT` trigger sees the defaults**, serial and identity values of the row. It saw NULL.
- **`TRUNCATE` asks for its privilege on every table it empties** (42501), those that `CASCADE` reaches included.
- **A `DELETE` on a table with row triggers checks a foreign key of the table onto itself after its last row.** It was refused (23503) when a row went before the one that references it, in a cascade too.
- **`UPDATE … SET n = n * 1.5` on a table with row triggers rounds the value into an integer column**, as without triggers. It was refused (22P02).
- **Trigger functions can use `to_jsonb(NEW)`, `row_to_json(OLD)`, `OLD.* IS DISTINCT FROM NEW.*` and `INSERT … SELECT NEW.*`**, and a record variable in PL/pgSQL can be read as JSON.

### Partitioned tables

- A read takes its snapshot after it has locked the parent and listed the partitions, so a row it can see is in a partition it reads. `LOCK TABLE parent` locks the parent and all its partitions ([docs/declarative-partitioning.md](docs/declarative-partitioning.md)).

- **`WITH … INSERT`, `UPDATE` and `DELETE` work on a partitioned table.** They were refused with `0A000`. Still refused: a `WITH` query that itself writes, and, for a write that reaches several partitions, one that calls `random()` or another function with a new answer at every call.
- **What arrives from a replication peer is known at once.** A partitioned table, a view, a function or a trigger made on a peer is known to the receiving node from the moment it is there; it could take two seconds. The same holds for the members of a Raft group.
- `ATTACH PARTITION` locks the table being attached while its rows are checked, and a partition made beside a `DEFAULT` partition locks the `DEFAULT` one.
- A `character(n)` list key is the same value with and without blanks at its end. An `UPDATE` that a trigger runs is held to the partition's bound too (`23514`).
- `PARTITION BY HASH … USING columnar` is refused with a message that names what to use instead: an analytics table with `partition_by`.
- **`ALTER TABLE`, `CREATE INDEX` and `DROP INDEX` of a parent reach a partition that another session makes while they wait**, and no longer end in "deadlock detected" when others use the table meanwhile. `ALTER TYPE` and `ALTER DOMAIN` work when a table with the type has attached partitions.
- **Enum and domain columns keep their type in a partition**, for `ORDER BY`, `min`, `max` and comparisons on the partition itself, and when the column is renamed.

### Open files

- **A table needs about a third of the open files it did**: two for each of its files instead of six.
- **The files of idle tables are closed when the server holds too many**, and opened again by the next statement that uses them. Until now they stayed open until the server stopped, and a server with hundreds of databases could use up the machine's limit and stop other programs from opening files. The limit is `SET CONFIG storage.max_open_files` ([docs/open-files.md](docs/open-files.md)). Linux and macOS; Windows has no such limit.
- `CREATE TABLE` and `CREATE DATABASE` fail with `53000` when no file can be opened. The connection was closed.

### Columnar tables (preview)

The guides are [docs/columnar-tables.md](docs/columnar-tables.md), [docs/settling-tables.md](docs/settling-tables.md) and [docs/crdb-files.md](docs/crdb-files.md).

**Queries**

- **More types.** `time`, `timetz`, `interval` and the geometric types can be read. Conditions on arrays, `JSONB`, ranges and intervals work in `WHERE` and in the `DELETE` of a column-only table. An enum column is compared and sorted by the order of its labels.
- **More queries on column-only tables**: `LEFT JOIN`, `FULL JOIN`, `EXISTS` and `NOT EXISTS` without an equality (every pair of rows is compared, so this is slow for two large tables), `NATURAL JOIN` and `USING` of two tables, `(a, b) IN (SELECT …)`, `greatest` and `least` of text, bit operators, `make_date`, `trunc`, and computed values in `IN` and `LIKE`.
- A `SERIALIZABLE` transaction can read columnar tables.
- **A result past the range of its type is an error**, as in PostgreSQL: `sum` and `avg` of doubles that overflow (`22003`), where they gave `Infinity`, and a double divided by zero. `-0` and `0` are one value to `ORDER BY` and `rank`.
- `IN` and `EXISTS` on a text key with few distinct values no longer compare every pair of rows. `statement_timeout` and a cancel stop a query in the middle of a join, a sort or a window.

**Changing a table**

- **A column-only table takes more of `ALTER TABLE`**: `DROP COLUMN`, `SET` and `DROP DEFAULT`, `SET` and `DROP NOT NULL`, `ADD CHECK`, `DROP CONSTRAINT`, identity clauses, and `ADD COLUMN` of `JSON` and `JSONB`. A column with a default or `NOT NULL`, and a new type, still need `SET ACCESS METHOD heap` first.
- An `ALTER TABLE` that fails changes nothing, also one of several actions. A transaction that began before one that succeeds can get `40001` when it reads the table afterwards: run it again.
- A dump of a column-only table with identity or `SERIAL` columns, and of an analytics table with `partition_by`, can be restored.

**Analytics tables and continuous views**

- **The time column may be a `bigint`**: `WITH (time_unit = 'seconds')`, `'milliseconds'` or `'microseconds'`.
- **Continuous materialized views take** `count`, `sum` and `avg` of `DISTINCT` values, `SELECT DISTINCT` of columns, `any_value`, `bit_and`, `bit_or` and `bit_xor`.
- **A view by day answers in the days of its reader's time zone.** In a session that is not in UTC such a view is read from its source table, which is slower, and is refused (`0A000`) once the retention has dropped partitions. `time_bucket` or `ts AT TIME ZONE 'UTC'` reads the same from every session.
- After a restart a continuous view uses its stored rows again within seconds. The automatic partition interval counts the rows of column-only partitions.
- `pg_rdb_analytics_tables` shows every setting ([docs/introspection.md](docs/introspection.md#analytics-and-settling-tables-preview)). `pg_rdb_columnar_partitions` and `SHOW PARTITIONS` say `column_only` in `storage` for a column-only table, where they said `columnar`.

**Settling tables**

- **`ADD COLUMN`, `RENAME COLUMN` and `DROP COLUMN` change the table, its settled side and the view of both together.** `ALTER COLUMN … TYPE` is refused.
- **`UNSETTLE TABLE name WHERE (condition)`** takes settled rows back so that they can be changed. `SETTLE TABLE` runs in a transaction block.
- **`pg_dump` carries the rule.** A restored table settles nothing until its owner runs `SETTLE TABLE` or `ALTER SETTLING TABLE`. PostgreSQL and older versions refuse such a dump; start the server with `RDB_DUMP_SETTLE_RULE=0` to dump without the rule.
- A row that another table references stays until nothing references it. `JSONB` columns are accepted.

**`.crdb` files and loads**

- **`COPY … (FORMAT crdb)` takes a column list and the options of `EXPORT CRDB` and `IMPORT CRDB`**, and keeps no second copy of the file on the server.
- **Loads and imports into column-only tables go straight into row groups beside a logical replication slot.** So do imports on a node that replicates by statements, when nothing has to be computed or checked for a row.
- An import is held to the table's `CHECK` constraints, domains, triggers and partition bounds. `JSON` and `JSONB` columns are in the file as they are declared.
- `ONCE` also knows files that were imported without it, and `pg_dump` carries the list of imported files. The message of `PUBLISH TO` commits with the import and is sent once.

**Memory**

- **Large answers and running windows use temporary files.** An answer over the PostgreSQL protocol, and `row_number`, `rank`, `lag` (up to 1,024 rows back) and running aggregates without `PARTITION BY`, no longer have to fit in memory. `RDB_COLUMNAR_TEMP_BYTES` limits the files of one statement (default: half of the free disk space); past it the statement fails with `53400`.
- **A query that holds far more than its share of memory is refused with `53200`**, and the others go on. The share follows `RDB_COLUMNAR_MEMORY` or the setting `analytics.memory_mb`. `RDB_COLUMNAR_MEMORY_STOP=0` turns the refusal off.
- `jsonb || jsonb` gives the merged document, all `NaN` values are one value to `GROUP BY`, `DISTINCT` and joins, and `corr`, `max_by` and the like work beside an aggregate the column engine lacks.
- `DELETE` on a column-only table takes `IN`, `= ANY` and `NOT IN` with a subquery that finds no row.
- `COPY … TO STDOUT (FORMAT crdb)` works in a read-only transaction. An import checks that every chunk can be read and holds what the file says; a file that does not is refused (`22P04`) and nothing of it is stored.
- A continuous view that is refreshed in the transaction that changed its source is right after the `COMMIT`. Its query may name an output without `AS`.
- `n_live_tup`, `reltuples` and the estimates of `EXPLAIN` count the rows of column-only tables.
- **Answers that differed from the same query on an ordinary table are the same now**: `concat()` of an `inet`, `'yes' IN (b, true)`, `NOT (d = …)` over a `NULL` date, a scalar subquery of a `timestamptz`, and the padding of `char(n)` in `INTERSECT` and `EXCEPT`.

### Message broker

- **`BROKER PUBLISH` and `BROKER SEND` in a transaction send at its commit**, and not at all when it does not commit; a crash between the commit and the send does not lose or repeat the message. **This changes the default**: until now the message went out at the statement. `SET broker.publish_in_transaction = 'immediate'` keeps the old behaviour.
- **A topic is read with `SELECT`**: `SELECT … FROM broker_read('topic')`, to filter, join and aggregate its messages. It takes nothing from a subscription and needs `CONSUME` on the topic ([docs/broker.md](docs/broker.md)).

### Backups and tables on S3

- **Backups can be sealed before upload**: `--s3-encryption-key` encrypts every object and the catalogue, and `BACKUP ROTATE KEY` changes the key. **Without the key a sealed backup cannot be restored**: keep it somewhere other than the server.
- **`RESTORE … AT TIME '…'` and `VERIFY BACKUP … AT TIME '…'` work over the PostgreSQL protocol.** They were refused with `AT needs a value`; only the `--restore-at-time` flag worked.
- **A verified second copy in another bucket or region**: `--s3-copy-bucket`, `BACKUP COPY`, and `--restore-from-copy` to restore from it.
- **A full snapshot now and then among incremental ones**: `--s3-full-every N`, `--s3-full-max-age-hours H`, `BACKUP DATABASE FULL` ([docs/s3-backup.md](docs/s3-backup.md)).
- **Backup snapshots taken for a change are kept beside the scheduled ones**: moving a table, restoring or branching a database no longer uses up `--s3-retain-snapshots`; `--s3-retain-change-snapshots` says how many are kept (half as many by default), and the snapshot a restore reads stays until it is done ([docs/s3-backup.md](docs/s3-backup.md)).
- **A store of tables on S3 can be held to one writer.** With `LEASE_SECS` a second server is refused while the first renews, and a server that was paused and replaced cannot acknowledge a write. It cannot be turned off while tables are on the store, and older versions refuse the store.
- **A cache on local disk for tables on S3**: `DISK_CACHE_BYTES`. It survives restarts, is checked at every read and needs the lease ([docs/kv-storage.md](docs/kv-storage.md)).

All of these are off unless set.

### Updating without refused connections

- **A single server hands its listening sockets to its new version** on `SIGUSR2` (Unix). Connections made meanwhile wait until the new process has opened the data directory; none is refused. The running server serves on until the transactions open at that moment have ended, for at most `--handover-wait-secs` (30); one that does not end in time calls the update off, unless `--handover-overrun end` is set. If the new version does not come up, the old one starts again. `--handover-drain-secs` (10) and `--handover-open-secs` (600). **The running server must already be 1.2.10**: the signal ends an older one, so the update to 1.2.10 is a restart ([docs/zero-downtime.md](docs/zero-downtime.md)).

### Gateway

- **A statement never runs by a route from an older schema.** A shard whose schema changed since the statement was routed refuses it before running it, and the gateway routes it again. `schema_moves` in `SHOW GATEWAY` counts these; `schema_check = off` turns it off. Both ends need 1.2.10 ([docs/gateway.md](docs/gateway.md#after-a-schema-change)).
- **New settings**, each with a default that needs no action: `login_timeout_secs` (30), `max_logins` (10000), `max_logins_per_address` (1000), `message_stall_secs` (60), `database_large_message_memory`, `database_reply_memory`, `database_session_memory`, `session_memory` (64 MiB), `listener_queue_memory` (8 MiB), `max_logins_kept` (2500), `login_salt_secret_file` and `operator_logins`. `large_message_memory` is a quarter of what the process may use when that is under 4 GiB and it is not set. They are described in [docs/gateway.md](docs/gateway.md). Where many clients come through one proxy or NAT, look at `max_logins_per_address`.
- **The operator's role does not log in to customers' databases through a gateway with `user_routing = require`.** Set `operator_logins = on` where you need it. The configuration API works as before.
- **An address that a database's firewall rule refuses is answered as a wrong password**, not with 28000 (`401` instead of `403` from `POST /v1/sql`). Monitoring that looks for 28000 has to change. `GET /v1/firewall/{database}` counts the refusals.
- **Sessions end with their database.** When a tenant is dropped or a database loses its last route, its open sessions end with 57P01. A session whose role was given a new password goes on until it needs a new session on the shard, then ends with 57P01 and has to log in again.
- **Deleting a customer goes on when its clients are connected.** `DELETE /v1/shards/{id}/tenants/{name}` ends their sessions, through every gateway, and no longer answers 409. In SQL: `DROP TENANT name WITH (FORCE)`. `DROP TENANT` refuses any other word after the name.
- **Port forwards bound their new connections.** Those of the last 10 seconds are at most 256 for one client address (or `max_logins_per_address`, when that is less; 0 turns both limits off) and 1024 for one forward.
- **A query ends when its client disconnects**, behind the gateway too. A write is finished, as at the server's own port, and the session's place is given back when it is over.
- **Answers of the native protocol count in `database_reply_memory`** until the client has read them. One that finds no memory is answered with 53200, after its statement ran.
- **The gateway raises its limit on open files** to the hard limit at the start: a client needs two of them now.
- **A route can be created without replacing one**: `PUT` of a route with `If-None-Match: *` answers 412 when the database has a route.
- **The native port has the limits of the others.** Connections that have not logged in count in `max_logins` and `max_logins_per_address`; before, 512 connections on one core stopped that core's logins. With `user_routing` on, one database may hold three quarters of the port, and the last places are for databases with few sessions and for the operator. A login past a limit is refused with 53300.
- **A login past its database's connection limit on the shard is refused itself**, with 53300, and not at its first statement. A login with a route opens its session on the shard at once for this, so **an idle client counts among the tenant's `connections`**: look at the limit where a pool keeps many idle connections.
- **A large message or a login that stops arriving ends its connection**, and one database's clients can hold only their share of `large_message_memory`.

### Studio

- **New pages**: ANALYTICS (columnar and settling tables, `.crdb` export, drain and import), SESSIONS (activity and locks), FUNCTIONS and SEARCH.
- **A new query screen**: tabs, completion, `EXPLAIN` as a plan, the place of an error, find in a result, five formats to copy and save, snippets, and a history with secrets masked. `Ctrl+K` opens the palette, `F1` the list of keys.
- **It asks before `DROP`, `TRUNCATE` and an `UPDATE` or `DELETE` without `WHERE`**, and a change of database can no longer leave a write aimed at the one before.
- **Security: a connection set to require TLS, or to verify the certificate, went on in cleartext when the server had no TLS.** It is refused now.

### Sharded clusters

- **A whole cluster is backed up and restored at one point.** `rdb-shard backup --mark NAME` names one point in every shard's S3 archive, and `rdb-shard restore --mark NAME` checks the archives and prints how to restore every shard to it (`--restore-at-mark`). A transaction over several shards is in the restore on all of them or on none. On any server with backups: `CLUSTER BACKUP MARK 'name'`, `CLUSTER BACKUP DROP MARK 'name'`, `SHOW CLUSTER MARKS`. A mark keeps what it needs in the archive until it is dropped. Do not let an older server archive to a prefix with marks: it drops them ([docs/s3-backup.md](docs/s3-backup.md) §8.1).
- **Commits have timestamps from a hybrid logical clock**, and a transaction over several shards has one on all of them. `SET rdb.consistent_fanout = hlc` reads every shard at one timestamp without holding up commits; the commit barrier stays the default (`= on`, `= barrier`, gateway key `consistent_fanout_mode`). Switches: `--commit-timestamps auto|on|off` on a shard (`auto`: on unless it runs a Raft group), `commit_clock` in the gateway.
- **The leader of a replicated shard answers reads under a lease**, without asking the other members each time. `--raft-reads lease|quorum|leader`, `--raft-clock-drift PERCENT` (default 5). A leader checked nothing before (`leader`), so one cut off from its group could answer from an old state for a moment. Use `quorum` on virtual machines that are paused or moved with their clock stopped.
- **A shard can be split by cloning it**: `rdb-shard split --clone` copies the hot shard as a Raft replica that becomes the new shard at one entry of the log. The moved half takes no writes for a few seconds, whatever the size. Every member must run 1.2.10. New statements: `SHOW SHARD MEMBERS`, `SHOW SHARD SPLIT`, `SHARD MEMBER ADD|PROMOTE|REMOVE|ADDRESS`; new flags `--raft-join`, `--raft-clone`.

- **A prepared transaction is whole after a restart.** `PREPARE TRANSACTION` forgot which rows were written in a savepoint once the server stopped, and an `UPDATE` or `DELETE` of several rows in a block is one without being called so: after a restart, `COMMIT PREPARED` answered success and those rows were not changed. A transaction over several shards that a restart fell into could lose part of its rows on that shard this way. All of its rows follow the outcome now, on row and column-only tables. **End prepared transactions before you update** (`SHOW PREPARED TRANSACTIONS`, then `COMMIT PREPARED` or `ROLLBACK PREPARED`, or `rdb-shard resolve`): for one prepared by 1.2.9 the server cannot know its savepoints.
- **A prepared transaction keeps its locks until its outcome**, over a restart too, as in PostgreSQL. They were released at `PREPARE`, so a referenced row could be deleted, a row locked `FOR UPDATE` changed, and an index or a `CHECK` made that did not see its rows. A statement that needs such a lock now waits, up to its `lock_timeout`; a transaction left prepared holds off `ALTER TABLE` and `DROP TABLE` of its tables until it is ended.
- **`PREPARE TRANSACTION` is refused in a block that changed the schema** (`0A000`), and the block is rolled back. `ROLLBACK PREPARED` could not undo the change. Through a gateway with `two_phase = on` this is the answer to the `COMMIT` of a block that wrote on several shards and has such a change. Temporary tables may be made and dropped.
- **`PREPARE TRANSACTION` checks deferred foreign keys and serialization conflicts**, as `COMMIT` does. `COMMIT PREPARED` could commit a row without its parent.
- **A crash during `PREPARE TRANSACTION` leaves nothing behind that cannot be ended.** `COMMIT PREPARED` of a transaction that was rolled back is an error (`40001`), and so is `ROLLBACK PREPARED` of one that was committed (`55000`).
- **A transaction prepared on a shard's leader that is then replaced no longer stops that member.** When the next leader writes a row it wrote or locked, it is rolled back there and says so (`COMMIT PREPARED`: `40001`). The member halted before, and again after each restart. While it is not known whether the group has a transaction's commit, `ROLLBACK PREPARED` is refused as `COMMIT PREPARED` is (`08007`), and both answer once that member leads again.
- **A block left open on a shard's leader that is then replaced no longer stops that member**, either. When the next leader writes a row the block wrote or locked, the block is rolled back, and its next statement or its `COMMIT` answers `40001`.
- **`COMMIT PREPARED` in a replicated shard no longer fails because of another transaction.** With the log's disk full it could answer an error for a transaction that was committed; running it again answered success.
- **A transaction prepared before a restart reaches the peers of statement replication.** Its statements were in memory only: committed after the restart, it was on this server alone, and `SHOW REPLICATION STATUS` said so. Change streams still do not carry such a transaction; the server log names it.
- **A member of a replicated shard no longer skips a write it does not have.** After a restart a member decides by its record of transactions which entries of the group's log it has already. Vacuum lets old outcomes be forgotten, and a forgotten one read as committed. Two cases: a member killed inside a commit that then waited long for a quorum lost that one write; and a member once made from a snapshot, then restarted, could skip new writes of the node the snapshot came from. The writes were acknowledged and are on the other members, and nothing reported the difference. It took a database with about a million transactions since the last cleanup. All versions since 1.2.0 have this, with one leader and with several. **The update does not bring such rows back: before it, compare the row counts of your tables on every member, first on those made from a snapshot, and make a member that differs again from a good one.**
- **A leader that is replaced in the middle of a commit finishes it before it applies the next leader's writes.** Stopped between the two, it could take its own write for applied at the next start.
- **A leader never leads on without a write its group has accepted.** With strict statement replication or a replication slot beside a Raft group, a commit could be refused on the leader (`25006`, a full disk) after the other members had taken it: they had rows the leader did not, and when it was restarted the refused write went over its later commits. Such a refusal comes before the group is asked now, and holds on every member. If the leader's log has no room for an accepted commit, the commit waits up to 30 s for it. After that, or when the disk fails, the member halts, another one leads, and a restart applies the write. A shard with one member serves nothing until there is room and it is restarted.
- **`08007` in place of `40001` when a shard's leader loses sight of a commit.** The write may still be applied on every member, so look for it before you run it again; `40001` told clients to repeat it. **Check applications that retry on `40001` only.**
- **A member that has halted refuses sessions that were open before, too** (`57P03`). In certified mode they went on reading its data.
- **A member made from a snapshot no longer confuses its own transactions with those of the member the snapshot came from.** If the first start after the install was cut short, or the member had written before the install, it could skip an entry of the group's log it did not have.
- **Schema changes and `VACUUM` work on a table spread over several shards.** A shard refused them with `RDB02` once the table had rows: every `ADD COLUMN`, `ALTER COLUMN … TYPE`, `SET` and `DROP NOT NULL`, adding a `CHECK`, a unique constraint or a foreign key, `CREATE UNIQUE INDEX`, `TRUNCATE`, `VACUUM`, `VACUUM FULL` and `RECOMPRESS`; a bare `VACUUM` left the table out with a warning. Now each shard runs them on its own rows, as `rdb-shard ddl` sends them. **`TRUNCATE` sent to one shard empties that shard only.** Through a gateway they need a route key (`SET rdb.route_key`), and a gateway of 1.2.10 as well: in a `DO` block or a function that a gateway sends to a shard of its own choice, they are still refused with `RDB02`, since the other shards would keep their rows and their schema. A query or a write that needs another shard's rows is still refused with `RDB02`.
- **A schema change through a gateway no longer reaches one shard alone.** `CREATE`, `ALTER`, `DROP`, `GRANT` and the like in a `DO` block, a function or procedure, a prepared statement run with `EXECUTE`, several statements in one request, after a comment or a `;`, as `(SELECT … INTO t)`, or over the native protocol changed one shard and reported success. Without a route key they are refused now (`0A000` or `RDB02`): use `rdb-shard ddl`. Temporary tables, and `IF EXISTS` or `IF NOT EXISTS` where there is nothing to do, work as before, and nothing changes for a cluster of one shard or a database that lives on one. Between the update of the shards and that of the gateways, a schema change in a `DO` block or a function is refused even with a route key.
- **Several statements in one request count as a write when one of them is.** With `unrouted = fan_out`, `SELECT 1; TRUNCATE t` ran on every shard as if it were a read. It is refused now. Several reads in one request are each answered once: `SELECT id FROM t; SELECT 1` gave the `1` once per shard.
- **A reference table's copies stay alike.** A `WITH x AS (DELETE FROM ref …)`, or a write after a `;`, changed one copy; it goes to every shard now. In a `DO` block, a function, a procedure, a trigger or an `EXECUTE`, and beside other statements in one request, such a write is refused without a route key (`0A000` or `RDB02`): send it as a statement of its own.
- **A route key ends as a setting does**: with `ROLLBACK`, `ROLLBACK TO`, `DISCARD ALL` and `RESET ALL`, and in a block with `RESET` after `SET LOCAL`. It stayed, and the next schema change ran on that shard alone. `SET`, `RESET` and `SHOW` of the `rdb.` settings of the gateway work as prepared statements too, and after a comment; they were answered and did nothing. A client cannot set `rdb.shard_named`.
- **`COMMIT` after a comment**, in a transaction over several shards, ended it on one of them.
- **A native request may name its shard** with `route=`, as documented; the shard answered `08P01`.
- **A table made while `rdb-shard` moves a range fails the move**, which is undone: run it again. Rows written to such a table during an online move could no longer be read afterwards. A rewrite refused because its rows are being moved answers `57P03`, not `XX000`.
- **A `BIGSERIAL` column added to a table spread over shards gives other values on every shard**, as one made with the table does. The sequence counted from 1 on each of them, so two shards could give the same value. A `SERIAL` or `SMALLSERIAL` column cannot be added there (`0A000`), as it cannot in `CREATE TABLE`: use `BIGSERIAL`. `ADD COLUMN IF NOT EXISTS … SERIAL` of a column that is there does nothing, on any server: it no longer leaves a sequence behind. A column added by 1.2.9 keeps its sequence: if its values must be unique over the shards, give the sequence a range of its own on each shard but the first (`ALTER SEQUENCE t_c_seq MINVALUE n MAXVALUE m START WITH n RESTART`, with `n` = shard id × 2^40 + 1), and look for values given twice already.
- **`rdb-shard resolve` goes on past what it cannot end**, a shard that does not answer included, and ends with a list of it and an exit code that is not zero. It stopped at the first error, and what came after stayed prepared.

### Tenants

- **A tenant's storage limit is enforced.** A database at its limit (`CREATE TENANT … LIMITS (storage = '20GB')`, enterprise) has its writes refused with `53100`. `COPY` and `IMPORT CRDB` are refused too, while reads, `DELETE`, `TRUNCATE`, `DROP` and `VACUUM` go on. What a database holds is its files, less what a `VACUUM` freed in them for new rows, so `DELETE` and then `VACUUM` let it write again; `VACUUM FULL` makes the files smaller. The operator's sessions are not held to it. **Limits that were set before were not enforced until now: check `SHOW TENANTS` (`used_bytes`, `over_quota`) before updating.** `SHOW DATABASE QUOTA` answers for one database. `--tenant-quotas off` turns it off.
- **`RESTORE TENANT` takes no point from before the tenant was made**, and no LSN for a tenant made by this release or a later one. `SHOW TENANTS` has a new column, `created_at`.
- **A MySQL or SQL Server session cannot go from one customer's database to another's with `USE`**, also where the role and the password are the same: connect to the other database.
- **A tenant's statement timeout is an upper limit.** No statement sets `statement_timeout` above it, 0 included, and `SHOW` prints the limit in force. A `pg_dump`, which sets it to 0, ends at the limit too: raise the limit for a tenant whose dumps take longer. The operator's sessions are not held to it.
- **A changed limit reaches sessions that are open**, behind the gateway too. The next statement runs under the new statement timeout, and one that has run longer than a new, shorter limit is ended within about a second. A smaller number of connections closes none; it refuses new ones.
- **A tenant's limits hold on every port.** Connections over the native protocol, MySQL, SQL Server, Redis and the broker ports count towards its `connections` (53300 past it). Whatever that limit is, a tenant may hold at most three quarters of what a port takes. The last fifth of a port's places is for databases with fewer than 5 connections there, and the last two are for the operator. Redis and the broker ports, which had no number of their own, take what the server's open-file limit allows, up to 10,000 each.
- **One tenant's long computation no longer holds up the others.** Logins and cancel requests are answered while statements use every worker. `RDB_RUNTIME_PULSE=0` in the server's environment turns this off; `RDB_RUNTIME_PULSE=1` turns it on for a server without a policy.
- **When memory runs out, the tenant that holds the most loses its statements first.**
- **A statement may nest 1,000 levels and 100 subqueries**, and 64 function calls (54001). A chain of `+`, `-`, `*`, `/`, `%` or `||` may have some 6,000 parts. Lists, and conditions joined by `AND` or `OR`, are not affected.
- **A query ends when its client leaves**, also one that sends it and closes at once, or closes its sending side while it waits for the answer. So do `DO`, `CALL` and functions called in a query. A statement that writes goes on to its end, as in PostgreSQL, within its `statement_timeout`; a tenant's that has none goes on for 60 seconds at most.
- **A session's settings are bounded**: 1 MB for a value (54000) and 4 MB for all of them (53400). A MySQL session's `@variables` may take 16 MB together.
- **A session's prepared statements are bounded**: 64 MB together (53400; 1461 for MySQL, 701 for SQL Server), a statement counting as about 1 KB and four times its text, and one tenant's sessions share a total, in which a text that many sessions prepared counts once. A session that holds nothing is not refused its first statement because the others filled the total, unless that statement is longer than 1 MB and too many like it are held. Closing a statement, `DEALLOCATE` and `DISCARD ALL` give it back; `DEALLOCATE` now also ends statements prepared through the protocol, as in PostgreSQL.
- **Connections that have not logged in are counted by address**: 256 at a time, with 10 seconds to log in. They no longer use up the server's connections.
- **How long a login takes does not say whether a database exists.** Passwords are checked a few at a time for each database name and client address.
- **Redis**: a value may have 64 MB, a command or a reply of several values 128 MB. A subscriber that falls 32 MB behind is disconnected, and the stores of all tenants together have a limit.
- **`pg_current_wal_lsn()` answers a tenant from its own database's replication slots**, `0/1` when it has none.
- **The engine's internal search functions (`__rdb_search_…`) are refused in a tenant's SQL** (42501).
- **A login to a database that does not exist, or is still being imported, is refused as a wrong password** (28P01).
- **Table names with control characters are refused.**
- **The operator's deny list and the features turned off for a database hold inside `DO` blocks and function bodies too.**
- **A backup is restored only as the database it was made of.** Each database has an identity of its own from now on, so a backup of an earlier database of the same name is refused, for the operator too. A backup from before the update has none: only the operator can restore it, and must check that the point is not from before the tenant was made. See [docs/s3-backup.md](docs/s3-backup.md).

### Every server

- **`TRUNCATE … RESTART IDENTITY` restarts the sequence of a `SERIAL` or `BIGSERIAL` column added by `ALTER TABLE`**, and any sequence `OWNED BY` a column of the table; a hash-partitioned table's count starts again too. Only the columns made with the table started again. As in PostgreSQL, a role that does not own such a sequence is refused (`42501`), and one that no column owns goes on. For a column added by 1.2.9, first run `ALTER SEQUENCE t_c_seq OWNED BY t.c`.
- **A sequence changed in an open transaction no longer holds up the other sessions.** After `ALTER SEQUENCE … RESTART` in a block, every statement of every session could wait until the block ended, or for ever. Now only a session that asks for a value of that sequence waits, within its `lock_timeout`; a rollback, to a savepoint too, gives the old count back. A statement that is already taking values when another transaction changes the sequence fails with `40001`.
- **A sequence `OWNED BY` a column follows it**: it goes with the column or the table when they are dropped or renamed.
- **A replicated shard's next leader goes on after the last id given** by `SERIAL`, identity and sequences; it could give ids again. `nextval` and `setval` on a member that does not lead are refused (`25006`). A block that took `SERIAL` ids before another member led and gave some is refused at `COMMIT` or `PREPARE TRANSACTION` (`40001`): run it again. A value the group could not record is refused (`57P03`).
- **A rename that cannot record where the table is stored is an error.** It was only logged.
- **A statement nested too deep is an error** (54001, "stack depth limit exceeded"). It ended the server. So is a regular expression, a `tsquery`, a JSON path, an array literal, a PL/pgSQL body (256 levels) and a trigger that fires itself without end (after some 350 firings, one inside the other). Without a tenancy policy a statement may nest 6,000 levels and 700 subqueries.
- **PL/pgSQL loops, nested queries, large text searches and long `numeric` powers and logarithms stop** at `statement_timeout` and on a cancel. `10 ^ 100000` is answered at once.
- **A result that is too large is an error, not the end of the server.** One value may have 1 GB, or with a tenancy policy an eighth of the memory limit (54000). Large values, `DISTINCT` sets and collecting aggregates (`array_agg`, `string_agg`) ask for their memory before they grow, and fail with 53200 when there is none. With a tenancy policy so do large commands while they are received (a MySQL or SQL Server statement waits up to 30 seconds first), and large Redis replies.
- **A large `COPY … FROM STDIN` into a row table takes the lane that columnar tables have**, with or without keys and `CHECK`s: rows are read and checked on every core and written many at a time. A table with triggers, foreign keys, policies, generated columns or shredded JSON, a copy that leaves out a column with a default, and a node that replicates by statements load as before. A block with a row that is refused is written by statements, which report the error. `RDB_COPY_LANE=0` turns the lane off.
- **A large `INSERT … SELECT` into a row table stores its rows many at a time**, as `COPY` does, and so do `CREATE TABLE … AS` and functions that return many rows (`generate_series`). The rows were written out as `VALUES` and read back, 1,000 at a time. The first 1,000 rows still go that way, and so does everything else written into a table with triggers, foreign keys, policies, generated columns, `EXCLUDE` constraints, shredded JSON or a default or `CHECK` that calls a function of yours, into one with a `SERIAL` or identity column and a partial or deferrable unique key, into a partitioned table by its parent's name, by an `INSERT` with `RETURNING` or `ON CONFLICT`, and on a node that replicates by statements. Rows of which one is refused are written by statements, which report the error. `RDB_INSERT_LANE=0` turns it off.
- **A row written into the room of deleted rows no longer waits for a sync of its own.** Each did, so an `INSERT` of many rows or a `COPY` into a table that had been emptied and vacuumed was many times slower than into a new one. The statement's one sync at its commit covers them, as it does appended rows. `RDB_FILL_AHEAD=0` turns it off.
- **`IMPORT CRDB` refuses a row group of more than 122,880 rows**, which the format does not allow, and counts the memory it unpacks to.
- **Password checks run off the network threads**, a few at a time.
- **A long statement asks for the memory that reading it takes**, by what is in it, and fails with 53200 when there is none. A long value in quotes takes a few times its size, a long list of items hundreds of times.
- **A long chain of operators takes time by its length** and no longer by its square: 5,000 parts took tens of seconds.
- **An empty statement in the extended protocol** is answered with EmptyQueryResponse, as in PostgreSQL. It was an error (26000).
- **An `Execute` followed by a `Flush` is committed at the `Sync`**, so an error before that undoes it.
- **`pg_notify` takes any expression** (`pg_notify('jobs', new.id::text)`), and a statement refused inside a trigger or function keeps its error code.
- **Whoever creates a table owns it** when its name has a space or a column is called `temp`: such a table had no owner, and its creator was refused. For one made before, run `ALTER TABLE … OWNER TO …` as a superuser. `GRANT … ON ALL TABLES IN SCHEMA` leaves out the role table.
- **Creating a replication slot waits for the transactions that have written**, as in PostgreSQL. What an open transaction had written before a database's first slot was made was never streamed; committed later, it was also missing from a table copy taken once the slot was there. A block that has written itself is refused (`25001`). If a consumer was set up on an earlier version while other sessions were writing, compare its tables with the source.
- **A replication consumer that stops reading is disconnected after 60 s**, as by PostgreSQL's default `wal_sender_timeout`. The stream waited for it for ever, and its slot stayed `active`, so the consumer could not connect to it again. A slow consumer that goes on reading is not affected.
- **A durable replication slot no longer sends a transaction that did not commit.** After a crash, a transaction that had reached the slot's file and not its commit was held back only until vacuum let its outcome be forgotten; a consumer that read later got it. A consumer that was behind at a crash of 1.2.2 to 1.2.9 may have rows the database never had.
- **Enterprise: `VERIFY LEDGER` no longer reports a ledger as tampered with because of an old crash.** A commit that a crash cut off leaves an entry in the chain and no rows. `VERIFY` passed over it only until vacuum let the transaction's outcome be forgotten, after about a million more transactions; from then on it said `TAMPERED`, with the rows `missing`. If you have seen that, run it again on this version. An outcome that cannot be read is a line `UNKNOWN`.
- **Enterprise: `rdb-ledger-verify --data` passes over such entries too.** It called every one of them tampered with and ended with exit code 1. It now names those transactions in a `WARNING`, as `VERIFY LEDGER` does: the only evidence that they did not commit is the database's own record. A copy older than the chain is `UNKNOWN` (exit code 1), so make the copy last.
- **Enterprise: `VERIFY LEDGER` can run while others write.** The rows were read before the chain, so a row committed, changed or deleted in between was called `missing`, `differs` or `present`, and an untouched ledger `TAMPERED`. Rows and chain are now judged as of one moment; a transaction still running then, prepared ones included, is left to the next `VERIFY`.
- **Enterprise: a transaction on a ledger table that was prepared before a restart and committed after it** left rows with no entry in the chain, which `VERIFY` called tampered with. The entry is now written at `PREPARE TRANSACTION`. One that is prepared while you update from an older version still has none: commit or roll back prepared transactions first.
- **Enterprise: a branch has its parent's ledger chain.** A new branch, or a database made with `TEMPLATE`, had none, and `VERIFY` called every row in it tampered with. So did a replaced follower of a replicated shard, and a promoted branch with `RDB_LEDGER_DIR`. A branch made by an older version stays without: make it again. With `RDB_LEDGER_DIR` set on the follower, the chain is put there, and the one that was there is kept as `chain.log.before-<time>`. `RDB_LEDGER_DIR` may be inside the data directory, but not inside the directory of a database: such a follower refuses the snapshot and logs why.
- **Enterprise: a member of a replicated shard made from a snapshot can read vaults and encrypted columns.** It got the rows without the keys and its own were deleted, so after it took over, every such value was unreadable. It now gets the leader's keys, wrapped as they are stored, and keeps those only it has. Every member must be able to open the vaults' key provider. A key made after the snapshot is still only on the leader that made it, so give the other members a new snapshot, or keep a backup, before you rely on them for vaults. `VAULT … PURGE SECRET` destroys the secret's keys on every member. Update every member before one of them gets a snapshot: one that is still on an older version gets the rows without the keys, and needs a new snapshot after its update ([docs/certified-replication.md](docs/certified-replication.md)).
- **Enterprise: a follower of a replicated shard takes the rows of a vault.** It refused them as if a client had written them, and stopped at the first `VAULT … SET`.
- **Enterprise: a database created under the name of a dropped one keeps its ledger chain.** Until the server was restarted, its entries went to the deleted file and were lost. If you dropped and created a database with ledger tables under one name without a restart in between, `VERIFY` reports the rows of that time, and their entries cannot be made again. With an anchor set, the dropped database's anchors are still in the sink, so `VERIFY` of the new one says `TAMPERED anchor` until you run `ACKNOWLEDGE LEDGER ROLLBACK '<reason>'` in it.
- **Enterprise: two databases whose names differ only in underscores at the end** (`a` and `a_`) shared one chain directory under `RDB_LEDGER_DIR`, which broke the chain of both. The second one now gets its own.
- **Enterprise: `ALTER TABLE … ADD COLUMN` keeps the history of a `VERSIONED` ledger table.** It dropped every earlier version of every row, and `VERIFY` said `OK`. `VERIFY` now checks the earlier versions too: an altered one, or one replaced by a copy of another, is `TAMPERED`, and a `WARNING` counts those no longer there. History dropped by an older version does not come back.
- **Enterprise: `VERIFY LEDGER` finds a value put into a column that was added after the row was committed.** The row's entry in the chain does not cover that column, so such a change to the files read as `OK`.
- **Enterprise: `VAULT … AUDIT` says how a change ended.** A change in a transaction is chained before its commit, and after a crash or a failed commit it still read as `chained`. It now reads `undone` if its transaction did not commit, `open` while that is prepared, and `UNKNOWN` if it cannot be told. Committed changes read `chained`, as before.
- **Enterprise: `VERIFY LEDGER` reports a chain file that was cut or replaced while the server runs.** A chain cut between two entries still holds in itself.
- **Enterprise: a chain whose last entry a power cut left half written, with zeros at its end,** no longer stops ledger writes.
- **Statement replication after a crash:** on a server whose databases take longer to open than the vacuum interval, a transaction the crash had cut off could be sent to the peers, or one from a peer passed over. How it ended is now read from disk.
- **A write that the log does not take is an error.** With the log's disk full, or for a row over 256 MiB, a row was written to its file and acknowledged without a log record, and a restart could remove it. A row over 256 MiB is now logged like any other. The largest row is 4 GiB less one byte, and one value in it at most 256 MiB, as before; the log needs as much free space as the row.
- **A database opens again after a crash that follows `VACUUM FULL`.** A checkpoint running at the same time, or a restart that finished the `VACUUM FULL` from the log, could leave a note of the table's old length, and after a second crash the database refused to open (`its durable floor is …`).
- **`VACUUM FULL` while a table's indexes are still being built after a start** no longer ends the server (`SIGBUS`). The same held for the index check that follows some starts.
- **Temporary tables that a killed server left behind are dropped at its next start on replicated and sharded servers too** (MySQL and SQL Server front ends). Only those this server made itself: its data directory keeps a list of its runs (`front_end_runs`), so tables left by 1.2.9 stay and are yours to drop. A node started with `--frontend-upstream` drops them when their user next logs in (`front_end_tables`). A SQL Server `##table` left on such a server stays.
- **A certified cluster (`--raft-mode certified`) writes down how far a sequence has got even when several nodes take values at once.** All nodes but one gave up on a conflict and logged `its reservation could not be written ahead`, and after a crash such a node could have given values again. It now tries again. For sequences made with `CREATE SEQUENCE`; `SERIAL` and identity columns were not affected.
- **A row inserted while `VACUUM` is switched on for its table is safe from the first run.** An insert that had begun before the switch was not known to it, and its room could be given to another row.
- **A server that stops during an automatic compaction no longer logs a panic** ("A Tokio 1.x context was found, but it is being shutdown"). No data was affected.
- **A `CREATE SEQUENCE`, `CREATE TYPE`, `CREATE FUNCTION`, `GRANT` or partition statement of a MySQL or SQL Server client is known as such on the replicated servers.** What it writes to the catalogue was sent without saying so.
- **A message broker that does not start closes its files.** One that failed at a later subscription kept the log files of the earlier ones open.

### Updating a replicated shard

- Members of 1.2.9 and 1.2.10 work in one group. Three things need every member on 1.2.10 first, because an older member halts at their log entries: `--commit-timestamps on`, `rdb-shard split --clone`, and any `SHARD` statement that changes a shard's state (`MAP INSTALL`, `FENCE`, `TAKE`, `GIVE`, `REFERENCE TABLE`), which moves use and which now reaches every member through the log.

### Known faults

- `INSERT … ON CONFLICT` by a role whose new rows a row-level security policy checks is refused (0A000).
- A child's row that a `BEFORE` trigger keeps fails the parent's `DELETE` or `UPDATE` (23503). PostgreSQL leaves it without a parent.
- An `INSERT` or `UPDATE` of several rows on a table with row triggers is refused (23503) when a row references another of the same statement that is not written yet. Write the referenced row first.
- Foreign key actions nested more than 16 levels deep are refused (54001).
- `ON UPDATE CASCADE` into a column with a case-insensitive collation is refused when the child has `UPDATE` triggers.
- The parts of a `WITH` see what the parts before them wrote, with or without triggers. PostgreSQL gives them all one snapshot. See [Writes in a WITH](docs/postgres-compatibility.md#writes-in-a-with).

### Upgrading and going back

**Read the changed behaviour above first; functions need no step.** One case to look at: a declaration in 1.2.9 that calls a `LANGUAGE sql` function was stored without the function's name, so it keeps the body of that day, or the one value when the function reads a table. Declare it again to have it follow the function: `ALTER TABLE t ALTER COLUMN v SET DEFAULT f()`. Declarations that call a JavaScript function need nothing.

**Going back to 1.2.9** works on the same data directory, unless it has one of the things older versions refuse (see the changed behaviour above). It evaluates the function bodies as they were when the table was declared. One limit: when a declaration is so long that the call and the function's body do not fit in its record together (256 bytes for a `DEFAULT`, 512 for a `CHECK` or a generated column), only the call is stored, and 1.2.9 does not know the function there. For such a declaration, with no error at the start, 1.2.9:

- stores 0 or an empty text for a `DEFAULT`,
- does not enforce a `CHECK`,
- refuses writes to a table with such a generated column.

The same happens, whatever its length, to a `DEFAULT` whose function reads a table.

Before you go back, drop declarations that call a function with a long body, or make the function short, and drop each `DEFAULT` whose function reads a table. Set again on 1.2.9, such a default has the value of that moment.

**End prepared transactions before you go back.** While one with a savepoint is left, 1.2.9 refuses `PREPARE TRANSACTION`, `COMMIT PREPARED`, `ROLLBACK PREPARED` and `SHOW PREPARED TRANSACTIONS` in that database ("a malformed id"), and it holds none of their locks. Where a transaction with advisory locks was ever prepared, it refuses `pg_advisory_lock` and the like there too, which many migration tools take when they start. To get out of it, start 1.2.10 again and end the transaction.

**A 1.2.9 gateway does not start with a setting it does not know**: take the new ones out of its configuration file and its stored settings first.

## 1.2.9 (2026-12-22)

### Row security: read this if you use policies

Several ways around a policy are closed. If a database relies on row-level security to keep tenants apart, update it.

- **What a policy reads is held to policies too**, and to the querying role's privileges: a policy's subquery needs the role's `SELECT` on the tables in it, as in PostgreSQL. A database that worked without that grant answers 42501 until it is given.
- **A partition is held to its parent's policies and its own**, under either name. PostgreSQL applies only those of the table named, so this is stricter.
- **Functions, triggers, `DO` blocks, `EXPLAIN ANALYZE` and `REFRESH` keep the caller's policies.** A `SECURITY DEFINER` function keeps its owner's when it returns one value and is called with constant arguments outside `FROM`; with a column as argument, in `FROM`, returning a set, or inside a policy, it is held to the caller's, and a policy whose function reads the policy's own table is refused (42P17). Tables a body drops or alters pass the same checks as a client's own statement.
- **`UPDATE … FROM`, `DELETE … USING`, `SELECT … FOR UPDATE` and writes on tables with triggers** check each row under its lock, so a row changed in between is looked at again. On a table with no primary key or `NOT NULL` unique key rows cannot be locked: a write that meets a concurrent change fails with 40001, to be run again.
- **Describing a statement takes no row locks.** A driver that prepares its statements waited 10 seconds when a `SELECT` had a subquery with `FOR UPDATE` or `FOR SHARE` (`WHERE id IN (SELECT … FOR UPDATE)`) on a row its own transaction had already locked. It now answers at once.
- **`DROP ROLE` is refused while a policy names the role**, and so is `ALTER POLICY … TO` a role that does not exist.
- **A `WITH` query run by a role that is not a superuser returns its rows** in a database that uses row security. Outside a transaction block it could return none.
- **A view may use `current_user`, `session_user` and `current_setting`**, which are its reader's, as in PostgreSQL. Reading such a view was an error.
- **Refused for now, with 0A000, where a table's policies apply to the role**: `COPY … FROM` (new: 1.2.8 took the rows and asked no policy; use `INSERT`, or a role with `BYPASSRLS`); `INSERT … ON CONFLICT`; `MERGE`; `WITH … UPDATE`; `SETTLE TABLE`; a continuous materialized view; a joined write on a table with no primary key or `NOT NULL` unique key; and a policy that calls a PL/pgSQL function with more than a `RETURN`.

### Settings and transactions

- **`set_config` in a `SELECT` takes effect, and a setting is undone with its transaction**: `SET` and `set_config` inside a block that rolls back go back to what they were, as in PostgreSQL.
- **`SET SESSION AUTHORIZATION` to another role is refused.** It was accepted and did nothing; a restore script that uses it now stops there.
- `SET myapp.x` with no value is a syntax error (42601); it was acknowledged with nothing set. `DISCARD ALL` ends a `SET ROLE`.
- Over the native protocol, a value set outside a transaction block is still not kept for the next statement: `BEGIN` first.

### Advisory locks

- **`pg_advisory_xact_lock` is held until the commit is seen by every session.** It was let go just before, so the next holder could read the rows as they were and write over the change. Outside a block it lasts to the end of the whole statement.
- **A wait for a key that a foreign key references obeys `lock_timeout`** (55P03) and otherwise lasts until the other transaction ends, as every row lock does. It gave up after 10 seconds with 40001, whatever the setting. A deadlock is still found after a second (40P01).
- **A wait for an advisory lock ends**: with `lock_timeout`, `statement_timeout`, a cancel, a client that left, and with a deadlock error (40P01) when two sessions wait for each other, row locks included.
- A key computed from a table's rows or by a function works (`SELECT pg_advisory_xact_lock(id) FROM …`). A lock call beside other select items is refused; the lock was not taken as asked. Two-integer keys out of `integer`'s range are refused; they were cut to another key.

### Wrong answers and rows, now right

- **Java applications read timestamps as 2000-01-01.** With pgjdbc, a prepared `SELECT` of a `timestamp` or `timestamptz` column was right for its first runs and wrong from the sixth on, with no error: the server did not say that it sends timestamps as integers (`integer_datetimes`), so the driver read them as floats. What was stored is right, unless an application wrote back what it had read. Connections through the gateway were not affected.
- **Concurrent `UPDATE`s of one row could lose one of them**, and both reported `UPDATE 1`: on a table with an `UPDATE` trigger, for a role that a row-level security policy applies to, and in `UPDATE … FROM`. Of 800 increments made by 8 sessions, 105 to 487 remained; all of them do now. A condition (`… WHERE id = 1 AND status = 'open'`) is judged on the row as it is under its lock, so only one session takes it. 1.2.8 and older have this fault. A plain `UPDATE` never did. When many sessions write one row at once, an `UPDATE` whose `SET` holds a correlated subquery, or one with a subquery that reads the row being updated, can fail with "could not serialize access" or "row is locked by transaction" where PostgreSQL waits: run it again.
- **Joins that mix `OR` and `AND` without parentheses** read `a OR b AND c` as `(a OR b) AND c`, so rows were missing: `FROM d, o WHERE o.id = d.a OR d.b = 1 AND d.s = 'z'`. `ON a OR b` beside a `WHERE c` was read as `a OR (b AND c)`, which returned rows it must not. A joined `UPDATE` or `DELETE` wrote the wrong rows. There was no error. Conditions with the parentheses written out were right, and so were queries on one table. Look for joined statements with an `OR` and no parentheses: their results change.
- **`LEFT JOIN … WHERE x OR b.id IS NULL`** left out every matched row, and `WHERE NOT b.id IS NULL` gave the opposite rows.
- **`UPDATE … FROM` and `DELETE … USING` wrote no row, without an error**, when their condition held a `NOT EXISTS` whose subquery reads both tables. They also passed rows over when the condition compared a date, time or uuid of the joined table with a constant.
- **A joined `UPDATE` or `DELETE` with an `EXISTS` inside another `EXISTS`** could stop the server. It no longer does.
- **After a restart, `SERIAL` and `BIGSERIAL` ids repeated across the partitions** of a table made with `PARTITION BY`, and `nextval` on such a column's sequence started again at 1. Both go on after the ids stored. One case is left: when another session holds a partition locked exclusively during the first insert after the restart, an id can still repeat, and the server's log says so.
- **A self join by the table's own name beside an alias** (`FROM d x JOIN d ON x.a = d.id`) took `d` for `x`: wrong rows with a comma join, an error with `JOIN`.
- **A string with two spaces, a tab or a line break in a row** was compared as if it had one space, in an `OR` whose branches repeat a condition and in two correlated subqueries over one table.
- **`INSERT … SELECT` of constants stored its own SQL as a value.** With no `FROM`, everything after the first item was taken for it: `INSERT INTO t (name) SELECT 'a' UNION ALL SELECT 'b'` stored the one row `a' UNION ALL SELECT 'b`, `SELECT 'a' AS name` stored `'a' AS name`, and `SELECT 'a' LIMIT 0` stored a row. If you have used such a statement, look for rows holding the words of it.
- **`numeric` values read through a `UNION` in a derived table or a `WITH` could be wrong by a power of ten**, with no error: `SELECT * FROM (SELECT sum(price) … WHERE id > (SELECT min(id) …) UNION ALL …) q` gave 34.00 as 0.0000034. It needed a computed `numeric` column (an aggregate, an expression) and a subquery used as a value in a branch's `WHERE`; a `ROLLUP`, `CUBE` or `GROUPING SETS` in a derived table counts as such a `UNION`.
- **`SELECT DISTINCT` with `ROLLUP`, `CUBE` or `GROUPING SETS` kept duplicates**: each set was made distinct by itself. A select list with no key and no aggregate (`SELECT GROUPING(g) … GROUP BY ROLLUP (g)`) had a row for each row of the table in the set that groups by nothing.
- **A window over a column that is neither grouped nor in an aggregate answered NULL** (`rank() OVER (PARTITION BY v) … GROUP BY g`). It is refused (42803), as in PostgreSQL.
- **`ORDER BY` a position sorted by another item when two items had the same name.** `SELECT to_char(d, …), to_char(ts, …) … GROUP BY 1, 2 ORDER BY 1, 2` read position 2 as the name `to_char`, which is the first item's. With a `LIMIT` the wrong rows were kept.
- **A write reported success when its own commit failed.** A statement on a table with a trigger, or a `MERGE`, outside a block commits by itself. If that commit was refused, for example by a `DEFERRABLE INITIALLY DEFERRED` foreign key, the client was told `INSERT 0 1` or `MERGE 1` and nothing was stored. It gets the error now (23503 in that example).
- **A `DROP TABLE` inside a block did not reach the other nodes of a replicating cluster.** The table stayed on every peer. The drop is now sent after the block's writes. A table dropped this way before the upgrade is still on the peers: drop it there.

### A wrong answer, now an error

- **A row that could not be read was left out of the answer.** A query that matched a row and then failed to read its other columns (a disk error, a damaged row) wrote a line to the server's log and answered one row short, with no error; an `UPDATE` or `DELETE` passed such a row by. The statement fails now.
- **An `UPDATE` passed by a row it matched and then could not read**, and counted one row fewer. It fails now.
- **An `UPDATE` to a value over the size limit answered `UPDATE 0`**, and an upsert of one over an existing row `INSERT 0 0`, and the old value stayed. Both fail with `54000`, as an `INSERT` of one does.

### Grouping and sorting

- **A window function takes aggregates and expressions over groups**: `rank() OVER (PARTITION BY length(g) ORDER BY sum(v))`, `100 * sum(v) / sum(sum(v)) OVER ()`, `lag(count(*)) OVER (ORDER BY g)`, also over the groups of a `ROLLUP`. It was `Column 'sum(v)' not found in schema`.
- **A query with grouping sets may be sorted by any expression** (`ORDER BY GROUPING(g), g`), may compute with its keys (`coalesce(g, 'all')`), and may name them by position or output name.
- **`HAVING` may use a grouping expression**: `GROUP BY id % 3 HAVING id % 3 > 0`, also with `GROUP BY 1`. It was refused (42803).
- **A join may be grouped by an expression**: `GROUP BY coalesce(b.name, '?')`. It was refused (0A000).
- **`count(DISTINCT (a, b))`** counts the different pairs. It was a syntax error.
- **`ORDER BY x` with two different output columns called `x` is refused** (42702), as in PostgreSQL. It sorted by the first. `GROUP BY x` the same, where no input column is called so.
- **An `INSERT … SELECT` or `UPDATE` that assigns a value of a type its column does not take is refused before it runs** (42804): a text column or a text expression (`s || 'x'`, `lower(s)`, `v::text`, a `CASE` or subquery of text columns) into an integer column, a numeric column or expression into a boolean or a date. It failed only on the first value that did not convert (22P02), and otherwise stored the rows. Write the cast (`SELECT s::int`, `SET k = s::int`). A plain string or NULL is still read as the column's type, and a plain number in `SET b = 1` still sets a boolean. MySQL and SQL Server clients keep their implicit conversion.
- **An `ORDER BY` position outside the select list of a grouping-sets query** is reported in PostgreSQL's words.
- **After a kill during an INSERT, the next start no longer warns "could not read … rows (likely misread header)" at every open.** The row belongs to a transaction that never committed; it was never visible, but it kept that table's filter from pruning until a vacuum. It is now skipped.

### New

- **`CREATE TABLE t (LIKE s …)`** copies another table's columns and NOT NULLs, with `INCLUDING DEFAULTS | GENERATED | IDENTITY | CONSTRAINTS | INDEXES | ALL` (and `EXCLUDING …`) as in PostgreSQL, beside columns of its own; a temporary table may be the source or the copy. It was refused. Over the native protocol too.
- **`NUMERIC` past 38 digits.** Results of more than 38 digits are computed as PostgreSQL computes them: `+`, `*`, `/`, `sum`, `avg`, `round`, `power`, `exp`, `sqrt`, in windows, sorting, grouping, keys and joins. A `numeric` column with no precision stores them whole, and so does one declared `numeric(p, s)` with `p` over 38, rounded to `s` places. They were refused (0A000 or 22003). `factorial` still stops at 38 digits. In a `WHERE`, write such a number bare or bind it: in quotes (`v = '123…'`) it is refused (22003). A primary key that holds one refuses an `UPDATE` of several rows on a table with a row trigger or a policy. Storing the first such value has a consequence for going back to 1.2.8, see [Upgrading and going back](#upgrading-and-going-back).
- **`pg_dump` writes a partitioned table as one**: `PARTITION BY RANGE` or `LIST`, its partitions and their bounds, and each row once. Dumps taken from 1.2.8 have the parent as a plain table holding every row, and each partition as a separate table holding its rows again. Take such a dump again. A table partitioned by hash is dumped as a plain table.
- **`pg_locks` lists advisory locks**, held and waited for, with PostgreSQL's columns. The view did not exist. No other kind of lock is listed.
- **An advisory lock's key may be `hashtext('name')` or integer arithmetic** (`pg_try_advisory_lock(923456+1)`). Both were refused.
- **`SHOW QUERY STATS` has two more columns at the end, `last_sqlstate` and `last_error`**: the code and the message of the last failure of each statement shape.
- **PL/pgSQL `FOREACH x IN ARRAY …`.**
- **`generate_series` in a select list beside other columns**: `SELECT id, generate_series(1, 3) FROM t` repeats the row, as in PostgreSQL. One such call per query, with no aggregate or `GROUP BY`.
- **`has_table_privilege` and the other privilege functions take the role from a column**: `SELECT has_table_privilege(rolname, 't', 'SELECT') FROM pg_roles`; `pg_has_role` too.
- **`to_char(x, '9.99EEEE')`** writes scientific notation.

### Faster

- **`EXISTS` and `IN (SELECT …)` over many rows on many cores**: each row's test of the subquery's values no longer touches a counter shared by every scan thread. That test was 30% of TPC-H Q4; it is under 1%.
- **Joins read a large table only for the keys its neighbours kept.** With no index on the join column, a scan of `lineitem` read all six million rows to join the orders of one year; it now tests each row against the other side's keys as it reads (`RDB_JOIN_KEY_SET=0` turns this off). TPC-H Q8 takes 7 times less CPU, Q3 2.8 times, Q9 2.5 times, Q7 1.4 times.
- **`EXISTS` and `IN (SELECT …)` read the subquery only for the outer rows' keys** when the outer query is the smaller side, as PostgreSQL's semi-join does: TPC-H Q4 4 times less CPU (`RDB_SEMI_JOIN_FIRST=0` turns this off).
- **A correlated subquery over many outer rows is grouped only for the keys the rest of the query keeps**, also when the outer table is not first in `FROM`: TPC-H Q21 7.4 s → 2.5 s (`RDB_GROUPED_NARROW=0` turns this off). A copy of an outer table named without an alias (`FROM part`) now keeps only the filtered rows and the columns read: TPC-H Q2 4 times less CPU. Q17 2.3 times less.
- **An `OR` across two tables filters each table before the join**: `(n1.name = 'A' AND n2.name = 'B') OR (n1.name = 'B' AND n2.name = 'A')` keeps only nations A and B on each side before joining, as PostgreSQL does (TPC-H Q7).
- **`COPY` and large multi-row `INSERT`s take about a quarter less CPU** (800k rows: 16.4–16.9 s against 21.9–23.9 s). About ten checks for other statements (`ALTER`, `CREATE INDEX`, `DISCARD`, `SET` and others) looked at every word of each 100 KB batch before learning it was not theirs; they now look at its first word.

### Native protocol

- **A large scan over a native connection no longer hangs for ever.** When a second statement arrived on the same multiplexed connection, or the client went away, while a scan was reading more than about 320,000 row versions (deleted and replaced rows count until they are vacuumed), the statement could sleep until the server was restarted and keep its table lock, so `ALTER TABLE` and `DROP TABLE` waited for it too. It was reproduced on 1.2.8; every release since 1.0.0 has the same code. It did not happen in the same test over the PostgreSQL protocol, with clients killed during a scan.
- **A statement ending in `;` could fail over the native protocol and no other**, with `operand size does not match the column type being evaluated`: TPC-H Q19, and others whose last condition is in brackets and computes a constant (`… OR (n >= 10 AND n <= 10 + 10);`).

- **The session list shows a native client's statement as it was written.** `SHOW SESSIONS` and `pg_stat_activity` showed the request's header and cancel token before it, and a superuser could read the value of a `KV SET` or `VAULT … SET` there.

### Privileges

- **A database's owner may let other roles create tables.** `GRANT CREATE ON SCHEMA public TO app` by the role named in `CREATE DATABASE … OWNER` answered `GRANT` and changed nothing, so `app` still got `permission denied for schema public`. The owner is now recorded and may grant on the schema and the database, as in PostgreSQL. For a database made before this release, a superuser connected to it runs `ALTER DATABASE name OWNER TO role` once.
- **A grant that changes nothing says so**: `no privileges were granted for "public"` (01007), and 01006 for `REVOKE`.

### Large values

- **A statement through the gateway may carry 256 MiB of parameters.** Over 16 MiB the gateway closed the connection (`FATAL: pipelined batch without Sync exceeds max_batch_bytes`), so a mail server could not store a message of that size. `max_message_bytes` and `max_batch_bytes` are 256 MiB by default and may be 1000.
- **A statement waits 30 seconds for its turn at the gateway, not 5.** With a limit on a database's statements in flight (`database_max_in_flight`), small statements were refused with `53400` while a few large values were written to a slow disk, which every commit beside them waits for. `database_in_flight_wait_ms` sets it.
- **A statement too large is an error, not the end of the connection.** It gets `54000`, nothing of it runs, and the session goes on.
- **The gateway's memory for large statements is bounded**: `large_message_memory`, 1 GiB for the whole process by default. A message that finds it full waits up to 30 seconds (`large_message_wait_secs`), then gets `53200`.
- **Large statements no longer take the server down.** A statement of 1 MiB or more, and one that reads a row that large, waits until the server has the memory for it under `--memory-limit` (without one, under 80% of the machine's memory), for up to 30 seconds. One that finds none, or that could never have enough, fails with `53200` and has done nothing. A `bytea` of 50 MB sent as text took 2 GB and ended a server of that size. `RDB_LARGE_MESSAGE_ROOM=0` turns the waiting off.
- **A large `bytea` sent as text, or with `$1::bytea`, costs what a binary one does**: 50 MB take about 200 MB in a plain `INSERT`, upsert or `UPDATE … WHERE key = $1`, where they took 2 GB.
- **`--memory-limit` no longer counts the pages of mapped files**, which the system takes back by itself. Reads of large rows were ended for them while the server held half of its limit.
- **Reading a value of 8 MiB or more through the gateway works.** The gateway refused the shard's answer and closed the connection it shares among sessions: the reader got `08007`, and so did whoever else had a statement running on that connection.
- **Reading a large value costs its size, not the square of it.** A buffer was cleared to its end before every 256 KB that arrived in it.
- **Binary `bytea` values from 512 bytes up are stored without being turned into text.** That began at 256 KB. A bound value of 200 KB takes 0.9 ms to write instead of 12.7, one of 20 KB 0.2 ms instead of 1.2.
- **The server gives back the memory of a large value once it is written.** After two writes of 100 MB it held 500 MB that nothing used, for up to half a minute, and the next large statement could end it.
- **A large value in `decode($1, 'hex')` or `'base64'` costs what a binary one does.** 36 MB took 1.6 GB, more than was set aside for it, and ended a server of 2 GB; a plain write of it takes 240 MB now. What other statements with a large text need is set higher as well, and when the server passes its memory limit all the same, the statement with the large text is ended, not the small ones beside it.
- **One value may be 256 MiB**, was 64. A server of 1.2.8 or older cannot read a row with a value over 64 MiB, so store none before you are sure that you will not go back. Between replicated nodes one transaction still holds 32 MiB of statement text, about 16 MiB of `bytea`.

### Rust client

- **The statement after an answer over `max_message_size` is sent on a new connection.** It could be put on the one just given up, and failed with `ConnectionClosed`.

### Full-text search

- **PostgreSQL's 27 other languages**: `german`, `greek`, `french`, `russian` and the rest, with its stop words, in every function that takes a configuration and in `USING gin (to_tsvector('german', …))`.
- **A configuration that does not exist is refused** (42704), as in PostgreSQL. Any name used to be read as `english`.
- **If you already used another language's name**, what was stored under it is English. An index made with `to_tsvector('german', …)` is an English one: it stays, and no longer answers your German queries, which read the whole table until you drop it and make it again. A generated `tsvector` column keeps its old words until its rows are written again: `UPDATE t SET body = body`.

### Also

- **A PL/pgSQL function that writes or uses `PERFORM` can be called by a client that prepares its statements.** `SELECT save_order($1)` was described as having no columns, so the driver failed on the row the function returned, after the function had run.
- **A statement can be cancelled over TLS.** A cancel request sent inside an encrypted connection stopped nothing, on the server and on the gateway: tokio-postgres, and libpq's own encrypted cancel (PostgreSQL 17 and newer), send it that way. `Ctrl+C` in `psql` sends it unencrypted, and worked.
- **A transaction in which the gateway refused a statement can no longer commit.** When the gateway itself answered an error inside a `BEGIN` (a write that belongs on another shard, a statement without a shard key), the shard was not told: the next statement ran, and `COMMIT` kept what came before the error. The block is failed on its shards now, as PostgreSQL's is: `25P02` until `ROLLBACK`, and `COMMIT` rolls back. `ROLLBACK TO SAVEPOINT` still takes it up again.
- **`COMMIT` and `ROLLBACK` sent as prepared statements end the transaction on every shard** with `two_phase = on`. They reached one shard only.
- **`rdb-shard move-tenant --online` and `split --online` no longer stop on an updated row.** A row changed during the copy could be put on the destination before its old version was taken off: `duplicate key value violates unique constraint`, and the move was undone. Nothing was lost; it had to be run again.
- **A computed `bytea` can be compared in a `WHERE`**: `k = decode('01', 'hex')`, `substring(k from 1 for 4) = $1`. It was refused.
- **`now() - ts < interval '5 days'` in a `WHERE`** works. It was refused.
- **`SIMILAR TO … ESCAPE '#'` works, and `SIMILAR TO` in a `FILTER`, a `CASE` or a join's condition.** Both were refused.
- **`unnest(a)` in a select list beside a column called `n`** failed with "column 'n' is ambiguous".
- **A `CASE` whose arm joins text to another `CASE`** (`THEN 'A' || CASE WHEN … END`) was refused.
- **`DISCARD ALL` releases the session's advisory locks**, as in PostgreSQL. A pool that resets its connections with it kept a lock its last client had left, and the next `pg_advisory_lock` of that key waited for ever.
- **A table on a key/value store could become unreadable**: a read that began past the end of a short chunk stopped with a panic. Nothing stored was damaged, and the table reads again.
- **Ledger tables: an anchor place set on a running service is given the current head at the next start.** `RDB_LEDGER_ANCHORS` anchored nothing there until the next entry was written. An anchor file that is already in place no longer counts as a failure, which could end in ledger writes being refused.
- **A shard's Raft group (a preview) no longer stops** when a block reads a temporary relation (`generate_series`, a `WITH`, a temporary table) and then writes, or when a row of a table with no key is updated or deleted. Either one halted every member. The row is found by all its columns now. A table with no key that has a float, JSON, array or bytes column refuses `UPDATE` and `DELETE` (0A000): give it a key.
- **Cloud kit: `public-cert.sh` makes a gateway's certificate** where no public CA issues one, and `install.sh` refuses a CA's own certificate, an expired one, or one that does not match its key, before it installs anything. A certificate made with `openssl req -x509` alone is a CA's, and strict clients refuse it.

### Known faults

These give a wrong result without an error. They are in 1.2.8 too, and are to be fixed in 1.2.10.

- **A comma before a `RIGHT` or `FULL JOIN`**: `FROM a, b RIGHT JOIN c ON …` is read as `(a, b) RIGHT JOIN c`, so rows of `c` without a match come back once, with `a` empty, instead of once for every row of `a`. Write the outer join first: `FROM b RIGHT JOIN c ON … CROSS JOIN a`.
- **An identity column of a table made with `PARTITION BY`** counts in each partition on its own, so ids repeat across partitions.
- **`random()` or another volatile call beside an `OR`** in the condition of an `UPDATE … FROM` or `DELETE … USING` is computed twice for a row, so fewer rows are written than should be.
- **`UPDATE … FROM (SELECT …) x` or from a `WITH` query writes no row** when a subquery in its `WHERE` compares a column of its own with one of `x` by anything but `=`, such as `hold.v > x.m`. Move that comparison into the `FROM` subquery as a join.
- **An enum in a query that joins tables** can be compared (`<`, `>`) and sorted by the spelling of its labels instead of their declared order. Filter on it in a subquery that reads its table alone.
- **`MERGE … WHEN MATCHED AND t.k = s.vc`** with `k` a `CHAR(n)` and `vc` a `VARCHAR` or `TEXT` does not hold when `k` is padded with spaces, so a later clause runs instead, a `DELETE` too. Write `rtrim(t.k) = s.vc`.
- **A table with two columns whose names differ only in capitals**, `id` and `"Id"`, reads one of them for both. Rename one.

### Preview: columnar tables

Tables that store rows a column at a time, compressed, for reports over many rows. They are new in this release and a **preview**: behaviour may change, and they should not hold the only copy of important data yet. Ordinary tables are not affected.

Read [Columnar tables](docs/columnar-tables.md) before you use one. This release has three known faults of analytics tables: a read during a load that creates partitions can count part of the load, an upsert that spans a partition being created can hang, and `LOCK TABLE` does not stop writers. They are fixed in 1.2.10.

- **Columnar tables**, `CREATE TABLE … USING columnar`: an ordinary table with a compressed column copy beside it. Keys, indexes, `UPDATE` and `DELETE` work as before. A lookup by key uses the rows, a report uses the columns.
- **Column-only tables**, `USING column_only`: the columns are all there is. They take `INSERT`, `COPY`, `DELETE`, `TRUNCATE` and a new nullable column, and refuse `UPDATE`, keys, unique constraints and indexes (0A000). For rows that are written once: events, logs, measurements.
- **`ALTER TABLE … SET ACCESS METHOD columnar`**, `column_only` or `heap` changes a table from one kind to another.
- **Analytics tables**, `CREATE ANALYTICS TABLE`: partitioned by time, with partitions made as rows arrive. Options turn older partitions into columnar or column-only ones, move them to a store, and drop them after a retention time.
- **[Settling tables](docs/settling-tables.md)**, `CREATE SETTLING TABLE … SETTLE WHEN (condition)`: for rows that change for a while and then never again. A row table `t` holds the rows still in use, a column-only table `t_settled` takes the rows the condition names, and a view `t_all` shows both. The server moves the rows in the background, or at once with `SETTLE TABLE t`.
- **Continuous views**, `CREATE MATERIALIZED VIEW … WITH (refresh = 'continuous')` over an analytics table: totals are kept for each partition, and partitions changed since then are read from their rows, so a read is not stale.
- **[`.crdb` files](docs/crdb-files.md)** hold a table's rows as compressed columns with checksums, to move them between databases or keep them outside one: `EXPORT CRDB` and `IMPORT CRDB` in SQL, `COPY … (FORMAT crdb)` in `psql`, calls in the Rust, C# and TypeScript clients, and export and import in Studio. They need the role's ordinary rights on the table: `SELECT` to export, `INSERT` to import, `DELETE` as well to drain. A role that a policy holds on the table is refused.

### Upgrading and going back

**Upgrading needs no step.** This release opens the data directory of 1.2.8 as it is. Afterwards, where it applies to you:

- Run `ALTER DATABASE name OWNER TO role` for a database whose owner should grant `CREATE` (see Privileges).
- Make indexes and generated columns again that named a text search language other than `english` or `simple` (see Full-text search).
- Take dumps of partitioned tables again (see New).

**Statements that 1.2.8 accepted and this release refuses:**

| Code | What is refused | What to write |
|---|---|---|
| 42804 | `INSERT … SELECT` or `UPDATE` of a value whose type the column does not take, such as text into an integer | A cast: `SET k = s::int` |
| 42702 | `ORDER BY x` or `GROUP BY x` where two different output columns are called `x` | Different names, or the position |
| 42803 | A window over a column that is neither grouped nor in an aggregate | An aggregate of it, or group by it |
| 42501 | A query under a policy that reads another table, when the role has no `SELECT` on that table | `GRANT SELECT` on it to the role |
| 0A000 | `COPY … FROM` into a table whose policies apply to the role | `INSERT`, or a role with `BYPASSRLS` |
| 0A000 | A `RIGHT` or `FULL JOIN` beside a comma in `FROM`, when a table in that `FROM` has policies that apply to the role | Write the comma as a `CROSS JOIN` after the outer join |
| 0A000 | A column without its table's name in a subquery of a `MERGE`, when the target or the source has a column of that name. 1.2.8 read it as theirs, and could delete or update the wrong rows | `table.column` |
| 0A000, 42501 | `SET SESSION AUTHORIZATION` to another role | `SET ROLE` |
| 42601 | `SET myapp.x` with no value | `SET myapp.x = ''` |
| 2BP01 | `DROP ROLE` of a role that a policy names | `DROP OWNED BY` it, or `DROP POLICY`, first |
| 42501 | An `UPDATE` whose new row the role's `SELECT` policy hides, such as a soft delete that sets `deleted_at`, and an `INSERT ... RETURNING` of such a row. PostgreSQL refuses them too | Let the `SELECT` policy show the row to the role that writes it, or do the write in a `SECURITY DEFINER` function |
| 42704 | A text search configuration that does not exist | One that `pg_ts_config` lists |
| 42704 | `CREATE TABLE … USING name` with an unknown name. 1.2.8 ignored `USING` and made an ordinary table, for `USING columnar` as well | `heap`, or no `USING` |

These did not work in 1.2.8 either, but it reported success: an `UPDATE` or upsert to a value over the size limit (54000), a trigger's or `MERGE`'s write whose commit is refused (the commit's own error), a query over a row that cannot be read, and `COMMIT` after the gateway refused a statement of the block (it rolls back). A large statement can now fail with 53200 when the server has no memory for it.

**Going back to 1.2.8** works on the same data directory as long as none of these was used:

- **A columnar, column-only, analytics or settling table.** 1.2.8 refuses the directory and the server does not start: `it uses on-disk features this binary does not support: columnar_v1`. One such table in one database stops the whole server, and neither dropping the table nor rolling back the block that made it lifts it. Nothing is changed by the attempt; 1.2.9 opens the directory again.
- **A stored `NUMERIC` value past 38 digits or 38 decimal places.** The same refusal, with `numeric_wide_v1`. Declaring a column `numeric(50, 10)` does not cause it, storing such a value does, also in a block that is rolled back.
- **A value over 64 MiB.** 1.2.8 starts and gives no error, but a query that reads such a value **leaves the row out of its answer**, while `count(*)` still counts it. Delete these rows before you go back.
- **A text search language other than `english` or `simple`.** 1.2.8 starts and gives no error, but reads every language as English. A search of a generated `tsvector` column written by 1.2.9 with `'german'` can miss rows. Write the column again after going back, `UPDATE t SET body = body`, and again when you return to 1.2.9.

For the first two, move the data with `pg_dump` from 1.2.9 into a new 1.2.8 directory; columnar tables of every kind become ordinary ones there. An analytics table becomes a table partitioned by range that makes no new partitions by itself, and a continuous view is not made: its `CREATE` is refused (0A000). A value past 38 digits cannot be stored in 1.2.8. If the tables are all in a database of their own, `DROP DATABASE` on 1.2.9 is enough.

## 1.2.8 (2026-12-16)

A release that ends six silent wrong answers, one of them in every server release since 1.0.0: `ROLLBACK TO SAVEPOINT` could discard another session's rows. It also brings what the Stalwart mail server's search and message storage need, aggregates and rankings that no longer read more than they must, writes that wait for fewer disk syncs, and most of the functions PostgreSQL has and this engine did not.

### Wrong answers and lost writes, now right

Each of these was in earlier releases and reported success. Upgrade for them alone.

- **`ROLLBACK TO SAVEPOINT` could discard another session's work.** It undid every savepoint opened after it in the whole database, whoever had opened them; that session then committed without those rows and got no error. In every server release since 1.0.0. It undoes its own transaction's savepoints only. A driver or ORM that opens savepoints by itself (Django's nested `atomic`, SQLAlchemy's `begin_nested`, Spring's `NESTED`) was enough to meet it, with two sessions writing at once. So was a MySQL or SQL Server client: each statement of its transaction runs in a savepoint, undone when the statement fails.
- **An expression that starts and ends with a qualified column was read as its last column.** `sum(o.price * o.qty)` answered `sum(qty)`, and so did `ORDER BY o.price * o.qty`, `HAVING`, `DISTINCT` and the other aggregates over one table. In parentheses, or without the qualifier, it was right. A report that multiplies two columns of an aliased table should be run again.
- **An `UPDATE` inside a block that waited for another session's row applied itself twice** to the rows it had already written: `n = n + 1` added two. It is undone and run again as a whole.
- **A `MERGE` overwrote a change committed while it ran.** It reads the rows it will write under a lock now, and sees the newer value.
- **`CREATE UNIQUE INDEX ON t (a)`, with no name, made nothing** and answered `CREATE INDEX`, so duplicates were accepted. It makes the index, named `t_a_idx` as in PostgreSQL. If you wrote one, run it again: it fails with 23505 where duplicates came in meanwhile.
- **`UNION` and `VALUES` of `real` with integers** gave `double precision`, so `0.1::real` was shown as `0.10000000149011612`.

### New: Stalwart mail server

- **Stalwart's full-text search runs on its PostgreSQL store.** The statements of its source are a test in this repository; they were not yet run from a live server at scale. What was missing: `'…'::regconfig`, `tsvector_to_array`, `pg_ts_config`, `setweight`, and `||` between two `tsquery` or two `tsvector` values, which joined them as text, so a search found nothing and said nothing.
- **Only the `english` and `simple` text search configurations exist.** Any other name is read as `english`.
- **A large `bytea` costs what it weighs.** A value is set aside while its statement is rewritten, where every step used to copy it: 25 MB is stored in 0.2 s, was 3.2 s, and a 50 MB value takes 382 MB of the server's memory, was 3.2 GB. `RDB_SET_ASIDE_VALUES=0` turns it off.

### Functions and syntax

Checked against answers recorded from PostgreSQL 18, 394 of them, kept as a test.

- **SQL/JSON**: `JSON_VALUE`, `JSON_QUERY`, `JSON_EXISTS`, `JSON_TABLE`, `JSON_OBJECT`, `JSON_ARRAY`, `JSON_OBJECTAGG`, `JSON_ARRAYAGG`, `JSON_SCALAR`, `JSON_SERIALIZE`, `x IS JSON`, and `jsonb_path_exists`, `_match`, `_query`, `_query_array` and `_query_first` over the path language except its date and time methods (`.datetime()`, `.date()`, `.time()`, `.timestamp()` and their zoned forms) and `.decimal()`. `json_object_agg` and its `_strict` and `_unique` forms, `jsonb_set_lax`, `#-`.
- **Aggregates**: `rank(…) WITHIN GROUP` and its kin, `corr`, `covar_pop`, `covar_samp`, `regr_*`, `any_value`, `bit_and`, `bit_or`, `bit_xor`, `range_intersect_agg`, and `string_agg` over `bytea`.
- **Text**: `regexp_match`, `regexp_matches`, `regexp_instr`, `regexp_split_to_table`, `string_to_table`, `to_number`, `normalize`, `casefold`, `unistr`, `parse_ident`, `quote_nullable`, `to_bin`, `to_oct`.
- **Full text**: `ts_headline`, `ts_rank_cd`, `ts_delete`, `ts_filter`, `ts_stat`, `strip`, `numnode`, `querytree`, `tsquery_phrase`, `array_to_tsvector`.
- **Numbers, dates, networks and the rest**: `erf`, `erfc`, `gamma`, `lgamma`, the trigonometric functions in degrees, `random(lo, hi)`, `random_normal`, `bit_count`, `crc32`, `crc32c`; `date_bin`, `date_add`, `date_subtract`, `make_time`, `make_timestamptz`; `network`, `broadcast`, `netmask`, `masklen` and the other `inet` functions; `array_positions`, `array_reverse`, `array_sort`; `pg_size_bytes`.
- **Spellings**: `BETWEEN SYMMETRIC`, `FETCH FIRST n ROWS WITH TIES` (with an `ORDER BY`, and no `GROUP BY`, `DISTINCT` or set operation), `VALUES (…)` as a statement, `ARRAY[[1, 2], [3, 4]]`.
- **From other databases**: `median`, `max_by`, `min_by` (also `arg_max`, `arg_min`), `time_bucket`, `date_diff`, `try_cast` (a value that cannot be cast is NULL: 3.7 as `int` is 4, the text `'3.7'` is NULL), `approx_count_distinct` (which counts exactly), `log2`, `ends_with`. PostgreSQL has none of these.
- **A write that names its own temporary table** (`UPDATE tmp … FROM … WHERE tmp.id = …`, `DELETE … USING`, `RETURNING tmp.id`, `DO UPDATE SET n = tmp.n + 1`), and `MERGE INTO` one: refused before.
- **A subquery in the arguments of a function in `FROM`**: `unnest(ARRAY[(SELECT …), …])`, `generate_series(1, (SELECT …))`, and in a `VALUES` list.
- **`ROLLUP`, `CUBE` and `GROUPING SETS`** inside a derived table, a `WITH`, an `INSERT … SELECT` and a branch of a `UNION`.
- **Still missing**: multirange types and `range_agg`; `NESTED PATH` in `JSON_TABLE`, and `PASSING` in `JSON_TABLE`, `JSON_VALUE`, `JSON_QUERY` and `JSON_EXISTS`; `WITH UNIQUE KEYS` in `JSON_OBJECT`; `JSON_ARRAY(SELECT …)`; `row_to_json` of a whole row; `json_to_record` and `json_to_recordset`; the weights argument of `setweight` and `ts_stat`, and weights in a `tsquery`; alternation, lazy quantifiers and quantified groups in regular expressions, in the new functions as in the old; the XML functions.

### Speed

900,000 rows, each query on this release and the one before by turns, on one busy machine. PostgreSQL is 18.7 over the same rows.

| | Before | 1.2.8 | PostgreSQL |
|---|---|---|---|
| `count(*) FILTER (WHERE v > 50)` | 61 ms | 10 ms | 19 ms |
| Eight such counts at once | 161 ms | 11 ms | 38 ms |
| `sum(CASE WHEN n > 50 THEN v ELSE 0 END)` | 122 ms | 13 ms | 19 ms |
| A join to a small table, then grouped | 142 ms | 20 ms | 68 ms |
| The three greatest rows of each group (`row_number() … <= 3`) | 3,177 ms | 361 ms | 276 ms |
| `EXISTS` over a large table, few keys | 189 ms | 21 ms | 71 ms |
| `EXISTS` over 300,000 rows | 399 ms | 65 ms | 47 ms |
| `NOT EXISTS` over 300,000 rows | 1,063 ms | 266 ms | 87 ms |
| `count(*)` over 900,000 groups | 1,465 ms | 459 ms | 135 ms |
| The five largest of 900,000 groups | 708 ms | 333 ms | 190 ms |

- **An aggregate of a partitioned table is computed in each partition**, where the statement used to copy every partition's rows first: `count`, `sum`, `min`, `max`, `avg`, `count(DISTINCT …)` and `array_agg`. `BETWEEN` on the partition key, and a timestamp written without a zone, now leave out the partitions they cannot match. On a 559,000-row table in monthly partitions, `count(DISTINCT …)` by tenant went from 2,398 to 111 ms. Three shapes still copy: `avg` of an expression with no `GROUP BY`, two `count(DISTINCT …)` with no `GROUP BY`, and `SELECT DISTINCT` with no `WHERE` in a subquery. `RDB_PARTITION_AGGREGATES=0` turns it off.
- **Filters, `CASE` and computed keys in an aggregate** are read a block of cells at a time (`RDB_CELL_EXPRESSIONS=0`).
- **A join is grouped before it is joined** where the groups come from the small side (`RDB_JOIN_FOLD=0`).
- **A ranking keeps only the rows its reader asks for** (`RDB_WINDOW_FIRST=0`).
- **A long list of integer keys from a subquery stays a set** and is tested against a batch of rows at once; it used to be written into the statement's text (`RDB_KEY_SETS=0`).

### Writes

Against the same build with these changes off, pgbench, two interleaved 15 s rounds: a keyed `UPDATE` 4,724 to 6,137 transactions a second at one client and 19,909 to 22,340 at 8; TPC-B 881 to 1,093 at one client, 3,068 to 3,908 at 8 and 1,956 to 2,096 at 64.

- **A prepared keyed `UPDATE` or `DELETE` runs from a learned template.** After two runs of the same shape, later runs exchange the parameter values in the statement text instead of rewriting it again. Every per-run check still runs: privileges, row security, triggers, read-only, the write floor. `INSERT` is not covered. `RDB_LEARNED_WRITES=0` turns it off.
- **The stamp that ends an old row version, and a new row's checksum, are written at once** instead of being held until their log record is synced. The stamp sits inside one 512-byte sector, so it cannot tear, and the checksum entry is past what any reader has seen. An `UPDATE` or `DELETE` inside a block no longer costs a sync of its own, and a 500-row insert under `--data-checksums` takes about a dozen syncs where it took 526. `RDB_STAMP_AHEAD=0` and `RDB_CHECKSUM_AHEAD=0` keep the held writes.
- **The first waiters on a log sync wait in place** instead of being handed to another thread: a quarter of the worker threads at most. `RDB_SYNC_INLINE=N` sets the number; `0` always hands off.
- **A keyed `UPDATE` or `DELETE` of a partitioned table takes one sync of the log**, as on a plain table, when it writes one partition and has nothing to do after the write (no `RETURNING`, no moved row, no key change, no referencing table).
- **DDL syncs each directory once** for the files it makes there: by count of disk syncs, `CREATE TABLE` 21 to 9, a new partition 25 to 13, `RENAME` 41 to 20. `RDB_SHARED_ENTRY_SYNCS=0` turns it off.
- **`ON CONFLICT DO UPDATE` finds the conflicting row by its key when the key value is written as a `CAST`**, which is how every row routed to a declared partition arrives. Each conflict scanned the table: re-running a rollup of 4,034 rows went from 20.8 s to 1.9 s.
- **`INSERT … SELECT` into a partitioned table** routes its rows without parsing a cast per value: 2,500 rows of 23 columns, 1.26 s to 0.21 s.

### Partition pruning

- **A bound written `to_timestamp(<number>)`, `<literal>::type` or `CAST(<literal> AS type)`** now leaves out the partitions it cannot match, when the type is the key's own. Every partition was read.
- **`extract(epoch FROM ts)` in a select list**, or `IS DISTINCT FROM`, no longer stops pruning: their `FROM` was read as a second list of tables.
- **The query of an `INSERT … SELECT` from a partitioned table** is narrowed by its own condition.

### Fixed

- **`SELECT '12'::int total`**, a name without `AS` after a literal's cast, was a cast to a type called "int total".
- **A `VALUES` column of `bytea`, `time` or a range type** was text to whatever read it.
- **`length`, `encode` and `reverse` of a `bytea` parameter** read it as text.
- **Grouping stops at `statement_memory`** also where it reads cells and not rows.
- **A filter checkpoint damaged on disk is rebuilt**; reading it could end the server.
- **`CREATE TEMP TABLE` with a `PRIMARY KEY`** failed with "schema could not be read", and `ALTER TABLE` or `CREATE INDEX` on a temporary table failed and lost the table.
- **`DROP TABLE IF EXISTS pg_temp.t`** dropped the permanent table `t` when the session had no temporary one, and `CREATE TABLE pg_temp.t` made a permanent table.
- **A temporary table that was renamed** became a permanent one that every session saw.
- **`DROP TABLE t; CREATE TEMP TABLE t` in one transaction**, `t` being a temporary table: refused with "already exists", so a function that begins so failed on its second call.
- **`DROP DATABASE`** waited five seconds on every drop: 5.1 s to 0.3 s for a one-table database.
- **`SHOW COLUMNS FROM` a partitioned table** was refused with "takes one table name".
- **`pg_database_size`** counted other sessions' temporary tables.
- **A table closed while its index snapshot check waited in line stayed in memory** until the check had run. Files put back at its path meanwhile, in the same process, were opened against the closed table's state: their indexes were rebuilt for nothing, or a snapshot older than the data was believed.
- **A table closed before its index snapshot had loaded stayed in the line of loads**, with its files open, and then loaded for nobody. Larger tables load first, so a server or an embedded process that opened and closed databases faster than it loaded them kept the small tables it still had open waiting behind thousands of closed ones. Closing a table takes its load out of the line.

### Gateway

- **A hand-over no longer fails when a message and its newline arrive apart.** Upgrading a gateway from 1.2.7 to this release is safe, as the fix is on the receiving side.
- **A new connection to a forwarded port waits for a held or restarting shard** (the broker, Kafka, AMQP, MQTT, Redis, MySQL and SQL Server ports), under the same `shard_hold` and `shard_down_wait_secs`. It was refused. Connections already open on those ports still end when the shard stops.

## 1.2.7 (2026-12-14)

A release made of the things a PostgreSQL script found on a hosted database: statements that should have run and were refused, answers that looked right and were not, a statement that would not stop, and a role that could see more than it should. TPC-H timings below are scale factor 1 on one machine, against the previous build, runs interleaved and every answer compared with PostgreSQL's.

### New: upgrades and restarts with no downtime

- **A gateway hands over to a new binary.** On `SIGUSR2` a running gateway starts the binary at its own path with its own arguments and passes it every client listener. They are the same kernel sockets, so a connection queued during the switch is accepted by the new process and none is refused. The old process then drains as on `SIGTERM`. A new process that does not become ready changes nothing: the old one keeps serving. Unix only; under systemd the unit needs `NotifyAccess=main`. `rasterizeddb_gateway --supports handover` exits 0 in a build that can do it, so an update script can ask before it signals. The configuration store and the traffic counts cross with it. The admin, API, key/value and native listeners and forwarded ports are bound again by the new process, so those refuse connections for a moment, and relay mode takes no handover.
- **A shard restart is a pause for a gateway's clients, not an error.** At its stop signal a shard refuses new requests before they take effect (`57P01`), lets the running ones answer (10 s at most), then closes. It used to exit with requests in flight, which came back as `08007`, outcome unknown. With the gateway's `shard_down_wait_secs` set (0, off, by default), a call that found its shard down or stopping waits and tries again until the shard answers or the time is up; nothing of it was sent, so the retry is safe. In the in-tree test, four sessions writing every 10 ms across two restarts saw no error and every acknowledged row was there, 20 runs in a row. What remains: a transaction open on the shard at an unannounced restart is lost, and a request that crosses the close of a connection idle through the whole stop comes back as `08007`. A stop takes up to about 0.4 s longer, the time the shard gives its gateways to learn of it. Counters: `shard_down_waits`, `shard_down_waiting`, `shard_down_wait_ms`.
- **A shard can be held for a planned restart that breaks no transaction.** With `shard_hold = on`, `PUT /v1/shards/{id}/hold` makes new work for that shard wait while what is running finishes and is counted; restart the shard when the count is 0 and release with `DELETE`. A hold ends by itself after 120 s at most. Measured by hand with one transaction open across the hold: no error, a 1.7 s pause.
- **The gateway's native front end and `POST /v1/sql` wait and take the hold too.** They share the code; only the PostgreSQL protocol path is tested end to end across a restart.
- **Upgrade gateways before shards.** A 1.2.6 gateway in front of a 1.2.7 shard passes the `57P01` refusal to the client as an error during a shard stop. A gateway host installed before 1.2.7 needs its systemd unit installed again (`NotifyAccess=main`) before it can hand over; until then its update is a restart, as before.
- **Docs: [High availability](docs/high-availability.md) and [Zero-downtime upgrades and restarts](docs/zero-downtime.md)** put every setup side by side: what each failure costs, what clients must do, and what a planned restart costs in each.

### Preview: functions in JavaScript

- **`CREATE FUNCTION … LANGUAGE javascript`**, also `CREATE PROCEDURE`, run by an embedded QuickJS-ng. Covered: scalar functions anywhere an expression stands; set-returning functions in `FROM` (`SETOF`, `RETURNS TABLE`); trigger functions (`NEW`, `OLD`, `TG_OP`); async bodies; `STRICT` and `IMMUTABLE`. Answers are the same over the PostgreSQL and native protocols.
- **Off by default.** Turn it on with `SET CONFIG js.enabled = on` or `--js on`. Limits: `js.memory_limit_mb` (16) and `js.timeout_ms` (5000); `statement_timeout` and a cancel also stop a call. A function sees only its arguments: no SQL, files, network or timers. JavaScript runs only through `CREATE FUNCTION`: a hand-written internal call is refused. A function's error reaches the client as SQLSTATE `38000`. The Cargo feature is `js_functions`. See `docs/javascript-functions.md`.

### PostgreSQL compatibility

- **PL/pgSQL functions with a full body can be called** from a query when their arguments are constants (literals, parameters' values, expressions over them, other functions' results): `SELECT fact(5)`, `SELECT note('x')`, a call inside another function's body. Variables, `IF`, `CASE`, loops, `RAISE`, `SELECT … INTO`, DML and `RETURN <expression>` run as in a `DO` block; `STRICT` and `$1` are honoured. Only a body of `BEGIN RETURN <expression>; END` could be called before. A call whose argument reads a column of the query (`SELECT band(price) FROM items`, in a select list, `WHERE`, `ORDER BY` or an `UPDATE`) is evaluated row by row when the body is assignments, `IF`/`CASE`, `SELECT … INTO` and `RETURN`: the body is written as one expression (`IF` as `CASE`, `SELECT … INTO` as a scalar subquery). A body with a loop, DML, `EXECUTE`, `PERFORM`, an exception handler or `RAISE EXCEPTION` is still refused for such a call (0A000), and a volatile function with constant arguments is run once per statement, not once per row. A function whose body reads a table is passed the calling row's values: `cat_name(cat)` read the body's own `cat` column before, in SQL functions too.
- **`cidr` is its own type.** A `cidr` column was an `inet` under another name. It is now described as `cidr` (to drivers, `information_schema`, `format_type` and `pg_typeof`), always prints its netmask (`10.1.2.3/32`), refuses a value with bits set right of the mask (22P02), and takes PostgreSQL's short forms (`'10'`, `'192.168/24'`). `inet::cidr` clears the host bits; `abbrev(cidr)` abbreviates as a network (`10.1/16`). `ALTER COLUMN … TYPE cidr USING …`, a `UNION` with `inet`, and the PostgreSQL importer keep the type. Stored values are the same bytes, so existing tables and indexes need nothing; a column created as `cidr` before this release stays `inet` until altered.
- **`GRANT`/`REVOKE ALL [PRIVILEGES] (col, …) ON t`** means SELECT, INSERT, UPDATE and REFERENCES on those columns, as in PostgreSQL. It was refused ("invalid privilege type ALL for column").
- **`ALTER TABLE … OWNER TO` moves the table's owned sequences too** (a `SERIAL` column's, one made `OWNED BY` a column). They stayed with the old owner, and the new owner could not take `nextval`.
- **A table's new owner can add partitions to it.** After `ALTER TABLE parent OWNER TO r`, role `r` was refused `CREATE TABLE … PARTITION OF parent`. A new partition belongs to the role that creates it, as in PostgreSQL; the parent's `OWNER TO` is no longer repeated on partitions made later.
- **A set operation may start with a `SELECT` that has no `FROM` but a `WHERE`** (`SELECT 'a' WHERE true UNION ALL SELECT …`). It failed with `relation "" does not exist`.
- **A prepared `SELECT (SELECT … FROM pg_roles WHERE …)`** with no `FROM` of its own was described as returning nothing while its row came; a `bigint` subquery in such a list was described `int4`.
- **`CREATE DATABASE` and the other database statements over the native protocol** and from an embedded session. They answered "Unrecognized query".
- **`pg_depend` lists the sequence a column owns** (`deptype` `a` for a `SERIAL`'s, `i` for an identity's), so a roles script that leaves column-owned sequences to their table finds them. It was always empty.
- **Hash partitions written PostgreSQL's way.** `CREATE TABLE c PARTITION OF t FOR VALUES WITH (MODULUS m, REMAINDER r)` over a table partitioned `BY HASH` is checked as PostgreSQL checks it and answered with a NOTICE: the engine places rows itself, and they go in and are read through `t`. A script that creates its 1,024 partitions in a `DO` loop runs as written. A partition key column may be nullable, as in PostgreSQL; every NULL key lands in one partition.
- **Full-text search columns.** A `tsvector` column, `@@` between it and a query or plain text, and `'…'::tsquery`, which keeps each word's case as PostgreSQL's input does. `CREATE INDEX … USING gin` over a `tsvector` column serves `@@`.
- **Arrays in a `WHERE`.** `@>`, `<@`, `&&`, `=` and `x = ANY(col)` over an array column, with `ARRAY[…]` or `'{…}'`. `CREATE INDEX … USING gin (tags)` on a `text[]` column serves `@>` and `&&`.
- **Catalogue answers.** `pg_tables.tableowner`; `pg_indexes_size`, which was always 0; `pg_database_size`, which was 0 for a database with no tables, and now answers for another database to a superuser (and refuses an ordinary role, as one tenant's size is not another's to read); `n_tup_ins` and `n_tup_del` in `pg_stat_user_tables`; `xact_commit`, `xact_rollback` and `stats_reset` in `pg_stat_database`; and a `pg_control_system()` identifier that no longer changes at every restart.
- **A unique index over an expression.** `CREATE UNIQUE INDEX … ON t (org_id, lower(name))` is built and enforced, on new rows and on the rows already there, with or without a `WHERE`. It was refused, so a schema that forbids names differing only in case could not say so. `pg_indexes` and `\d` show the expression as written.
- **A column or table name with a space in it**, `"Report Id"`: created, written, filtered, sorted, joined, indexed and renamed like any other, and shown with its space in results, the catalogue and a dump. It was refused at `CREATE TABLE`. Such a name is stored with `_0x20_` where the space is, so that spelling inside a quoted name is reserved.
- **A column name with a letter outside ASCII in a `WHERE`** (`WHERE "größe" > 5`) panicked the statement and could end the server. It filters.
- **`host(inet)` and `abbrev(inet)`**: an address as text, without and with its netmask. An `inet[]`'s elements from `unnest` are addresses, so `x <<= net` reads over them.
- **Aggregates inside an expression.** `(array_agg(DISTINCT name))[1:8]` and `count(DISTINCT x) * 2` were refused; `coalesce(max(name), grp)` with `GROUP BY grp` failed with "'grp' is neither a column nor a value".
- **Arrays in a `WHERE`.** `ip <<= ANY($1::inet[])` (and the other comparison operators over `ANY`), `ip = ANY($1::text[]::inet[])`, and `x = ANY(ARRAY(SELECT …))`.
- **`SELECT s.*` over a `LATERAL` item** shows the item's columns; it was refused with "name the columns".
- **`DELETE … USING … RETURNING` and `UPDATE … FROM … RETURNING` return the joined relation's columns** (`RETURNING ur.user_id, r.name`), also inside `WITH`. They were refused. The joined relation has to be a table of the list, and an array or JSON column of it is still refused.
- **A `float8[]` or `real[]` parameter sent in binary** (sqlx, tokio-postgres) failed with `invalid input syntax for type double precision: "'1.5'::float8"`: each element was written as a typed constant inside the array.
- **An element of `array_agg`** is of its argument's type: `(array_agg(n ORDER BY ts DESC))[1]` over a `bigint` was described and sent as text.
- **`unnest` of an empty typed array** (`'{}'::inet[]`) gave a text column, so `x <<= net` over it was refused, and a correlated `unnest(t.xs)` failed at the first row whose array is empty.
- **A `WITH` column under the alias of a source column of another type** (`array_to_string(answers::text[], ' ') AS answers` over an `inet[]`) was given the source column's type and failed.
- **Prepared statements described as returning nothing** while their rows came (a driver then finds no column by name): a `LATERAL` item beside `JOIN unnest($1::text[]) AS n(name)`, and a grouped statement or `WITH` body filtered by `x = ANY(ARRAY(SELECT …))`.
- **`col = ANY($1)`** types the parameter as an array of the column's type; it was text.
- **`DROP DATABASE` waits up to five seconds** for sessions that are closing before it refuses with 55006, as PostgreSQL does: a client that had just disconnected was still counted.
- **`REVOKE CREATE ON SCHEMA public FROM PUBLIC` takes effect.** It was accepted and ignored, so any role could create tables. After it, only a superuser, the schema's owner (`ALTER SCHEMA public OWNER TO role`, new), a role granted `CREATE ON SCHEMA` and their members may create a table, view, sequence, function or type; others get 42501. On a database made before this release nothing changes until the `REVOKE` is run (see Security below for new databases, and for `pg_dump`).
- **`ALTER SEQUENCE … OWNER TO` reaches a `SERIAL` or identity column's sequence.** `pg_class` lists such a sequence, but `OWNER TO` answered 42P01 for it, so a script that moves every listed relation to an owner role rolled back. `ALTER SEQUENCE`, `ALTER VIEW` and `ALTER MATERIALIZED VIEW … OWNER TO` now also answer their own command tags instead of `ALTER TABLE`.
- **Privilege functions for a posture check.** `has_schema_privilege` and `has_any_column_privilege` are new; `has_table_privilege`, `has_database_privilege` and `pg_has_role` take `current_user` as the role and an oid column as the object (`has_table_privilege(current_user, c.oid, 'TRUNCATE')` over `pg_class`), in the select list and inside a subquery.
- **`information_schema.column_privileges`** (and `role_column_grants`) lists column grants and each column of a table-wide grant.
- **`CASE … END CASE` in PL/pgSQL** (`DO` blocks and triggers), simple and searched; with no `ELSE` and no match it raises `case_not_found` (20000).
- **`REVOKE ALL ON ALL TABLES    IN SCHEMA public`** with more than one space between the words was read as a table name.
- **A prepared statement with an array parameter is described.** `… WHERE k = ANY($1) GROUP BY …` and `unnest($1::int[])` answered a Describe with no columns, so a driver that reads rows by name (sqlx) found none.
- **`timezone(zone, value)`**, the function spelling of `value AT TIME ZONE zone`, in a query and as a column default (`DEFAULT timezone('UTC', now())`). It was "unknown function".
- **A `VALUES` list as a later join item, and as a CTE's body.** `… JOIN b ON … JOIN (VALUES ('x', 'y')) AS m(o, n) ON …` failed with "missing FROM-clause entry for table m" when the list was the third item or later, and `WITH m(o, n) AS (VALUES …)` was refused.
- **A subquery that reads two of the outer query's tables** through more than plain equalities (`NOT EXISTS (SELECT 1 FROM g WHERE g.org_id = o.id AND g.lvl > u.lvl)`), as `EXISTS`, `NOT EXISTS` or a scalar subquery. It was refused.
- **`current_timestamp`, `localtimestamp`, `current_date`, `current_time` and `localtime` in a join's select list.** Written without parentheses they were looked up as columns ("Column 'current_timestamp' not found in schema").
- **`count(*)` over a nested derived table** (`SELECT count(*) FROM pg_stat_activity`, `FROM pg_settings`, `FROM (SELECT * FROM (VALUES …) v) s`) failed with "relation '(VALUES' does not exist". It counts.
- **An integer `SERIAL` or identity column on a shard is refused** in words that say what to use (`BIGSERIAL` or a UUID). It wrote 0 into every row: a shard's sequence carries its shard id in the high bits, and an `integer` has no room for them.

### New: storage and sessions for a named database

- **`STORAGE … FOR DATABASE name`.** Locations and key/value stores are per database, and adding one is the operator's (a superuser of the default database), so a database made by `CREATE DATABASE` could never be given one. Every `STORAGE` statement, `SHOW STORAGE` included, now takes a trailing `FOR DATABASE name`: run on the default database by its superuser, it acts on the named one. A database that does not exist answers 3D000. See [docs/storage-pools.md](docs/storage-pools.md).
- **`Embedded::database_named(name)`** opens an in-process session in a database other than the default one, with the express lane kept. With a password, the role must exist in that database. A database an embedding with no password creates stays without roles, so its creator can go on using it.

### New: who is connected

- **`SHOW SESSIONS`** and the relation **`rdb_sessions`**: every connection on every protocol, one row each, with its protocol, role, client, state, and how long it has been connected, in its transaction, in its statement and idle. It answers alike over the native protocol and PostgreSQL. A role sees its own database's sessions and the details of its own. See [docs/introspection.md](docs/introspection.md).

### Native protocol: statements that stop

- **`--statement-timeout-ms` holds over the native protocol**, and on the sessions a gateway opens to a shard. A native statement ran to the end whatever the limit: a 100,000-row `INSERT … SELECT` ran four minutes under a 30-second limit.
- **A statement whose client has gone is stopped.** A `CREATE INDEX` left behind by a killed client held its table's lock until it finished, and every other statement on the table waited behind it. The server now notices the closed connection and cancels the statement; a gateway closing a session on a shard does the same.
- **What overran is named in the log.** A statement 10 s past its deadline, or 30 minutes into one with no deadline, is logged once with its session, role, run time and text (literals blanked); a shutdown that cannot drain logs what is still running.

- **`to_regclass('public.' || name)` inside a PL/pgSQL block** returns the relation or NULL (it failed with 'function to_regclass is not supported yet'). A name computed from a column in a plain query is still not supported.

### Security

- **A new database's `public` schema is PostgreSQL 15's.** In a database made from this release on (`CREATE DATABASE`, or the default database of a new data directory), PUBLIC may use `public` but not create in it: a superuser, the role that ran `CREATE DATABASE` and its `OWNER`, and a role granted `CREATE ON SCHEMA public` may create tables, views, sequences, functions and types; anyone else gets 42501, as on PostgreSQL 15 and later. A database that exists already keeps its behaviour, every role may create, until `REVOKE CREATE ON SCHEMA public FROM PUBLIC`. `GRANT CREATE ON SCHEMA public TO PUBLIC` gives the old default back. **Upgrade note:** an application that creates its tables as a non-superuser in a database it creates from now on needs `GRANT CREATE ON SCHEMA public TO <role>`, as it would on PostgreSQL.
- **`pg_dump` carries the `public` schema's privileges.** `pg_namespace.nspacl` shows them: a database whose PUBLIC may create dumps `GRANT CREATE ON SCHEMA public TO PUBLIC`, and one where it may not dumps nothing, which a restore into a new database reproduces. The revocation was lost on a dump and restore.
- **`GRANT`/`REVOKE … ON DATABASE` take effect** for the database the session is in. `REVOKE CONNECT … FROM PUBLIC` refuses the login (42501) of a role without CONNECT; `REVOKE TEMPORARY … FROM PUBLIC` refuses its `CREATE TEMP TABLE`. `pg_database.datacl` and `has_database_privilege` answer from them. Both were accepted and ignored. A grant naming another database is still accepted and changes nothing: run it connected to that database, whose roles it has.
- **A comment before a statement no longer hides it from the privilege checks.** `CREATE TABLE` behind a leading `--` or `/* */` comment was not asked for the schema's CREATE privilege, and the table was recorded as the bootstrap role's, so its creator was then refused its own table. Every privilege check and the native protocol's routing now read past leading comments.
- **A table's owner may move it between its database's storage locations and stores** (`STORAGE MOVE|PLACE TABLE`). It needed a superuser or CREATEROLE, so an application role that tiers its own partitions had to be allowed to create roles. Adding a location or store stays the operator's.
- **Several `CREATE ROLE` in one transaction on a `trust` server.** The second failed with `role "postgres" already exists`: it tried again to keep the session's login as a role.
- **An open native listener closes at the first role with a password** (GHSA-gxfj-jp2v-f4m6). A native listener started with no credential to check kept admitting callers who proved nothing after a role had been given a password; it now asks every new connection for one from then on, as the PostgreSQL listener does.
- **The first role keeps the login it was made from.** On a `trust` server every name logs in as a superuser until the first role exists, and only roles from then on, so after the first `CREATE ROLE` the `postgres` login it ran from was refused with "role postgres does not exist". That first statement now also makes the login's name a `SUPERUSER LOGIN` role, as PostgreSQL has one from `initdb` on.
- **The broker refuses a batch whose header sums overflow** (GHSA-99vf-5vr8-qjw3, reported by 26wv; `rasterizeddb_mq` 1.0.2). A produced batch whose `base_offset + count` or `base_time + max_time_delta` did not fit its type was accepted; with producer times, a record could then be stored with a time wrapped far into the past. Such a batch is now refused, as is one holding a record later than the header's latest time, and the readers of a batch no longer wrap.
- **Security advisories.** This release closes eleven; each is on the website's Security advisories page and on GitHub, with its CVE. One was reported privately by an outside researcher (26wv); it led to a review of every place the server does arithmetic on, indexes by, or allocates from a value a network peer sends, across every protocol, and that review found the rest. None is reachable before a login, except the open native listener below. The entries that follow are the fixes.
- **The broker stores exactly the batch it checked** (GHSA-7g35-2qr7-rxvj). A PRODUCE or PUBLISH body is one batch; bytes after it were stored unchecked, where they failed reads, could cut acknowledged batches from a segment at the next start, or stood as a batch the server never stamped. The body must now be exactly one uncompressed batch (a compressed batch's record count could not be verified, and nothing reads or writes one), and a publish through an exchange is held to each destination topic's `max_batch_bytes`.
- **ACK, NACK and RENEW are bounded by what was handed out** (GHSA-m43g-c2wq-36xx). Each range is cut to the delivered, unacknowledged offsets and a request names at most 67 million in all; a range's count used to be walked in full under the partition's lock. A subscription record from a replication peer must lie near this node's position.
- **A dead-letter target needs the right to write to it** (GHSA-8j8q-23q8-3x78): PRODUCE on the topic, or PUBLISH on the exchange, for whoever creates the subscription (native) or declares the queue naming an existing target (AMQP, `BROKER CREATE`). Reading one topic was a way to write into another.
- **Binding keys have at most 128 levels, and matching is not exponential** (GHSA-xj2q-84c8-vw9p). A key of 65,535 levels overflowed the stack of the thread that matched or removed it, ending the server; a key of many `#` made one publish try every split of its routing key.
- **Kafka, AMQP and MQTT bound what one client makes the server hold** (GHSA-77gm-rhcq-h8pg): a delivery with every MQTT packet id in flight is handed back instead of searching for ever; retained messages are sent once per SUBSCRIBE; a Kafka record set's decoded size is at most four times the topic's batch limit; Metadata answers a name once; a negative Kafka partition is refused (it was written to partition 0); a connection's unfinished AMQP bodies total at most 1 GiB; `x-delivery-limit` is clamped; Kafka `DescribeConfigs` answers only for topics the role may see. Kafka and AMQP connections have 30 seconds to log in.
- **PostgreSQL binary parameters are checked before they size anything** (GHSA-pwmf-r453-9g35). A binary NUMERIC with a negative scale allocated without end, and an array header's count reserved memory for elements that were not there; both could end the server from one small message. A binary DATE or TIMESTAMP past the range is `date out of range`; it used to wrap to another instant and be stored. `COPY … BINARY` refuses a header extension over 1 MiB and a field over 1 GB.
- **`HRANDFIELD` and `SRANDMEMBER` refuse a count below -1,048,576** (GHSA-37vr-vjgw-p35m); a larger one sized the reply. A key/value command that panics no longer leaves its connection's subscriptions and client count behind.
- **MySQL and SQL Server parameter values are length-checked, and a connection's slot always comes back** (GHSA-f4wf-gxvg-gmx5). A `TIME`, `MONEY`, `DATETIME`, `UNIQUEIDENTIFIER` or `DECIMAL` parameter of a length its type does not have ended the connection's task without releasing its slot; `max_connections` of them refused every new connection until a restart. A MySQL `TIME` of more than 178 million days no longer wraps. `COM_STMT_SEND_LONG_DATA` holds at most 1 GiB per statement.
- **Smaller hardening from the same review:** the broker client checks the layout of every batch a server sends and no longer reserves a frame length it was only told; a producer's future timestamps no longer keep a segment from retention; a partition remembers at most 16,384 idempotent producers; a Kafka producer's sequence may wrap at 2^31; a scheduled delivery is at most a year ahead; a native broker connection holds at most 4,096 subscriptions and parked fetches; a logical-replication consumer's frame that never ends closes the connection.
- **Statement history shows a role only its own statements** (GHSA-59j7-h567-xxv9). `SHOW QUERIES` and `pg_stat_statements` showed every role's statements' text (literals blanked) to any role.

### Point reads

- **The lock-free point table on on-disk indexes.** An index kept on disk or hybrid (low-memory mode) gets the hash table beside it that in-memory indexes got in 1.2.6, built in the background, writes during the build replayed, and held to the index cache's size.
- **The express lane answers a partitioned table.** A point read by a unique key that holds the partition key goes to the one partition holding it, under the parent's lock. It steps aside when that partition is not open, when a reshape moved rows during the read, or when the partition is another shard's.

### Speed

| | Before | 1.2.7 |
|---|---|---|
| TPC-H Q21 | 17.0 s | 13.1 s |
| TPC-H Q2 | 1.46 s | 1.18 s |
| TPC-H Q22 | 1.63 s | 1.07 s |
| `substring(c_phone from 1 for 2) IN (7 values)` over 150,000 rows | 386 ms | 78 ms |

- **An autocommit `UPDATE` or `DELETE` syncs the log once, not twice.** The statement's rows and its commit record were made durable by two syncs; the commit record now goes into the log ahead of the one sync that covers both. With pgbench at scale 10 on one machine, the same build with the change off and on: an `UPDATE` by primary key went from about 2,400 to 3,200 a second on one client and from 9,500 to 13,200 on eight, about a third more; an `INSERT` and `DELETE` pair from 1,660 to 2,000 and from 6,600 to 9,000. A crash leaves the statement whole or absent, as before (tested with a power cut at every step of that sync). If the sync itself fails, the client is told the statement failed and readers see the table as it was; after a restart the statement may be there, as with any commit whose sync fails. It applies where nothing after the write can still fail the statement: no `RETURNING`, no foreign-key work, not inside `BEGIN`, on a database with one storage location and no replication, change stream or ledger table. Everything else commits as it did. `RDB_COMMIT_AHEAD=0` in the server's environment turns it off.
- **Grouping** keeps each group's minimum and maximum inline and its keys in one arena, and the intermediate tables a statement builds skip the filter index nobody reads.
- **A computed value tested against an IN list** (`substring(…) IN ('13', …)`, `n % 7 IN (1, 2, 3)`) is computed once a row and looked up in a hashed set. It was computed again for every item of the list.
- **`substring`, `left` and `right`** cut by characters without copying the whole string into an array of characters first.

### Fixed

- **A row read on Windows could mix two versions.** Windows maps no table file, so every read takes the path that reads with `pread`. It read a row's columns one at a time, each checked on its own against in-place updates, so an `UPDATE` between two of them gave a row no statement wrote. The columns are read again as one step until no update came between.
- **A false checksum alarm (`XX001`) after a failed insert.** A failed `INSERT … SELECT` left its rows behind as aborted versions; the next insert was written into their space, and the scan's checksum check, which also walks versions no reader is served, read the new bytes against the old row's checksum. Every scan of the table then failed with `XX001` on a server with `--data-checksums-verify` (on in mission-critical). A version reclamation may already have freed is no longer checked.
- **`n_live_tup` counted rows of rolled-back inserts** until the table was vacuumed.
- **A view whose query called a function made with `CREATE FUNCTION`** (SQL or JavaScript) could not be read: "function … is not supported yet".
- **sqlx could not read an enum, a domain or a `tsvector` it did not know by type.** sqlx 0.9 asks the server about such a type with a query that aggregates records, which the engine could not answer, and the statement failed. That query is now answered, as PostgreSQL answers it.

### Gateway

- **A role may act as the database's owner on the owner's tables.** The roles API takes `"owner_member": true`: the role is granted the owner `WITH INHERIT TRUE, SET FALSE`, so it may `ALTER`, index and drop the owner's tables, and cannot `SET ROLE` to the owner, so it takes neither the owner's right to make roles nor its password. A save that leaves the key out keeps the role's membership as it is.

### Limits

- `PARTITION OF` makes no table of its own: naming `c` afterwards finds nothing, and `ATTACH`, `DETACH`, and `PARTITION OF` with a column list, a `CHECK` or a `PARTITION BY` of its own are refused.
- `seq_scan`, `idx_scan`, `n_tup_upd`, the vacuum columns and `pg_stat_database`'s `tup_*` are still NULL.
- A GIN index on an array serves `@>` and `&&`; `=` and `<@` read the rows, with the same answers.
- On Windows the express lane still answers nothing for a table on disk.

## 1.2.6 (2026-12-12)

A release about the smallest statement there is: one row read by its key. Such a read now takes an express lane on every protocol, the embedded engine can run statements with no socket at all, and the gateway can run one statement for a service that proves a role's password, which is what the cloud's AI Enabled databases (its MCP service) are built on. The numbers below are prepared point reads by primary key on a table of one million rows, client and server on the same machine, runs interleaved.

### New: the express lane for point reads

- **A point read by a unique key is answered on the caller's thread.** A statement that has run before (a prepared statement, or the same text again), whose `WHERE` is the equalities of one unique index and whose select list is stored columns, was one index lookup and one row copied out, wrapped in a transaction, a table lock, a snapshot scope and eight nested futures. The lane answers it with none of that. It never waits, and it never answers when it is not certain: anything the plan was not made for goes down the ordinary statement path, and the answer is the same either way.
- **On every protocol.** The native protocol (over a socket and embedded), PostgreSQL, MySQL and SQL Server sessions all take the lane, for a statement outside a transaction block.
- **A hash table beside the unique index.** After 512 lookups answered by the B-tree, the index builds a hash table that is read without a lock; a write the table did not apply drops it, and it is built again. It is bounded by `RDB_POINT_ACCEL_MB` (512 by default; `0` turns it off).
- **Readers no longer share a lock.** A point read took three locks every reader of the table shares: the statement log's, the reader registry's and the compaction gate's. Eight readers ran no faster than one. A lane read announces itself in a cell of its own thread, its snapshot is kept from one read to the next while no writer has moved on, and the counters every read adds to are striped.
- **Switches.** `RDB_EXPRESS_POINT=0` turns the lane off everywhere; `RDB_EXPRESS_PGWIRE=0` turns it off for PostgreSQL, MySQL and SQL Server sessions only. `RDB_POINT_ROWS=0`, which already turned the scan-less key read off, turns the lane off with it. All are on by default.

### New: embedded statements with no socket

- **`Embedded::database()`** returns an `EmbeddedDatabase`: one session whose statements are handed to the engine in memory and served by the same session code a socket connection uses, with no socket, framing or connection task between. `connect()` and `Client` are unchanged, and the change is additive.
- Statements run on the engine's own runtime, never the caller's, and the session is dropped there too, so an open transaction block rolls back when the handle goes.
- A point read the express lane answers is answered without the hop to the engine's runtime.

### New: SQL over the gateway's API

- **`POST /v1/sql`** on the gateway's configuration API runs one statement as a database role, for a service that stands in front of the gateway and holds a role's password. It is off unless `api_sql = on`; off, the path answers 404.
- It is authenticated by the role, not by the API token: the gateway checks the password against the role's SCRAM keys as a PostgreSQL login would, applies the database's firewall rule to the `client_ip` the caller passes, routes the role to its shard, takes the database's session and in-flight limits, and runs the statement in a session of that role. The shard's grants decide what it may do.
- Each request is bounded: rows (1,000 by default, 10,000 at most), bytes of cells (1 MiB, 8 MiB at most), time (30 s, 300 s at most), and optionally read-only. Past a bound the statement is cancelled and the answer says it was cut.
- A refusal that came before the statement reached a shard says `"ran": false`, so the caller may send it to another gateway. See [docs/gateway.md](docs/gateway.md).

### Speed

| Point read by primary key | 1 connection | 8 connections |
|---|---|---|
| Embedded, in-process | 730,000 /s | 1,190,000 /s |
| Native protocol over a socket | 60,000 → 104,000 /s | 79,000 → 152,000 /s |
| PostgreSQL protocol | 31,000 → 46,900 /s | 43,000 → 62,600 /s |
| MySQL protocol | 21,500 → 29,200 /s | 30,000 → 40,200 /s |
| SQL Server protocol | 13,900 → 17,200 /s | 18,800 → 21,900 /s |

- Embedded, the same read through in-process SQLite on the same machine, interleaved, came to 550,000 a second on one connection and 600,000 on eight.
- Over a wire the read itself is about a microsecond of a round trip of 8 to 60: what is left is the transport and the session's own work per statement, which this release does not change.

### Fixed

- **An in-place update of several columns could be read half done.** Each column was its own write, applied at commit one after the other. A read between two of them took one column's new value with another's old one: a row no statement wrote. The latch that lets an update overwrite in place holds transactions off, so only a reader that began after it was released could meet this; the express lane, whose reads are not transactions, met it within a few thousand updates. The columns are now written as one span.

### Limits

- The lane answers a read by every column of one unique index with `=`, selecting stored columns, outside a transaction block. A range, an expression in the select list, a join or a statement inside `BEGIN … COMMIT` runs as before.
- A server with a policy hook that reads statements keeps those sessions on the statement path.
- On Windows the lane answers nothing for a table on disk: it reads a table's files through their memory mappings, and Windows maps no table file. Those reads run as before, with the same answers.
- The hash table costs memory up to `RDB_POINT_ACCEL_MB`. While it is not built, or after a write dropped it, reads are answered by the B-tree.

## 1.2.5 (2026-12-10)

Two things: text search as a column type, by words and by meaning, and a set of SIMD kernels under scans, aggregates, joins and subqueries. The kernel numbers below are TPC-H at scale factor 1 on one machine with AVX2, against 1.2.4, timings interleaved and every answer compared.

### Two builds of every server

- **The plain build** (`rasterizeddb-…`, the Docker images without a suffix) searches by words. It carries no model, and a column declared `semantic` answers by its words until a model is given with `--semantic-model-dir`.
- **The `-semantic` build** (archives and Docker images whose name ends in `-semantic`) also carries the embedding model, about 220 MB more, and searches by meaning out of the box.

Everything else in this release is the same in both.

### New: text search

- **A search box in SQL: the `search_text` column type.** Declare a column `search_text`, write to it as text, and ask it with `WHERE search(title, body, 'dark knigth') ORDER BY search_score() DESC LIMIT 20`. Typos are forgiven, the word being typed is completed, results come ranked, `"a phrase"` and `-excluded` words work, and `search_highlight(col)` and `search_snippet(col, words)` mark what was found. There is no index to create and no service to run. An existing `text` column becomes searchable with `ALTER TABLE t ALTER COLUMN c SET SEARCH`. See [docs/search.md](docs/search.md).
- **Search by meaning.** A column declared `search_text('english', semantic)` is also found by what its text means; the model is multilingual. One embedding model runs inside the server; there is nothing to choose and no outside service. Rows are embedded in the background by default, or by the writing statement with `embed => 'immediate'`.
- **The model ships only where asked for.** The server archives and Docker images whose name ends in `-semantic` carry the model (about 220 MB more). The others carry none: their search columns are searched by words, and a semantic column answers by its words until a model is given with `--semantic-model-dir`.
- **On a cluster**, each shard finds its own best rows and the gateway merges them by score: `ORDER BY search_score() DESC LIMIT k` over a sharded table is one round to every shard, and the score need not be in the select list.
- **`EXPLAIN`** shows a search as it was written, and says when its best rows come from the index's ranking. `pg_rdb_search_columns.pending` counts the rows a semantic column has yet to embed.
- **Rust client:** `#[rdb(search)]` or `#[rdb(search = "semantic")]` on a model field, and `Product::query().search(Search::text("dark knigth").on(Product::title))` with `.all()` for the rows best first or `.hits()` for each row with its score. **.NET:** `IsSearchText(...)` on a property and `EF.Functions.Search`, `SearchScore`, `SearchHighlight`, `SearchSnippet`.

### Speed: search

- A ranked page of a search (`ORDER BY search_score() DESC LIMIT k`) is answered from what the column's index keeps for ranking, and only the page's rows are read. On 200,000 rows with two search columns, the top 20 of any search takes 0.6 to 1.4 ms over the PostgreSQL protocol, including a word that 194,000 rows hold and a three-letter prefix. A statement that does nothing takes 0.25 ms there.
- A search by words and meaning together takes its page the same way, from the word ranking and the nearest vectors: on 36,000 film texts, two common words went from 163 ms to 2.5 ms (both sides' rows are weighed in the indexes, and only those that can reach the page are read), and a search by meaning alone takes 1.0 ms for a page of ten, and the pages compared were the same or better (a row with two of three words, missed before, is now found).
- The ranking data costs memory: about 55 MB and 65 MB on disk for those 200,000 rows (its lists are held packed, about three bytes a posting; the memory figure is worked out from three real indexes, which came to 45–54% less than unpacked, and was not measured on that table). `--search-rank-index off` keeps none of it, and ranked searches then read every matching row.

### Limits: search

- A search is not an index condition for `OR` and `NOT`: `WHERE search(...) OR other` reads the rows.
- Renaming a `search_text` column is refused: `DROP SEARCH`, rename, `SET SEARCH`.
- While a search index is being built again after a restart, searches are answered from the rows: correctly, and more slowly.
- Background embedding is bound by the model: about 12 texts of 4,800 characters a second on six cores (it was 7). The model's large products are made from eight-bit numbers: a vector is within 0.997 cosine of the exact one, a search's scores move by up to about 0.03 and neighbouring rows can swap places. `--semantic-exact on` (`SET CONFIG semantic.exact`) computes everything in `f32` at the old speed; the eight-bit tables take 29 MB of memory once the model is loaded. Its writes are not synced one by one, so a crash leaves the last few rows to be embedded again.
- A shard scores against its own rows, so on a cluster two shards with very different texts can score the same text a little differently.

### New: SIMD kernels

- **A kernel crate, `rasterizeddb_asm`.** Small functions that do one thing to a whole column of cells at a time, written with AVX2 and AVX-512 intrinsics and, for 128-bit add and subtract with overflow, in assembly: compare a column with a value or with another column, checked `+ - * /` on integers, `NUMERIC` and floats, equality, order, prefix, suffix and substring over strings, ASCII case folding, pulling one cell out of each of many rows, matching 16 cells against a value, and a hash table that keeps each key beside its row number. Every kernel is tested against a plain Rust reference at each level the machine can run, and the engine picks the level at start: AVX-512 where the processor has it, AVX2 otherwise, plain Rust on anything else.
- **Scans decide more of a `WHERE` before a row is read.** A batch of rows is now tested as columns for: two columns compared with each other (`l_commitdate < l_receiptdate`), text equal to, ordered against, starting with, ending with or containing a literal (`=`, `<`, `LIKE 'abc%'`, `'%abc'`, `'%abc%'`, and `ILIKE` for an ASCII literal), an `IN` list of up to 64 values, and arithmetic compared with a value or a column (`a + b > c`, `price * 2 < limit`) on `INTEGER`, `BIGINT` and `DOUBLE PRECISION`. Rows that fail are never fetched. A batch in which any row overflows or divides by zero is left for the row evaluator, so errors are raised as before.
- **Aggregates over an expression** (`sum(l_extendedprice * (1 - l_discount))`) compute the expression for a whole chunk of rows as columns. If any row does not come out exactly, the chunk is done a row at a time, as before.
- **`GROUP BY` on one integer key** keeps its direct key-to-group lookup past 65,536 groups while keys repeat.
- **Joins on integer keys** probe a table that holds each key beside its row number, and ask for the memory of the next probes ahead of time.
- **`IN (SELECT …)` and `EXISTS` with a long answer.** When the subquery gives 20,000 or more integer keys, the keys the outer rows can hold are read first and the subquery's answer is cut to those before it is used. Only where the `IN` is one `AND` term of a `SELECT`'s `WHERE` beside at least one other term; `NOT IN` keeps a NULL in the list, so its answer is unchanged.
- **`BETWEEN` with computed bounds** (`d BETWEEN date '1994-01-01' AND date '1994-01-01' + interval '1' year`) has its bounds computed once, before the scan, as a comparison's operand already was.
- **One switch.** `RDB_ASM_KERNELS=0` in the server's environment turns every path above off. It is on by default.

### Speed: kernels

| TPC-H query | 1.2.4 | 1.2.5 | |
|---|---|---|---|
| Q1 | 4.3 s | 1.4 s | 3.2× |
| Q4 | 5.7 s | 1.6 s | 3.6× |
| Q12 | 1.29 s | 0.63 s | 2.0× |
| Q7 | 4.2 s | 2.2 s | 1.9× |
| Q19 | 1.10 s | 0.61 s | 1.8× |
| Q9 | 6.8 s | 4.0 s | 1.7× |
| Q10 | 1.13 s | 0.85 s | 1.3× |
| Q13 | 1.30 s | 1.03 s | 1.3× |
| Q5 | 1.59 s | 1.30 s | 1.2× |
| Q11 | 0.33 s | 0.27 s | 1.2× |

- The other twelve queries are within run-to-run noise of 1.2.4. Every answer is the same as 1.2.4's; Q11 returns two rows with equal `value` in the other order, which its `ORDER BY value DESC` leaves open.
- A per-chunk sort of string reads that Q1 did not need is gone; it was an eighth of that query.

### Limits: kernels

- The arithmetic comparison in a scan covers `INTEGER`, `BIGINT` and `DOUBLE PRECISION`. `NUMERIC` and `REAL` arithmetic in a `WHERE` is still evaluated a row at a time.
- The `IN (SELECT …)` cut reads integer keys only, and not an `IN` under `OR` or `NOT`, in a join's `ON`, or beside another subquery.
- TPC-H Q21 is unchanged at about 9.5 s and remains the slowest of the 22. Q22 and Q2, like Q21, spend their time in subquery shapes this release does not touch.
- On ARM the kernels run as plain Rust.

## 1.2.4 (2026-12-10)

A performance, limits and hardening release. The new settings are all off by default except the storage check, which only warns, and the mission-critical profile turns them on. The numbers below are TPC-H at scale factor 1 (8.7 million rows) on one machine, against 1.2.3, timings interleaved, every answer compared with PostgreSQL 18.

### Statements that failed, now answered

All 22 TPC-H queries now answer, and every answer equals PostgreSQL's. 1.2.3 answered 14. Q17 and Q20 were checked against hand-decorrelated forms, since PostgreSQL itself does not finish either within an hour.

- **Joins written with commas** (`FROM a, b, c WHERE a.x = b.x AND …`) are keyed even when a table is tied only to one listed after it, or the first table only to a later one. Such a join used to cross tens of millions of pairs and stop at the join size limit ("out of memory: the join would hold more than … rows"): Q2, Q8, Q9. The reordering covers the inner joins before an outer join, so a correlated subquery's join no longer blocks it.
- **Terms shared by every branch of an `OR`** are used as conditions of their own: `(a.k = b.k AND x) OR (a.k = b.k AND y)` joins on `a.k = b.k`. Q19 stopped at the join size limit.
- **A correlated aggregate subquery over many outer rows** (`x > (SELECT 0.2 * avg(q) FROM t WHERE t.k = o.k)`) is answered by one `GROUP BY` over the inner table instead of one run per outer value. It was refused past 100,000 distinct outer values. Integer and `uuid` keys compared with `=`; an outer value with no inner rows gets the aggregate over no rows (`count` 0, the rest NULL). Q17, Q20.
- **`EXISTS` with one "different from this row" condition** (`EXISTS (SELECT * FROM l2 WHERE l2.k = l1.k AND l2.s <> l1.s)`) is answered from the least and greatest `s` for each key. Q21 ran it once per outer pair.
- **`HAVING` over a join on an aggregate of an expression** (`sum(a.x * b.y) > …`) was refused. Q11.
- A correlated subquery over a comma join with a computed key no longer hits the join size limit.

### Speed

- **Arithmetic expressions** were typed in time exponential in their nesting, on every row. `price * (1 - discount) * (1 + tax)` spent 68% of TPC-H Q1 working out its type: Q1 went from 28.2 s to 7.2 s.
- **A long `IN` list on an integer column** (16 values or more, or the semi-join an `EXISTS` turns into) is looked up once per row instead of compared value by value. Q4 went from 20.8 s to 6.5 s.
- **MySQL and SQL Server statements inside a transaction** each run under a savepoint, and while any savepoint was open anywhere, every row checked for visibility took a lock shared with every `BEGIN` and `COMMIT`. Bank transfers over MySQL with four clients doubled, from 7,400 to 14,500 in 10 seconds; the same over PostgreSQL with a savepoint per statement went from 8,400 to 14,600. Without savepoints, throughput is unchanged.
- **A statement's own relations** (a `WITH`, a derived table, a correlated subquery's results) are filled a row at a time instead of being rendered into `INSERT` statements and parsed back. The rows stored are the same: each goes through the same row parser. Materialising 1.5 million rows went from 3.5 s to 2.5 s; TPC-H Q2 from 2.7 s to 2.1 s, Q20 from 15.0 s to 12.1 s, Q17 from 6.7 s to 5.6 s. Integers, doubles and text whose type is the relation column's own are copied as stored rather than written out and read back. While replication is recording statements, the rows are also written into the record as `INSERT` text for the replica to replay; only the local parse is skipped. `RDB_TEMP_DIRECT_FILL=0` turns it off.
- Scans of a statement's own relations (a `WITH`, a derived table, a correlated subquery's results) read each row under one lock instead of one per column. The lock's share of Q20's time fell from 46% to 20%.
- **A constant date range written without parentheses** (`l_shipdate < date '1996-01-01' + interval '3' month`) is computed once, before the scan, as the parenthesised form already was. It was evaluated per row. TPC-H Q15 went from 4.2 s to 0.53 s, Q6 from 0.75 s to 0.29 s, Q1 from 7.9 s to 4.2 s, Q5 from 2.3 s to 1.4 s, Q4 from 7.5 s to 6.4 s; the answers are unchanged.
- **The same correlated subquery written twice is run once**, and aggregates over one `FROM … WHERE` (`(SELECT min(s) …)` and `(SELECT max(s) …)` with the same condition) are read in one pass. Only where every call in the subquery always gives the same answer: one that calls `random()`, `nextval()` or a function of your own still runs each time. A subquery over the same table with the other's conditions and more (`… AND l3.l_receiptdate > l3.l_commitdate`) is read in that pass too, its further conditions a `CASE` inside each aggregate; only for `min`, `max`, `count`, `sum`, `avg` and the boolean aggregates, which leave out the NULLs the `CASE` makes. The `EXISTS … <>` form above made eight passes over lineitem in Q21, now one.
- **Scans of a statement's own relations by many threads** no longer contend on one lock: each thread takes its own share of it. A third of Q21's join time was threads waiting on each other there. With these changes and the next, Q21 went from 524 s in 1.2.3 to 9.4 s; the answers are unchanged.
- **A correlated aggregate over many outer rows is one grouped join.** A scalar subquery like `(SELECT max(s) FROM l WHERE l.k = o.k)` (or `min`, `sum`, `avg`, the boolean aggregates, or arithmetic over them with numeric constants, such as `0.5 * sum(l_quantity)`), compared with more than 4,096 distinct outer values, is now computed once as a `GROUP BY` and joined on its key. An outer row with no group reads NULL, as the subquery over no rows does. Before, every outer value was collected as text, matched on text through a copy of the outer table, and checked for duplicates. `count` is 0 over no rows, so a subquery with it still takes the old path, and so do subqueries over fewer outer values, such as a page of rows. TPC-H Q21 went from 35.4 s to 9.3 s, Q20 from 8.6 s to 2.2 s, Q17 from 4.7 s to 2.1 s; the answers are unchanged.
- **Automatic compaction of a small, busy table** waits after a run in proportion to how long the run took, not a fixed 600 s: by default 50 times the run (`--auto-compact-time-share-pct 2`, `SET CONFIG auto_compact.time_share_pct`), at most `--auto-compact-cooldown-secs`. A 2,000-row table under four minutes of bank transfers from four clients was compacted once and its pointer file grew to 14 MB; it is now compacted about once a minute, the file stays between 0.15 and 3.4 MB, and 19% more transfers commit. `0` restores the fixed wait. A failed compaction still waits the full cooldown.
- No regression measured elsewhere: the other TPC-H queries, pgbench TPC-B and select-only all ran at 1.2.3's speed, within run-to-run noise.

### Hardening settings

Each costs something, so each is off by default (the storage check warns) and set by the mission-critical profile. All are in `--list-profiles`, `SHOW CONFIG` and `/metrics`.

- **`--data-checksums-verify on`** (`SET CONFIG data_checksums.verify`): a scan compares every row it reads with its checksum and fails with `XX001 data_corrupted`, naming the table and row, instead of serving bytes that changed on disk. A mismatch is read twice more before it is reported. Costs one more read of each row and a CRC.
- **`--scrub-interval-hours N`** and **`--scrub-rate-mb`** (`SET CONFIG scrub.*`): a background scrub reads every row of every table back every N hours, at most 32 MiB/s by default, and reports damaged and unreadable rows while the backups that hold them still exist.
- **`--repair-from-peers on`** (`SET CONFIG scrub.repair_from_peers`): with replication, a row the scrub finds damaged is rewritten from a peer's row with the same length and checksum, through the log, and read back. A copy counts only where the peer holds more rows with those exact bytes than this node does intact, so a different row that happens to share the 32-bit checksum is never written over the damaged one. Replication already writes the values of `random()`, the clock functions and defaults into what it ships, so peers hold the same bytes; a row a peer computed again (a volatile function of your own) has no such copy and stays reported.
- **`--vacuum-precise-horizon on`** (`SET CONFIG vacuum.precise_horizon`): reclamation also frees a deleted version that no live snapshot can see. Before, one long transaction held back every version deleted while it ran, as in PostgreSQL. Costs a copy of each live snapshot while it lives.
- **`--storage-check warn|refuse|off`** (default `warn`): at start, a data directory on a memory file system or a mount with write barriers off is reported (`refuse` will not start on it), and network or FUSE file systems, ext4 `data=writeback` or `errors=continue` and btrfs `nodatasum` are cautioned.
- **`--slow-sync-warn-ms`** (default 1000): a log fsync slower than this is logged and counted (`rdb_wal_syncs_slow_total`, `rdb_wal_sync_max_seconds`): a disk failing slowly shows up before it fails.

### Fixed

- **A checkpoint could drop an in-place write.** An in-place update committed while a checkpoint was syncing the data files could be cut from the log before its bytes reached the file, and lost by a crash right after. A checkpoint now declines while such a write is pending.
- **Enterprise: a restore to a point in time brought purged vault keys back, and its ledger then read as tampered with.** The vault keyrings and the ledger chain ship with the log, but a restore took them as they stood at its target. A restore to before a `VAULT … PURGE` therefore had the destroyed key again, against the purge's promise that the secret can never be decrypted. A key whose shipment failed and went out with a later one was missing. And the restored database gave its next transactions the ids of chain entries written after the target, so `VERIFY LEDGER` reported the new rows as missing. A restore and a standby's promotion now apply every shipment of the database's own generation, so the keyring is the newest one. It holds every key the restored rows need and none a purge destroyed, and a rotation's new wrapping. The audit log keeps what happened after the target. A database opens with its transaction ids above the highest one its chain names. A dropped database's files no longer reach the next database created under its name. Archives from before 1.2.4 restore as they did until their next snapshot.
- **Backup: a clean stop could leave its last commits off the bucket.** The final log archive at shutdown ran in a task nothing waited for. A server that finished draining first ended under it, logging "Final log archive on shutdown failed: segment compressor panicked: task … was cancelled". The commits stayed staged on disk and went up at the next start, so a host lost while the server was stopped lost them. The server now waits for that archive after its connections drain, for at most 30 s, so a bucket that does not answer cannot hold up the stop.
- The full test suites failed on every platform after 1.2.3, on two expectations the release had changed: a read with `WITH` over the native protocol is answered, and `BETWEEN` guards each bound on its own.

### Known limits

- TPC-H Q21 takes 9.4 s at scale factor 1, the slowest of the 22 (the next are Q4 and Q9 at 5.5 s).

## 1.2.3 (2026-12-08)

A reliability release: no new features. Every fix below was found by `tools/protocheck`, a new harness that sends the same generated statements over the PostgreSQL, native, MySQL and SQL Server protocols at once and compares the answers with PostgreSQL 18 and MySQL 8.4. It also covers bound parameters against literal text, nested queries, concurrent races, bank transfers under `SIGKILL`, and a wire fuzzer.

### Silent wrong answers fixed

- **A reader could see half of a committed transaction.** `RELEASE SAVEPOINT` took the savepoint out of the set of running transactions. A statement reading under a snapshot taken before the parent committed then saw the savepoint's writes but not the parent's. Every MySQL and SQL Server statement inside a transaction block runs under a released savepoint, and so do ORMs' nested transactions, so a reader could see a transfer's debit without its credit. Under load, a `SUM` over 40 accounts was wrong in 311 of 405 reads.
- **SQL Server: `WITH (UPDLOCK)` locked nothing.** Every table hint was dropped, so a read-then-write under `UPDLOCK` let concurrent transactions overwrite each other: about 40% of increments were lost with four clients. `UPDLOCK` and `XLOCK` now lock the rows read as `FOR UPDATE` does; `HOLDLOCK`, `REPEATABLEREAD` and `SERIALIZABLE` lock them as `FOR SHARE` does.
- **SQL Server: a parameter declared a number was compared as text.** `@P2 < @P3` declared `int` and bound to -7 and -9 answered true.
- **PostgreSQL protocol: `-$1` bound to a negative number commented out the rest of the statement.** It was written into the statement as `--1`, so the conditions after it were ignored.
- **PostgreSQL protocol: an expression over a parameter was described as text and sent as an integer.** For `$1 AS c` or `ABS(NULLIF($1, $2))`, clients that read results in binary (tokio-postgres, pgjdbc, Npgsql) decoded garbage. A parameter that is a whole select item is now typed by its parameter and named `?column?`, as PostgreSQL does.
- **MySQL: a connection could fall one answer behind.** A prepared `WITH` whose body held a correlated subquery sent its rows with no column header. The client took the first row for an OK packet, and every later answer on the connection belonged to the statement before it.
- `WHERE a = (a + g)` read a NULL `g` as zero and matched the row.
- `GROUP BY` and `SELECT DISTINCT` over a case-insensitive column merged NULL with `''`, on one table and over joins. Every text column created over the SQL Server protocol is case-insensitive.

### Data at risk fixed

- `DROP TABLE t junk` dropped `t`: the words after the name were ignored. Only `CASCADE` or `RESTRICT` may follow the name now.
- `DROP TABLE` of an unquoted name holding a control byte dropped the table without its exclusive lock, while other statements could still be reading it.

### Statements that failed, now answered

- A correlated `EXISTS`, `IN` or scalar subquery in the second or a later branch of `UNION`, `INTERSECT` or `EXCEPT` failed with "missing FROM-clause entry" or was refused.
- A scalar subquery correlated with a query nested inside the statement, such as a derived table inside an `EXISTS`, failed with "missing FROM-clause entry".
- Over the PostgreSQL protocol, these were described with no columns while their rows were still sent: a correlated subquery over a derived table, a set operation whose first branch reads a derived table, and a `WITH` holding a correlated subquery. psql failed with "server sent data without prior row description", other drivers with "DataRow field count does not match", and a comparison with such a subquery with "operator does not exist: integer >= text".
- **Native protocol:** a read with `WITH` or a derived table (`FROM (SELECT …)`) was refused; it now runs under one snapshot, as over the PostgreSQL protocol. A window over an expression works too. A write with `WITH` is still refused.
- A `UNION`, `INTERSECT` or `EXCEPT` with a `NUMERIC` column beside a branch whose type or scale could not be read off its text was refused. Such branches include an expression over a derived table, a correlated subquery, and a window.
- A correlated `EXISTS` or an `IN` whose inner filter overflowed on a row no outer row matched failed with "integer out of range". The filter is now evaluated only on rows whose key an outer row holds, the key tested first. A fault on such a row is still raised.
- **Case-insensitive columns:** `UNION`, `INTERSECT` and `EXCEPT` of `SELECT *`, and `SELECT DISTINCT` of such a column beside an expression. A product in the select list (`x.id * 2`) was mistaken for `*` and refused over a column the query never selected.
- `BETWEEN` with anything but a plain column on its left (`a - g BETWEEN …`, `$1 BETWEEN lo AND hi`).
- `MAX(5) OVER (…)` and `PARTITION BY 1` ("Column '5' not found").
- `(a - CASE WHEN a < 5 THEN … END)` ("function '' is not supported yet"), and a `WHERE` term of constants calling a function beside a join.
- A `WHERE` in the first branch of a `UNION` whose next branch had a correlated subquery ("syntax error at or near \">\"").
- `- -1`, as the MySQL and SQL Server front ends write a bound -1 after a minus.
- **MySQL:** a number bound where the statement expects text (`ABS(?)`, `COALESCE(?, col)`) was refused. A numeric parameter sent over the binary protocol was compared as a string on some paths (`NULLIF(?, id)`).

### Memory

- **Idle memory no longer grows with each burst of work.** Four passes of the same 300 statements used to leave the server at 85, 174, 208 and 226 MB of anonymous memory when idle. Ten passes of the same 150 statements now leave 15 to 24 MB, level from the fifth pass; with `RDB_IDLE_TRIM=0` the same passes reach 58 MB. Measured per memory mapping and in glibc's own accounting: the live heap stays under 2 MB, so there is no leak. Three allocator effects held the memory:
  - glibc raised its thresholds after each large free;
  - `malloc_trim` never trims a thread arena's free top;
  - transparent huge pages collapsed memory the pool had released back into resident 2 MiB pages.
- Each worker returns its own memory-pool pages when it goes idle. The allocator frees a thread's pages only on that thread, so the idle trim, which ran on another thread, released none of them.

### Speed

- A transaction that took many savepoints paid for each one again at every conflict check: 2,000 `SAVEPOINT` / `UPDATE` / `RELEASE` took 2.3 times as long as the same updates without savepoints. It is linear now, which MySQL and SQL Server blocks rely on, since each of their statements runs under a savepoint.

### Fixed

- Two inputs from the wire fuzzer ended a worker: a byte that starts no T-SQL token followed by a multi-byte character, and an unclosed quote ending in a multi-byte character in a statement that failed.

### Behaviour changes

- **The server turns transparent huge pages off for its own process.** `RDB_HUGE_PAGES=1` (or mimalloc's `MIMALLOC_ALLOW_THP`) keeps them.
- **glibc's thresholds are fixed** at 32 MiB for `mmap` and 4 MiB for trimming. `RDB_BOUND_ALLOCATOR=0`, or setting `MALLOC_MMAP_THRESHOLD_` or `MALLOC_TRIM_THRESHOLD_`, leaves glibc's own behaviour. Busy throughput measured the same.
- **The first statement after a quiet spell of about five seconds takes longer**, because the memory returned to the system faults back in: a 40,000-row range read went from 69 ms to 86 ms, a `GROUP BY` from 26 ms to 40 ms. Later statements run at full speed. `RDB_IDLE_TRIM=0` keeps the memory instead.
- **SQL Server table hints lock.** A read under `UPDLOCK` or `XLOCK` now waits for, and blocks, other writers of the rows it reads. Under `HOLDLOCK`, `REPEATABLEREAD` or `SERIALIZABLE` it blocks their writes. A hint on a query with aggregates, grouping, `DISTINCT` or a set operation is still ignored. `NOLOCK` and `ROWLOCK` are still ignored.
- **`DROP TABLE` reads its name as PostgreSQL does.** Words other than `CASCADE` or `RESTRICT` after the name, and an unquoted name that starts with a digit or holds a control byte or a symbol, are refused with `42601`. Quote such a name.
- The embedded server sets the same glibc thresholds and trims when idle, but leaves huge pages, and its host's runtime threads, alone.

## 1.2.2 (2026-12-08)

### Silent wrong answers fixed

- `INTERVAL '90' DAY`, with the field after the literal, took the field for a column name in a select list, so `d - INTERVAL '90' DAY` answered `d`.
- `sum()` and `avg()` over a vector column answered NULL.
- A nearest-neighbour search through an HNSW index with a selective `WHERE` could return no rows while other rows matched.
- Over the native protocol, a write's `RETURNING` rows went out as stored: a `NUMERIC` without its scale, a `jsonb` in the engine's binary form.
- Change data capture streamed a `numeric(10,2)` without its scale, so `1.50` arrived as `1.5`.
- pgjdbc read an array type as its element type.
- `CREATE TABLE "a b"` created a table named `a`.
- A gateway role granted every table got nothing on tables whose names contain a dot.
- psql's `\d <table>` listed none of the table's publications, and any join over `pg_publication_rel` answered no rows while publications existed. `pg_relation_is_publishable` answered false for every table.

### Data at risk fixed

- A data directory or storage location opened through another spelling of its path, such as a symbolic link, could take its own partitions for strays and delete them.
- Two backup catalogue uploads could land out of order and drop the newer one's snapshot or log bundle from the catalogue.
- On Windows, a key file rewritten by rename could be shipped as an append, and a restore would join the new bytes to the old.
- A backup could take a configuration file renamed during the copy for one folded into its main file and fail the snapshot's check (`db_storage.cfg.tmp`).

### New features

- **Indexes load at a restart, by default.** B-tree, hash, path and full-text GIN indexes are saved with the table's snapshot at a clean shutdown or checkpoint and loaded at the next open (`--index-storage snapshot`, now the default). After a crash the last snapshot is loaded and only the rows written since are indexed. A table with an HNSW, IVFFlat or disk-resident GIN index still rebuilds its indexes. On 10 million rows with 2 GB of memory, uniform reads by key after a restart went from 858 a second to 7,919 (PostgreSQL 18: 20,609 on the same machine). `/metrics` reports how each open got its indexes: `rdb_index_snapshot_loaded_total`, `_delta_total`, `_built_total` and the failure counters.
- **Durable change data capture.** Replication slots survive a restart and a crash unless created `TEMPORARY`, and a consumer that falls behind `--replication-slot-memory-mb` reads from a spool on disk. Debezium's PostgreSQL connector (Debezium Server 3.0.7) runs through its snapshot, streams, and resumes after a restart.
- **Vectors:** `halfvec` and `sparsevec`; `+`, `-` and `*` of vectors; `sum` and `avg` over a vector column; `--vector-index-quantize on` keeps an HNSW index's vectors at one byte an element.
- **Partitions:** `PARTITION BY RANGE` over several columns; an `UPDATE` of the key moves the row; `DROP INDEX` reaches every partition; `SHOW DECLARED PARTITIONS`.
- **Memory:** a budget per statement (`--statement-memory`, `SET statement_memory`, `ALTER ROLE … SET statement_memory`) that ends the statement with 53200. Past `--memory-limit` the guard first drops the query cache (`--memory-guard-drop-caches`), then ends the statement holding the most memory. `--query-cache-bytes` bounds the query cache.
- **Backup:** `AT TIME` restores to the last commit at or before the instant, even inside a log bundle archived later (`--wal-commit-time`, on by default). Incremental snapshots store large files as pieces reused by hash. The enterprise ledger's chain log and vault keys ship with the log and each snapshot.
- **SQL:** `INTERVAL` with a field, `date_add`, `date_subtract` and `date()`; `BETWEEN` with arithmetic bounds.

### Speed

- **Native protocol:** a non-superuser's `SELECT`, `INSERT`, `UPDATE` and `DELETE` run on the native path when its privileges allow; each used to take a detour that cost about three times a superuser's statement.
- A join `ON` in parentheses keeps its hash-join keys, and a `CROSS JOIN` waits for the inner joins that narrow it.

### Fixed

- A role's `statement_timeout`, `lock_timeout` and `statement_memory` apply to native connections; every native error carries its SQLSTATE.
- The enterprise binary's `--version` prints its real version.
- A join's `WHERE` takes a known function over constants (`pg_catalog.pg_relation_is_publishable('…')`) as a constant instead of refusing it.

### Clients

- **rdb_studio:** declared partitions, deferred keys, comments, vectors, change data capture slots and verification.
- **Rust and .NET admin APIs:** a logical slot made by `create_logical_slot` / `CreateLogicalSlotAsync` is durable on a 1.2.2 server.

### Behaviour changes

- **A restart loads indexes from the snapshot** written at the last clean shutdown or checkpoint. `--index-storage rebuild` keeps 1.2.1's rebuild at every open; 1.2.1 opening a 1.2.2 directory rebuilds.
- **While a database has a durable replication slot, each streamed commit is written to disk first** (on local NVMe a single-row commit went from about 2.5-3 ms to 5-6 ms). Create the slot `TEMPORARY` for 1.2.1's behaviour.
- With incremental snapshots on, a catalogue holding pieced files cannot be read by older builds.
- A native error's message ends with its SQLSTATE.
- A quoted table name holding a space or a parenthesis is refused with 0A000.
- The memory guard ends the statement holding the most memory (the oldest when none has charged any), no longer the longest-running one.

## 1.2.1 (2026-12-04)

### Silent wrong answers fixed

- A unique key could be written twice under concurrent load: if the transaction holding the key committed exactly while another statement checked for it, the check mistook its row for a crashed transaction's and let the second write through. Seen as two live rows on a partial unique index (`… WHERE deleted_at IS NULL`) after concurrent undeletes; any unique or primary key could be hit. In 1.2.0 and earlier.
- An `UPDATE` with a correlated subquery in its `SET` and an `EXISTS` in its `WHERE`, and an `UPDATE` or `DELETE` whose `WHERE` held a counted correlated subquery beside an `EXISTS`, wrote nothing and answered `UPDATE 0` / `DELETE 0`.
- `pg_constraint.conindid` of a foreign key did not name the parent's unique index, so pgjdbc's `getImportedKeys` returned no rows: Liquibase, Flyway and Hibernate saw no foreign keys. It now names the index, the primary key first.

### Statements that failed, now answered

- `coalesce(s, 'none') = $1`, `(dt::text) = $1` and `CASE … THEN 'a' … END = $1`, bound to a value that looks like a number, failed with "operator does not exist: text = integer".
- `(doc->>'k')::numeric < 1.5 AND (a < 0) IS NULL` (a cast JSON path beside a truth test) failed with "operator does not exist: text < numeric".

### Speed

- A paginator's count over a sorted query — `SELECT COUNT(*) FROM (SELECT … FROM t WHERE … ORDER BY …) AS sub`, as SeaORM's `paginate().num_items()`, Laravel and Rails send it — counts the inner `FROM` and `WHERE` directly. It copied every matching row, whole, into a temporary table and sorted it to count it: 1.3–1.5 s and about 160 MB for 9,738 rows of text and JSON, against 1.7 ms now, and enough memory to have the kernel end a 1.9 GB server.
- pgjdbc's foreign-key metadata (`getImportedKeys`, `getExportedKeys`, `getCrossReference`) joins on key columns instead of building cross products: about 350 ms per table and 2.8 s for exported keys before, and out of memory over a whole schema.
- Result rows are sent in 16 KB frames instead of one write each (3–4% fewer instructions for a 1,000-row query).
- The gateway release binaries are built with profile-guided optimisation, and the glibc Linux ones with BOLT, as the server already was: trained on the server's workload sent through the gateway to a one-shard cluster.

### Fixed

- **A shard that stops answering no longer locks its databases out at the gateway.** A statement held its turn under `database_max_in_flight` until its shard answered, and the gateway waited for ever, so a hung shard used up every turn and its databases refused everything, `select 1` included (53400), until something was restarted. A statement now waits at most `shard_statement_timeout_secs` (default 900, 0 for no limit): the gateway then cancels it on the shard, closes that session there, gives the turn back and answers `57014`.
- **A snapshot no longer fails on a disk-resident index's merge.** With indexes on disk or hybrid (`--index-residency`, a cloud server's low-memory mode), a snapshot or `BACKUP ROLLOVER` copied each index's working runs, which the index merges and deletes as it writes, and failed when one went before the copy reached it ("…idxr/…/0.run was listed for the snapshot and is gone"). Snapshots leave the working runs out, as the index's next open deletes them unread, and keep its sealed runs; they are smaller too. A sealed run replaced by the index's next seal during the copy is left out too ("…idxr/sealed/…36.run was listed for the snapshot and is gone"): a restored index rebuilds from its rows when its sealed run is missing.
- **The memory guard keeps a small server up.** It ended the longest-running statement, but memory still held by that statement's work, or freed but not handed back, stayed above the limit, and the kernel's out-of-memory killer ended the server a few seconds later (a 1.9 GB cloud shard, three times in a morning). It now ends every running statement at the next sample if memory keeps growing after an end, and hands freed memory back to the system while it is over half the limit. A subquery or CTE built into a relation is filled in 4 MB chunks, so it no longer holds every row as SQL text at once, and a cancel takes effect between chunks.
- A `vector` column read over the native protocol (the Rust and .NET clients, the embedded engine) arrived as its stored bytes under the text tag, which no client could read. It is now sent as the text pgvector prints (`[1,2.5,-3]`), which clients of every version read as text.
- A backup snapshot failed when a message broker segment file was removed while it was being copied (a broker reopening its partition after a restart); the snapshot now leaves the removed file out, as it does for a dropped table.
- The scheduled restore check (`--s3-verify-hours`) waited a full interval after every start, so a server restarted more often than that never ran it. Its last run and outcome are now kept in the backup manifest, and the schedule continues from them after a restart.

### New features

- **Serializable snapshot isolation:** `SERIALIZABLE` tracks read/write dependencies among serializable transactions and fails one with 40001 rather than let a write skew commit (see Behaviour changes). Reads are tracked by table, and by key for a single-table `column = constant` lookup, so it reports more false conflicts than PostgreSQL. See `docs/mvcc.md`.
- **Vector search** (feature `vector`): pgvector's `vector` / `vector(n)` as a column type of its own, stored packed; `<->`, `<=>`, `<#>`, `<+>` and their functions; exact k-nearest-neighbour search; and `CREATE INDEX … USING hnsw (col vector_…_ops)` (`ivfflat` builds the same graph), whose shape is saved beside the table and confirmed row by row at the next open (`--vector-index-cache`, on by default). See `docs/vector-search.md`.
- **Trigram indexes:** `CREATE INDEX … USING gin (col gin_trgm_ops)` serves `LIKE` / `ILIKE '%text%'`.
- **Range and list partitioning:** `PARTITION BY RANGE` / `LIST` with named partitions, `DEFAULT`, `ATTACH` / `DETACH PARTITION`. See `docs/declarative-partitioning.md`.
- **Logical replication / change data capture** (feature `logical_replication`): publications, in-memory replication slots, a `pgoutput` / `test_decoding` walsender and `pg_logical_slot_get_changes` / `_peek_changes`; `--replication-slot-memory-mb` (default 256) bounds a slow consumer. Slots do not survive a restart. See `docs/logical-replication.md`.
- **Deferred foreign keys:** `DEFERRABLE [INITIALLY DEFERRED]` keys and `SET CONSTRAINTS {ALL | names} {DEFERRED | IMMEDIATE}`; a deferred key is checked at `COMMIT`, which names the missing key.
- **SQL Server front end:** a batch ends on an error as SQL Server 2022's does, error by error (a compile error runs none of the batch; 208 stops it; 245/241/8114/2714 also roll back the client's transaction; the rest fail only their statement), with info message 3621 after key, NULL and truncation errors and SQL Server's wording for 2627, 547, 515, 2628 and 2714. `SET CONFIG mssql.batch_transaction = off` turns the batch savepoint off. A `##` table created inside `sp_executesql` outlives the call. The differences that remain are listed in `docs/mysql-and-sql-server.md`.
- `SET CONFIG query_stats.introspection = on` (off by default) records catalogue reads in `SHOW QUERIES` and `pg_stat_statements`, to diagnose what an application's installer asks.

### Clients

- **Rust client:** `Vector` (pgvector's `vector`) as a parameter, a result and a model field (`VECTOR` column); `Index::search(SearchIndex::Trigram | Hnsw(VectorOps) | IvfFlat(VectorOps))` for trigram and vector indexes (`IndexMethod` is unchanged; a model's `#[rdb(index)]` still takes B-tree, hash and GIN only); `Transaction::defer_constraints` / `immediate_constraints`; `Admin::verify_table`, `verify_database`, `verify_backup`; `Admin::create_publication`, `create_logical_slot`, `slot_changes` and their drops. `Isolation::Serializable` is documented as SSI.
- **Embedded:** `Builder::data_checksums`, `serializable(Serializable::Ssi | Snapshot)`, `vector_index_cache`, `logical_slot_memory`, `write_min_free` and `memory_limit` (the last two start a monitor for the life of the process).
- **.NET:** `RasterizedDbVector` (parameter and `GetFieldValue<RasterizedDbVector>`); `RasterizedDbIndexMethod.Trigram`, `Hnsw` and `IvfFlat` with `RasterizedDbVectorOps`; `RasterizedDbTransaction.DeferConstraints` / `ImmediateConstraints`; `Admin.VerifyTable/Database/Backup`, publications and logical slots, each with a synchronous twin. EF Core: a `RasterizedDbVector` property is a `vector` column, and `L2Distance`, `CosineDistance`, `MaxInnerProduct` and `L1Distance` translate to the server's distance functions, which an HNSW index serves.

### Behaviour changes

- **`SERIALIZABLE` can now fail with 40001 where 1.2.0 committed.** Releases up to 1.2.0 ran it as `REPEATABLE READ`. An application that asks for it must retry 40001, as on PostgreSQL. `--serializable snapshot` restores the old behaviour.
- **A foreign key violation (23503) carries the key in `DETAIL`**, as PostgreSQL sends it ("Key (cols)=(vals) is not present in table \"p\"."), with the referencing table in the table field; the message head no longer holds it. Code that parsed the message for the key reads `DETAIL` instead.
- **SQL Server front end:** an error now ends as much of a batch as SQL Server's does (above), where 1.2.0 failed only the statement and went on. `SET CONFIG mssql.batch_transaction = off` turns off the savepoint a writing batch runs in.
- **Cloud shards run with a 90% memory guard by default** (`--memory-limit 90%` from `docker/cloud/scripts/shard.sh`; `MEMORY_LIMIT_PCT=0` turns it off). Past 90% of the machine's memory the longest-running statement fails with 53200, where before the kernel's out-of-memory killer ended the server and every database on it. The machine-sized values (threads, arenas, open partitions, query cache entries, index residency and cache, key/value memory and eviction) can each be set on their own in `shard.env`.

## 1.2.0 (2026-12-02)

### Silent wrong answers fixed

- `FOR UPDATE SKIP LOCKED` inside a derived table did not skip the rows another transaction held.
- A scan that met another transaction's in-flight insert failed the statement; it now skips a row the snapshot cannot see, and fails with 40001 only for one it can.
- SQL Server front end: a value written to a `datetime` column (a literal too: `'… 52.138'`) was kept to the millisecond as written, where SQL Server keeps 1/300 s ticks (`.137`), and `smalldatetime` kept its seconds, where SQL Server rounds to the minute; `INFORMATION_SCHEMA` reported both as `datetime2`. Columns created from this release round as SQL Server does and are reported by their declared names. **An existing `datetime` or `smalldatetime` column keeps the old rounding**: the stored column does not record which of `datetime` and `datetime2(3)` it was declared as. Convert one with `ALTER TABLE t ALTER COLUMN c DATETIME [NULL]` (or `SMALLDATETIME`) over the SQL Server protocol, which also rounds the values already stored.
- An `UPDATE` of a row another transaction held with `SELECT … FOR [NO KEY] UPDATE` failed at once, and an application that retried later could lose the write (n8n's second scheduler). It now waits for the holder and re-evaluates the row, as PostgreSQL does (see Behaviour changes).

### Statements that failed, now answered

- n8n's outbox drain: `CURRENT_TIMESTAMP(3) - make_interval(secs => $1)` is folded, and its parameters are typed `float8` / `int4`. A constant `make_interval(…)` is folded anywhere in a predicate.
- `count`, `max` and `min` with no `FROM` (over the implicit single row); `count(*)::type` over a derived table is described as its cast type.
- `to_regproc` and `to_regprocedure` answer the name or `NULL`, and `SHOW wal_level` returns `replica` (Keycloak's checks).
- SQL Server front end: `COALESCE` / `ISNULL` of a `bit` beside a number, in any position and with a `NULL` argument or `CAST(NULL AS bit)`.
- A timestamp shifted before 4714 BC, or overflowing in a scanned `WHERE`, fails with 22008 "timestamp out of range" instead of giving year -32816 or 22003 "integer out of range".
- `GROUP BY c` over a case-insensitive column (a MySQL `_ci` collation, a SQL Server `nvarchar`) with an expression over `c` in the select list (`CASE c WHEN 'Admin' THEN 4 … END`, `UPPER(c)`) failed with 42803 "must appear in the GROUP BY clause". Grafana ignored the error and showed 0 admins and 0 editors on MySQL.
- `INSERT … ON CONFLICT … DO UPDATE … RETURNING (xmax = 0) AS inserted`, the usual way to tell an inserted row from an updated one (n8n's workflow statistics, Hasura, Prisma), failed: there is no `xmax` column. In an `INSERT`'s `RETURNING` it now reads 0 for a row the insert wrote and non-zero for one the conflict updated, in a data-modifying CTE too.
- SQL Server front end: a `FOREIGN KEY` referencing a primary key over an `nvarchar` (case-insensitive) column added by `ALTER TABLE` failed with 42830, and the form without a referenced column list with XX000; dropping such a primary key and adding it back failed with 42710. `sys.key_constraints` was always empty; it now lists primary keys and unique constraints. Keycloak's SQL Server migrations stopped at the first and at 1.3.0.
- `(a IS NULL) = (b IS NULL)`, a comparison of two conditions, failed in a `WHERE` and when `ALTER TABLE … ADD CONSTRAINT … CHECK` validated the rows already stored.
- Inside a transaction block, a table the block had dropped was still listed by `information_schema.tables` and `pg_class` (its drop runs at `COMMIT`). It is now gone from the block's own reads; other sessions still see it until the commit. `to_regclass` still finds it.
- A `JOIN` whose right side is itself a join (nested, or in parentheses), a `FROM` that starts with a parenthesised join, and the same inside a derived table (NPoco and Umbraco write these).
- A bare alias after an expression (`SELECT v > 0 applied`).

### Speed

- A table-name lookup that missed scanned every table, and three such misses ran on every statement (MySQL select lists among them).
- A new table file is synced with one directory `fsync` instead of three.
- Auto-compaction's wait for a checkpoint is bounded by `auto_compact.checkpoint_wait_ms` (default 250).

### New features

- `/metrics` keeps the warnings a profiled start prints (no backup, no replica, no TLS, trust logins) as `rdb_profile_advisory{gap=…}`. A lock wait logs who holds the lock; a retried write conflict is logged at debug level, not as an error.
- **Certified multi-primary replication** (`--raft-mode certified`, feature `replication_certified`, in the default list and dormant until asked): every node takes writes; a transaction overlapping one committed concurrently on another node fails with 40001 before its client hears it committed, and every node holds the same rows. See `docs/certified-replication.md`.
- **Strict replication** (`--replication-strict`, `REPLICATION SET strict on`, default off): a synchronous mode becomes a guarantee. A commit its peers miss within the ack timeout fails with 08007 instead of succeeding with a warning, and a node with too few peers streaming refuses writes (25006). `REPLICATION CHECK` now compares tables over 2 million rows, in primary-key slices.
- **Row checksums** (`--data-checksums on`, off by default): tables created from then on keep a CRC-32 of each row in `<table>_crc.db`. See `docs/data-checksums.md`.
- **Verification:** `rdb_verify_table('t')` and `rdb_verify_database()` read and decode every visible row and check every index; `VERIFY BACKUP` restores a snapshot into a scratch directory and verifies it; `--s3-verify-hours N` does that on a schedule.
- **Resource guards**, both off by default, on Linux and Windows: `--write-min-free SIZE` refuses writes (53100) while the disk has less free space, and reads continue; `--memory-limit SIZE|N%` ends the longest-running statement (53200) before the kernel's out-of-memory killer ends the server.
- **Operations endpoints** (`--ops-listen`, feature `ops_http`): `/livez`, `/readyz` and Prometheus `/metrics`. A panic is written to the log with its location and backtrace. `--statement-timeout-ms` sets a server-wide default `statement_timeout` (none by default; a session's own setting wins).
- **Profiles:** `--profile NAME[,NAME…]` (mission-critical, high-availability, throughput, analytics, hosted, development), `--mission-critical`, `--list-profiles [--json]` and `SHOW PROFILES`. A profile fills only settings nothing else gave. See `docs/profiles.md`.
- **Customer-held keys at rest** (feature `tde`): `CREATE DATABASE … ENCRYPTION KEY '…'` encrypts a database's directory with fscrypt under a key the customer holds; its backups are sealed. See `docs/customer-keys.md`.
- **SQL:** `UPDATE … FROM a JOIN b ON …` and `DELETE … USING`, also on a table with no key; `ALTER TABLE … ADD CONSTRAINT … {PRIMARY KEY | UNIQUE} USING INDEX i`; `ALTER COLUMN TYPE … USING` into `timestamptz`, `inet`, `json` and `jsonb`; `COMMENT ON TABLE | VIEW | COLUMN`; computed `::regclass` and `::regtype`, and `unnest` as a select item. Partial and expression indexes are listed in the catalogue, and pgjdbc's `getIndexInfo` answers their columns.
- **MySQL front end:** SQL-level `PREPARE` / `EXECUTE … USING` / `DEALLOCATE PREPARE`; `UPDATE a LEFT JOIN b ON … SET …`; `ALTER TABLE … DROP PRIMARY KEY`; `MODIFY` / `CHANGE` convert values between text and numbers; `SUBSTRING_INDEX`; a string column compared with a number compares as numbers.
- **SQL Server front end:** foreign keys in `sys.foreign_keys` and `sp_fkeys`; `sys.fn_helpcollations()`; `DATALENGTH` by the declared type; `COALESCE` of a `bit` keeps the number; `DROP COLUMN` of a `datetime2` column also drops its hidden seventh-digit companion.
- **Gateway:** a per-database cap on sessions (53300) and on statements in flight (53400 after a wait), so one database's burst cannot starve the others.

### Behaviour changes

- **A write meets a row lock by waiting.** An `UPDATE` of a row another transaction holds (`FOR UPDATE`, `FOR NO KEY UPDATE`) now waits for that transaction to end and re-evaluates the row, as in PostgreSQL. In 1.1.x it failed at once. With the default `lock_timeout` of 0 it waits without limit; set `lock_timeout` (it then fails with 55P03) or use `NOWAIT` / `SKIP LOCKED` where an application relied on the immediate failure. A deadlock between transactions is still detected (40P01). An application that waits for the blocked statement before it commits the holder (both on one thread) hangs, as it would on PostgreSQL; `lock_timeout` is the way out.

### Upgrade notes

- Every new setting above is off or dormant unless asked for: a 1.1.x configuration starts unchanged.
- **Rolling upgrades of a replicating cluster are untested.** Upgrade every node of a cluster together.
- **No downgrade after a customer-held key:** encrypting a database adds the `customer_keys_v1` fence to the data root, and an older build refuses to open it.

## 1.1.0 and 1.1.1 (2026-11-27, 2026-11-28)

### Silent wrong answers fixed

- SQL Server front end: rows written with their own identity values (`SET IDENTITY_INSERT`, EF Core seeding, SqlBulkCopy `KeepIdentity`) left the identity counter where it was, so the next generated id collided with a copied row. The counter now moves past the largest value written. SqlBulkCopy without `KeepIdentity` stored the source's ids; the identity column is now generated, as SQL Server does.
- `ALTER TABLE … ADD COLUMN … COMPRESSION zstd(…)` was accepted and ignored: the column stored its values uncompressed. A `DEFAULT` written before the clause also took it into its expression. Both now take effect, on an empty table and on one with rows.
- A derived table, a CTE, or the outer copy a correlated subquery reads, made from a case-insensitive column, compared that column's bytes: `SELECT (SELECT …) FROM t d WHERE d.slang = 'SEED0-SLANG'` dropped the row holding `'Seed0-Slang'`, with no error.

### Statements that failed, now answered

- Quoted table aliases, as EF Core (Npgsql), SeaORM and most ORMs write them (`"d"."id"`), failed in three places: a correlated `EXISTS` whose subquery joins two tables (`column "d0" does not exist`), an expression over a join on a column both tables have (`COALESCE("d"."c", 0)`: "neither a column nor a value"), and a correlated subquery in the select list (`missing FROM-clause entry for table "d"`).
- `x [NOT] LIKE|ILIKE ANY|SOME|ALL (array)` failed ("unexpected LPar", "function 'ANY' is not supported yet"), with the array bound as a parameter (a driver's `text[]`), written as `'{…}'` or `ARRAY[…]`. It now matches each pattern (`ANY` any of them, `ALL` every one), with empty and `NULL` arrays answered as in PostgreSQL. Patterns read from a column or a subquery are still unsupported.
- `ORDER BY "t"."c"` (a quoted, table-qualified column, as SeaORM writes it) over a join, on a column not in the select list, failed: the quotes were trimmed from the whole term, and on a column both joined tables have (`updated_at`, `id`) the quoted term was never matched to its table's column.
- At READ COMMITTED, three or more transactions updating one row failed with 40001 ("could not serialize access due to concurrent update") when the first held the row for more than 1.5 s: a waiter that lost the race after the holder committed gave up instead of waiting its turn. Every writer now waits and applies, as in PostgreSQL; REPEATABLE READ still refuses.
- A correlated subquery over an outer query that keeps no row failed with "Column '__lat_k1' not found" instead of returning no rows.
- `x LIKE p ESCAPE e` over an expression (`CAST(c AS text)`, `upper(c)`) was a syntax error.
- A correlated subquery reading two outer relations that an `INNER JOIN` keys together on one non-text column was refused.
- `UNION`, `INTERSECT` and `EXCEPT` over case-insensitive columns were refused; they now compare by key.
- A JSON path written as an array constructor, `data #>> ARRAY['0', 'k']` or `#> ARRAY[…]`, failed ("unexpected character '['" in a `WHERE`, "Column … not found" in a select list, and no columns described once a driver's parameter was in it). A path of constants is now read as the path literal `'{0,k}'`; an element that is a column or an expression is still unsupported.
- SQL-level `PREPARE p(text) AS … WHERE data -> $1 ->> 'k' = …` then `EXECUTE p('0')` failed ("is neither a column nor a value"): a string for a text parameter now goes in as written, not as `CAST('0' AS text)`.
- A statement with more than 32,767 bound parameters (a 1,000-row `INSERT … VALUES` of 39 columns) dropped its connection with nothing in the server's log; the client read "expected to read 5 bytes, got 0 bytes at EOF". Parse and Bind now read their counts unsigned, as PostgreSQL does, up to 65,535 parameters. A Parse or Bind the server cannot read is answered with FATAL 08P01 naming it, and logged, before the connection closes.
- `GROUP BY 1` over a join failed with "Column '1' not found in schema", and so did `GROUP BY k` naming an output column (`t.system_key AS k`). Both now group by that select-list item, a real column of the same name winning, as in PostgreSQL; a position past the select list fails with 42P10. On one table both already worked.

### Crashes fixed

- `DROP TABLE` of a SQL Server table whose name holds dots, and six other places that compared a keyword at the end of a name, panicked inside a multibyte character.
- A join over text ending in a multibyte character (`'…ЩЕ'`) panicked the statement's handler and closed the connection.
- Over the SQL Server protocol, a bound `SELECT` holding a correlated subquery with a `JOIN` was described as returning no rows, and SqlClient lost the connection when rows came.

### Speed

- A correlated subquery in the select list is computed only for the rows that pass an `EXISTS` filter on the same query, instead of for every row before it: a related-products query over 9,900 products, of which 2 matched, took 14.5 s.
- Every statement could stall for tens of seconds behind one slow disk sync: starting a transaction made the next block of transaction ids durable while holding the lock every new transaction needs, so one `fsync` on a busy disk froze reads and writes alike (seen on a production node as 31–47 s stalls with all waiting writes finishing in the same millisecond). The next block is now reserved early, half a block ahead and outside that lock; an id is still never handed out before its reservation is durable.
- SQL Server front end: a `SqlBulkCopy` or parameterised insert into a `datetime2(7)` column no longer evaluates an expression per row (20,000 rows: 36 s → 13 s), and a case-insensitive column's key is computed from its value instead of re-parsing an expression per row (long text in a bulk copy: about 45 s of 20,000 rows was spent there), and an `INFORMATION_SCHEMA` lookup naming one table builds only that table's rows (it took ~12 s on a database of ~100 tables, past EF Core's 30 s command timeout under load).
- A transaction block's `COMMIT` synced about 55 times per DDL statement in it. EF Core's `EnsureCreated` (92 tables, 128 indexes) committed in 30–75 s and now takes under a second.

### New features

- `percentile_cont`, `percentile_disc` and `mode() WITHIN GROUP (ORDER BY …)`, as PostgreSQL answers them (interpolated, discrete, most frequent; NULLs skipped; one sort key).
- A JSON path whose elements are columns or expressions (`data #>> ARRAY[slot, 'k']`), and `jsonb_extract_path[_text]` / `json_extract_path[_text]`; an element that reads as an integer indexes an array, as in PostgreSQL.
- SQL Server front end: tables, columns, constraints, indexes and databases show the names they were declared with, and catalogue lookups ignore case (SqlBulkCopy maps columns by exact name). Constraint violations read as SQL Server words them, numbered 547, 2627, and 2601 for a unique index (`--mssql-unique-index-error 2601|2627`). `TRY_CAST`/`TRY_CONVERT` return NULL where the conversion fails, through the engine's new `pg_input_is_valid(text, type)`. `EXEC sp_rdb_record_names @script = N'…'` records the declared names an EF Core script would make, for databases created before names were recorded.
- rdb_studio: compression. The column list tags compressed columns, the table pane summarises what compression asks and achieves (raw against stored bytes), the column dialogs take a compression method, and a table's row compression and `RECOMPRESS` are a button away.
- SQL Server front end: EF Core 10 runs unchanged, its Identity schema, migrations and `__EFMigrationsLock` included. Added: `CROSS/OUTER APPLY`, `TOP` in a derived table, a unique index filtered by `key IS NOT NULL`, `sp_getapplock`/`sp_releaseapplock`/`APPLOCK_TEST`, `sp_rename … 'INDEX'`, `ALTER DATABASE … SET SINGLE_USER`, and bracketed table names holding dots (`[dbo].[DenevCloud.ERP.Colors]`). Database names are matched without case, and a pooled connection's reset goes back to the login's database.
- Case-insensitive text columns (the engine's `rdb_ci` collation) group, deduplicate, join, sort in windows, and take `min`/`max`, foreign keys, `ALTER TABLE ADD COLUMN` and `ALTER COLUMN TYPE` by key.
- Opt-in zstd compression (`storage_compression`, a default feature): a column takes `COMPRESSION zstd(n)` and a table `WITH (row_compression = …)`, levels 1–22. Nothing is compressed unless asked, and fixed-width values stay raw. `ALTER TABLE … RECOMPRESS` and `VACUUM (FULL, RECOMPRESS)` rewrite rows and train dictionaries. The client's ORM takes `#[rdb(compression)]` and `#[rdb(row_compression)]`. See `docs/compression.md`.

### Behaviour changes

- **Over the SQL Server protocol, text columns are case-insensitive by default**, as under SQL Server's default `SQL_Latin1_General_CP1_CI_AS`: a `CREATE TABLE` or `ADD COLUMN` without a `COLLATE` gives a text column `rdb_ci`. `--mssql-collation bin` keeps the old byte comparison. Tables made over PostgreSQL, MySQL or the native protocol are unchanged.
- `tinyint` (the engine's unsigned byte) is sent over the SQL Server protocol as TDS `INTN(1)`, and its PostgreSQL row description gives a type modifier of 1, not -1.
- A `CREATE UNIQUE INDEX … WHERE …` over the SQL Server protocol ignored its filter and refused rows the filter leaves out; the filter is honoured now.
- **A native trust connection that names no role is no longer an administrator** (roles plan R0: `trust` authenticates as the named role, never as an administrator by itself). In a database with roles, a `Login::Trust` connection on a `--rdb-socket-auth trust` socket now runs as nobody: role statements (`CREATE`/`ALTER USER`…), the server's administration (`BACKUP`, `STORAGE`, `CREATE DATABASE`…) and every table another role owns are refused; it keeps the tables it created itself and whatever PUBLIC is granted. Before, it was a superuser. A database with no roles at all is unchanged.
- `STORAGE MOVE … TO 'kv:…'` said the table was no longer covered by backups. A backup copies it as of each snapshot, with no point-in-time replay, and the message now says so.

### Upgrade notes

- **A native client on a trust socket names its role:** `Client::connect_as_role(addr, options, "rasterized")` (rasterizeddb_client 1.1.0, with `options.login` left at `Login::Trust`) in place of `Client::connect`, with the role the application should run as; the server checks it exists and may log in, in the database the connection selects. Under plain `Login::Trust` an application keeps reading and writing the tables of a database opened by an earlier version (the first start gives each unowned table the bootstrap superuser as owner and grants PUBLIC every table privilege), but loses what needs a superuser or the table's owner: role statements, `CREATE DATABASE`, `ALTER`/`DROP TABLE` and `GRANT` on those tables (a migration's DDL, for one), and any table made since by another role.
- **No downgrade after a compressed value:** the first one adds `compressed_values_v1` to the directory's `incompat_features`, and an older build refuses to open that directory.

## 1.0.1 (2026-11-24: server, `rasterizeddb_core`, `rasterizeddb_client`) and `rasterizeddb_embedded` 1.1.0

### Silent wrong answers fixed

- **Replicated defaults diverged.** On a replicating node, a column whose `DEFAULT` is not deterministic
  (`gen_random_uuid()`, `uuidv7()`, `clock_timestamp()`, `random()`, and also `now()`) was evaluated again
  by every peer, so an `id uuid DEFAULT gen_random_uuid()` row had a different key on every node. The
  value is now written into the replicated `INSERT … VALUES` / `DEFAULT VALUES`, once per row. Where no
  single value can stand for it, the statement is refused (0A000) with what to write instead: an
  `INSERT … SELECT` that leaves such a column to a per-row default, `UPDATE … SET c = DEFAULT`, and
  `ALTER TABLE … ADD COLUMN … DEFAULT gen_random_uuid()` on a table that has rows (its backfill). An
  `ADD COLUMN … DEFAULT now()` backfills one instant on every node and keeps `now()` as the default; on an
  empty table, or with `IF NOT EXISTS` for a column that exists, `ADD COLUMN` runs as written.
  `uuidv7()` written in a statement is now folded like `gen_random_uuid()`. Only replicating nodes change.
- `SELECT -id AS id … ORDER BY id` (an output alias shadowing a column), and `ORDER BY 1`, sorted by the stored column, including under `LIMIT`, `DISTINCT` and window functions.
- Set operations mixing type families (`UNION` of `text` and `bigint`) answered with blank, lost, NULL or garbage values. They now fail with 42804, as in PostgreSQL.
- `id IN ((correlated scalar subquery), 3)` in a select list was true for every row.
- An uncorrelated `EXISTS (…)::int` in arithmetic was folded to a wrong value.
- `ARRAY(SELECT x FROM t ORDER BY 1)` ignored the `ORDER BY`.
- A `regtype` column sorted and compared by name rather than by OID.
- A second `CHECK` on one column was dropped and never enforced.
- Replication carried only the default database. Every database now replicates, `CREATE`/`DROP DATABASE` included.
- A copied, moved or mirrored data directory read and wrote the original directory's files, because `db_storage.cfg` names absolute paths. A copy with one storage location is now rewritten for its new path; any other copy is refused at open.
- Two processes, or two embedded engines, could open one data directory at once: the second replayed and truncated the first's live log. The directory is now locked (`rasterizeddb.lock`), and the refusal names the holder's pid.
- Client: a `NUMERIC` with more than 38 decimal places read as a wrong integer.
- `SHOW TABLES` and the table statistics named only the first column of a composite primary key.
- `SHOW REPLICATION STATUS` described `applied` as what a node received; it counts what peers applied of this node's own transactions, so a replica read `applied 0`. `duplicates` and `conflicts` were described the same way. The descriptions now say so; what a node received is the `applied through` line.

### Statements that failed, now answered

Each was met migrating an application onto 1.0.0.

- Over the extended protocol (every driver's prepared statements), a CTE whose body reads a derived table (`WITH r AS (SELECT … FROM (SELECT …) x) SELECT … FROM r`) was described with no columns and its rows sent anyway, so drivers failed on every row.
- `BEGIN; DROP TABLE child; DROP TABLE parent; COMMIT` was refused because of the child's foreign key, although the child's drop was pending in the same block.
- A correlated reference in an inner `JOIN … ON` inside `EXISTS` (`… JOIN m ON m.space_id = t.space_id`) failed with "missing FROM-clause entry".
- A window function in a query filtered by a correlated `EXISTS` that compares with `<` or `>` was refused.
- `make_interval(hours => t.h)` over a column was refused; it now computes per row, `NULL` in giving `NULL` out.
- A `DEFAULT` written as a parenthesised cast (`DEFAULT ('[]'::jsonb)`, `('{}'::text[])`), as ORMs and `pg_dump` write it, was refused.
- A select-list alias written without `AS` (`ROW_NUMBER() OVER (…) rn`) did not name a CTE's or derived table's column.
- A bound parameter cast to a multi-word type (`$1::timestamp with time zone`, `double precision`, `character varying`) took only the type's first word, and the rest joined the value.
- SQL-level `PREPARE … LIMIT $1` then `EXECUTE` failed with "Invalid LIMIT value 'CAST(8'".

### Crashes fixed

- A scheduled backup failed ("db_storage.cfg.tmp was listed for the snapshot and is gone") when it listed the directory while the server rewrote `db_storage.cfg`, `db_kv.cfg` or `db_kv_secrets.cfg`.
- A multibyte character (`Δ`, `😀`) next to a parenthesis or a keyword in a `WHERE` (`ΔANY(…)`, `Δ(b) > 5`) or a `JOIN LATERAL` (`t😀 AS l`) panicked the statement's handler.

### New features

- Composite foreign keys, including on and onto hash-partitioned tables.
- `DO $$ … $$` blocks.
- `DROP INDEX` drops an index made by `CREATE UNIQUE INDEX`. It used to be refused.
- A primary key can take any name, inline keys included.
- `pg_dump` 16, 17 and 18 dump a RasterizedDB database, including the rows of partitioned tables and composite foreign keys on them.
- Redis-compatible KV cache: replication between nodes, and TLS on the Redis port.
- Replication: `REPLICATION DISABLE` covers every database, and `SHOW REPLICATION STATUS` has a row per database.
- Partitioned tables:
  - the partition key is carried across join equalities, so fewer partitions are read;
  - the open-partition ceiling is a setting (`--partition-max-open`);
  - partitions and indexes are fast on key/value and S3 tables.
- `SET CONFIG` changes made while running are saved across a restart.
- Native protocol:
  - notices;
  - `SHOW` in autocommit;
  - a statement over `--rdb-request-timeout` is answered with 57014 and the connection survives.
- SQL:
  - `date + timetz`, `CREATE TABLE … AS VALUES`, `pg_get_viewdef`, `::regtype` over expressions, `generate_subscripts`;
  - `pg_index.indclass` and `indoption`;
  - aggregates over `jsonb`, `text` and `bool`;
  - `(x LIKE y)::text`;
  - a row that references itself in its own `INSERT`;
  - correlated subqueries in more places: `EXISTS` with non-`=` predicates, `IN`, row `IN`, `UPDATE … SET v = (…) RETURNING`, set operations, derived-table `UNION`.
- Speed:
  - `UPDATE … FROM` no longer syncs the log once per row;
  - a correlated subquery no longer scans its table once per outer row;
  - `FROM a, b WHERE a.x = b.y` is planned as a join, not a cross join.
- Packaging:
  - Docker images on Docker Hub (`milendenev/rasterizeddb`) and GHCR: Ubuntu 24.04, Ubuntu 26.04, Alpine, and a `rustfs` tag with RustFS for backups and S3 tables;
  - an Arch Linux package with a systemd service;
  - static musl builds for Linux x86-64 and ARM64.
- `rasterizeddb_embedded` 1.1.0:
  - every server setting is a `Builder` option: `config(key, value)` for every `SHOW CONFIG` key, typed methods, and `low_memory()`;
  - one engine per process;
  - the host keeps its own signal handlers.
- `rasterizeddb_client` 1.0.1:
  - no panic on hostile text (time zones, cursors, keys);
  - SCRAM refuses iteration counts above 1,000,000;
  - sends are safe to drop mid-flight;
  - notices.

### Behaviour changes

- Errors on partitioned tables carry PostgreSQL's codes: 42P16 where XX000 or 0A000 was answered. `pg_class.relkind` is `'p'`.
- A second primary key, under any name, fails with 42P16.
- These are refused with 0A000 and a message naming the cast to write:
  - set operations with a `date` column beside a `timestamp`;
  - a string constant in the first branch beside a typed later branch;
  - a `regtype` sort key in grouped, `DISTINCT` or set queries.
- An `UPDATE` matching no row no longer fails a `CHECK` its constant `SET` would break; it answers `UPDATE 0`.
- A row breaking several `CHECK`s reports the first by name, as PostgreSQL does.
- An unnamed `CHECK` is named as PostgreSQL names it: `<table>_<column>_check`, or `<table>_check` for a table-level one, which used to be `<table>_check1`. Tables created before keep their names.
- On a server started without `--node-id`, `SET CONFIG replication.<key>` and `REPLICATION SET` change the setting instead of failing with "replication needs a node id". Enabling replication and adding a peer still need an id.
- A throttled S3 write (429/503) is retried ten times, and can take about 25 seconds before it fails.

### Upgrade notes

- Tables replicated by 1.0.0 that use non-deterministic defaults may already differ between nodes
  (different UUIDs or timestamps for the same row). Compare them (`SELECT … ORDER BY` on each node) and
  re-copy the affected tables from one node.
- **Replicating clusters:** upgrade the receiving nodes first and the node taking writes last. Every node must run this release before any of these:
  - `CREATE UNIQUE INDEX`: its replicated text carries `AS INDEX`, which 1.0.0 cannot parse;
  - KV cache writes on a replicating node;
  - replicating a database other than the default one.

  A database that existed before replication was turned on still needs a base copy (a restore) on each node.
- **No downgrade after a composite foreign key:** the first one adds `composite_foreign_key_v1` to the directory's `incompat_features`, and 1.0.0 refuses to open that directory.
- **`CREATE UNIQUE INDEX` keys after a downgrade:** 1.0.0 reads them as unique constraints, so `DROP INDEX` on them is refused again.
- **`rasterizeddb_core`'s Rust API changed** and is not covered by semver: it is the server's internals. The server's flags, wire protocols and SQL are what is stable. Applications should use `rasterizeddb_embedded` or `rasterizeddb_client`, which follow semver.

## 1.0.0 (2026-11-23)

The first stable release:
- a SQL database server speaking the PostgreSQL, native (rastcp), MySQL / MariaDB, SQL Server (TDS) and Redis protocols;
- MVCC transactions and a write-ahead log;
- B-tree, hash, GIN and JSON path indexes, plus the SIMD filter index;
- hash partitioning;
- multi-primary replication;
- S3 backup and point-in-time recovery;
- database branches, storage pools and key/value storage;
- PostgreSQL import;
- the rdb_studio desktop console.

Executables for Linux and Windows (x86-64 and ARM64). Crates: `rasterizeddb_core`, `rasterizeddb_embedded`, `rasterizeddb_client`, `rastcp`.

## 0.1.0 (2025-09-08)

- Initial build: Includes creating table, creating rows, quering rows.

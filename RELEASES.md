# Releases

## 1.3.0 (2027-01-01)

This section says what is new since 1.2.10. **If you come from 1.2.9 or earlier, read the notes of [1.2.10](#1210-2026-12-26) as well** and do its steps before and after the update: they are not repeated here.

### Changed behaviour: check before you update

**Time zones, values and names**

- **A session's time zone takes effect.** A `TIMESTAMPTZ` written without an offset is read and shown in the zone of `SET TIME ZONE` or the one the client sends when it connects, as in PostgreSQL. Many drivers send the zone of their machine (the PostgreSQL JDBC driver does): to go on in UTC, have the client send `UTC` or write the offset.
- **A value or a `DEFAULT` of another type is refused** (`42804`): a boolean for a number, a written `0` or `1` for a boolean, `text` for an enum, an array of another element type. Write a cast, and change a default such as `int DEFAULT true` before you dump the table.
- **Digits in quotes are a date**: `'20240101'` is that day for a `date` or a `timestamp`, since 1.2.10. Drop and create again a `CHECK`, a generated column or a partial index with such a constant that an earlier version made.
- **A quoted name is exactly the column it spells**, and a name without quotes is lower case everywhere: `"A"` is no column of a table that has `a` (`42703`). A plain view that an earlier version made as `CREATE VIEW Mv` is named `"Mv"`, with its quotes.
- **`json` columns are refused in `GROUP BY`, `DISTINCT`, `ORDER BY` and `UNION`** (`42883`), as in PostgreSQL. Use `jsonb`, or cast: `GROUP BY js::jsonb`.
- **More is refused as in PostgreSQL**: a `UNION`, `INTERSECT` or `EXCEPT` of queries with different numbers of columns (`42601`), a number added to a timestamp, and `sum` or `avg` of dates, timestamps, UUIDs or bytes (`42883`). Look for such expressions in your views.
- **A statement with words that belong to no clause is refused** (`42601`), as in PostgreSQL: `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `DROP`, `ALTER`, `TRUNCATE`, commas with nothing beside them, a `WHERE` or `ON` without a condition, and a `/*` comment that is never closed. One name for two tables in the `FROM` of an `UPDATE` or the `USING` of a `DELETE` is `42712`. Test scripts that were never run on PostgreSQL.
- **A `WITH` that changes rows stands only at the top level of a statement** (`0A000`), as in PostgreSQL, and `COPY (…) TO STDOUT` takes only statements that return rows. A view that holds such a `WITH` is refused when it is read: write it as a function.
- **`SET standard_conforming_strings = off` is kept and reported.** While it is off, a backslash in a string without `E` is refused: write `E'…'`, or leave the setting on.
- **Results and parameters are described with PostgreSQL's types**: `oid`, `regclass` and `xid`, arrays (`int4[]`), scalar subqueries, and parameters sent without a type. A driver may hand your program another type than before, or ask it for a number or a date where it took text.
- **Columns without a name have PostgreSQL's names**: `count(*) OVER ()` is `count`, `EXISTS (…)` is `exists`, `id::float8` is `id`. A program that reads them by name needs the new one, or an `AS`.
- **Read the code of an error, not its text.** Messages follow PostgreSQL's wording and do not begin with the SQLSTATE; `DETAIL`, `HINT` and the names of the table and the constraint are fields of their own.
- **`character(n)` keeps its trailing blanks in every result**, and compares without them. `bit(n)` columns check their length, `inet::text` ends in `/32` for a single host, and the lengths in a function's parameters and results are ignored, all as in PostgreSQL.

**Constraints and tables**

- **`EXCLUDE` constraints are kept and checked** (`23P01`), with `=`, `<>`, `&&` and `-|-`. A table that was made with one by an earlier version must have it added again: `ALTER TABLE booking ADD CONSTRAINT no_overlap EXCLUDE USING gist (room WITH =, during WITH &&)` ([docs/postgres-compatibility.md](docs/postgres-compatibility.md#ddl)).
- **`DEFERRABLE` works for `UNIQUE` and `PRIMARY KEY`, and `NOT NULL a` as a constraint of the table is kept.** Declare such a key again in a table made by an earlier version, and run `ALTER COLUMN a SET NOT NULL` there.
- **`ALTER TABLE … DISABLE TRIGGER`, `COPY` with `FORCE_NULL` and `DROP INDEX a, b` are supported.** `ALTER TABLE … INHERIT` and a table constraint of an unknown kind are refused (`0A000`, `42601`).
- **`COPY` reads its data as PostgreSQL 18 does**, through a gateway too: in text format a line feed behind a backslash belongs to the value, and `\.` that is not alone on its line is refused (`22P04`). In CSV a line of `\.` is a value unless it is the last line, and without `ESCAPE` the escape is the quote: load a file that an earlier version wrote with a `QUOTE` of your own with `ESCAPE '"'`.
- **`NOT NULL` constraints have names and stand in `pg_constraint`**, as in PostgreSQL 18. A tool that lists constraints will show them.
- **A `DEFAULT` such as `nextval('s') + 100` is computed whole.** What followed the call was ignored, so rows got the sequence's number alone. Look for such defaults, and for the values they gave, before you update.
- **`CREATE INDEX` refuses words behind its columns that are none of its clauses** (`42601`), such as `DEFERRABLE`, and a PL/pgSQL function with a wrong cursor argument, option or `ALIAS` is refused when it is created. `SET check_function_bodies = off` keeps such a function.
- **A PL/pgSQL body with an empty statement (`;;`) or a wrong label behind `END`** is refused when it is created (`42601`), as in PostgreSQL. Functions that are stored already still run.
- **`CREATE FUNCTION` refuses what PostgreSQL refuses**: a type that does not exist, an option given twice, and a body whose last query gives other columns than are declared (`42P13`). Identity columns and column constraints are held to PostgreSQL's rules too, such as `NULL` beside `PRIMARY KEY`. Try your migrations on a copy first.
- **A partition takes only rows inside its bound**, also when it is written by its own name (`23514`). `ATTACH PARTITION` needs the parent's `NOT NULL` and `CHECK` constraints on the table (`42804`), so add them first.
- **What others depend on is kept**: dropping a column that a view reads, a function that a table or a view calls, a collation of a column or a partition that a foreign key points into is refused. `CASCADE` takes along what depends on a column, a function or a collation.
- **A `CREATE TABLE` whose `DEFAULT` calls a function that reads a table the role may not read is refused** (`42501`). A view over such tables can be created, as in PostgreSQL: it is refused when it is read.

**Statements and transactions**

- **All parts of a `WITH` read what was there when the statement began**, as in PostgreSQL. Hand rows from one part to the next with `RETURNING` ([docs/postgres-compatibility.md](docs/postgres-compatibility.md#writes-in-a-with)).
- **`INSERT … ON CONFLICT` under `REPEATABLE READ` or `SERIALIZABLE` fails with `40001`** where it meets a row that its snapshot does not show, as in PostgreSQL, with `DO NOTHING` too. Run the transaction again.
- **An `UPDATE … FROM` or `DELETE … USING` outside a transaction waits for a row that another session holds**, as other writes do. Set a `lock_timeout` where it should not.
- **`AFTER … FOR EACH ROW` triggers and foreign key actions run once all rows of the statement are written**, and the actions fire the triggers of the tables they write. Check triggers that count or log; `RESTRICT` answers `23001`.
- **`SET` of a parameter that does not exist is refused** (`42704`), and so is one that only the server's start sets (`55P02`). Look at start scripts and connection strings; names with a dot, such as `myapp.x`, work as before.
- **`CREATE`, `DROP` and `REINDEX … CONCURRENTLY` are refused in a transaction block** (`25001`), and in a request of several statements. Run each on its own, or leave the word out.
- **An `ON` names only the tables of its own join** (`42P01`): instead of `FROM a, b JOIN c ON c.x = a.x` write `FROM a CROSS JOIN b JOIN c ON …`. A column that two joined tables have needs its table's name, after a `USING` too (`42702`).
- **Changes of policies, views and triggers wait for the statements that use the table.** Set a `lock_timeout` in migrations; one that ends with `55P03` can be run again.
- **`FOR UPDATE` on a row table without a key locks the whole table**, and is refused there with `SKIP LOCKED` or under `REPEATABLE READ` (`0A000`). Give a table that serves as a queue a primary key.
- **`nextval` waits for a transaction that has changed its sequence** with `ALTER SEQUENCE` or `TRUNCATE … RESTART IDENTITY` until it ends, as in PostgreSQL. Keep such transactions short.
- **Some statements ask for a privilege** (`42501`): a foreign key for `REFERENCES` on the table it names, `LOCK TABLE` for one that fits its mode, `MERGE` for all that its clauses do. Roles that run migrations may need a `GRANT` first.
- **A role needs `SELECT` on the columns that its `UPDATE`, `DELETE` or `INSERT … ON CONFLICT DO UPDATE` reads**, in `WHERE`, `SET` or `RETURNING`, and `UPDATE` for `ON CONFLICT DO UPDATE`, as in PostgreSQL. An `INSERT … RETURNING` reads the columns it returns, and `ON CONFLICT (id) DO NOTHING` those it names. Grant them to roles that only write, also behind an ORM that adds `RETURNING`.
- **A `COPY … FROM` needs `INSERT` on the table also when no rows are sent** (`42501`), and a query in parentheses is no type of a `CREATE DOMAIN` (`42601`).
- **A `WITH` holds queries, `INSERT`, `UPDATE`, `DELETE` and `MERGE` only** (`42601`). Run other statements on their own.
- **`COMMIT PREPARED` and `ROLLBACK PREPARED` are for the role that prepared the transaction or a superuser** (`42501`), as in PostgreSQL. A transaction prepared before the upgrade is ended by a superuser.
- **`PREPARE TRANSACTION` refuses a transaction that changed the schema** (`0A000`): a `ROLLBACK PREPARED` could not take a new or a renamed table back. Run schema changes in a transaction of their own.
- **A table, view or function whose name holds a tab, a line break or a no-break space is refused** (`0A000`). Columns and aliases may have such names.
- **A no-break space or another space outside ASCII between the words of a statement is a syntax error** (`42601`) for roles that are not superusers.
- **Over the MySQL protocol, an account without `SELECT` on the `AUTO_INCREMENT` column gets no insert id from `ON DUPLICATE KEY UPDATE` or `REPLACE`.** Grant `SELECT` on that column where a program reads the id.
- **Text from `unnest` of an array keeps the blanks at its ends.** `unnest($1::text[])`, which many programs load rows with, took tabs, line breaks and no-break spaces off the ends of a value, and a value of such blanks alone became NULL. Rows that were loaded so before have the shorter text; load them again where that matters. Spaces were kept.
- **An enum column sorts and compares by its declared order in joins, subqueries and views too**, where the spelling of its labels counted before. `ORDER BY`, `min`, `max` and `<` over such queries may answer otherwise.
- **A view reads its tables under the row-level security policies of its owner**, as in PostgreSQL. Check views over such tables, and use `ALTER VIEW v SET (security_invoker = true)` where the reader's policies should hold.
- **On a replicated shard, `08007` says that the outcome of a commit is not known.** A program that repeats a transaction on `40001` must look for its rows first when it gets `08007`.
- **A recursive `WITH` stops at SQL Server's and MySQL's limits** over their protocols: after 100 levels with error 530, or after `OPTION (MAXRECURSION n)` (0 is no limit), and after `cte_max_recursion_depth` iterations (1000) with error 3636. Name a limit where a query needs more. Every recursion ends past 10,000 levels.
- **SQL Server: a write that names another database is refused**, whether it writes or reads that database's table: `UPDATE other.dbo.t`, `INSERT INTO t SELECT … FROM other.dbo.t`, `DROP TABLE other.dbo.t` (40000; 208 where there is no such database, 7202 for another server). Such names were taken for the session's own tables. Send `USE other` first, and look for old database names in scripts.
- **MySQL: a `DELETE` of joined tables names its target as the `FROM` or `USING` list does** (1109), as in MySQL: `DELETE z FROM a z JOIN b …`, not `DELETE a FROM a z JOIN b …`, and `DELETE FROM a USING a JOIN b …`, not `DELETE FROM a USING b …`.
- **Options that had no effect are refused over the SQL Server and MySQL protocols**: `SET` of a name that is no option (195), `CONCAT_NULL_YIELDS_NULL OFF`, another `DATEFIRST` or `LANGUAGE` (40000), `OPTION (…)` in a view (156), and `DEFERRABLE` on a key or an index (102, 1064). Look at connection strings and start scripts.
- **The calls of a replication slot are read whole**: an option `pg_logical_slot_get_changes` does not know is an error, `upto_nchanges` of 0 is no limit, and `pg_create_logical_replication_slot` and `pg_drop_replication_slot` stand alone in their statement, with constant arguments.
- **Logical replication sends some values differently**: `character(n)` with its trailing blanks and `timestamptz` in UTC. A consumer that stored such keys from an earlier version compares them as `character(n)` or cuts the blanks.

**Settings and tools**

- **An export that drains a table does not replace a file** (Rust, C# and JavaScript clients). Give each file a new name, or set `replace`.
- **`statement_memory` counts more**: what joins hold, the rows of large writes and of `COPY TO`. If you set this limit, look at it again; past it a statement ends with `53200`.
- **`BROKER PUBLISH` and `BROKER SEND` in a transaction send at its commit**, and not at all without one. `SET broker.publish_in_transaction = 'immediate'` sends at the statement.
- **Settling tables (preview) on nodes that replicate need `SET CONFIG analytics.settle_here = on`, on one node.** Rows settle there only; a Raft group needs no setting ([docs/settling-tables.md](docs/settling-tables.md)).
- **systemd units of your own need `OOMPolicy=continue` if you use JavaScript functions**, and an application that embeds the server must call `rasterizeddb_embedded::js_worker()` first in `main`. The units we ship have it.

### Servers shared by several customers

- **`ALTER TENANT … SET LIMITS` changes only the limits it names.** To take one away write `storage = default`, or `null` in the gateway's `PATCH`; update the shards before you use it through a gateway.

### New SQL

- **`to_char` of a number takes PostgreSQL's templates**, `RANGE` frames take intervals and fractions (`RANGE BETWEEN INTERVAL '7 days' PRECEDING AND CURRENT ROW`), windows work without a `FROM`, a recursive `WITH` takes `SEARCH` and `CYCLE`, a query in `FROM` needs no name, and `pg_blocking_pids` tells who a session waits for.
- **Views can be written**: `INSERT`, `UPDATE`, `DELETE` and `MERGE` on a view of one table, with `WITH CHECK OPTION`, defaults of its own, and `INSTEAD OF` triggers for any other view. `security_barrier` and `security_invoker` are supported.
- **Temporary and recursive views**: `CREATE TEMP VIEW` makes a view for its session, as does a `CREATE VIEW` over a temporary table. `CREATE RECURSIVE VIEW` works too. So do `CREATE TEMP SEQUENCE`, and `GRANT`, policies and triggers on temporary tables.
- **SQL cursors**: `DECLARE`, `FETCH` and `MOVE` in every direction, `WITH HOLD`, and `UPDATE` or `DELETE … WHERE CURRENT OF`. `pg_dump --inserts` works through them ([docs/postgres-compatibility.md](docs/postgres-compatibility.md#cursors)).
- **`RETURNING old.x, new.x`** gives a row as it was and as it is, also from `MERGE`. `MERGE` works on tables without a key, into views, in a `WITH` and with a join as its source.
- **`RETURNING` takes subqueries**, in every kind of write. They read the tables as they were when the statement began, also where triggers, policies or `INSTEAD OF` triggers take part.
- **`CHECK` and `FOREIGN KEY` constraints may be `NOT ENFORCED`**, as in PostgreSQL 18: they are listed and dumped, and no row is held to them. `EXCLUDE` constraints may be `DEFERRABLE`.
- **`ON CONFLICT` takes the expressions of a unique index**, such as `(lower(email))`, and works on tables with triggers and with row-level security. `UNIQUE NULLS NOT DISTINCT` is supported.
- **Rows are values**: `ROW(a, b)` and `SELECT t FROM t` can be selected, compared and grouped, and `row_to_json(t)`, `to_jsonb(t)` and `json_agg(t)` take whole rows.
- **Correlated subqueries work in many more places**, with `GROUP BY`, `LIMIT`, window functions, `UNION`, and as `(a, b) = (SELECT …)` in a `SET`. Set-returning functions work in the select list and with `WITH ORDINALITY`.
- **`FETCH FIRST n ROWS WITH TIES`** works over `*`, expressions, `GROUP BY`, `DISTINCT`, `DISTINCT ON` and `UNION`, and with `FOR UPDATE`. A row may be compared with the one a subquery gives, `(a, b) = (SELECT x, y …)` or `(max(a), 1) > (SELECT * …)`, `GROUP BY ()` is one group, any function of one value may stand in a `FROM`, and `pg_prepared_statements` lists the session's statements.
- **Joins take more**: `USING (id) AS u`, `RIGHT` and `FULL JOIN LATERAL`, a column list over a `*` of several tables. `pg_sleep` works in the select list of a query over rows and waits for each of them.
- **Assign to elements**: `UPDATE t SET js['k'][0] = …, a[2] = …`. Arrays may start at any index and have slices in every dimension.
- **`LIKE`, `ILIKE` and regular expressions work with `ANY` and `ALL`** over array columns, computed arrays and subqueries.
- **Dates take `infinity`, `'today'`, zone names and `AM`/`PM`.** `date_trunc` takes a time zone, and `AT LOCAL` works.
- **`CREATE COLLATION` gives the case-insensitive collations names of your own**, and `COLLATE` works in conditions, sorting, grouping, joins and views ([docs/collations.md](docs/collations.md)).
- **Columns may be `oid`, `name`, `regclass`, `regtype`, `regproc`, `regprocedure`, `regrole` or `regnamespace`.** The `reg` types show the object's name and follow its rename. Arrays may be of `oid` and `name`.
- **`ALTER TABLE` does more**: `ADD COLUMN` of `SERIAL` and identity columns, the options of an identity column (`INCREMENT`, `START`, `CYCLE` and the rest), `REPLICA IDENTITY` in all its forms, `SET EXPRESSION` and `DROP EXPRESSION`, and `NOT VALID` with `VALIDATE CONSTRAINT`. Several changes in one statement are applied whole or not at all.
- **A `DEFAULT`, a `CHECK` and a generated column call their function as it is now.** It may read tables. Declare one from an earlier version that calls a `LANGUAGE sql` function again, so that it follows the function.
- **`pg_prepared_xacts` lists the prepared transactions** of the database it is read in.
- **`pg_cancel_backend(pid)` and `pg_terminate_backend(pid)`** end another session's statement or the session ([docs/postgres-compatibility.md](docs/postgres-compatibility.md)).
- **`EXPLAIN EXECUTE`, `tableoid`, `GROUPING SETS` over more types, `DISTINCT ON` of expressions and `pg_locks` with table locks** are supported, and names in quotes may hold any punctuation. asyncpg, SQLAlchemy, psycopg, Hasura and PostgREST are served in more of the forms they send.
- **`pg_dump` keeps more**: privileges, also those of columns and the default ones, `INCLUDE` columns, `COLLATE "C"`, and `COST`, `ROWS` and `PARALLEL` of functions. Defaults are shown with their type, as PostgreSQL prints them.

### Functions and triggers

- **PL/pgSQL has cursors, labels, every form of `RAISE`, `ASSERT`, `GET DIAGNOSTICS`, `%TYPE` and `%ROWTYPE`**, `RETURN NEXT` and `RETURN QUERY`, and settings, locks and `ANALYZE` in a body. An error in a body names the function, the line and the statement (`CONTEXT`).
- **Functions take what PostgreSQL's take**, in `LANGUAGE sql` and PL/pgSQL: parameters with a `DEFAULT`, calls by name (`f(a => 1)`), `OUT`, `INOUT` and `VARIADIC` parameters. `CREATE OR REPLACE` refuses a renamed parameter or a default taken away (42P13), as PostgreSQL does. An older server reads such a function's row, but does not run it.
- **Functions may have the same name with other parameter types**, and take and return `anyelement`, `anyarray` and `anycompatible`. They are chosen, dropped and granted by their signature, and what a view, a policy, a trigger's `WHEN`, an index or a table keeps goes on calling the function it was made with. An older server refuses to run such functions.
- **Notices of a function reach the client from every run**, also where it is called for each row. A function that raises them is run for each different set of arguments, which is slower than before; take a `RAISE NOTICE` for debugging out of functions that are called for many rows.
- **A `LANGUAGE sql` function that returns one value gives the first row of its query**, and `BEGIN ATOMIC` bodies work in scripts. `CREATE FUNCTION pg_temp.f()` makes a function for the session alone.
- **A quoted parameter is not taken for a column in another case** in a `LANGUAGE sql` function or procedure: with a parameter `"ID"`, `WHERE id = "ID"` compared the column `id` with itself, so a query read, and an `UPDATE` or a `DELETE` wrote, every row.
- **A generated column is computed from the value that its row holds**, rounded and typed as the column is.
- **An `INSERT … SELECT` without a `FROM` stores what its items give**, also where the first of them begins with a call such as `now()` or `gen_random_uuid()` and goes on with an operator or a cast.
- **A `DO` block or a function that fails, or that a timeout or a cancel request ends, leaves nothing behind**, also outside a transaction. What it had written before the error was kept.
- **A table dropped in a `DO` block or a function comes back** when the transaction around it is rolled back.
- **A function with loops, writes, exception handlers or a call of itself takes columns as arguments.** One that writes is run once for each row, in their order, where its call is a whole item of the select list. One that does not write is run wherever a call stands, once for each different set of arguments, however many there are. A `LANGUAGE sql` function may call itself. Calls nest at most 400 deep (54001). What stays refused is in `docs/postgres-compatibility.md`.
- **Procedures have `OUT` and `INOUT` parameters**, and `CALL` takes named arguments, from a client and from PL/pgSQL. A `LANGUAGE sql` body may be several statements, and DDL.
- **A `VOLATILE` function in a `SET` or in the list of an `INSERT … SELECT` sees the rows that the statement has written before**, and one that writes may be called in `SET` and `RETURNING`: it runs once for each row.
- **`CREATE FUNCTION … SET name TO value`** holds a setting for the call, as does `ALTER FUNCTION … SET`. `pg_dump` keeps it.
- **Triggers can read the rows of their statement** with `REFERENCING OLD TABLE AS o NEW TABLE AS n`, and tables without a key take row triggers.
- **Declare a function `STABLE` or `IMMUTABLE` where it is.** A subquery that calls a `VOLATILE` one is run for each row, also where rows are alike and beside joins, as in PostgreSQL, which can be much slower.
- **JavaScript functions (preview) run in worker processes** beside the server. `js.workers` sets how many there may be ([docs/javascript-functions.md](docs/javascript-functions.md#worker-processes)).

### Faster, with less memory

- **A large result is sent while it is read**, over the PostgreSQL, MySQL and SQL Server protocols, so the first rows come sooner. An error may follow rows already sent, as in PostgreSQL; `RDB_RESULT_STREAMING=0` turns it off ([docs/postgres-compatibility.md](docs/postgres-compatibility.md#large-results-are-sent-while-they-are-read)).
- **A large `COPY … FROM STDIN` into a table without triggers, foreign keys, policies or generated columns is loaded on every core.** `RDB_COPY_LANE=0` turns it off.
- **A large `INSERT … SELECT` or `CREATE TABLE … AS` into such a table stores its rows many at a time** too (`RDB_INSERT_LANE=0` turns it off), and a large `UPDATE` or `DELETE` writes its rows many at a time (`RDB_WRITE_RUNS=0`).
- **The rows of `INSERT … SELECT` and of an `INSERT` of many rows are also stored together** in partitioned tables, beside foreign keys and generated columns, and with `RETURNING` or `ON CONFLICT DO NOTHING`. `UPDATE … FROM` and `MERGE` write their rows in batches.
- **Correlated subqueries that look rows up by a key ask for many at once**, also by text and by keys of several columns.
- **`k = ANY (ARRAY[5, 7])` and `k <> ALL (ARRAY[5, 7])`** over a whole-number or text column are read as `k IN (5, 7)` and `NOT IN`, by the key or an index, also in an `EXECUTE` with an array parameter.
- **`ORDER BY … LIMIT` over a join or a `UNION` keeps only the rows that can be on the page**, and a subquery runs only for the rows the statement keeps.
- **`CREATE TABLE … AS` and `CREATE MATERIALIZED VIEW` over a partitioned table read only the partitions and rows they ask for.** They read the whole table into memory before, which could end a server on a large one.
- **Large results wait in temporary files, not in memory**: those of cursors, those read in pages (JDBC's `setFetchSize`), and the rows of most large `INSERT … SELECT` and `CREATE TABLE AS`.
- **A table needs about a third of the open files**, and the files of idle tables are closed when there are too many. The limit is `SET CONFIG storage.max_open_files` ([docs/open-files.md](docs/open-files.md)).
- **Clean-up after a large `DELETE` or `TRUNCATE` no longer holds up readers for minutes** where an index has many rows for each of its values: rows leave an index in batches, not one at a time.

### Columnar tables (preview)

The guides are [docs/columnar-tables.md](docs/columnar-tables.md), [docs/settling-tables.md](docs/settling-tables.md) and [docs/crdb-files.md](docs/crdb-files.md).

- **Column-only tables take `UPDATE`, `DELETE`, `MERGE` and `FOR UPDATE` as row tables do**, with triggers, `RETURNING` and row-level security. `VACUUM FULL` gives back the space of deleted rows at once.
- **They have primary keys, unique constraints and foreign keys**, and `ON CONFLICT` works with them. A lookup by the whole key reads only the row groups that may hold it.
- **They take most of `ALTER TABLE`**: columns with defaults, generated and identity columns, new types, `DROP COLUMN` and `ADD CHECK`. Some of these write the table again and need free disk space for a second copy.
- **More queries**: `time`, `interval`, arrays, `JSONB` and ranges in conditions, joins without an equality, and `SERIALIZABLE` transactions. What the column engine does not compute is read row group by row group, at any size.
- **Analytics tables take a `bigint` as their time column** (`time_unit`), and continuous views `count`, `sum` and `avg` of `DISTINCT` values. Settling tables can be altered, `SETTLE TABLE` works in a transaction and is undone by `ROLLBACK`, and `UNSETTLE TABLE name WHERE (condition)` takes settled rows back so that they can be changed.
- **`.crdb` files**: `COPY … (FORMAT crdb)` takes a column list and the options of `EXPORT CRDB` and `IMPORT CRDB`. An import is held to constraints, triggers and partition bounds.
- **Large queries use temporary files** (`RDB_COLUMNAR_TEMP_BYTES`), and one that holds far more than its share of memory is refused with `53200`.

### Partitioned tables and ids

- **A foreign key may reference a partitioned table, and keys may be `numeric`, `double precision`, `time` or `bytea`.** A generated column (`42P17`) or a case-insensitive one (`0A000`) cannot be a key.
- **`SERIAL` and identity columns are numbered from one sequence for all partitions.** Partitions of an earlier version join it with the next partition you create ([docs/declarative-partitioning.md](docs/declarative-partitioning.md#ids-across-partitions)).
- **`RESTART` of a `SERIAL` or identity column is undone by `ROLLBACK`**, also on partitioned tables. The counter stayed where the restart had put it, and the next ids could be those of rows. Other sessions that need an id wait for the transaction (`lock_timeout`). `PREPARE TRANSACTION` refuses such a transaction (`0A000`).
- **The ids a transaction takes of a sequence are on disk before it commits.** A crash right after an `INSERT` of many rows could give some of them again.

### Replication, shards and the gateway

- **A whole cluster is backed up and restored at one point** with `rdb-shard backup --mark NAME` and `rdb-shard restore --mark NAME` ([docs/s3-backup.md](docs/s3-backup.md#81-marks)). A mark goes with the last snapshot it can be restored from (`--s3-retain-snapshots`).
- **A shard that runs a Raft group, of one member or more, can be split by cloning it**: `rdb-shard split --clone` stops writes of the moved half for a few seconds, whatever its size. Every member must run 1.3.0.
- **Schema changes, `TRUNCATE` and `VACUUM` work on tables spread over shards**, sent to each shard by `rdb-shard ddl`. Through a gateway each needs a route key and runs on that shard alone, and so does one inside a `DO` block, a function or a request of several statements (`RDB02` without it). A database that only the home shard has needs no route key.
- **Transactions over several shards have one commit timestamp**, and `SET rdb.consistent_fanout = hlc` reads all shards at one timestamp without holding up commits. In a shard with a Raft group, start every member with `--commit-timestamps on` for this, once all of them run 1.3.0: an older member stops at the first such commit. The leader of a replicated shard answers reads under a lease; use `--raft-reads quorum` on machines whose clock may stop.
- **The gateway checks each statement against the shard's schema** and routes it again after a change. New settings limit logins and memory; where many clients come through one address, look at `max_logins_per_address` ([docs/gateway.md](docs/gateway.md)).
- **Changes in what a gateway answers**: after a restart of its shard, a session that had a temporary table, a session advisory lock or a `WITH HOLD` cursor is ended with `57P01`; `session_state_lost = keep` lets it go on without them, as before.
- **Transactions of any size can be committed beside a durable replication slot.** Creating a slot waits for the transactions that have written, and a consumer that stops reading is disconnected after 60 seconds.
- **`pg_logical_slot_get_changes` and `pg_logical_slot_peek_changes` work in any `FROM`**, with `WHERE`, `LIMIT`, joins and `INSERT … SELECT`, and `upto_lsn` is honoured. The changes are consumed once the statement has succeeded ([docs/logical-replication.md](docs/logical-replication.md)).
- **Nodes that replicate send the numbers of `SERIAL` and identity columns and of `nextval` with the row.** An `UPDATE` that calls `nextval` or `setval` is refused there unless it names one row by its primary key.
- **While a peer runs an older version, `UPDATE`, `INSERT … ON CONFLICT` and most forms of `ALTER TABLE` are refused for column-only tables**, and so are keys and `REPLICA IDENTITY` until every peer has said that it runs 1.3.0.
- **Logical replication sends `regclass`, `regtype` and the other `reg` types as the object's name**, as a `SELECT` shows them.
- **The next leader of a Raft group goes on after every id that was given out**, also by `nextval`, by `setval` and in a prepared transaction. A statement whose id cannot be recorded with the group fails with `57P03`: run it again. This holds once every member runs 1.3.0.
- **An `ALTER TABLE` that gives way to another member's write keeps its table until it is undone** (certified groups). That member could stop with "this shard replica halted", or miss the row the other member had written.
- **An `ALTER TABLE` of a column-only table no longer stops the server** when the table's row files are compacted in the background at that moment (SIGBUS, rare).
- **`ALTER TABLE … OWNER TO` no longer copies the rows** of a partitioned table, or of any table in a transaction.
- **`pg_get_serial_sequence` inside a quoted text stays as written.** It was replaced there, and another session's statement with it could make `pg_stat_activity` unreadable from another database (`42P01`).
- **`psql` 16 and 17 show foreign keys** in `\d`.
- **On Windows, a ledger whose last entry was cut off by a crash opens and takes new entries.**
- **On Windows, a statement over MySQL or SQL Server's protocol ends when its client goes away**, as it does elsewhere. It ran on until it was finished.
- **On Windows, a JavaScript function's local time is UTC**, as it is elsewhere. It was the machine's own.

### Backups and updates

- **Backups on S3 can be sealed and copied to a second bucket**: `--s3-encryption-key` and `--s3-copy-bucket`. A sealed backup cannot be restored without its key, so keep the key away from the server ([docs/s3-backup.md](docs/s3-backup.md)). Tables on S3 can be held to one writer (`LEASE_SECS`) and have a cache on local disk ([docs/kv-storage.md](docs/kv-storage.md)).
- **From 1.3.0 on, a single server updates without refusing a connection**: on `SIGUSR2` it hands its sockets to the new version. The running server must already be 1.3.0, so this update is a restart ([docs/zero-downtime.md](docs/zero-downtime.md)). A gateway that hands over keeps the sessions it has for up to an hour (`handover_linger_secs`; 0 drains at once), and `POST /v1/handover/drain` ends them earlier.

### Studio, search and other clients

- **Studio has pages for analytics, sessions, functions and search**, and a new query screen with tabs, completion and plans. It asks before a `DROP`, a `TRUNCATE` or an `UPDATE` without `WHERE`.
- **A search for `c++`, `c#` or `.net` finds those words** ([docs/search.md](docs/search.md)), and `SELECT … FROM broker_read('topic')` reads a topic of the message broker.
- **`search(...)` works for a role held to row-level security policies**, where it was an error, and finds the rows the policies let the role see. Its scores weigh every word the same, without the figures of the whole table. Index the column a policy compares ([docs/search.md](docs/search.md#row-level-security)).
- **A search by meaning beside another condition finds every row that matches both.** Only the nearest 100 or so rows of the table were looked at before, so `search(body, 'change password') AND tenant_id = 2` could miss rows. Without an index on the other column every vector is compared. A search by meaning alone and without a `LIMIT` still gives the nearest 100, and `count(*)` counts no more.
- **Partitioned tables can be searched**, and views and derived tables that are the rows of one table. A search over rows without search data (a `WITH` query, a view that groups or renames) is refused with `0A000`.
- With `--enable-cache true`, a page of a search is no longer kept as the answer of the whole search. `search(, 'text')`, without a column, is an error and does not end the connection.
- **MySQL's `SHOW PROCESSLIST` and `KILL` reach the sessions of every protocol**, `DIV` has the rank of `*` and `/`, and `WAITFOR TIME` works over the SQL Server protocol.
- **SQL Server: a `WITH` stands before `INSERT`, `UPDATE`, `DELETE` and `MERGE`**, and may be what an `UPDATE` or a `DELETE` writes (`WITH c AS (SELECT *, ROW_NUMBER() OVER (…) AS rn FROM t) DELETE FROM c WHERE rn > 1`) where its table has a key. A write that keeps meeting changes of other sessions ends with error 1205.
- **SQL Server: `UPDATE` and `DELETE` over a join write the joined rows and no others**, also with an outer join, a join in parentheses or a target that is not first in the `FROM`. `DELETE t FROM (t JOIN n ON …)` deleted every row of the table before.
- **MySQL: a statement that names a table of another database runs there** (`UPDATE other.t SET …`), where the login may; 1.2.10 refused such a write. A statement over tables of two databases is refused (1235).
- **MySQL: `INTERVAL 1 DAY` at the end of a selected value** is part of the value; its unit was taken for the column's name and the statement refused.
- **SQL Server: `INSERT … SELECT` of one row without a `FROM`** writes `datetime2`, `datetimeoffset` and `time` columns with their seventh digit, also with a `WHERE NOT EXISTS (…)`; it was refused.
- **MySQL: `UPDATE a JOIN b … SET b.x = …` writes `b`**; it wrote a column of `a` with that name. Assigning columns of both tables is refused, as is `USING (col)` in a `DELETE` of several tables. A `WITH` before `UPDATE` and `DELETE` takes joins, `ORDER BY` and `LIMIT`.
- **Ledger (enterprise)**: `VERIFY LEDGER` runs beside writers and checks the history of versioned tables, and a new branch has the chain of its parent.

### Known limits

- **Not supported yet** (`0A000`): a materialized view over a temporary table. `pg_dump -j` does not work; dump with one job. `COPY … FROM` is refused for a role that row-level security policies hold.
- `DEFERRABLE` keys are refused in Raft groups, hash-partitioned tables and column-only tables. Column-only tables take no `EXCLUDE` constraint and only unique indexes over plain columns.
- A statement may nest 6,000 levels, 1,000 with a tenancy policy (`54001`). Lists, and conditions joined by `AND` or `OR`, do not count.
- In a Raft group with certified writes, run schema changes and `TRUNCATE` on one member at a time, with no writes to that table on the others ([docs/certified-replication.md](docs/certified-replication.md#10-not-done-yet)).

### Upgrading and going back

- **Make two kinds of unique index again after the update**, with `DROP INDEX` and `CREATE UNIQUE INDEX`. Until then a duplicate can get in, or a row be refused that is none. This query lists the unique indexes to look at:

  ```sql
  SELECT indexname, indexdef FROM pg_indexes
  WHERE indexdef LIKE 'CREATE UNIQUE INDEX%' AND (indexdef LIKE '%WHERE%' OR indexdef LIKE '%/%');
  ```

  One is an index over a division whose result is cast to `double precision` or `real`, such as `((a / 7.0)::float8)`: the result is now the nearest value, as in PostgreSQL, and the index has the rounded ones of the earlier version. The other is an index whose `WHERE` was written with `now()` or a subquery: an earlier version kept the value of that moment, which `indexdef` shows, and 1.3.0 refuses such a condition. Write the constant you mean.
- **A table partitioned by a case-insensitive column goes on working**, but spellings such as `x` and `X` may lie in different partitions, so a unique key of the table does not compare them. Move such a table to another key.
- **Numbers that an earlier version stored stay as they are**: a column added with a default such as `numeric(40,5) DEFAULT 1.5` shows `1.5` in the rows it had then, and `1.50000` in rows from now on. `UPDATE t SET v = v` stores them again.
- **End prepared transactions before you update, and before you go back**: `SHOW PREPARED TRANSACTIONS`, then `COMMIT PREPARED` or `ROLLBACK PREPARED`, or `rdb-shard resolve`.
- **Update gateways and shards one kind after the other**, in either order; with clients that use pipelines, the shards first. Go back in the opposite order, and take new settings out of the gateway's file and stored settings first: an older gateway does not start with them ([docs/gateway.md](docs/gateway.md#gateways-and-shards-of-different-versions)). Run no schema changes in `DO` blocks or functions through a gateway until both kinds are updated: a 1.3.0 shard refuses them from an older gateway, with a route key too (`RDB02`).
- **Update `rdb-shard` together with the shards**: `backup` and `restore` of an older one do not read a 1.3.0 shard's list of backups.
- **Update every member of a replicated group before you use what is new or run migrations.** Until then a Raft group refuses many new statements (`0A000`). Replication by statements refuses most schema changes that an older node does not know, but its stream can stop at an `UPDATE` of a column-only table, and such a node reads times without an offset as UTC ([docs/replication.md](docs/replication.md#98-nodes-of-different-releases)).
- **1.2.10 does not open a data directory that has had** a view, policy, default, check or index that calls one of several functions of a name, an `EXCLUDE` constraint, `UNIQUE NULLS NOT DISTINCT`, a key on a column-only table, a `time_unit`, a continuous view with `DISTINCT` aggregates, or a partition key of a new type. Nor does a member of a Raft group go back after the first `UPDATE` or `DELETE` of a column-only table.
- **Before you go back to 1.2.10**, ask with `rasterizeddb --data-dir-oldest DIR` which version opens the directory ([docs/zero-downtime.md](docs/zero-downtime.md#going-back-to-an-older-version)). Drop defaults whose function reads a table, and take the settings off functions with `ALTER FUNCTION f(int) RESET ALL`. 1.2.10 fires a trigger that is switched off, and checks a `DEFERRABLE` key at once.
- **Column-only tables, before you go back**: run `SET CONFIG analytics.delete_marks = off` in the `postgres` database, and then `VACUUM FULL` of each that has changed or deleted rows or was given a column with a `DEFAULT` ([docs/columnar-tables.md](docs/columnar-tables.md#deleting-rows-and-disk-space)).

## 1.2.10 (2026-12-26)

A release of corrections. It repairs faults that could lose or change stored data, checks the rights of roles in more places, and keeps the customers of a shared server further apart.

**Update soon** if several roles or several customers work on a server. Read first what to do before and after the update, and then [what an application may notice](#what-an-application-may-notice).

"A server with a tenancy policy" below is one with `tenant_mode strict` in its enterprise configuration. Columnar tables of every kind and `.crdb` files are still a **preview**.

### Before the update

On every server:

- **Finish prepared transactions.** Run `SHOW PREPARED TRANSACTIONS` in each database, and end each one with `COMMIT PREPARED` or `ROLLBACK PREPARED` on 1.2.9, before you stop it. 1.2.9 keeps too little of them on disk: after a restart, the rows of an `UPDATE` or `DELETE` of several rows, or of a savepoint, can be missing from the commit. One that 1.2.9 prepared can be ended only by a superuser afterwards.
- **Give a password to every role that logs in over the MySQL or SQL Server port, or over the PostgreSQL port with `--pg-auth password` or `md5`.** A role without one is refused there. `trust`, `peer` and `cert` logins need none, as before.
- **Plan one update for servers that replicate to each other.** Each evaluates a statement by its own release's rules, so bring them to 1.2.10 soon after one another. Until all are there, write dates as `'2024-01-31'` and not as `'20240131'` for a `timestamp` column. See [docs/replication.md](docs/replication.md). A Raft group ships rows and is not affected by this.
- **Plan a pause of the writes for a Raft group** (servers with `--raft-id`). A member that 1.2.9 stops while rows are written can come back without some of them, and it does not say so. This was seen with `--raft-mode leader`, the default; do the same for a certified group. See [the update](#the-update).

On a server with a tenancy policy:

- **Name the key providers of existing vaults.** A vault's key provider and a ledger's anchor are the operator's to name, and those from before the update need the operator's approval. Until it is given, statements on such a vault, and on columns encrypted with it, are refused (42501). To have no gap, put a line `vault_key <name> <provider URI>` into the enterprise configuration for each provider you trust: 1.2.9 reads the line and does nothing with it. Or run `VAULT v ROTATE KEY` as the operator after the update. `SHOW LEDGER` shows the provider a vault names: read it before you approve it.
- **Name the operator's role where it is not `rasterized`.** `operator_role` in the server's enterprise configuration and `--api-shard-role` of the gateway must name the same role. Only that role's own login may run `STORAGE ADD` in a customer's database, name a vault's key provider there, or change a superuser's role.
- **Look at your connection limits.** A tenant's `connections` limit counts its MySQL, SQL Server, Redis and broker connections too, together with its PostgreSQL ones. Raise it for a tenant that is near it.
- **Reset passwords whose stored form has more than 100,000 SCRAM iterations.** Such a role can no longer log in through a gateway or with the password sent as text, and a statement that sets one is refused (22023). RasterizedDB's own have far fewer; one brought from elsewhere (`PASSWORD 'SCRAM-SHA-256$…'`) may have more.
- **Move tables off a former mirror that lies inside the data directory**, beside the databases, with `STORAGE MOVE TABLE`. Such a location cannot be confirmed after the update.

### The update

- **Update the shards first and the gateways last**, one at a time. This is the reverse of the usual order: a 1.2.9 shard refuses a batch that ends in a Flush, which a 1.2.10 gateway passes on. Gateways and shards of the two releases otherwise work together, and open sessions stay open across a shard's restart as before. See [Gateways and shards of different versions](docs/gateway.md#gateways-and-shards-of-different-versions).
- **Update a Raft group with its writes stopped**, from before the first member is stopped until the last one runs 1.2.10:
  1. Stop everything that writes to the group: the applications, and the jobs that connect to it. Reads can go on.
  2. Wait until the members agree. In `/metrics` of each member (`--ops-listen`), `rdb_raft_commit_index` and `rdb_raft_applied_index` have to be one number, the same on all of them, and not move for ten seconds; `rdb_raft_halted` has to be 0. If the number still rises, something still writes.
  3. Compare the tables on every member, as in [Comparing the members of a group](docs/certified-replication.md#7d-comparing-the-members-of-a-group-and-rebuilding-one). The numbers of step 2 cannot show a row that a member lost at an earlier restart; this does. Keep the results.
  4. Stop one member with `SIGTERM`, start it as 1.2.10, and wait for step 2 again before you go on to the next. Take the leader (`rdb_raft_leader 1`) last.
  5. Compare the tables again, and only then let the writes begin.

  If a member differs, in step 3 or 5, finish the update with the writes still stopped, and then rebuild that member as described there. Do not leave it for later: it can be elected leader, and the group then answers from its rows. Between members that all run 1.2.10, a restart does not need the pause. Programs that call `nextval` themselves have to look at one of the known faults below, as on 1.2.9.
- **The data directory needs no conversion.** 1.2.10 opens that of 1.2.9 as it is.

### After the update

On every server:

- **Stored values are not corrected.** What 1.2.9 stored stays as it is: rows that one of the faults below lost or changed, and what materialized views, continuous views and partitions hold, also where the owner's rights no longer cover it. Refresh a materialized view, and make a continuous view again, where you doubt what is in it.
- **Look over the defaults of columns.** A default declared on 1.2.9 is not asked about again, also where it takes values from another role's sequence. `SELECT table_name, column_name, column_default FROM information_schema.columns WHERE column_default LIKE '%val%'` lists those that name a sequence. A default that calls a function which does so is not in that list: read `column_default` of the others for function calls. Change a default you do not want with `ALTER TABLE … ALTER COLUMN … SET DEFAULT`.
- **Look for sequence names that two roles' tables share.** A `SERIAL` or identity column's sequence is called `<table>_<column>_seq`, so `ord_items.id` and `ord.items_id` have one sequence, `ord_items_id_seq`, and a high number in one table raises those of the other. Where the two tables have different owners, make one of them anew under another name. Grants that 1.2.9 recorded on that name stay: take away those you do not want, as a superuser: `REVOKE ALL ON SEQUENCE ord_items_id_seq FROM role`.
- **Repeat a `REVOKE` on a table where the role had grants on its columns.** On 1.2.9 those stayed when the privilege on the table was taken away, and the update keeps them. Run the `REVOKE` again: it takes both now.
- **Give renamed sequences an owner.** A sequence that 1.2.9 renamed has none under its new name, so whoever made it can no longer alter or drop it. The same holds for the sequence of an `ADD COLUMN … SERIAL` whose column was dropped, or whose table was dropped or renamed, before the update. Run `ALTER SEQUENCE … OWNER TO …` as a superuser. At the start the log names an owner whose relation is no longer there.
- **Give an owner to a table whose creator is refused.** A table with a space in its name, or with a column called `temp`, had none: run `ALTER TABLE … OWNER TO …` as a superuser. New ones belong to whoever creates them.
- **Look at tables whose name begins with two underscores**, such as `__EFMigrationsHistory`. One made on an earlier release keeps the rights it was made with. To have it follow the rule for other tables, run `REVOKE ALL ON "__EFMigrationsHistory" FROM PUBLIC` and grant what is needed. One made from now on is its owner's, as any table is.
- **Look in `pg_class` for two relations of one name**, for example a view and a sequence, and rename or drop one of the two. Such a pair from an earlier release stays as it is.
- **Set defaults again on columns whose name has anything but ASCII letters, digits and underscores**, a space for example. 1.2.9 recorded such a default, or the expression of a generated column, under a shortened name. A `DEFAULT` can be set again with `ALTER TABLE`; a generated column has to be made again.

On a server with a tenancy policy:

- **Look for members of a superuser role, and superusers, in every customer's database.** Run in each, as the operator, `SELECT r.rolname, m.rolname FROM pg_auth_members a JOIN pg_roles r ON r.oid = a.roleid JOIN pg_roles m ON m.oid = a.member WHERE r.rolsuper`, and `SELECT rolname FROM pg_roles WHERE rolsuper`. Neither should name a role of the customer. End a membership with `REVOKE`, and take SUPERUSER from a role with `ALTER ROLE … NOSUPERUSER`. The update keeps the memberships and roles that are there.
- **Set new passwords for roles whose password was set over the MySQL port** (`CREATE USER`, `ALTER USER`, `SET PASSWORD`).
- **Approve existing ledger anchors.** Run `ALTER LEDGER TABLE t ADD ANCHOR '<sink>'` again as the operator, with the same sink. Until then the ledger goes on without that anchor, and `SHOW LEDGER` says so. Sinks named by `ledger_anchor` in the configuration are written as before.
- **Confirm the storage locations of customers' databases.** Run `STORAGE ADD LOCATION '<path>' FOR DATABASE name` again for each; the log names them at every start, and `SHOW STORAGE FOR DATABASE name` marks them. Until then the tables already there go on working, no new ones are placed there, and a backup location is not mirrored into. See [Locations the operator has confirmed](docs/storage-pools.md#locations-the-operator-has-confirmed).
- **Take a snapshot of every server**, after the locations are confirmed. A customer's `CREATE BRANCH … AS OF` takes only backups made since the update; the operator can still use the older ones.

### Data and correctness fixes

**Rows and transactions**

- **Compaction no longer loses rows.** `VACUUM FULL` and the automatic compaction could take an emptied place in a table for a row when a delete had been rolled back or a snapshot was still open, and a later compaction then dropped rows. Every server with 1.2.9's default settings can meet this. A compaction now checks the whole table before it moves anything. It refuses a table in which two rows overlap, or in which a row is not whole, and leaves its files as they are. A bare `VACUUM FULL` goes on to the next table.
- **What was committed or rolled back stays so after a crash and after old transactions are forgotten.** A checkpoint, a commit with savepoints, a table that could not be opened, or a schema change that was undone could each leave a rolled-back change visible or a committed one missing. A table that is not open now holds back the forgetting; `SHOW DATABASE STATS` names it under `forgetting_held_by`. See [docs/introspection.md](docs/introspection.md).
- **`UPDATE … FROM` and `DELETE … USING` outside a transaction block are kept or lost as one** in a crash. They write in groups of rows, and the first group could count for the whole.
- **A prepared transaction is committed whole after a restart**, with its savepoints, its ledger entries and what a Raft group or replication peers need of it.
- **A server starts while a prepared transaction has made or renamed a relation.** The start waited for that transaction without end. The relation now has its owner once the transaction is committed.
- **Statements answer after a restart while a prepared transaction has changed, dropped or renamed a sequence.** Each one waited for the transaction. Now only a call on that very sequence waits (`lock_timeout`), and the sequence goes on past every value it gave, whichever way the transaction ends.
- **Privileges that a prepared transaction granted count as soon as it is committed after a restart.** They were read again only after another change of privileges.
- **A row lock no longer waits for a transaction that a crash cut off.**
- **`ALTER SEQUENCE` in a transaction block answers**, and a `ROLLBACK` gives the sequence back its counter. The statement waited for its own block without end.
- **A sequence that an open transaction block drops or renames goes on for the others.** Other sessions were given its values from 1 again while the block had dropped it, and after a `ROLLBACK` too.
- **`ALTER SEQUENCE … RENAME TO` changes the column defaults that read the sequence.** They kept the old name and counted from 1 again.
- **A sequence that was made in a transaction block does not start over after a restart.** Its first values could be given a second time.
- **A `DROP TABLE` that is refused, or stops at `lock_timeout`, leaves the table as it was**, with its owner, grants, policies, triggers, sequences and views. So does a `DROP MATERIALIZED VIEW`. Look for tables whose owner became `rasterized` on an earlier release, and give them their owner, grants, policies and triggers again.
- **`COMMENT ON FUNCTION f()` no longer runs the function.** A PL/pgSQL function without arguments was run by it, and by `ALTER FUNCTION f() …`, `SECURITY LABEL ON FUNCTION f()`, `CREATE CAST … WITH FUNCTION f()` and `CREATE EVENT TRIGGER … EXECUTE FUNCTION f()`, which answer 42601, and what it wrote stayed. A comment on a trigger function or on one with arguments is accepted now; as before, comments on functions are not stored.
- **On ARM servers a reader no longer sees a row while it is being written in place.**
- **The repair of a damaged row from a peer** cannot write over a row that a compaction moved there meanwhile.

**Raft groups and replication**

- **A member of a Raft group applies every entry.** It could take an entry for applied after a restart or a snapshot, and lack its rows from then on. The update does not bring those rows back: compare the members, and rebuild one that differs. See [the update](#the-update).
- **A commit that the group has accepted is not undone on one member.** A member that cannot finish it halts (57P03) and another one leads; a restart applies the entry. The client is told 08007 where the outcome was in question: every member gets the write, so do not run it again.
- **A transaction block left open on a leader that is replaced is rolled back**, and its `COMMIT` answers 40001: run it again. It halted the member.
- **A new leader waits until it has applied its log** before it commits, and refuses only after 60 seconds without progress.
- **Rows written to a partitioned table just after it arrived from a peer are stored in its partitions.** For up to two seconds they went into the parent, where no query finds them.
- **Last-writer-wins compares every row write.** One fed by a `WITH` could replace a newer row.
- **A member no longer changes alone which databases a group has.** With other data members in the group, `CREATE DATABASE`, `IMPORT DATABASE`, `STANDBY PROMOTE` and `PROMOTE BRANCH` are refused (0A000), and so is `DROP DATABASE` while the group's log still holds changes of the database. The other members halted, or stayed different. Make the databases on every member before the group is formed.
- **A branch made in a certified group belongs to its member.** It can be read there, and takes no writes.
- **In a certified group a `COMMIT` with a schema change keeps its rows on its own member** while another member writes to other tables. Tables made with `PARTITION BY` could be left there without partitions.
- **A certified member keeps its reservation of a sequence** when another member's write of the same sequence comes first. Values could repeat after a crash.
- **`DROP TABLE` reaches every member of a group**, also in a certified group and inside `BEGIN … COMMIT`. The others kept the table, and a later `CREATE TABLE` of the same name halted them. In a block, `CREATE INDEX`, `TRUNCATE`, a foreign key or `LIKE` on a table that the block has dropped is refused there (42P01).
- **Two members of a certified group that change schemas at the same moment do not wait for each other for ever.** One of them can get 40001: run it again.
- **With `--raft-mode leader`, a `CREATE TABLE`, `ALTER TABLE`, `CREATE INDEX` or `DROP TABLE` that is cut short is taken back at the next start**, and made again from the group's log if the group had accepted it. A server killed inside one could halt at each start after it ("already exists"), or keep a table that the other members do not have. An `ALTER TABLE` run by itself now keeps a copy of the table until it has committed, as it did inside `BEGIN … COMMIT`: leave time and disk room for that with a large table. A few forms are not covered: see the known faults.
- **Two members of a certified group can make the first view of a database at once**, or the first sequence, function, type, trigger or partitioned table: two objects of the same kind. One of the members halted, also under different names. One of the statements can get 40001: run it again. Two of different kinds can still halt a member: see the known faults.
- **A `GRANT` or `REVOKE` that meets another member's schema change or grant answers 40001**, and not XX000 with 40001 in the text.
- **A server that is the only member of its group starts again after `DROP DATABASE`.** It halted at the entries of the dropped database in its log.

**Queries and writes with a wrong result**

- **`ORDER BY` a position in a grouped join** sorts by the item at that position. Where two items had one name, it could sort by the other.
- **`UPDATE … FROM (SELECT …)`** writes its rows when a subquery in its `WHERE` compares by something other than `=`. It wrote none and gave no error. An array, a `numeric`, a date, a time or an address of the source keeps its type in the assigned expression.
- **A correlated `EXISTS` is false where the outer column is NULL.** It was NULL, so `NOT (EXISTS (…))` left such rows out in `SELECT`, `UPDATE` and `DELETE`, and a select list showed NULL. `NOT EXISTS (…)` was right. A correlated `x IN (SELECT …)` followed by `IS [NOT] UNKNOWN` keeps its NULL.
- **A correlated count over a row that an outer join adds** is the count over NULLs, mostly 0. It was NULL, so `LEFT JOIN … WHERE NOT EXISTS (… z.d > o.d)` lost the rows without a match.
- **`MERGE … WHEN MATCHED AND t.k = s.vc`** compares a `CHAR(n)` without its padding, so the right clause runs.
- **`$1::float8 / 2` divides as a float**, also when the value is a whole number: 7 gave 3.
- **`'20240131'` written for a `timestamp` column is that day.** It was read as microseconds after 1970. The number `20240131` without quotes still is.
- **`x < ANY ('{…}')`** takes the whole expression before it; with a cast or a sum it took a part.
- **Ranges of `numeric` and of timestamps** compare and sort by whether each bound is included, as in PostgreSQL.
- **An interval column in arithmetic in a `WHERE`** is computed as an interval, and a grouped timestamp keeps its type in a `UNION`.
- **A search ordered by `search_score()`** no longer changes the answer of a later count with the same condition.
- **A table whose `xmin` was read once can be read as before.** Queries over a view, a derived table, a join on computed values or a table with row-level security failed on it from then on (0A000 or 22003), also after a restart.
- **A partitioned table takes updates after a statement asked for its `xmin`.** Every later `UPDATE` of it failed (42703). Tables that were left so work again.
- **A bare `VALUES` list** is answered over the native protocol.

**MySQL and SQL Server ports**

- **MySQL assigns the columns of an `UPDATE` from left to right**: `SET a = a + 1, b = a` gives `b` the new `a`. So does `ON DUPLICATE KEY UPDATE`. A column that was given a `DEFAULT` or a random value cannot be read later in the same `SET`.
- **A MySQL versioned comment for a later server is a comment**: the text of `/*!99999 … */` was run as part of the statement.
- **`UPDATE` and `DELETE` over joined tables** write the table and the rows the statement names, over both ports. Forms without a sure meaning are refused and not run in part: an `UPDATE` of a column of a second table (MySQL), an `UPDATE` over an outer join (SQL Server).
- **An `UPDATE` or `DELETE` with `ORDER BY … LIMIT` and an alias over MySQL** takes the rows it orders first.
- **A temporary table over MySQL hides the stored one of its name from every write**: an `INSERT` or `REPLACE` with a column list, a `TRUNCATE` without `TABLE`, and a name written with its database reached the stored table.

**Backups and clients**

- **Snapshots taken for a change are kept beside the retained ones**, and a snapshot is not removed while a restore reads it.
- **A check of a backup is refused when its copy would leave the disk short of space**, and what a check that was cut off left behind is removed at the next start.
- **The .NET and JavaScript clients read IPv4 addresses in an `inet` column.** Both showed `0.0.0.0`. If a program wrote such a value back, look for it in the table. `cidr` columns can be read too.
- **The Rust, .NET and JavaScript clients keep the type of a parameter** where no column says it: `$1 / 2` with the decimal 5 is 2.5, and a `bigint` does not overflow an `integer`. JavaScript has no decimal type: write `${5}::numeric / 2`. This needs the new clients, and works with a 1.2.9 server.

### Security

- **The rights of roles are checked in more places**, and as each table is opened as well as when the statement is read. A statement that needs a right its role does not have is refused (42501).
- **Names and definitions are read more strictly**: those of functions, views, domains, types and sequences. What that changes for an application is in the next section.
- **Customers of one server are kept further apart**: names, limits, storage, backups and the work of each. See [Servers and gateways with several customers](#servers-and-gateways-with-several-customers).

### What an application may notice

**Rights and owners**

- **Grant what a statement needs, as PostgreSQL asks for it**, where one that ran on 1.2.9 is refused with 42501. The usual cases:

  | Statement | What the role needs |
  |---|---|
  | `UPDATE` or `DELETE` with a `WHERE`, a `RETURNING`, or a value read from a column | `SELECT` on the columns it reads |
  | `INSERT … ON CONFLICT DO UPDATE` | `UPDATE` on the columns it sets |
  | `SELECT … FOR UPDATE` or `FOR SHARE` | `UPDATE` on at least one column |
  | A foreign key to another role's table | `REFERENCES` on that table |
  | `CREATE TABLE … (LIKE t)`, `VERIFY LEDGER t`, `SHOW LEDGER` of a table | `SELECT` on the table |
  | `EXPLAIN` | What the statement in it needs |
  | `nextval` | `USAGE` or `UPDATE` on the sequence |
  | `setval` | `UPDATE` on the sequence |
  | `ALTER SEQUENCE`, `DROP SEQUENCE`, `CREATE INDEX`, `DROP INDEX` | To own the sequence or the table |
  | `COMMENT ON` a table or its columns | To own the table |
  | `LOCK TABLE` | `UPDATE`, `DELETE`, `TRUNCATE` or `MAINTAIN` on the table; for `ROW SHARE` and `ROW EXCLUSIVE` `INSERT` is enough too, for `ACCESS SHARE` also `SELECT` |
  | `COMMIT PREPARED`, `ROLLBACK PREPARED` | To have prepared it, or to be a superuser |

- **A line `relation guard: …` in the server's log** says that the check made when a table is opened has refused a statement. If the statement is a rightful one, please report it. As a way out until then, `RDB_RELATION_GUARD=log` in the server's environment lets such statements run and logs them. It switches a protection off for every role, so take it out again.
- **A sequence's privilege is asked for wherever the call is written**: in a function's body, in a view's query, or with a computed name (`nextval(n)`). Grant it to the roles that call such a function or read such a view, or make the function `SECURITY DEFINER`: its calls are then its owner's.
- **A `SERIAL` or identity column no longer changes the owner and the grants of a table or view** that has the name of its sequence. A sequence that another role made earlier under that name stays that role's.
- **A default on another role's sequence** is refused when it is declared, also through a function it calls, a domain or a partitioned table. Grant the role that declares it USAGE on the sequence. Whoever writes the row still needs only the right to write it, unless the default computes the sequence's name for each row: then that role needs the grant.
- **A superuser's grant on a `SERIAL` or identity column's sequence counts.** It was accepted and did nothing.
- **`pg_sequences.last_value` is NULL for a role that may not read the sequence**, as in PostgreSQL. It takes USAGE or SELECT on it, or SELECT on the table for a `SERIAL` or identity column's. `pg_dump` needs the same.
- **`REVOKE` on a table takes the role's grants on its columns too**, as in PostgreSQL. Grant the columns again after it if they were meant to stay.
- **A function that a view calls needs EXECUTE from the role that reads the view**, as in PostgreSQL. Every role has it unless it was revoked from PUBLIC: where it was, grant it to the readers of the view. What a `SECURITY DEFINER` function reads is asked of its owner in a view too. For a view over another view, the owner of the inner one needs its rights, whoever owns the outer one.
- **`REFRESH MATERIALIZED VIEW` and continuous views run with the rights of the view's owner**, for the functions the query calls too. An owner that has `SELECT` on some columns, or reads through a view, can refresh. A continuous view asks at each refresh: where the owner may no longer read what the query does, the refresh fails (42501, in `last_error` of `pg_rdb_analytics_jobs`, which the owner and a superuser can read) and the view keeps the rows it has. **Retention waits then**: the partitions the view has not taken are not dropped, so watch the disk. Give the owner its right back, or drop the view. In a superuser's continuous view or analytics table, a function it calls has the rights of the function's own owner.
- **The `DEFAULT`s and `CHECK`s of a partition that an analytics table makes** run with the rights of the table's owner.
- **Naming a vault's key provider or a ledger's anchor needs a superuser** (42501), also without a tenancy policy: in `CREATE VAULT`, `CREATE LEDGER TABLE … ANCHOR TO`, `ALTER LEDGER TABLE … ADD ANCHOR` and `VAULT … ROTATE KEY TO`. Existing vaults and ledgers go on, and their owners may do the rest as before. For another role, make the vault as a superuser and give it to the role with `ALTER TABLE … OWNER TO`.
- **`VACUUM` of another role's table warns and passes over it**, as in PostgreSQL. Run it as the owner or a superuser, or grant `MAINTAIN`.
- **Redis, Kafka, AMQP, MQTT and the broker's own port hold a login to `CONNECT` and `VALID UNTIL`**, as the PostgreSQL port does. A role's `CONNECTION LIMIT` does not count connections on these ports.

**Functions and procedures**

- **`CREATE FUNCTION` and the function's owner are written together**: there is no moment at which a function has no owner, and one whose `CREATE` failed leaves none behind.
- **Each overload of a function has its own owner, `EXECUTE` grants and `SECURITY DEFINER`**, as in PostgreSQL. They were kept for the name. `GRANT` and `REVOKE` that name argument types are for that overload, and fail with 42883 where there is none that takes as many; without a list of types they are for all of the name. What 1.2.9 recorded holds for every overload until one is changed.
- **Procedures made over MySQL and SQL Server have an owner**, the login that creates them. Only it and a superuser may alter, replace or drop one (error 1142 or 229), and creating one needs CREATE on the schema. One made before 1.2.10 has no owner on record: a superuser or the database's owner replaces or drops it. Who may call a procedure has not changed, except on a server with a tenancy policy (see below).
- **A function with the name of one of the engine's is called by its owner alone**, unless a superuser owns it. For every other role the bare name is the engine's function. The engine's additions count too, such as `first`, `last`, `arg_max` and `count_if`. If roles share such a function, write its schema, `public.first(x)`, which is the role's function for everyone, or let a superuser own it: drop it as a superuser and create it again. `CREATE OR REPLACE` keeps the owner it has, and there is no `ALTER FUNCTION … OWNER TO` yet. A new function starts without the grants of the old one. Functions the engine does not have are called as before. The name alone decides, not the arguments: where only the role's function takes them, the call now fails, or the engine's function answers it with another value (`length(int)`, `age(int)`, `date_trunc(text, int)`). Look for functions of your own with such names before you update. What 1.2.9 has written into a column's default, a `CHECK` or a generated column stays as it is.
- **A function named like a word of the grammar** is not called by its bare name where the grammar has a meaning for the word. Where the word can only be a call, it follows the rule above. Write `public.name(…)`, or give the function another name.
- **The body of a function cannot use a column of the statement that calls it**, as in PostgreSQL, where the function is `SECURITY DEFINER` or is called in a view or a policy. `AS 'SELECT price * 2'` with no `FROM` is an error there (42703): give the function the column as an argument. A call of another function directly in a statement works as before.
- **A name in an argument of a `SECURITY DEFINER` function must be a column of the calling query** (42703, or 42P01 for a name with a dot). Where it cannot be told which table it is of, the call is refused (0A000): write the column with its table, `t.col`. For the same reason such a function that reads tables may be refused in a `CHECK` or an index (0A000): use a trigger, or a foreign key. A superuser and the function's owner are not asked. `SELECT *` with a call in the `WHERE` of such a function that reads a table is refused (0A000): write `t.*`, or name the columns.
- **`pg_notify` takes any expression** (`pg_notify('jobs', new.id::text)`), and a statement refused inside a trigger or a function keeps its error code.

**Types, domains and names**

- **A domain has one type and one default.** `CREATE DOMAIN` and `ALTER DOMAIN … SET DEFAULT` with a comma or a further clause after the expression are syntax errors (42601), as in PostgreSQL. Two constants beside each other (`DEFAULT 'a' 'b'`) are still taken, as on 1.2.9: write one. A domain that 1.2.9 took this way is refused where it is used: correct its default with `ALTER DOMAIN … SET DEFAULT`, or, where the type itself is refused, drop the domain and create it again.
- **`ALTER TYPE … RENAME VALUE` fires no triggers** of the tables that use the type, as in PostgreSQL. If a trigger has to see the change, update the rows yourself.
- **A domain, an enum, a view or a sequence with the name of the engine's own type or catalogue relation is written `public.name`**, as in PostgreSQL. The bare name is the engine's.
- **A name belongs to one relation.** Making or renaming a table, a view, a materialized view or a sequence is refused with 42P07 where a view or a sequence has the name, a `SERIAL` or identity column's sequence included. A superuser's `CREATE TABLE` under a column's sequence is still accepted.
- **A `SERIAL` or identity column of a new table is refused with 42P07 where its sequence would be that of another role's table**: `fj.k_no` and `fj_k.no` both have `fj_k_no_seq`. The same holds for `ADD COLUMN`, for `ALTER COLUMN … ADD GENERATED … AS IDENTITY` and for a new name of the table. A default written as `nextval` of that very sequence is refused with it, also where the role was granted the sequence. Name the column or the table otherwise; PostgreSQL gives the second sequence a name of its own.

**Statements that 1.2.9 accepted and this release refuses**

| Code | What is refused | What to write |
|---|---|---|
| 0A000 | An `EXCLUDE` constraint. It was accepted and not kept | Leave it out, and check in a trigger |
| 2BP01 | `ALTER SEQUENCE … RENAME TO` of a sequence that a column default reads, where the table is another role's, partitioned, a ledger table or another session's temporary table. The column would have counted from 1 again | Drop that default, rename, and set it again |
| 0A000 | `PREPARE TRANSACTION` of a transaction that dropped a column, changed its type so that values are not kept, or renamed a sequence that a column default reads. The rows or the numbers could be lost. Through a gateway with `two_phase` on, this is also a transaction that changes several shards | Run that step outside a transaction block |
| 42601 | An empty name for a function, procedure, type, domain or sequence, and a function called `row` or `date` without quotes or a schema | A name; `public.date(x)` |
| 42601 | `PREPARE` of a `PREPARE`, `EXECUTE`, `DEALLOCATE`, `EXPLAIN`, `COPY` or `DECLARE` | The statement itself |
| 42601, 42883 | A table's name that is not written as one (`a..t`), and a table called like a function (`FROM t()`) | `FROM t` |
| 1235 (MySQL), an error of the statement (SQL Server) | A write that names a table of another database that the login can see. It was run on this database's table of that name | `USE` that database first |
| 0A000 | Reading, writing or altering a table or a view whose name has a tab or a line break in it, for a role that is not a superuser | Rename it as a superuser |
| 54001 | A statement nested too deep, see below | A flatter statement |

**Numbers over SQL Server**

- **A fraction is cut toward zero where a whole number is made of it**, as in SQL Server: `CAST(1.6 AS int)` and `CAST(1.6 AS tinyint)` are 1, and so is what an `INSERT`, `UPDATE` or `DECLARE @i int` stores. It was rounded to 2, or kept in the variable. Write `ROUND(x, 0)` around the value to have it rounded.
- **A `decimal` or `float` parameter or variable that holds a whole value divides as one**: `@d / 2` over 5 is 2.5. It was 2. [docs/mysql-and-sql-server.md](docs/mysql-and-sql-server.md) says which values are seen to have a fraction.
- **`EXEC sp_rdb_record_names` records names of tables the login owns** (error 229), or of any as a superuser. Run it as the owner of the tables the script makes.

**The protocol**

- **After an error in a batch, the rest of the batch up to the `Sync` is not run**, as in PostgreSQL, also after an error of a transaction or session statement.
- **An `Execute` followed by a `Flush` is committed at the `Sync`**, so an error before that undoes it.
- **A native connection stays with the database it logged in to.** One that has run nothing yet when that database is dropped, and another is made under the name, is closed with 57P01: log in again.
- **An empty statement in the extended protocol** is answered with EmptyQueryResponse. It was an error (26000).
- **A query ends when its client disconnects**, also when the client closes at once or closes its sending side while it waits. So do `DO`, `CALL` and functions called in a query, until they have written something outside a transaction block. A statement that writes goes on to its end, within its `statement_timeout`.

**Limits**

- **A statement nested too deep is an error** (54001, "stack depth limit exceeded"). A statement may nest 6,000 levels and 700 subqueries; with a tenancy policy 1,000 levels and 100 subqueries. A chain of `+`, `-`, `*`, `/`, `%` or `||` may have some 6,000 parts. Lists, and conditions joined by `AND` or `OR`, are not affected in practice. PL/pgSQL statements may stand 256 deep in one another.
- **A short statement with conditions nested a few dozen deep no longer holds up the server.** Most are read once at each level. One that would still be read millions of times, such as `BETWEEN` in `BETWEEN` some 20 levels deep, is refused with 54001.
- **`VACUUM FULL` without a table name does not wait for ever for an open transaction block.** After one second it leaves out a catalogue of the engine's that a block uses, with a warning.
- **A cancelled statement answers 57014 where it answered XX000**, and one that met its lock timeout 55P03. A statement of many kilobytes that is stopped while its text is still being read may lose its connection too (FATAL 57014): reconnect, and send it in smaller parts.
- **Triggers that fire each other end with 54001** after some 350 levels, one inside the other. A chain that needs more has to be written as a loop.
- **A result that is too large is an error.** One value may have 1 GB, or with a tenancy policy an eighth of the memory limit (54000). Large values, `DISTINCT` sets, collecting aggregates (`array_agg`, `string_agg`) and long statements ask for their memory before they take it, and fail with 53200 when there is none: run them again, or in smaller parts.
- **PL/pgSQL loops, nested queries, large text searches and long `numeric` powers and logarithms stop** at `statement_timeout` and on a cancel. Outside a transaction block a loop is asked after its first 100 turns. One that has written there goes on after `statement_timeout` and after its client has left, since what it wrote stays: only a cancel stops it then. Where customers share the server, it also stops at its timeout once it has turned 100 times without writing. Put such a job in `BEGIN … COMMIT` to have it stopped and undone as one.
- **`IMPORT CRDB` refuses a row group of more than 122,880 rows**, which the format does not allow, and counts the memory it unpacks to.
- **A rename that cannot record where the table is stored is an error.** It was only logged.

### Servers and gateways with several customers

**Servers with a tenancy policy**

- **Who is a superuser is decided from the operator's database.** In a customer's database no statement makes a superuser, grants a membership in a superuser's role or gives a role the operator's name (42501), whoever runs it. `REVOKE` works.
- **A superuser in a customer's database sees that database's sessions, locks, statements and size alone**, and one in the operator's database all of them.
- **A procedure, a trigger, or a PL/pgSQL function of more than one statement that the operator runs in a customer's database runs as its owner**, also without `SECURITY DEFINER`. One with no recorded owner is refused (42501): drop it, and create it again as the role that should own it (`SET ROLE name`, then `CREATE FUNCTION …`). A function of a single query has the rights of whoever calls it, the operator's too, unless it is `SECURITY DEFINER`. So call a customer's function as the operator only when you know what is in it. Over the MySQL and SQL Server ports, the operator's call of a customer's procedure, or of one with no recorded owner, is refused (error 1142 or 229): log in as its owner to call it. Procedures that a superuser owns run as before.
- **The operator's deny list and the features turned off for a database** hold for every statement, wherever it is written.
- **A backup is restored only as the database it was made of.** Each database has an identity of its own from now on, so a backup of an earlier database of the same name is refused, for the operator too. A backup from before the update has none: only the operator can restore it, and must check that the point is not from before the tenant was made. The members of a replicated or Raft group each have their own: a snapshot of one is refused on another. See [docs/s3-backup.md](docs/s3-backup.md).
- **`RESTORE TENANT` takes no point from before the tenant was made**, and no LSN for a tenant made by this release or a later one: name a time or a snapshot. `SHOW TENANTS` has a new column, `created_at`.
- **A MySQL or SQL Server session stays in the customer's database it logged in to.** `USE` of another one is refused: open a connection to that database.
- **A login to a database that does not exist, or is still being imported, is refused as a wrong password** (28P01).
- **A tenant's statement timeout is an upper limit.** No statement sets `statement_timeout` above it, 0 included, and `SHOW` prints the limit in force. A `pg_dump`, which sets it to 0, ends at the limit too: raise the limit for a tenant whose dumps take longer. The operator's sessions are not held to it. A write whose client has left, of a tenant without a limit, goes on for 60 seconds at most.
- **A tenant's limits hold on every port.** Connections over the native protocol, MySQL, SQL Server, Redis and the broker ports count towards its `connections` (53300 past it). Whatever that limit is, a tenant may hold at most three quarters of what a port takes. The last fifth of a port's places is for databases with fewer than 5 connections there, and the last two are for the operator. Redis and the broker ports, which had no number of their own, take what the server's open-file limit allows, up to 10,000 each.
- **Connections that have not logged in** do not use up the server's connections. One address may have 256 of them at a time (a gateway, and the server's own machine, more), and each has 10 seconds to log in.
- **Past its storage limit a tenant's writes are refused** with 53100, `COPY` and `IMPORT CRDB` included. Reads, `DELETE`, `DROP TABLE`, `TRUNCATE` and `VACUUM` still run. What it holds is measured every 5 to 60 seconds: its files, less what a `VACUUM` freed in them for new rows. So `DELETE` and then `VACUUM` let it write again; `VACUUM FULL` makes the files smaller.
- **One tenant's long computation no longer holds up the others.** `RDB_RUNTIME_PULSE=0` in the server's environment turns this off; `RDB_RUNTIME_PULSE=1` turns it on for a server without a policy.
- **When memory runs out, the tenant that holds the most loses its statements first.** Large commands are counted while they are received; a MySQL or SQL Server statement waits up to 30 seconds for memory before it is refused.
- **What a session keeps is bounded**: 1 MB for the value of a setting (54000) and 4 MB for all settings (53400); 16 MB for the `@variables` of a MySQL session; 64 MB for its prepared statements (53400; 1461 for MySQL, 701 for SQL Server), a statement counting as about 1 KB and four times its text. One tenant's sessions share a total. Closing a statement, `DEALLOCATE` and `DISCARD ALL` give the room back.
- **Redis**: a value may have 64 MB, a command or a reply of several values 128 MB. A subscriber that falls 32 MB behind is disconnected, and the stores of all tenants together have a limit.
- **`pg_current_wal_lsn()` answers a tenant from its own database's replication slots**, `0/1` when it has none.
- **Names of new tables with control characters are refused.**

**Gateways**

- **New settings**, each with a default that needs no action: `login_timeout_secs` (30), `max_logins` (10000), `max_logins_per_address` (1000), `max_logins_kept` (2500), `message_stall_secs` (60), `session_memory` (64 MiB), `listener_queue_memory` (8 MiB), `database_large_message_memory`, `database_reply_memory`, `database_session_memory`, `login_salt_secret_file` and `operator_logins`. `large_message_memory` is a quarter of what the process may use when that is under 4 GiB and it is not set. They are described in [docs/gateway.md](docs/gateway.md). Where many clients come through one proxy or NAT, look at `max_logins_per_address`.
- **The operator's role does not log in to customers' databases through a gateway with `user_routing = require`.** Set `operator_logins = on` where you need it. The configuration API works as before.
- **An address that a database's firewall rule refuses is answered as a wrong password**, not with 28000 (`401` instead of `403` from `POST /v1/sql`). Monitoring that looks for 28000 has to change. `GET /v1/firewall/{database}` counts the refusals.
- **Sessions end with their database.** When a tenant is dropped or a database loses its last route, its open sessions end with 57P01. A session whose role was given a new password goes on until it needs a new session on the shard, then ends with 57P01 and has to log in again.
- **A large message or a login that stops arriving ends its connection**, and one database's clients can hold only their share of `large_message_memory`.
- **Answers of the native protocol count in `database_reply_memory`** until the client has read them. One that finds no memory is answered with 53200 after its statement ran: a write in it took effect.
- **Port forwards bound their new connections.** Those of the last 10 seconds are at most 256 for one client address (or `max_logins_per_address`, when that is less; 0 turns both limits off) and 1024 for one forward.
- **A route can be created without replacing one**: `PUT` of a route with `If-None-Match: *` answers 412 when the database has a route.
- **The gateway raises its limit on open files** to the hard limit at the start: a client needs two of them now.
- **A handover waits two minutes** for the old process to close its store. It gave up after 20 seconds.

### Known faults

Two of the faults listed under 1.2.9 are corrected: `UPDATE … FROM (SELECT …)` that writes no row, and the `CHAR(n)` comparison of `MERGE`. The others, and those of [analytics tables](docs/columnar-tables.md), are still there and are to be corrected in 1.3.0; the ways around them are described there.

More, in 1.2.9 too:

- **A `CHECK` that calls an SQL function which reads a table** can be accepted and hold nothing. The query is run once, when the constraint is made, and its answer is kept: `pg_get_constraintdef` then shows `1 = 1`. Use a foreign key or a trigger.
- **A table or a column that is dropped inside a `DO` block or a function is not brought back by `ROLLBACK`.** Run such a statement by itself in the transaction.
- **A function that fails outside a transaction block keeps what it wrote before the error.** Call it between `BEGIN` and `COMMIT` where that matters.

Of Raft groups, in 1.2.9 too:

- **In a certified group, run schema changes and `TRUNCATE` on one member at a time, and only while no other member writes to that table.** Migrations that each application server runs at its start count too: let one server run them, and start the others when it has finished.
  - A member can lose the rows written meanwhile, be unable to read the table, or halt.
  - After a `TRUNCATE` on one member and an `INSERT` on another at the same moment, both succeed and the members can hold different rows, with no message.
  - The same `CREATE TABLE IF NOT EXISTS` on two members at the same moment can leave the table on one of them only.
  - The first view, sequence, function, type, trigger or partitioned table of a database can get 40001 because another member makes an object of another kind, or changes a table, at the same moment. An empty internal table can then be on that member alone, and the statement, run again there, halts the others.
  - `CREATE UNLOGGED TABLE` and `SELECT … INTO` a new table are not taken back when they get 40001: the table can stay on that member alone. Use `CREATE TABLE` and `CREATE TABLE … AS`.
  - [Compare the tables](docs/certified-replication.md#7d-comparing-the-members-of-a-group-and-rebuilding-one) if this has happened.
- **With `--raft-mode leader`, a server that is killed during a schema change inside a `DO` block or a function that runs outside a transaction can halt at each start after it** ("already exists"), a group of one member too, or keep a table that the other members do not have. The same holds for `CREATE UNLOGGED TABLE`, `SELECT … INTO` a new table, `CREATE ANALYTICS TABLE`, and `ALTER TABLE` with `PARTITION BY` (which makes a table a partitioned one), `SET TABLESPACE` or `SET ACCESS METHOD`. Killed while it makes the first view, sequence, function, type, trigger or partitioned table of a database, it can keep an empty internal table that the others lack; the next such object made on it then halts them. Run other schema changes as statements of their own, use `CREATE TABLE` and `CREATE TABLE … AS` in place of the first two, stop servers cleanly, and take a backup before you change the schema.
- **`CREATE ROLE`, `CREATE USER`, `COMMENT ON` and `CREATE POLICY` are not available in a certified group.**
- **Drop a database that was made before the group on every member**, and only when nothing writes to it. Dropped on one member, it stays on the others, and the next write to it there halts the member that dropped it.
- **`nextval` can give a number a second time**: with `--raft-mode leader` after another member has become the leader, and in a certified group after a member that ended without a clean stop. In leader mode, `SERIAL` and identity columns are not affected: they go on above the rows that the table has. If your programs call `nextval` themselves, put a unique constraint on the column that takes the number, and after such a change set the sequence above the highest number in use, before the programs go on: `SELECT setval('s', 5000)`. In a certified group, run it on every member: it acts only on the member it is run on. In leader mode, call `nextval` and `setval` on the leader only: a follower answers too, with numbers that the leader gives again.

### Going back to 1.2.9

1.2.9 opens the data directory of 1.2.10. The faults above are then back, and rights are checked in fewer places again. Before you go back:

- **Finish prepared transactions on 1.2.10**, as before the update. 1.2.9 does not read what 1.2.10 keeps of them and would commit them in part after a restart.
- **Stop the writes of a Raft group** as for [the update](#the-update), and again whenever you stop a member that runs 1.2.9.
- **Update in the reverse order: the gateways first, then the shards.** A 1.2.9 gateway does not start with a setting it does not know: take the new ones out of its configuration file and its stored settings (`/v1/settings`) first.
- **Put the pool file back** where a database's directory has a file `db_storage.cfg.as_read`: stop the server and copy that file over `db_storage.cfg`, with the lines of tables placed since added to it. Only a server with a tenancy policy writes one, for a database with a location it does not follow until the operator confirms it. Where there is none, there is nothing to put back. See [docs/storage-pools.md](docs/storage-pools.md#locations-the-operator-has-confirmed).

**The rights of overloaded functions.** 1.2.9 keeps the rights of a function by its name. While it runs, an `OWNER` or a `SECURITY DEFINER` that the overloads do not share is not seen, and what it changes is for every overload when you update again. Two changes it makes to a function with overloads that have different rights are not seen by 1.2.10, on a 1.2.9 node of a mixed group too. Repeat them on 1.2.10:

- **A `GRANT` or `REVOKE` that one of the overloads had already**: `REVOKE EXECUTE ON FUNCTION f(int, int) FROM PUBLIC` when only `f(int)` was revoked. Until it is repeated, `f(int, int)` is open to PUBLIC.
- **A `CREATE OR REPLACE` without `SECURITY DEFINER`** of the one overload that had it. Until it is repeated, the new body runs with the rights of the function's owner.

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

Read [Columnar tables](docs/columnar-tables.md) before you use one. Three known faults of analytics tables are at its top: a read during a load that creates partitions can count part of the load, an upsert that spans a partition being created can hang, and `LOCK TABLE` does not stop writers. They are to be fixed in 1.2.10.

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

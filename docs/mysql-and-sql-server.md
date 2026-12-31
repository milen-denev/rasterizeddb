# MySQL and SQL Server compatibility

RasterizedDB serves the MySQL / MariaDB client protocol (`mysql_wire`) and
the SQL Server protocol (`mssql_wire`) beside PostgreSQL's, on the same
databases and roles. This document says how, what each dialect is
translated into, and where the answers would differ from MySQL's or SQL
Server's — which is refused rather than answered differently.

## How it is built

A MySQL or SQL Server connection does not have an engine path of its own.
Each one opens an in-process PostgreSQL session (`pgwire::proxied`) over an
in-memory pipe and talks to it as a PostgreSQL client would. The front end
owns three things:

- **The wire format**: MySQL packets, the handshake, text and binary rows;
  TDS packets, PRELOGIN/LOGIN7, tokens, RPC parameters.
- **The dialect**: a lexer for MySQL or T-SQL and token-level rewrites into
  the engine's SQL (`mysql/translate.rs`, `mssql/translate.rs`). Text is
  never substituted: a keyword inside a string or a quoted name is never
  touched.
- **The session statements** each protocol's drivers send: `SET`, `SHOW`,
  `USE`, `@@variables`; T-SQL's batches, variables and control flow.

Everything else — transaction blocks and their rollback when a connection
drops, savepoints, isolation levels, prepared statements, statement
cancellation, idle timeouts, the privilege gates — is the session pgwire
already runs, so it cannot drift from PostgreSQL's behaviour.

## Common to both

- **Names** are compared case-insensitively (both databases' default), by
  folding them to lower case. A result column is named as it was written in
  the select list (`SELECT UserId` returns `UserId`); `SELECT *` returns the
  names in lower case.
- **Text compares as bytes unless a column says otherwise** (over the
  MySQL protocol; for SQL Server see its section). The servers
  report `utf8mb4_bin` and `Latin1_General_BIN2` as their defaults, and a
  table's default collation (`DEFAULT COLLATE=…`, which `mysqldump` writes on
  every table) is not applied: existing schemas keep the answers they had. A
  *column's* own case-insensitive collation is the engine's
  ([collations](collations.md)): MySQL `…_as_ci` is `rdb_ci`, any other
  `…_ci` (`utf8mb4_0900_ai_ci`, `utf8mb4_general_ci`) is `rdb_ci_ai`; SQL
  Server `…_CI_AI` is `rdb_ci_ai` and any other `…_CI_…` `rdb_ci`. Such a
  column compares, sorts, is unique and is indexed without case, and the
  catalogs report it under its own collation. What the engine refuses for
  one (`GROUP BY`, `DISTINCT`, joins comparing it, …) is listed there.
- **Index names** are per table in both databases and per database here; an
  index made through either protocol is stored as `<table>__<name>` and shown
  under its own name.
- **An error inside a transaction fails only its statement** (each runs
  under a savepoint), as in both databases. A deadlock or serialization
  failure rolls the whole transaction back, as it does there.
- **Errors** carry the database's own numbers (MySQL 1062, 1146, 1054, …;
  SQL Server 2627, 208, 207, …), with the PostgreSQL SQLSTATE at the end of
  the message.

## MySQL / MariaDB

**Connection.** Protocol 4.1 with `CLIENT_DEPRECATE_EOF`, multi-statements
and multi-results; TLS on TCP and on the unix socket. Authentication is
`caching_sha2_password` against the role catalogue: a role's first login
sends its password over a secure channel and is checked against the stored
SCRAM verifier; later logins use the fast scramble against a hash kept in
memory (dropped when the password changes). There is no RSA key exchange,
so a first login over plain TCP is refused with a message saying to use TLS.
A client asking for another plugin (MariaDB's `mysql_native_password`) is
switched to this one.

**Statements.**

| MySQL | Sent as |
|---|---|
| `` `name` ``, `"str"` (no `ANSI_QUOTES`), `'it\'s'`, `x'ff'`, `b'101'` | names, standard strings, `bytea` |
| `LIMIT a, b` | `LIMIT b OFFSET a` |
| `/` | exact division (`a * 1.0 / b`); `DIV` is integer division |
| `<=>`, `&&`, `\|\|` (unless `PIPES_AS_CONCAT`), `!`, `REGEXP` | `IS NOT DISTINCT FROM`, `AND`, `OR`, `NOT`, `~` |
| `TRUE`/`FALSE` | `1`/`0` |
| `AUTO_INCREMENT` | `serial`/`bigserial`; the insert id comes back in the OK packet |
| `INSERT IGNORE`, `ON DUPLICATE KEY UPDATE … VALUES(c)`, `AS new` | `ON CONFLICT [(key)] DO NOTHING / DO UPDATE … excluded.c` |
| `REPLACE` naming every column | `ON CONFLICT DO UPDATE` |
| `UPDATE/DELETE … ORDER BY … LIMIT n` | by primary key in a subquery |
| `UPDATE t SET a = a + 1, b = a` | `b` is given the new `a`, as MySQL assigns one table's columns from left to right; `ON DUPLICATE KEY UPDATE` too. Refused where `a` was given a `DEFAULT` or a random value, or is read in a subquery |
| `SET sql_safe_updates = 1` | an `UPDATE` or `DELETE` with no `LIMIT` whose `WHERE` and `ON` name no column a key starts with is error 1175 |
| `/*!80036 … */` | its text; a comment when its version is above the server's |
| multi-table `UPDATE a JOIN b`, `DELETE a FROM a JOIN b` | `UPDATE … FROM`, `DELETE … USING`; a `DELETE` over an outer, `NATURAL` or `USING` join, or from a table after the first, by the table's key; also behind a `WITH`, unless it needs several statements (a `LEFT JOIN` update of the left table, a `DELETE` from several tables), which is refused. A CTE as the table written is error 1288 |
| `CREATE TABLE` with MySQL types, `KEY`, `UNIQUE KEY`, `ENUM`, table options | engine types, indexes, a `CHECK` for the `ENUM` |
| `CREATE TABLE t [AS] SELECT …` | `CREATE TABLE … AS`; a `?` that is a column has the type it was bound with |
| `ALTER TABLE … ADD/MODIFY/CHANGE/DROP …, FIRST/AFTER` | one engine `ALTER` per change |
| `IFNULL`, `IF`, `GROUP_CONCAT`, `DATE_FORMAT`, `DATE_ADD`, `JSON_EXTRACT`, `->>`, … | engine functions |
| `SQL_CALC_FOUND_ROWS` + `FOUND_ROWS()` | a count of the query without its `LIMIT` |
| `SHOW DATABASES/TABLES/COLUMNS/INDEX/CREATE TABLE/VARIABLES/…`, `DESCRIBE` | answered from the catalogue |
| `information_schema … TABLE_SCHEMA = 'db'` | the database name, as MySQL tools expect |
| `db.t` of another database | the statement runs in that database |
| NULL or 0 for an `AUTO_INCREMENT` column | the next id, as without `NO_AUTO_VALUE_ON_ZERO` |
| `EXPLAIN`, `FORMAT=JSON`, `FORMAT=TREE`, `ANALYZE` | the engine's plan in MySQL's form |
| `ANALYZE/CHECK/OPTIMIZE/REPAIR TABLE` | rows; `ANALYZE` and `OPTIMIZE` read the statistics again, the engine has no `CHECK` or `REPAIR` and says so |
| `ALTER DATABASE … CHARACTER SET/COLLATE` | checked, and changes nothing: a collation is a column's here |

`SET autocommit = 0` holds work in a transaction until `COMMIT`; DDL commits
what is open first, as in MySQL. `SET FOREIGN_KEY_CHECKS = 0` holds back
foreign keys a `CREATE TABLE` declares and adds them when it is switched back
on, which is how a `mysqldump` loads; `LOCK TABLES` is accepted and does
nothing. Comment-only queries answer OK.

**Databases.** A session belongs to one database. A statement that names
another one (`other.t`, `SHOW TABLES FROM other`, `information_schema` with
`TABLE_SCHEMA = 'other'`) runs there, as a transaction of its own:

- tables of two databases in one statement are refused (1235);
- inside a transaction, or with `autocommit = 0`, a write to another database
  is refused; a plain `SELECT` at `READ COMMITTED` is not. DDL commits first,
  as in MySQL;
- `USE` of another database inside a transaction is refused, `USE` of the open
  one is not; `USE information_schema` is 1049 (its views are read by their
  full name);
- a `TEMPORARY` table can only be in the open database;
- a cursor, `SELECT … INTO` and a value in a procedure read the open database
  only (1235);
- `information_schema`, `mysql`, `performance_schema` and `sys` hold views
  only: a write to a name in one is 1044, a read of a view that is not there
  1146 (1109 for `information_schema`);
- `CREATE DATABASE` and `DROP DATABASE` are run from `postgres` only;
- a read of `information_schema` with no database in its `WHERE` shows the
  open database. `SCHEMATA` and `SHOW DATABASES` show all of them.

**Definitions.** What a column is declared as (`INT UNSIGNED`, `ENUM`, `SET`,
`BIT(n)`, `TINYINT(1)`, a time's precision), its comment, its `ON UPDATE` and
its `CHECK`s are kept and shown by `SHOW COLUMNS`, `SHOW CREATE TABLE` and
`information_schema`, so a `mysqldump` loads again. A value outside an
`UNSIGNED` range or a `SET` is refused. A column made over PostgreSQL is shown
as the nearest MySQL type, and a time without a declared precision as
`(6)`, which it holds. What MySQL has no words for is named in a comment at
the end of `SHOW CREATE TABLE`; a view whose query it cannot say is shown in
the engine's SQL after a comment. `MODIFY` and `CHANGE` replace the whole
definition: a default, a comment or an `ON UPDATE` that is not said again
goes, and `AUTO_INCREMENT` numbers from past the largest id there is.

**System views.** `information_schema` has `TABLES`, `COLUMNS`, `VIEWS`,
`SCHEMATA`, `STATISTICS`, `KEY_COLUMN_USAGE`, `TABLE_CONSTRAINTS`,
`REFERENTIAL_CONSTRAINTS`, `CHECK_CONSTRAINTS`, `ROUTINES`, `TRIGGERS`,
`EVENTS`, `PARTITIONS`, `ENGINES`, `PLUGINS`, `CHARACTER_SETS`, `COLLATIONS`,
`PROCESSLIST`, the four `…_PRIVILEGES`, `FILES` and `COLUMN_STATISTICS`; `mysql`
has `user` and `db`. One about something this server has not (events, files,
histograms) is empty. A plain account sees its own connections and grants, the
definition of a view it may read, the tables it holds a privilege on (`SHOW
TABLES` lists every name), and not `mysql.user` (1142). `VIEWS` says which
views can be written and their check option. A trigger made
over PostgreSQL is not in `TRIGGERS`. The row counts of `TABLES` and
`SHOW TABLE STATUS` are the last `ANALYZE`'s; the next `AUTO_INCREMENT` of a
large table is NULL after a restart until a row is inserted.

**Sessions.** `SHOW PROCESSLIST` lists the connections of every protocol: a
MySQL client under its `CONNECTION_ID()`, any other session under its process
id, with its protocol as the `State`. `KILL` and `KILL QUERY` take either
number. The server's administrator reaches every session; a superuser those
in its own database, and a plain account its own user's in the database it is
in. A MySQL client can be ended from PostgreSQL
with `pg_terminate_backend` too. An ended connection stops what it runs, the
handlers and loops of a procedure included (1317), and is closed. So is one
that reads nothing of its answer for `net_write_timeout` seconds (60, and
settable), as in MySQL.

The temporary tables of a connection go with it, however it ends, in every
database it made them in. One that another session holds at that moment is
dropped once it can be. What a killed server leaves is dropped at its next
start; on a front-end node (`--frontend-upstream`), when that user next logs
in. On a server with replication or shards, a `##table` left this way stays.

A result's columns name the table and column they are of, with the key flags,
which a grid that edits rows needs. `EXPLAIN` leaves the key columns NULL: the
engine chooses an index as the scan runs. `SLEEP` is an item of a `SELECT`
without `FROM`, or `DO SLEEP(n)`; elsewhere it is refused.

**Kept by the front end** (the engine has none of these):

- **Stored procedures.** `CREATE [DEFINER=…] PROCEDURE`, `DROP PROCEDURE`,
  `CALL`, `SHOW PROCEDURE STATUS`, `SHOW CREATE PROCEDURE`. The body runs in
  the session: `IN`/`OUT`/`INOUT` parameters (`OUT` into `@variables`),
  `DECLARE`, `SET`, `IF`, `CASE`, `WHILE`, `REPEAT`, `LOOP` with labels,
  `LEAVE`, `ITERATE`, `SELECT … INTO`, cursors, `CONTINUE`/`EXIT` handlers
  (`NOT FOUND`, `SQLEXCEPTION`, `SQLWARNING`, `SQLSTATE`, codes), `SIGNAL`,
  `RESIGNAL`, nested `CALL`. `SELECT … INTO @v` works outside a procedure
  too; `INTO OUTFILE` is refused. A `CALL` answers with its queries' result sets
  and one OK, as MySQL does. Definitions are kept in the database's
  `__rdb_routines` table.
- **`CREATE TEMPORARY TABLE`**: a table for the connection, which hides a
  table of its name, outlives a rolled-back transaction, and goes when the
  connection closes or is reset. It is a real table under a name of its own
  (`__rdb_tmp_…`), so making one costs what making a table costs.
- **`ON UPDATE CURRENT_TIMESTAMP`**: recorded in `__rdb_mysql_on_update`;
  `UPDATE` and `ON DUPLICATE KEY UPDATE` set the column when an assigned
  value changes and the statement does not set it itself. Only statements
  sent over the MySQL protocol set it.
- **`LOAD DATA LOCAL INFILE`**, with MySQL's field, enclosure, escape and line
  options, a column list and `IGNORE n LINES`; one transaction. A server-side
  file (`LOAD DATA INFILE`) is refused as under `secure_file_priv`.
- **Server-side cursors**: `COM_STMT_EXECUTE` with a cursor type and
  `COM_STMT_FETCH` (Connector/J's `useCursorFetch`). The rows are read when it
  opens and wait in a temporary file for the client to fetch them.

**Full-text search** is the engine's (`to_tsvector`, `@@`, and a GIN index
over `to_tsvector(…)`). A `FULLTEXT` key (in `CREATE TABLE`, `ALTER TABLE …
ADD FULLTEXT`, `CREATE FULLTEXT INDEX`) is such an index over its columns
under the `simple` configuration, which lowercases and neither stems nor
drops words, as InnoDB's tokenizer does. `MATCH (cols) AGAINST (…)` reads the
same document, so the index answers it:

- natural language mode finds rows with any of the words; boolean mode takes
  `+`, `-`, `*` (prefix), `"phrases"` and `( … )` groups (`>`, `<`, `~` rank
  only, and are read as plain words);
- InnoDB's default stop words and words shorter than 3 or longer than 84
  characters are left out of the search, as InnoDB leaves them out of its
  index;
- where it stands as a condition it is one; read as a number (select list,
  `ORDER BY`, a comparison) it is the row's relevance, 0 when the row does
  not match. The scores are `ts_rank`'s, not InnoDB's, so rows that score
  close can come back in another order;
- a search string bound to a `?` is read at each execute;
- `MATCH` does not need a `FULLTEXT` key over exactly its columns, as InnoDB
  does (error 1191): without one the rows are scanned.

Tables whose names start with `__` are not listed by `SHOW TABLES`; a
PostgreSQL client sees them.

`INSERT … SELECT` reads any query: a table, a `VALUES ROW(…), ROW(…)` list, a
recursive CTE, and the engine's own `generate_series(1, 3) g` and `unnest(…)`.
`'x' || g` is `OR` unless `sql_mode` has `PIPES_AS_CONCAT`; a string there is
error 1064, which names `CONCAT`.

**Recursion.** A recursive CTE that goes past `cte_max_recursion_depth`
iterations (1000 until it is set, the non-recursive part being the first) is
error 3636 and its statement writes nothing. `SET [SESSION]
cte_max_recursion_depth = n` changes that for the session, in the views it reads
too. The engine's own end of 10,000 iterations stays above it. A recursive CTE
is made whole before the query reads it, so an outer `LIMIT` does not stop one
early. The hint `/*+ SET_VAR(cte_max_recursion_depth = n) */` is not read.

**Deferred constraints.** MySQL checks every key in its own statement and has
no `DEFERRABLE` or `INITIALLY DEFERRED`: on a `PRIMARY KEY`, `UNIQUE` or index
of `CREATE TABLE`, `ALTER TABLE` or `CREATE INDEX` they are error 1064, and so
is `SET CONSTRAINTS`. After a foreign key's `REFERENCES …` the clause reaches
the engine and is honoured. Declare a deferrable key over the PostgreSQL
protocol.

**Refused** (an error, never a different answer): stored functions, triggers
and events (they would run inside the engine's queries), generated columns,
`UPDATE`/`DELETE … LIMIT` on a table without a primary key, `SPATIAL` indexes,
full-text `WITH QUERY EXPANSION` and `WITH PARSER`, `PARTITION BY`, `CREATE TABLE … LIKE`, a
column list in front of `CREATE TABLE … SELECT`,
`XOR`, `LOAD DATA … SET`, a `REPLACE` that leaves columns out (MySQL resets
them to their defaults), `SELECT @v = @v + …` over more than one row (MySQL
folds it row by row; use `GROUP_CONCAT` or `SUM`), and
character sets other than `utf8mb4`/`utf8`/`ascii`/`binary`.

`BIGINT UNSIGNED` is a `bigint` (values past 2^63 are refused). A `BIT(n)` is
read as a number. A `SET`'s members are kept in the order they were written.

## SQL Server

**Connection.** TDS 7.4 with TLS carried inside PRELOGIN (each TDS packet
its own TLS record, as SQL Server sends them), or TDS 8.0 (`Encrypt=Strict`:
TLS first, ALPN `tds/8.0`; the client validates the certificate, so use a
real one or pin it). A client that asks for encryption gets the whole
connection encrypted; login-only encryption is not offered, so under
`--mssql-tls prefer` a client that declines encryption is served without it
(and sends its password in the clear), and under `require` it is refused.
The unix socket has no TLS. SQL Server authentication only.

**Requests.** SQL batches; RPC calls `sp_executesql`, `sp_prepare`,
`sp_prepexec`, `sp_execute`, `sp_unprepare`, `sp_reset_connection` (typed
parameters are bound through the engine, never written into the SQL);
API cursors (`sp_cursoropen`, `sp_cursorfetch`, …, which ODBC, OLE DB and
JDBC page by); transaction-manager requests
(`SqlConnection.BeginTransaction`); the reset-connection flag of pooled
connections; attention: a cancel, or a client's command timeout, stops a
running query, `WAITFOR` and a `WHILE` loop, and the connection goes on.

**`WAITFOR DELAY`** and **`WAITFOR TIME`** take `'hh:mm'`, `'hh:mm:ss'` or
`'hh:mm:ss.mmm'`, or a variable, up to 24 hours. A `statement_timeout` (the
server's, a role's or a tenant's) ends the wait as it ends any statement. A
time that is none is error 148.

**Batches** run as SQL Server runs them: statements need no `;`, and an
error ends as much of the batch as SQL Server 2022's does (checked error by
error against it, autocommit and `XACT_ABORT` off):

| error | what runs | an open client transaction |
|---|---|---|
| a compile error (102, 156, 170 syntax; 195, 4121 unknown function; 207 on a table that existed before the batch) | none of the batch: a batch that writes runs inside a savepoint, rolled back | stays open |
| 208, and 207 on a table the batch itself creates | the statements before it | stays open |
| 245, 241, 8114 (conversion), 2714 (name taken) | the statements before it | rolled back whole: the next `COMMIT` is 3902 |
| anything else (2627, 2601, 547, 515, 2628, 8152, 8115, …) | the rest of the batch goes on | stays open |

A key, NULL or truncation error is followed by info message 3621 ("The
statement has been terminated."), and the constraint errors carry SQL
Server's wording (2627 ends "The duplicate key value is (1).", 547 names the
table and column, 515 the column and `db.dbo.t`). Batches with transaction
statements, `USE`, database, partition or branch DDL, `WAITFOR`, `DROP`,
`XACT_ABORT ON` or `IMPLICIT_TRANSACTIONS` run statement by statement as
before; `SET CONFIG mssql.batch_transaction = off` turns the savepoint off
everywhere. A `##` global temporary table created inside `sp_executesql`
outlives the call. `DECLARE`/`SET @v`/`SELECT @v = …`, `IF … ELSE`, `BEGIN … END`, `WHILE`,
`BEGIN TRY … BEGIN CATCH` (with `ERROR_MESSAGE()` and friends), `PRINT`,
`RAISERROR`, `THROW`, `RETURN`, `EXEC('…')` and `EXEC sp_executesql` work.
`BEGIN TRAN` nests (`@@TRANCOUNT`) and the client is told of each
transaction with ENVCHANGE; `SET IMPLICIT_TRANSACTIONS ON` and
`SET TRANSACTION ISOLATION LEVEL` behave as there.

| T-SQL | Sent as |
|---|---|
| `[name]`, `"name"`, `N'…'`, `dbo.`/`db.dbo.` | names (the engine's one schema), strings; a dot inside a bracketed name (`[DenevCloud.ERP.Colors]`) is the name's own, stored as `․` (U+2024) and shown as `.`. A write that names a table of another database or server (`other.dbo.t`, `other..t`), to write or to read it, is refused: `USE` that database first |
| `CROSS APPLY (…) t`, `OUTER APPLY (…) t` | `CROSS JOIN LATERAL`, `LEFT JOIN LATERAL … ON true` |
| `TOP (n)`, `OFFSET … FETCH` | `LIMIT … OFFSET …`; `UPDATE/DELETE TOP` by primary key |
| `a + b` with a string side | `\|\|` |
| `IDENTITY(1,1)`, `SCOPE_IDENTITY()`, `@@IDENTITY` | `serial`, the captured value |
| `OUTPUT INSERTED.x` / `DELETED.x` | `RETURNING x` |
| EF Core's `MERGE … ON 1=0 WHEN NOT MATCHED THEN INSERT … OUTPUT` | a multi-row `INSERT … RETURNING` |
| `UPDATE a SET … FROM t a JOIN …`, `DELETE p FROM t AS p` | `UPDATE t AS a … FROM … WHERE`, `DELETE FROM t AS p`; a `DELETE` over an outer join or `APPLY` by the table's key |
| `WITH c AS (…) INSERT/UPDATE/DELETE …` | the statement as it is sent alone, the CTEs in front |
| `WITH c AS (…) DELETE FROM c`, `UPDATE c SET …` | the rows of the CTE's table, by its key |
| `ISNULL`, `LEN`, `GETDATE`, `DATEADD`, `DATEDIFF` (boundaries), `CONVERT(…, style)`, `IIF`, `CHARINDEX`, `COUNT` (an `int`), … | engine functions |
| `WITH (UPDLOCK)`, `WITH (XLOCK)` on a `SELECT` | `FOR UPDATE` (since 1.2.3; it was dropped before): the rows read stay locked until the transaction ends, so a read-then-write cannot lose another transaction's write. Not applied with aggregates, `GROUP BY`, `DISTINCT` or set operations |
| `WITH (HOLDLOCK)`, `WITH (REPEATABLEREAD)`, `WITH (SERIALIZABLE)` on a `SELECT` | `FOR SHARE` (since 1.2.3). The login needs the `UPDATE` right on at least one column of the table, besides `SELECT` |
| `WITH (NOLOCK)` and other hints, `OPTION (…)`, `ON [PRIMARY]`, `CLUSTERED` | dropped |
| `sys.tables/columns/objects/indexes/types/schemas/databases`, `INFORMATION_SCHEMA.TABLES/COLUMNS`, `OBJECT_ID`, `SERVERPROPERTY`, `@@VERSION` | built from the catalogue |

`master`, `model`, `msdb` and `tempdb` are the default database, so a
client can create and drop its own (`EnsureCreated`, `EnsureDeleted`).
Database names are found without case (`CREATE DATABASE [DenevColors]`
makes `denevcolors`, which a login naming `DenevColors` opens), and a
pooled connection's reset returns to the login's database after a `USE`.

**SET options.** `NOCOUNT`, `XACT_ABORT`, `IMPLICIT_TRANSACTIONS`,
`LOCK_TIMEOUT`, `ROWCOUNT`, `CONTEXT_INFO`, `FMTONLY`, `NOEXEC`, `PARSEONLY`,
`SHOWPLAN_*` and `TRANSACTION ISOLATION LEVEL` do what they do there. The
others that drivers and scripts send are accepted and change nothing, whatever
their value: `ANSI_NULLS` (`= NULL` is never true), `QUOTED_IDENTIFIER`
(`"x"` is always a name), the other `ANSI_*`, `ARITHABORT`, `ARITHIGNORE`,
`TEXTSIZE`, `DATEFORMAT`, `DEADLOCK_PRIORITY`, `STATISTICS`,
`IDENTITY_INSERT`, … Four are accepted at the value the engine works by and
refused at another (error 40000): `CONCAT_NULL_YIELDS_NULL ON`,
`NUMERIC_ROUNDABORT OFF`, `DATEFIRST 7`, `LANGUAGE us_english`. A name that is
no option, `SET CONSTRAINTS` and `SET ROLE` among them, is error 195.

**Deferred constraints.** T-SQL has none: `DEFERRABLE` or `INITIALLY DEFERRED`
on a `PRIMARY KEY`, `UNIQUE` or index is error 102. After a foreign key's
`REFERENCES …` the clause reaches the engine and is honoured.

**A CTE as the target of a write.** `WITH c AS (SELECT *, ROW_NUMBER() OVER
(PARTITION BY email ORDER BY id) AS rn FROM t) DELETE FROM c WHERE rn > 1`
and `UPDATE c SET …` write the one table the CTE reads, directly or through
another CTE, with `TOP`, `WHERE`, `ORDER BY`, renamed columns, joins behind it
and `OUTPUT`. The table needs a primary key or a unique key of `NOT NULL`
columns: without one two equal rows cannot be told apart, and the write is
refused. `DISTINCT`, `GROUP BY` or an aggregate in the CTE is error 4403, a
set operation 4426, several tables 4405 (also where SQL Server would write
one of them), a computed column assigned 4406. An `INSERT` or a `MERGE` into
a CTE is refused. A `datetime2(7)` column the statement reads through a CTE
is refused, as in a `SELECT`.

A row another session changes between the CTE's reading and the write is
waited for and never written over: the statement then runs again, so two
workers that take the next row of a queue this way get two rows. After a few
times, and inside a transaction under `SET XACT_ABORT ON` at once, it ends in
error 1205, where SQL Server's update locks would have made it wait before it
read. The hints `UPDLOCK` and `READPAST` in such a CTE change nothing: a row
another session holds is waited for, not passed over.

**Computed rows.** `GENERATE_SERIES(1, 3)` gives a column `value`, also inside
`INSERT … SELECT`; `SELECT g FROM GENERATE_SERIES(1, 3) g`, PostgreSQL's
spelling, works where it is the query's only relation; `ORDER BY g` reads
an output column named `g` before the relation's. A CTE that reads itself is recursive
without a word for it.

**Recursion.** As in SQL Server, a recursive CTE that goes past 100 levels,
its anchor being level 0, is error 530 and its statement writes nothing.
`OPTION (MAXRECURSION n)` sets another number for its statement alone, from 1
to 32767, and 0 for none; above that is error 310. The number is the
statement's: it holds for the views it reads, and in the view itself `OPTION`
is error 156. What only asks for a query's columns (`SET FMTONLY ON`,
`sp_describe_first_result_set`, a view's in `sys.columns` and
`INFORMATION_SCHEMA.COLUMNS`) is not held to it. Four things differ:

- the engine ends every recursion past 10,000 levels with an error, also under
  `MAXRECURSION 0` or a number above it;
- a recursive CTE is made whole before the query reads it, so a `TOP` does not
  stop one that goes on past the limit;
- it is made whole to tell a query's columns too, where SQL Server runs
  nothing: that takes its time, and one past the engine's 10,000 levels has no
  description, and its view's columns are listed as `nvarchar`;
- a front-end node in front of a cluster of 1.2.9 or older has no such limit
  there, only the engine's: upgrade the shards first.

The limit reaches the engine as the session parameter `rdb.recursion_levels`
(levels with the anchor's, so 101 for `MAXRECURSION 100`). A PostgreSQL or
native client has none unless it sets that.

**Limits and plans.** `SET ROWCOUNT n` (JDBC's `setMaxRows`) ends every
result set after `n` rows until `SET ROWCOUNT 0` or the pooled connection's
reset. A write of at most `n` rows runs; one of more is undone and refused,
where SQL Server writes `n` rows and leaves the rest (use `TOP`), and `MERGE`
is refused while the limit is set. Under `SET SHOWPLAN_XML`, `SHOWPLAN_ALL`
or `SHOWPLAN_TEXT ON`, `SET NOEXEC ON` and `SET PARSEONLY ON` nothing runs. A
SHOWPLAN answers each statement's text and kind in the shape tools read, with
no operators and no costs; `EXPLAIN` over the PostgreSQL protocol gives the
engine's plan.

**The catalogue** is built when it is read. Beside the views in the table
above there are the ones management tools read: `sys.views`,
`sql_modules`, `check_constraints`, `default_constraints`,
`identity_columns`, `partitions`, `parameters`, `extended_properties`,
`filegroups`, `database_files`, `master_files`, `database_principals`,
`server_principals`, `database_permissions`, `database_role_members`,
`configurations`, `dm_exec_sessions`, `dm_exec_requests`,
`dm_exec_connections`, `dm_os_host_info` and others. A view about something
the engine lacks (assemblies, table types, partition functions, keys and
certificates, audits, …) is there and has no rows. `partitions.rows` is the
engine's estimate. A login that is not a superuser sees the views and checks
of tables it has a privilege on, definitions it may read, and its own
user's sessions in the database; `dm_exec_connections` is error 300 to it. A transport the engine
does not know is NULL there.

`KILL n` ends the session that `sys.dm_exec_sessions` lists as `n`, of any
protocol, as `pg_terminate_backend` does, and by the same rights. The ended
client's batch stops, past any `CATCH`, with error 596, and its connection is
closed. A session number is the engine's process id cut to a `smallint`: when
two sessions share one, `KILL` refuses it and `pg_terminate_backend(pid)`
takes the whole id.

A client may read an answer as slowly as it likes, as with SQL Server, where
its statements have no time limit. Where they have one (`statement_timeout`,
the database's own), a client that reads nothing until ten seconds past it is
disconnected.

The help procedures `sp_help`, `sp_helptext`, `sp_helpindex`, `sp_columns`,
`sp_tables`, `sp_pkeys`, `sp_databases`, `sp_who`, `sp_who2`, `sp_spaceused`
(the rows; no sizes) and `sp_describe_first_result_set` answer from it.
`sp_addextendedproperty`, `sp_updateextendedproperty` and
`sp_dropextendedproperty` keep `MS_Description` alone, as the engine's
`COMMENT ON`; `fn_listextendedproperty` and `sys.extended_properties` read it.

**Views.** `CREATE VIEW`, `CREATE OR ALTER VIEW` and `ALTER VIEW` keep the
text they were written with. `INFORMATION_SCHEMA.VIEWS` says `NO` under `IS_UPDATABLE` of
every view, as SQL Server does, also of one that can be written. As in the engine, altering a view may add
columns at its end, not drop or rename those it has.

**Names show as declared.** The engine folds identifiers to lower case;
the front end records each table's, column's, constraint's, index's and
database's spelling (CREATE TABLE, ALTER … ADD, CREATE INDEX, CREATE
DATABASE, sp_rename) in `__rdb_tds_names` and shows it in result columns,
`FMTONLY`, `sp_tablecollations`, `sys.*`, `INFORMATION_SCHEMA`, `DB_NAME()`
and error messages. Catalogue lookups (`TABLE_NAME = @t`) ignore case. A
database made before a build recorded names shows folded names; run the
script that made it through `EXEC sp_rdb_record_names @script = N'…'`
(for EF Core, `dotnet ef migrations script --idempotent`): its CREATE
TABLE, ALTER TABLE … ADD, CREATE INDEX and sp_rename statements, also
inside `IF … BEGIN … END` and `EXEC(N'…')`, are read for their names and
not run.

**Errors** carry SQL Server's numbers and wording: 547 for a foreign key
(`The INSERT statement conflicted with the FOREIGN KEY constraint …`),
2627 for a PRIMARY KEY or UNIQUE constraint, and 2601 for a unique index
(`--mssql-unique-index-error 2627` reports those as 2627 for applications
testing only that number).

**uniqueidentifier orders as SQL Server's**: its last six bytes first,
then bytes 8-9, 7-6, 5-4 and 3-0, where PostgreSQL's `uuid` orders by its
bytes. A `uniqueidentifier` column a `CREATE TABLE` or `ADD COLUMN` makes
takes the engine's `rdb_guid_order` ([collations](collations.md)): `ORDER
BY`, `<`, `>`, `BETWEEN`, `min`/`max` and window `ORDER BY` follow it
(keyset paging by a GUID pages as on SQL Server), through a hidden key
column beside it; equality, joins, keys, foreign keys and indexes stay on
the column itself. Grouped and DISTINCT queries, derived tables and CTE copies keep the order
(a grouped or DISTINCT join ordered by one is refused). `--mssql-guid-order binary` makes such columns
order by their bytes instead. Tables made before this build order by bytes
until made again.

**Time to 100 ns.** `datetime2`, `datetimeoffset` and `time` keep the
precision they declare: 0 to 6 are the engine's `timestamp(p)` /
`timestamptz(p)` / `time(p)`, rounded as SQL Server rounds; 7, theirs when
none is written (EF Core's `DateTime`), keeps its seventh digit in a hidden
`__t7_<column>` beside the column: how far the value lies from the
microsecond the column holds, worked out by the engine's own parser
(`__rdb_t7_digit`). Every way a statement reads such a column gives SQL
Server's answer or is refused (0A000), never one to the microsecond:
- exact: the column read whole (as `datetime2(7)`, through `*`, aliases,
  joins, derived tables, set-op branches); `=`, `<>`, `<`, `<=`, `>`, `>=`
  with the value on either side, `IN`, `NOT IN`, `BETWEEN`, `IS NULL`,
  CASE, join conditions, UPDATE/DELETE conditions; ORDER BY, GROUP BY,
  `min`/`max`, `DATEADD` in a select list, `CAST`/`CONVERT` to text (styles
  121, 126 included); `YEAR`, `MONTH`, `DAY`, `EOMONTH`, `DATEPART`,
  `DATENAME`, `DATEDIFF` of a microsecond or more and `CAST(… AS date)`,
  read from the value's own microsecond (the year's last 100 ns is still
  that year); writes by INSERT VALUES, EF Core's MERGE, UPDATE SET (also
  from another such column or a `DATEADD` of one) and SqlBulkCopy;
- refused: `COUNT(DISTINCT c)` (`SELECT COUNT(*) FROM (SELECT DISTINCT c
  …)`, EF Core's form, is exact), `ISNULL`/`COALESCE` and other expressions
  over the column, the column in an `IN (SELECT …)`, INSERT … SELECT into
  one, nanosecond date parts.
A parameter or variable with a seventh digit that `SELECT … INTO` would make
a column of is refused as well: the new column would not keep it.
PostgreSQL clients read the microsecond. Every time column is sent at
scale 7. Tables made before this build keep microseconds until made again.

**NULLs sort as SQL Server's**: first ascending, last descending (NULL is
its least value), in ORDER BY, windows and `WITHIN GROUP`; a key that
cannot be NULL is sent as written, and keeps the scan's own sort.

**TRY_CAST / TRY_CONVERT** are NULL where the value's text does not read as
the type (`pg_input_is_valid`). A value of another type is judged by its
text, a number after it is cut: `TRY_CAST(1.5 AS int)` is 1.

**Text is case-insensitive by default**, as under SQL Server's default
collation: a text column a `CREATE TABLE` or `ADD COLUMN` makes without a
`COLLATE` takes the engine's `rdb_ci` ([collations](collations.md)), so
`=`, `LIKE`, `IN`, keys, foreign keys, `GROUP BY`, `DISTINCT`, joins,
`ORDER BY` and windows ignore case. Each such column carries a hidden key
column beside it. `--mssql-collation bin` makes such columns compare by
their bytes instead. What the engine still refuses over one is listed
there.

**EF Core**: EF Core 10's SqlServer provider runs unchanged: `APPLY`
shapes (`Take`/`First` in projections and filtered `Include`), batched
inserts, `EnsureCreated`/`EnsureDeleted`, ASP.NET Identity's schema,
`Migrate()` with its `sp_getapplock` lock, idempotent scripts,
`RenameIndex`, `DropColumn`/`AlterColumn` (`sys.default_constraints` has
the columns their scripts read), savepoints under `EnableRetryOnFailure`.
A unique index filtered by `key IS NOT NULL [AND …]` over its own key
columns (what EF puts on every unique index over a nullable column) is
the plain unique key, since a unique key here never compares NULLs equal;
a filtered index that is not unique is built over every row.

**Kept by the front end** (the engine has none of these):

- **Stored procedures**: `CREATE [OR ALTER] / ALTER / DROP PROCEDURE`, `EXEC`
  with positional and named arguments, defaults, `OUTPUT` and the return
  status, and calls by RPC (`CommandType.StoredProcedure`, with `OUTPUT` and
  return-value parameters). Each call has its own variables; `#tables` it
  makes go when it returns; nesting stops at 32. Procedures show in
  `OBJECT_ID`, `sys.objects`, `sys.procedures`, `sys.sql_modules` and
  `INFORMATION_SCHEMA.ROUTINES`. Definitions are kept in `__rdb_routines`.
- **`#temp` tables, `##global` ones and table variables** (`DECLARE @t
  TABLE`): real tables named per connection (`__rdb_tmp_…`), dropped when
  their batch, procedure or connection ends, or when a pooled connection is
  reset. Making one costs what making a table costs. A table variable is
  rolled back with a transaction here, where SQL Server keeps its rows.
- **Cursors**: `DECLARE … CURSOR [LOCAL] [SCROLL|STATIC|FAST_FORWARD] FOR
  SELECT`, `OPEN` (which reads the rows), `FETCH NEXT/PRIOR/FIRST/LAST/
  ABSOLUTE/RELATIVE [INTO]`, `@@FETCH_STATUS`, `CLOSE`, `DEALLOCATE`.
  Updatable cursors (`FOR UPDATE`, `WHERE CURRENT OF`) are refused. An API
  cursor too reads its rows when it opens and is read-only, whatever kind the
  client asks for; the client is told so.
- **`MERGE`** with `WHEN MATCHED [AND …] THEN UPDATE/DELETE`, `WHEN NOT
  MATCHED [BY TARGET] THEN INSERT`, `WHEN NOT MATCHED BY SOURCE [AND …]`,
  from a table, a subquery, `VALUES` or the CTEs of a `WITH` in front, which
  its conditions may read too: run atomically as statements the
  engine has; a target row matched twice is error 8672.
- **A parameter or variable that is a column** of `SELECT … INTO`, or of a
  `MERGE`'s source or CTE, has its declared type there (`decimal(9, 2)`,
  `nvarchar(20)`), a NULL too; one without a length (`varchar`) is not cut.
- **A number's parameter or variable** has its declared type wherever a
  statement reads it, whatever its value: `@f / 2` over a `float` 5 is 2.5 in
  a select list, a `WHERE`, a `SET` or a procedure, and `@p + 1` over an
  `int` is an `int`, and past it error 8115 as in SQL Server (`@p * 100000`;
  declare it `bigint`, or cast it). A value sent for a parameter that its
  whole-number type does not hold is a `bigint`; one assigned to a variable is
  held as the variable is declared (`DECLARE @i int = 2.7` is 2, a `decimal`
  is rounded to its places) or is an error. A blank string that stands for
  one in a select list (`ISNULL(@p, '')`, a `CASE` branch) is 0, but for a
  `decimal`, which SQL Server refuses too. Arithmetic of a `real` and a whole
  number is a `float`, where SQL Server's is a `real`; a quotient's scale is
  the engine's.
- **A number with a fraction becomes a whole one** by being cut toward zero,
  as in SQL Server: in `CAST`, `CONVERT` and `TRY_CAST` to a whole-number
  type, in a value an `INSERT`, `UPDATE` or `MERGE` stores in such a column
  (`SET n = @d / 2` over 5 stores 2), and where a function takes an `int`
  (`LEFT(s, @d / 2)`). It is rounded, as PostgreSQL rounds it, in an
  `INSERT … SELECT *`, and in one that has both a subquery and a `DISTINCT`,
  `GROUP BY` or `UNION`. The cut is written with `trunc`, so a view, a
  default or a `CHECK` made this way is read by earlier releases and by
  PostgreSQL. A value of a type not known when the statement is translated
  (a view's column, an unknown function's result) is cut where `pg_typeof`
  says it is a number; a text that holds a fraction, `'2.7'`, is refused, and
  NULL to `TRY_CAST`, as in SQL Server.
- **`ROUND` in a view, a default or a `CHECK`** is kept as an internal
  function that keeps the argument's type and scale, as SQL Server does.
  Every release of the engine reads it; a `pg_dump` of such a definition is
  not one PostgreSQL loads.
- **`FOR JSON PATH/AUTO`** (`ROOT`, `INCLUDE_NULL_VALUES`,
  `WITHOUT_ARRAY_WRAPPER`, nested `FOR JSON`) and **`FOR XML PATH`** (with
  `TYPE` and `.value('.', …)`, which `STUFF((… FOR XML PATH('')), 1, n, '')`
  string joins use).
- **Bulk load**: `INSERT BULK` and the bulk-load message `SqlBulkCopy` and
  `bcp` send, in one transaction; `SET FMTONLY ON` answers a query's
  columns as the table declares them.

**Full-text search** is the engine's. `CREATE FULLTEXT INDEX ON t (cols) KEY
INDEX …` makes two GIN indexes over the columns' text: `simple` (words as
written, without case) for `CONTAINS`, `english` (stemmed, stop words out) for
`FREETEXT` and `FORMSOF(INFLECTIONAL, …)`. Catalogs, stop lists and
`ALTER FULLTEXT INDEX … ENABLE / START … POPULATION / SET CHANGE_TRACKING` are
accepted and change nothing: the index is current after every write.

- `CONTAINS(col | (cols), condition)`: words, `"phrases"`, `"prefix*"`,
  `AND`/`&`, `OR`/`|`, `AND NOT`/`&!`, parentheses, `FORMSOF(INFLECTIONAL,
  …)`, `FORMSOF(THESAURUS, …)` (the words themselves: there is no
  thesaurus), `NEAR((a, b), n [, TRUE])` with `n` up to 20 or no distance,
  `a NEAR b`, `ISABOUT(…)` (weights rank only);
- `FREETEXT(cols, text)`: any of the words, stemmed;
- `CONTAINSTABLE` / `FREETEXTTABLE (table, cols | *, …, [top_n])`: `KEY`
  (the primary key) and `RANK` (0–1000, from `ts_rank`, not SQL Server's
  statistic);
- the condition may be a literal, a variable or a parameter.

There is no noise-word list for `CONTAINS` (`"the"` finds rows with "the"),
and `CONTAINS(*, …)` is refused (name the columns; the table-valued forms take
`*`). `ALTER FULLTEXT INDEX … ADD/DROP` is refused: drop the index and create
it again.

**Application locks**: `sp_getapplock`, `sp_releaseapplock` and
`APPLOCK_TEST`, per database and in this server only, owned by the
connection or its transaction and released when either ends.

`OPENJSON(json [, path]) [WITH (column type [path] [AS JSON], …)]` reads JSON
the statement carries (a literal, a parameter or a variable), which is how EF
Core passes a list (`ids.Contains(x)`): its rows are written into the
statement, an object's members in the order written, and
`x IN (SELECT value FROM OPENJSON(@ids) WITH (…))` becomes the list itself.
Over a row's JSON (`OPENJSON([t].[Tags])`, EF Core's collections kept in a
column) it is read by the engine: after `CROSS APPLY` / `OUTER APPLY` as a
`LATERAL` join, as the relation of a subquery (`(SELECT COUNT(*) FROM
OPENJSON(col) …)`), and under `EXISTS` and `IN`. That form reads a JSON
array only (an object is an error) and refuses `NOT IN`.

`COL_LENGTH('table', 'column')` is the column's length in bytes as SQL Server
counts it, NULL for none such. Text is the engine's one kind, shown as
`nvarchar`, so a length declared as `varchar(n)` also reads 2n.

**Restarts under a connection pool.** The server acknowledges TDS session
recovery, so Microsoft.Data.SqlClient (with its default `ConnectRetryCount`)
finds a connection broken by a server restart before it sends a command and
reconnects by itself: the session's database and its `SET NOCOUNT`,
`XACT_ABORT` and `IMPLICIT_TRANSACTIONS` come back. A connection holding
what cannot come back (an open transaction, a `#table`, a cursor, a session
application lock) reports the break instead.
`dotnet/test/tds-reconnect-e2e.sh` runs this against a real SqlClient.

**Refused**: `MERGE … OUTPUT` (other than EF Core's insert form) and a `MERGE`
that updates a column its `ON` reads, `FOR XML RAW/AUTO/EXPLICIT`, stored
functions and triggers, `rowversion`, computed columns, sequences, synonyms, unique indexes
with any other filter, `APPLY` of a table-valued function other than `OPENJSON`, `OPENJSON` over a
row's JSON in a plain join,
`TOP … PERCENT/WITH TIES`, `INSERT TOP`, `UPDATE`/`DELETE TOP` over a join, an
outer join in `UPDATE … FROM`, `OUTPUT … INTO`, `SELECT @v = @v
+ … FROM` over more than one row, and Windows authentication.
`TRY_CAST`/`TRY_CONVERT` raise the conversion error where SQL Server would
return NULL.

**Known differences from SQL Server 2022**, measured and left as they are:

- `0x1E = 0x1E00` is true in SQL Server (it pads the shorter binary with
  zero bytes when comparing) and false here. `binary(n)` values are padded
  at `CAST`, not when a column stores them, and the two would have to change
  together.
- Table columns declared `binary(n)` are described to clients as
  `varbinary(max)`.
- `10e0 % 3` returns a value here, where SQL Server fails with error 402
  (no modulo of a `float`).
- Arithmetic between two `tinyint` values is a `smallint`: `200 + 100` is
  300, where SQL Server fails with 8115. `ISNULL(@smallint, 0)` is an `int`.
- A float-to-integer overflow fails with 8115 here, SQL Server's 232.
- `1.0/3` comes back at a different scale (the engine's NUMERIC rules, not
  SQL Server's precision-and-scale arithmetic).
- The "String or binary data would be truncated" error (2628) does not name
  the table, column and value: the engine does not pass them to the front
  end.
- A `datetimeoffset` keeps its moment, not the offset it was written with: it
  is read back at offset `+00:00`.

## Verified with

`mysql` 8.4 and `mariadb` 11.4 clients (TCP, TLS, unix socket, `LOAD DATA
LOCAL INFILE`), a `mysqldump` from MySQL 8.4 loaded as is, sqlx-mysql
(prepared statements, binary rows, procedures), MySQL Connector/J 9.1
(server-side cursors), SQLAlchemy 2 + PyMySQL (ORM), Microsoft.Data.SqlClient
7.1 (`SqlBulkCopy`, stored procedures by RPC), Dapper, EF Core 10, tiberius,
and ODBC Driver 13 `sqlcmd`. `rasterizeddb_compat/tests/mysql_protocol.rs`
and `mssql_protocol.rs` run in the compat suite; the client harnesses are in
`.claude/reviews/wire-compat`.

## Not offered

Applying a table's or database's default case-insensitive collation to its
columns (MySQL's and SQL Server's own default behaviour): it would change the
answers of every schema loaded so far, and the engine still refuses grouping
and joins over such columns.

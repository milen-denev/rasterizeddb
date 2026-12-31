# PostgreSQL compatibility

RasterizedDB speaks the PostgreSQL wire protocol, so the practical question is
not "does it implement SQL" but "does it accept the SQL a real application
sends". The `rasterizeddb_compat` crate answers that empirically: it models a
slice of a production schema (`pms`) as sea-orm entities, and probes one
language feature per raw-SQL statement.

```
cargo run -p rasterizeddb_compat --bin capabilities   # the matrix
cargo test -p rasterizeddb_compat                     # regression guard + ORM tests
cargo run -p rasterizeddb_compat --example probe_one -- "<sql>"
```

## Status

**100 / 100 probes pass.** sea-orm performs find-by-id, filtered and ordered
queries, paging, inserts and updates including `NULL`, and related-entity loads
through joins.

## Upgrading across the `write_order` fix

`TableSchema::add_field` used to derive `write_order` and `offset` by re-reading
the field file through a handle obtained from `create_new`. Whether that read
saw the fields already written depended on the storage provider:

- `MemoryStorageProvider::create_new` returns a **fresh, unshared buffer**, so
  the read always came back empty and every column was written with
  `write_order: 0` and `offset: 0`.
- `LocalStorageProvider` reopens the real file, so file-backed tables got the
  correct `0, 1, 2, …`.

Since `schema_id` *is* `write_order`, identical write orders made every column
compare equal, and a `SELECT` could be served the `WHERE` clause's columns
instead of the ones it asked for. That made every in-memory database — which is
what `--in-memory` and the compat harness run — return wrong columns, while
file-backed databases were unaffected. Deriving both values from `self.fields`
removes the provider dependency entirely.

Field records written before the fix still carry whatever they were given, so an
in-memory-derived data directory created by an older binary will load with the
broken ordering. The
write-ahead log stores *physical* redo — bytes at an offset in a file — and
knows nothing about schema, so replaying an old log under a new binary would
faithfully restore old-layout bytes that the new schema then reads at new
offsets. If a directory does have to cross this change, shut down cleanly first
so the log is empty, then upgrade.

## No downgrade past `character(n)`

**A database this binary has written must not be opened by an older one.**
The declared lengths of `character(n)` and `character varying(n)` columns,
and the precision of `timestamp(p)`-style columns, are recorded as marker
records whose length an older binary ignores. It does read the
`character(n)` marker itself — by its name, which is why it treats a CHECK
on such a column as unenforced when the table is created — but not the
length in it, and not the `character varying(n)` and precision markers at
all. So it opens the table and treats those columns as plain text and
full-precision times:

- it stores `'ab  '` beside a stored `'ab'` in a `character(4)` primary
  key;
- it takes `'toolong'` into a `character(3)`;
- it keeps sub-second digits a `timestamp(0)` would round;
- it lets a row past a CHECK through padding: under `CHECK (c3 <> 'zz')`
  it refuses `'zz'` but accepts `'zz '`, which it compares as text.

Back on this binary every such row is still there and nothing reports it:
two rows with key `'ab  '`, one of them unreachable by key, a `'toolong'` in
a `character(3)`, and a `'zz '` that violates the CHECK it was written
under, which survives reopening because a CHECK is enforced on writes, not
re-validated on open. No version stamp exists that an older binary refuses
(the partitioned-table guard works only because those tables have no file
under their own name), so this is not guarded: back up before upgrading, and
restore that backup rather than downgrading.

## Type system

Types are stored fixed-width and ordered by `memcmp` wherever an ordering is
meaningful, because the comparison evaluator, the fingerprint index and the
zone-map bounds all operate on raw column bytes. A type needing a bespoke
comparator would have to be special-cased in three places and would fall out of
the filter index entirely.

| SQL | storage | notes |
|---|---|---|
| `UUID` | 16 bytes, network order | `memcmp` reproduces canonical text order |
| `INET` / `CIDR` | 18 bytes: `[family][addr(16, BE)][prefix]` | sorts by family, then address, then netmask. A `CIDR` column is an `INET` with a flag in its field record: same bytes, keys and comparisons; described as `cidr` (OID 650), always printed with its netmask, and refused with bits set right of the mask (22P02) |
| `NUMERIC` / `DECIMAL` | `i128` at a fixed scale of 9 | one scale keeps it comparable as an integer |
| `TIMESTAMPTZ` | `i64` microseconds from the Unix epoch | little-endian, so it compares as a signed integer |
| `TIMESTAMP` | the same eight bytes, flagged in the field record | a literal's zone is discarded, not applied (below) |
| `BYTEA` | variable width, same mechanism as `TEXT` | distinguished only so the wire reports `bytea` |
| `TEXT[]` | Postgres' binary array form, variable width | the element OID lives in the value, so one type serves arrays of anything. A `json[]` or `jsonb[]` column holds its documents this way too (below) |

### `timestamp` and `timestamptz`

`TIMESTAMP` (and `TIMESTAMP WITHOUT TIME ZONE`, `TIMESTAMP(p)`) is
PostgreSQL's `timestamp`: a wall-clock time. A zone written in a literal is read
and **discarded**, as `timestamp_in` discards it, so
`'2024-01-01 10:00:00+02'` stores 10:00. `TIMESTAMPTZ` (and `TIMESTAMP WITH TIME
ZONE`, and this engine's own `DATETIME`) is an instant: the same literal stores
08:00 UTC. A `TIMESTAMPTZ` literal with no zone is read in the session's
`TimeZone`, and the value is shown in it. The zone is UTC until the client sends
one when it connects or runs `SET TIME ZONE`. What a table declares (a
`DEFAULT`, a `CHECK`, a generated column) reads a literal with no zone as UTC in
every session. Every path a literal reaches a column by
reads it this way: `INSERT` (single- and multi-row, `DEFAULT`, `ON CONFLICT DO
UPDATE`), `UPDATE`, a backfilled `ADD COLUMN … DEFAULT`, and every predicate
compared with the column (the scan, `IN`, `BETWEEN`, the filter and secondary
indexes, a prepared statement's bound text, a `CASE` condition).

On the wire a `timestamp` column is described as `timestamp` (OID 1114) and
shown with no offset, `2021-01-01 00:00:00`; a `timestamptz` keeps OID 1184 and
its offset, `+00` in a UTC session. The description and the value are formatted from one type
(`DbType::TIMESTAMP`), on every path that describes a column: a plain select, a
join, `MIN`/`MAX`, a CTE or derived table, `RETURNING`, a window,
`information_schema.columns` (`timestamp without time zone`), and a parameter
compared with or written into the column. A typed driver therefore decodes it as
a naive date-time (sqlx `NaiveDateTime`, tokio-postgres `Type::TIMESTAMP`) and
refuses to read it as an instant, as against PostgreSQL. So is an
expression that yields the column's value (`CASE … THEN ts`).

A literal typed by a cast or a type name (`'… 10:00+02'::timestamptz`,
`TIMESTAMP '…'`, `CAST('…' AS timestamp with time zone)`) is read at that type
when the statement arrives and rewritten with no zone left to read two ways:
the UTC time with `+00` for `timestamptz`, the wall-clock time for `timestamp`
(`sql_scan::zone_free_timestamp_literals`). Written into a text column such a
literal is shown as PostgreSQL shows its type as text (`… 08:00:00+00`,
`… 10:00:00`). Every reader of the literal then
agrees on it: the write path, a predicate, an index lookup, a stored `DEFAULT`
or `CHECK`. A parameter sent as text with a declared type of `timestamptz`
(OID 1184) or `timestamp` (1114), or bound to `$n::timestamptz`, is read the
same way. A bare literal (`'… 10:00+02'`) takes its type from the column or the
comparison it meets, as an unknown-typed literal does in PostgreSQL.

`ALTER COLUMN … TYPE timestamp` / `TYPE timestamptz` is refused while the
column's `DEFAULT`, or a `CHECK` naming it, holds a literal with a zone: the new
type would read that text as another value, where PostgreSQL keeps the value it
stored. Restate the default or check without the zone first.

The column is a `DATETIME` whose field record carries a flag in its spare type
byte (`SchemaField::without_time_zone`). A build from before the flag reads the
record as `timestamptz`, which is what it always took the column for.

**No downgrade after creating a `timestamp` column.** An older build opens such
a table, but reads the column as `timestamptz` (zones applied, `+00` shown),
and its next schema change on the table (an `ADD COLUMN`, a rewrite) writes the
field records back without the flag: back on this build the column is then
`timestamptz` for good, with nothing to say it changed. There is no cheap
guard: an older build reads only the record's low type byte and checks nothing
else, so nothing this build writes can make it refuse the table. Downgrade only
a database that never ran `CREATE` or `ALTER` with `TIMESTAMP` here, or restate
the flag afterwards with `ALTER COLUMN … TYPE timestamp`.

**Data written before this change.** Until then both spellings were one type,
so a literal with a zone written into a `TIMESTAMP` column was converted to UTC:
`'… 10:00:00+02'` was stored as 08:00. Such values cannot be told apart from
ones written without a zone, and nothing rewrites them. A table created before
the change also has no flag, so its `TIMESTAMP` columns keep behaving as
`timestamptz` until `ALTER TABLE … ALTER COLUMN c TYPE timestamp` sets it (which
moves no value). If an application wrote zoned literals into such a column, the
affected rows are off by the zone they were written with; correct them with an
`UPDATE` once the column is flagged (for a `+02` source:
`SET c = c + interval '2 hours'`), or reload them from their source. Literals
without a zone, and values bound in the binary format, were stored right.

`BYTEA` and `ARRAY` report `STRING` as their *physical* type, so the row writer,
the fetch path and the in-place-update path need no knowledge of them; only the
wire layer, which reports the declared type, tells them apart. Neither is
indexed: they share `STRING`'s storage but have no comparator, so indexing them
would store values no query could match.

**`json[]` and `jsonb[]` columns.** Each element is a document: one that is not
JSON is refused (22P02), and `to_json` of the array nests them. A `jsonb[]` is
compared by its documents' values, as in PostgreSQL: `{"a": 1}` and
`{"a": 1.0}` are one. A column declared before 1.3.0 holds `text[]`, compares
as that and still reads as that; `ALTER TABLE t ALTER COLUMN c TYPE jsonb[] USING
c::jsonb[]` makes it one of documents.

### The types a result is described with

A `varchar(n)`, a `numeric(p,s)` and a `char(n)` are described with their
length or precision, as in PostgreSQL, also when the column is read through a
derived table, `LATERAL`, a `WITH`, a set operation, a view, a scalar subquery
or a temporary table, or comes out of a cast, `coalesce`, `CASE` or an array.
So are the digits of a `timestamp(p)` and a `time(p)`. `CREATE TABLE ... AS`
declares its columns with them.

The catalogues' columns are `oid`, `name`, `"char"` and arrays of these on the
wire, those of `information_schema` `name` and `varchar`; `x::oid`, `x::name`
and `current_user` are described so too. A binary `oid` is four bytes. A typed
driver reads them as from PostgreSQL: tokio-postgres takes a `u32` for an `oid`
and an `i8` for a `"char"`, asyncpg gives a `"char"` as `bytes`. Underneath they
are `bigint` and `text`, so:

- a column that a table declares `oid`, `name` or `"char"` is described as one,
  and an `oid` takes what fits 32 bits (`-1` is 4294967295 there, a larger
  number is 22003); one declared before 1.3.0 stays `bigint` or `text` until
  `ALTER COLUMN ... TYPE oid`. A `name` is cut at 63 bytes and a `"char"` at
  one where a column takes it. A cast to `name` counts 63 characters, and
  `"char"` values past ASCII (`\303`) sort as that text;
- a constant that is no `oid` is refused (22003, 22P02), as is a sign before
  one (`-1::oid`, 42883; `(-1)::oid` is 4294967295), and a computed value past
  32 bits where it is sent (22003). One that is only compared is not refused,
  and a `bigint` below zero is taken as an `integer` is;
- `xid`, `cid` and `xid8` are described so too, and `xmin` as an `xid`: a row's
  version here has more than 32 bits, of which a client reads, and compares
  with, the lower 32;
- `regclass`, `regtype` and their kin are described so, four bytes in the
  binary form. An array of a `reg` type is names where it is shown
  and oids where it is compared; given to a function it is refused (0A000)
  until it is cast on to `oid[]` or `text[]`;
- a table's column may be of `regclass`, `regtype`, `regproc`, `regprocedure`,
  `regrole` or `regnamespace`, in every storage, and `CREATE TABLE ... AS` keeps
  the type. It holds the oid, by which it is compared and sorted, and shows the
  name. Limits:
  - an oid here is made of the object's name. The columns follow a rename of a
    table, a view, an index, a type, a function or a role; an object that is
    dropped and made again under the same name is the same one to them, and a
    `DEFAULT` that holds one does not keep it from being dropped;
  - a `DEFAULT 't'::regclass` holds the oid too and follows a rename, in a
    column of these types, of `oid` or of `bigint`. In a text column it is the
    text as it was written;
  - `ALTER COLUMN ... TYPE text` gives the names. With a `DEFAULT` on the column
    it is refused (0A000): drop that first. A CHECK, a generated column or a
    `USING` that reads such a column as a text is refused too;
  - a whole row of a derived table that has one (`SELECT q FROM (...) q`) is
    refused (0A000), as is a set operation over one whose columns are not each
    named once;
  - logical replication sends the name the object has when the change is sent
    (`docs/logical-replication.md`, Limits). A trigger written in JavaScript,
    and the row or key in an error's DETAIL, have the number, not the name;
  - there are no columns of `regoper`, `regoperator`, `regcollation`,
    `regconfig` or `regdictionary`, nor of an array of any of these types;
  - a server before 1.3.0 reads such a column as a `bigint`;
  - `CREATE TABLE ... AS` of an array of them makes a `text[]` of the names;
  - a column of these types that a PL/pgSQL function gives (`RETURNS TABLE (c
    regclass)`, `RETURNS SETOF regtype`) is the name as a `text`: compare it
    with a text, not with an `oid`, which is refused, and `pg_typeof` of the
    column says `text`;
- an array beside one of another kind, and an enum's value or array beside a
  text, have no operator and no common type (42883, 42804, 42846). The arrays
  kept as `text[]` (of a `varchar`, a `name`, a range) are not told apart;
- a session's temporary tables and views are listed by the catalogues and by
  `information_schema` to that session alone, in the schema `pg_temp_3`;
  `CREATE TABLE pg_temp.t` makes one too, and so does `CREATE VIEW pg_temp.v`.
  `CREATE FUNCTION pg_temp.f()` makes a function that `pg_temp.f()` alone calls,
  gone with the session's temporary tables; `pg_proc` does not list it.
  A sequence there is refused (0A000);
- the results of a function made with `CREATE FUNCTION` are described as `bigint`
  and `text`, and one that returns `void` as `void`; an enum is `text`, below.

### `character(n)`, `character varying(n)` and cast modifiers

`character(n)` (`char`, `char(n)`, `nchar`, `bpchar`) is text held to its
declared length `n`, which is recorded with the table (a marker in the
type-modifier sidecar, copied onto the column's `SchemaField::text_typmod`).
PostgreSQL stores the value blank-padded and strips the padding in every
comparison it makes on the type; this engine stores it **without its trailing
spaces**, which is that comparison form, and puts the padding back where the
value leaves as itself. So:

- `'b'`, `'b '` and `'b  '` are one value, and one key: the primary key, a
  UNIQUE column or composite, the ON CONFLICT arbiter, the multi-row 21000
  check, a B-tree, hash or filter index and a row lock all see equal bytes.
- A string compared with the column (`=`, `<>`, `<`, `IN`, `BETWEEN`, in a
  `WHERE`, a `CASE` or a `CHECK`) is read without its trailing spaces too.
- `LIKE`, `ILIKE` and `SIMILAR TO` match the padded value (`k LIKE 'b'` is
  false for a `char(3)` 'b'), as in PostgreSQL.
- Read as text (`||`, `length`, `upper`, `::text`, `::varchar`, a join with a
  text column) it has no trailing spaces; `octet_length` counts the padding.
- On the wire it is `bpchar` (OID 1042, `atttypmod` n + 4) and padded to `n`,
  in text and in binary. A length past 65535 is reported as `bpchar` with
  none and shown unpadded.
- A value past `n` is an error (22001) unless every character past it is a
  space; this holds for every write path (literals, expressions, DEFAULT,
  parameters, `INSERT … SELECT`, `UPDATE`, `ON CONFLICT DO UPDATE`), with
  the table's own write as the backstop.
- Checks reading it are enforced, `pg_dump`'s `= ANY (ARRAY['AB'::bpchar,
  …])` included.

`character varying(n)` is held to `n` the same way (22001, excess spaces cut)
and otherwise is text. Compared with `character(n)` it is read without its
trailing spaces, as PostgreSQL resolves `bpchar` = `varchar` to `bpchar`: in a
join, `UPDATE … FROM`, `DELETE … USING` and between two columns of a row. A
`varchar` column created by an older binary recorded no type of its own and
is text here.

A value typed **text** — a text column read through `IN (SELECT …)`, `=
(SELECT …)` or a correlated `EXISTS`, a parameter declared text (as sqlx and
tokio-postgres bind strings), `'…'::text`, `t || ''` — compares with a
`character(n)` column as text, exactly: `'ab  '` is not `'ab'`. Only an
untyped literal, a `character varying` value and an `IN (…)` list's items
(which take the column's type, as PostgreSQL's common type of the list does)
read blank-padded. A `character(n)` value keeps its type through a CTE, a
derived table, `CASE`, `COALESCE`, `NULLIF`, `GREATEST`/`LEAST`, and a
`UNION` whose first branch is `character(n)` and another text (PostgreSQL
resolves that column to `bpchar`, so `'ab'` and `'ab  '` are one row).
Where such a column has no length of its own (`COALESCE(c, 'zz')`, a `CASE`
over two lengths, a `UNION` of `char(4)` and `char(6)`), each value a client
is sent has the blanks of its own length, also out of a group, a `ROLLUP`, an
aggregate or window function that answers it, a derived table, a `WITH` query,
a cursor, a prepared statement or a `COPY`. Its blanks are lost where it was
stored in a `bpchar` column without a length (`CREATE TABLE … AS` makes one of
it), and where it is read out of a set operation in a `FROM` clause, a view or
a `WITH` query that is read more than once.

An argument or a result of a function declared `character(n)` or `char` has no
length, as in PostgreSQL: the value is kept whole, with its blanks. (A
JavaScript function's is held to the length it declares.)

A `timestamp(p)`, `timestamptz(p)`, `time(p)`, `timetz(p)` or `interval(p)`
column rounds what is written to it to `p` fractional digits, on every write
path, and `ALTER COLUMN … TYPE` to a narrower precision rounds the stored
values. A timestamp written with more than six fractional digits is rounded
to the microsecond, ties to even, as PostgreSQL rounds it (it was cut).

An interval is read in PostgreSQL's forms: units, the SQL standard's (`'1-2'`,
`'3 4:05:06'`, `INTERVAL '1 2' DAY TO HOUR`) and ISO 8601's, with and without
its letters. `interval <fields>` says what a number without a unit is, in a cast,
a typed literal and a value written for such a column: `'5'` is five hours in an
`interval hour` column, where before 1.3.0 it was stored as none.

A `date`, a `timestamp` and a `timestamptz` hold `infinity` and `-infinity`,
the ends of their range as in PostgreSQL, on the wire too, and an `interval`
holds them as PostgreSQL 17 does: `age` and the difference of two timestamps are
infinite where one of them is. A `numeric` has no infinity here, so `extract` of
a field that only grows (`year`, `epoch`, `julian`) of an infinite value is
refused; `date_part`, whose answer is a `double precision`, gives `Infinity`.
Releases before 1.3.0 refused to store an infinity, and one of them shows an
infinite interval as `178956970 years 7 mons …`. The MySQL and SQL Server front ends have none: they refuse the
word, and show one stored by a PostgreSQL client as the word.

A `bit(n)` column takes bit strings of exactly `n` bits (22026) and a `bit
varying(n)` one up to `n` (22001), on every write path; the length is in
`format_type`, `information_schema` and a dump. A bare `bit` is `bit(1)` in
PostgreSQL and has no length here, since an older dump says `bit` for every
`bit(n)`; it is shown, and dumped, as `"bit"`, PostgreSQL's own spelling of a
`bit` with no length. A `bit(n)` column created before 1.3.0 has none either:
`ALTER TABLE … ALTER COLUMN c TYPE bit(n)` gives it one, and is refused while a
stored value has another length. The length of an array's elements (`bit(3)[]`)
is kept to, and is not shown, as with every array.

A cast applies its modifier as PostgreSQL's explicit
cast does: `'abcd'::varchar(2)` is `ab`, `::char(n)` pads (and cuts),
`::bit(n)` fills with zeros at the right (and cuts), a bare `::bit` is
`::bit(1)` (it kept every bit before 1.3.0; `::"bit"` keeps them),
`::timestamp(p)`, `::timestamptz(p)`, `::time(p)`, `::timetz(p)` and
`::interval(p)` round half away from zero (a timestamp on PostgreSQL's epoch,
so `1999-12-31 23:59:59.5::timestamp(0)` is `23:59:59`). They work in a
`WHERE` too.

`ALTER COLUMN … TYPE` between text, `character(n)` and `character varying(n)`
rewrites the stored values as PostgreSQL's rewrite does: past the length is
22001, two keys that become one are 23505, and a `character(n)` value loses
its trailing spaces (to text, nothing changes: they are already gone).

**Columns from older binaries.** A `character(n)` column created before this
was stored as plain text, values as written (trailing spaces kept, so `'b'`
and `'b '` may both be keys), with a marker that recorded no length. It opens
as it was: text semantics, described as `text`, its checks unenforced (they
were stored reading the column `::bpchar`). Nothing is reinterpreted, because
reading old values one way and new writes another would answer from neither.
`ALTER TABLE … ALTER COLUMN c TYPE character(n)` converts it: the values lose
their trailing spaces (23505 while two would become one key), the length is
recorded, and its checks are enforced from then on — refused (23514) while a
stored row is false for one. A bare `CHAR` / `CHAR(1)` an older binary created
(up to f89ed7ad) is the engine's legacy four-byte type, and new ones are
`character(1)`. Every build stored such a value's UTF-8, cut at four
bytes and zero-padded (`'é'` is `c3 a9 00 00`), while every reader decoded
the four bytes as a code point, so `'é'` read back as `'꧃'`, `'€'` as a
number, and `c = 'é'` found nothing. The bytes are read as what they are
now, so any value of one character (at most four bytes) reads back as
written; a longer one was cut by the write that stored it (`'abcde'` is
`'abcd'`) and reads as what survived. New writes are held to
`character(1)`: one character, the rest spaces, anything longer 22001
where it was cut and reported stored. Every cell is read as
`character(1)` reads a value: its text, without trailing spaces, shown
padded, so an older build's `''` (four zeros), `' '` and `'a '` cells
show, match, sort and group as the values they are (`' '`, `' '`, `'a'`),
and a cut cell as what survived. Comparisons, patterns, joins, ORDER BY,
GROUP BY, DISTINCT and min/max all use that text, in byte order; the
filter, the prefilter and the indexes, which hold the stored bytes, are
not used for such a column. The column is still described as `text`.
`sum`/`avg` over it and comparing it with a boolean or a number are
refused (42883), as PostgreSQL has no such function or operator.
A UNIQUE or PRIMARY KEY over such a column judges each cell by the value it
shows, so a write never adds a row equal to one that is stored, an
`ON CONFLICT` finds the row it conflicts with, and `CREATE UNIQUE INDEX` /
`ADD CONSTRAINT UNIQUE` refuse (23505) over cells that read as one value.
Rows an older build already stored apart under such a key (`'a'` and
`'a '`) cannot be told apart now and are left as they are: the open logs an
error naming the table, the key (`UNIQUE (c)`, `PRIMARY KEY (c)`) and the
values, and `SHOW CHECKS` lists the key with the status `duplicates` (as
found when the table was opened); an `ON CONFLICT … DO UPDATE` that would
update two of them is refused (21000), and so is one statement proposing
`'b'` and `'b '` (21000); resolve them by hand, and `ALTER … TYPE
character(1)` (which refuses with 23505 while they remain) is the repair.
The open also notes whether every key cell is already in its stored form;
while one is not (or the table has been reloaded by DDL since it opened),
the uniqueness check walks the table rather than use the index and the
filter, so a load into such a key costs a pass per row. A partition of a
partitioned table opens on first use, after the open's scan, so it is never
called canonical (its keys are always checked by a walk) and its
duplicates are not listed. `SELECT DISTINCT` and truth tests (`(c = 'a') IS
TRUE`) read a cell as its value too.
`ALTER TABLE … ALTER COLUMN c TYPE character(1)` (or `text`,
`varchar(n)`) rewrites it into the new type, refused while a value does
not fit (22001) or two keys of a unique constraint would become one
(23505). Any `ALTER … TYPE` that would leave a check on the column
unenforced is refused (0A000) rather than done: a check comparing
`character(n)` values (`c::bpchar <> 'q'`, as an older binary stored every
check on such a column and `pg_dump` writes them) is enforced over
`character(n)` and not over text, so `TYPE text` stopped enforcing it with
success reported. Nothing converts it on open: a conversion is a rewrite of every
row, and DDL here is not transactional.

Storing UUIDs natively rather than as `U128` matters for pruning. Canonical UUID
octets are big-endian while `U128` is read little-endian, so copying the bytes
straight in destroys the ordering. Measured on 1M v7 keys: byte-reversed storage
prunes a range query to 10% of the table, while a straight `U128` copy prunes
nothing at all, and point lookups improve ~18x.

## Supported

- **Projection** — `*`, column lists, `AS` aliases, qualified (`u.name`,
  `"users"."name"`) and quoted names, arithmetic. An unquoted name is found in
  any case. A quoted one is the column it spells: `"A"` is no column of a table
  that has `a` (42703), in `MERGE`, `CREATE INDEX`, `ALTER TABLE`, `COPY` and
  `GRANT` and in the keys and checks of a `CREATE TABLE` too. A `MERGE` after
  a `WITH` and a generated column's expression still find `a`.
  So is a quoted parameter of a function in its body: `id = "ID"` compares the
  column with the parameter. Not told so is one beside a function that returns
  `record`, a `JSON_TABLE`, a `WITH` item that writes, a join in parentheses with an alias, or
  a relation of `information_schema`: name the parameter `f."ID"` or `$1` there.
- **Filtering** — `=`, `!=`, `<`, `<=`, `>`, `>=` on every scalar type,
  including lexicographic ordering of strings;
  `AND`/`OR` with parentheses; `IN`, `NOT IN`, `BETWEEN`, `NOT BETWEEN`, `LIKE`,
  `NOT` before a boolean column; boolean literals. `ILIKE` matches
  case-insensitively over ASCII. A number is no condition (`WHERE 1`, 42804),
  and a `0` or `1` written in a statement is no value for a boolean column
  (42804): write `true`, `false`, `'0'` or `'1'`. A bound boolean is one. An
  `INSERT`, `UPDATE` or `MERGE` after a `WITH` still takes the number.
- **Ordering and paging** — `ORDER BY` with `ASC`/`DESC`, including a sort key
  that is not selected; `LIMIT`; `OFFSET`.
- **Joins** — `INNER JOIN` and `LEFT JOIN`, any number of relations, with
  aliases. The key may be **composite** — `ON a.x = b.x AND a.y = b.y`, which
  every junction table needs. Matching on one column and filtering on the other
  is not the same join: it fans out on the first and then discards, which agrees
  with SQL only where the first column is already unique. An `ON` term that is
  *not* an equality between the two relations filters the relation being joined,
  which is exact on the null-supplying side where a `WHERE` term is not. Executed as a hash join over materialised rows:
  each relation is scanned once with its own share of the `WHERE` clause pushed
  down, so filter pruning and predicate evaluation still apply per relation.
  Ordering and paging run over the combined rows.
- **`SELECT DISTINCT`** — deduplicated after the scan, with `LIMIT`/`OFFSET`
  applied to what survives. It may be sorted by an expression of its list
  (`SELECT DISTINCT a + 1 AS v … ORDER BY a + 1`) and stand over a `GROUP BY`.
- **Uncorrelated `IN (SELECT …)`** — the inner query runs once and its results
  are folded into the outer statement as a literal list, which then follows the
  ordinary `IN` path, filter pruning included. A subquery returning nothing
  makes the predicate unsatisfiable rather than raising a syntax error. A list
  of 20,000 integer keys or more against a column of the one table the query
  reads is not written out: the scan tests its rows against the set
  (`RDB_KEY_SETS=0` writes it out).
- **Aggregates** — `COUNT`, `SUM`, `MIN`, `MAX`, `AVG`, with `GROUP BY`,
  `HAVING`, and ordering or paging over the grouped output, over a single table
  or over a join. `SUM` and `AVG` over an exact type stay exact rather than
  falling back to floating point, so a money column keeps its cents. A
  `HAVING` with no `GROUP BY` tests the whole table as one group, and one may
  be any condition, a `CASE` too.

  `GROUP BY`, `DISTINCT`, `DISTINCT ON` and `count(DISTINCT …)` treat values
  that `=` calls equal as one: the intervals `1 day` and `24 hours`, the arrays
  `{1.0}` and `{1}` of a `numeric[]`, the ranges `[1.0,2)` and `[1,2)`. A group
  shows the value of its first row. `count(DISTINCT …)` of a `jsonb` column
  counts equal documents once.

  `LIMIT` on an aggregate caps the *output*. It is deliberately not pushed into
  the scan: `enforce_limit_early` keys off the absence of an `ORDER BY`, so a
  limit reaching the scan would stop it after N input rows and return a
  plausible wrong count.
- **Writes** — `INSERT` (single and multi-row), `UPDATE`, `DELETE`, and
  `INSERT ... RETURNING`. `INSERT … SELECT` copies ranges, bit strings,
  geometric shapes and vectors as it copies the other types.
- **A `WITH` item and a table of one name** — in `WITH k AS (…) DELETE FROM k`,
  or an `UPDATE` or `INSERT` of `k`, the table written is the table `k`, as in
  PostgreSQL. Reads of `k` in the statement are of the `WITH` item.
- **Protocol** — the extended query protocol with bound parameters in text and
  binary format, which is how every driver and ORM actually talks.
- **`pg_stat_statements`** — one row per statement shape, with `calls`,
  `total_exec_time`, `mean_exec_time`, `stddev_exec_time` and `rows`, built from
  the engine's own statement log rather than from an extension. It carries one
  column PostgreSQL has no counterpart for — `rows_scanned`, the candidate rows
  the scan read — and `SELECT pg_stat_statements_reset()` empties it. The block
  counters are reported as zero: there is no shared buffer pool here to count.
  See [introspection.md](introspection.md#pg_stat_statements).

Predicate forms are desugared into the engine's basic `column <op> value`
grammar before evaluation (`core/tokenizer/predicate_rewrite.rs`), so `IN`
becomes several indexable equality probes rather than one predicate the filter
would have to skip.

### Session values, settings and shorthands

`current_user`, `session_user`, `current_role`, `current_catalog`,
`current_database()`, `current_schemas(…)`, `pg_backend_pid()` and
`current_setting(name [, missing_ok])` are read from the session as the
statement starts. A bare `user` is left as a column name: a table here may
have a column created as `user`, and reading the session's user in its place
would be a wrong answer. Statements that store an expression for later
(`DEFAULT current_user`, a view's or a function's body) keep it unevaluated.
`pg_blocking_pids(pid)` names the sessions that hold or are before `pid` in the
queue for the table lock, the row or the advisory lock it waits for (a row's
wait is told of once it has lasted `deadlock_timeout`).
A native-protocol statement that names one runs through the same path, in its
connection's session, so `SELECT current_database()` answers there too.

`SET` of a parameter nothing here acts on (`application_name`,
`search_path`, a custom `myapp.x`) is kept per session, so `SHOW`,
`current_setting` and `set_config(name, value, is_local)` read back what was
set; `SET LOCAL` lasts its block, and `RESET` and `DISCARD ALL` clear it.
The settings PostgreSQL has for its planner, logging and the like (`work_mem`,
`enable_seqscan`, `jit`) read as they start there until they are set, and change
nothing here; `jit` reads `off`.
A `SET` or `RESET` of a name PostgreSQL has no parameter for is refused (42704),
and so is one of a parameter that only the server's start sets (55P02: `fsync`,
`shared_buffers`), one of a superuser's by another role (42501:
`log_statement`), and a `SET` without a value or without `=` or `TO` (42601).
`SET seed` is refused (0A000): use `setseed()`.
`search_path` is reported, not followed: an unqualified name still resolves
as it always does. (A function's own `SET search_path = public, pg_temp` does
one thing: temporary relations are read after the permanent ones there.) A parameter whose value decides how values are read and
written (`TimeZone`, `DateStyle`, `IntervalStyle`, `client_encoding`,
`extra_float_digits`, `bytea_output`) reports what this server does, whatever
a `SET` asked for. `SHOW ALL` lists every setting. At login a client is told
`integer_datetimes`, `server_encoding`, `IntervalStyle`, `is_superuser`,
`session_authorization` and `application_name` besides the parameters it was
told before, and the last three again when they change; `pg_stat_activity`
shows the `application_name` a session has now.

`set_config` may stand over a relation when its arguments are constants
(`SELECT set_config('search_path', 'a', false) FROM pg_namespace WHERE …`):
the setting is made once, and only if a row matches. With an argument read
from the rows it is refused (0A000).

Rewritten to the statements they stand for before anything else reads them:
`TABLE t`; a CTE's `AS [NOT] MATERIALIZED`; `INSERT … DEFAULT VALUES`;
`SELECT … INTO [TEMP] t`; `CREATE UNLOGGED TABLE` (a table here is always
logged, which an unlogged one is allowed to be); `ROW(a, b)` beside another row;
`a [NOT] SIMILAR TO p`; `UPDATE … SET (a, b) = (x, y)` and `= (SELECT p, q
…)` (the query runs once for a row; one that reads the row and calls
`random()`, `nextval()` or the like needs a table with a key; a list mixing an aggregate with a plain value, `(SELECT
max(n), 'z' FROM t)`, is read through a derived table so it stays one
row), in `ON CONFLICT … DO UPDATE` too; `x = ANY('{1,2}'::int[])` (the cast dropped: the elements are
read as the left side's type either way); a derived table's column list,
`FROM (SELECT a, b …) AS s(x, y)`, as the names of its first select list.

`x IN (SELECT … WHERE inner.k = outer.k AND random() < 0.5)`: a query of an
`IN` or an `EXISTS` that names the outer row by `=` and calls `random()`,
`nextval()` or the like is asked once for all outer rows with the same key,
where PostgreSQL asks it for each. A scalar subquery is asked for each row.

### Enum types

`CREATE TYPE name AS ENUM ('a', 'b')`, `DROP TYPE [IF EXISTS] … [CASCADE |
RESTRICT]` (`CASCADE` drops the columns of the type and the views and domains
that name it),
`ALTER TYPE … ADD VALUE [IF NOT EXISTS] 'c' [BEFORE | AFTER 'b']`,
`ALTER TYPE … RENAME VALUE 'a' TO 'z'` and `ALTER TYPE … RENAME TO`, in a
transaction block as well (a type and a table using it in one migration).
A column of the type, or of an array of it, takes only its labels (22P02
otherwise, as a cast of a non-label does); `pg_type` and `pg_enum` list the
type and its labels. Enum values order by the labels' declared order, as
PostgreSQL orders them, wherever a statement orders them: `ORDER BY` at any
depth, in a window and in an aggregate; `<`, `<=`, `>`, `>=` and `[NOT]
BETWEEN` against a label, a parameter or another value of the type, `ANY` and
`ALL` of a list of labels or of an array column, and rows (`(m, a) < (n, b)`);
`min`, `max`, `greatest`, `least`, `percentile_disc` and `mode`;
`array_agg(DISTINCT m ORDER BY m)`. An array of the type (`mood[]`) orders by
its elements in the same way. A value keeps its
type through a derived table, a `WITH` query, a view, `coalesce`, `CASE` and
the like, `CREATE TABLE … AS` makes its columns of the type its query gives
them, and `pg_typeof` names it. `ALTER COLUMN … TYPE mood USING c::mood`
changes a column to the type, and `TYPE text` changes it back (of a table
that is `USING column_only`, a text column by its own value alone). `enum_first`, `enum_last` and `enum_range` (one
or two arguments) answer from the labels. A constant or a parameter compared
with a value of the type that is no label is refused, as is one written to a
column (22P02, `invalid input value for enum mood: "glad"`). A column holds the label as `text`, kept to the labels by a hidden
constraint the type's `ALTER`s replace.

Where it differs from PostgreSQL:

- The labels' text is compared, not their order, beside a text expression
  (`m > note`, `m > $1::text`). `SELECT unnest(labels) … ORDER BY 1, id` is
  refused (0A000) where `id` is not in the select list.
- A view made by 1.2.9 or earlier says `text` where its query named the type,
  until it is dropped and created again.
- A row's column is typed `text` on the wire.
- The labels of a type a column has are kept in a constraint of at most 16 KiB,
  as is every CHECK: a column of a type with more is refused. Releases before
  1.3.0 do not read one of more than 512 bytes.

### Domains

`CREATE DOMAIN name [AS] base [COLLATE c] [DEFAULT expr] [NOT NULL | NULL]
[[CONSTRAINT n] CHECK (expr over VALUE)]…` and `DROP DOMAIN [IF EXISTS] …
[CASCADE | RESTRICT]` (`CASCADE` drops the columns of the domain), in a transaction block as well. A column of a domain is its base
type with the domain's `NOT NULL`, its checks (named as PostgreSQL names them:
`<domain>_check`, `<domain>_check1`, …, or the `CONSTRAINT` name) and its
default where the column has none. A violated check is PostgreSQL's 23514,
`value for domain posint violates check constraint "posint_check"`. A cast to
a domain (`x::posint`, `CAST(x AS posint)`) is a cast to its base type
checked against the domain's constraints, as PostgreSQL's: 23514 for a
check, 23502 `domain d does not allow null values` for a NULL cast to a
`NOT NULL` domain or stored in a column of one. `pg_typeof` and `CREATE
TABLE … AS` keep the domain of a value as PostgreSQL does: a cast, a column,
a `coalesce` or a `CASE` of nothing else. `ALTER COLUMN … TYPE <domain>`
tests the rows stored.

`ALTER DOMAIN name` changes the domain and every column of it, in one
statement that a failure (or a block's `ROLLBACK`) takes back whole: `ADD
[CONSTRAINT n] CHECK (…) [NOT VALID]` and `SET NOT NULL` test every column's rows first
(23514 `column "c" of table "t" contains values that violate the new
constraint`, 23502 `… contains null values`; with `NOT VALID`, `VALIDATE
CONSTRAINT` does); `DROP CONSTRAINT [IF EXISTS]`,
`RENAME CONSTRAINT a TO b`, `DROP NOT NULL` (a
column's own `NOT NULL`, and a primary key's, stay), `SET DEFAULT` / `DROP
DEFAULT` (a column's own default stays), `RENAME TO`; `OWNER TO` and `SET
SCHEMA public`, which `pg_dump` writes, change nothing.

Where it differs from PostgreSQL:

- An array of a domain is one of its base type in a column, and a domain over
  such an array is refused (0A000).
- A domain over a domain asks what both ask, and `ALTER DOMAIN` of the inner
  one changes the columns of the outer. The catalogues name the innermost base
  type as `typbasetype`, and list the inner one's checks at the outer one too.
- `ALTER DOMAIN … SET SCHEMA` another schema is refused (0A000). A column
  whose own default is written the same as the domain's follows `SET
  DEFAULT` as if it had none.

### Cursors

`DECLARE name [BINARY] [INSENSITIVE | ASENSITIVE] [[NO] SCROLL] CURSOR
[{WITH | WITHOUT} HOLD] FOR query`, `FETCH` and `MOVE` with every direction
PostgreSQL has, `CLOSE name` and `CLOSE ALL`, over the simple and the extended
protocol and over the native one. `pg_cursors` lists the session's cursors.
`FETCH` can be described before it runs, and takes text or binary results. In
a block, a portal the extended protocol bound by a name (asyncpg's cursors) is
moved, fetched from and closed by that name too, forward only; a `FETCH` of one
gives its rows in the format it was bound with. `pg_cursors` does not list it.

A cursor without `HOLD` needs a transaction block (`25P01`) and ends with it.
One made `WITH HOLD` lasts until `CLOSE`, `DISCARD ALL` or the end of the
session, if its block commits. `ROLLBACK TO` closes the cursors made after the
savepoint.

While its block is open, a table its query reads, itself or through a view, is
not dropped, truncated or altered, and gets no new index (`55006`); a table
reached only by the `CASCADE` of another is not checked.

What differs from PostgreSQL:

- **The query runs whole at the `DECLARE`**, and its rows are kept. So the
  `DECLARE` takes the time the query takes and `statement_timeout` counts it, and
  `FOR UPDATE` locks every row at once. The first row does not come sooner than
  without a cursor, but the client reads the result in parts. A select-list
  expression that fails at a late row (a division by zero) fails the `FETCH`, or
  the `Execute` with a row limit, that reaches that row, as in PostgreSQL: in a
  read of one table, a join or a `UNION ALL`, unsorted or, of one table, in the
  order of a key. So does one in a `WITH` item or a derived table, where the
  query reads that alone and is not sorted, grouped, limited or made distinct.
  A column of a `WITH` item, a derived table or a view that nothing reads is not
  computed, so it cannot fail. It still is where the item is a set operation, `DISTINCT`
  or grouped, or calls a function not known to be harmless.
  An error at a row in a `WHERE`, a sort, `DISTINCT`, an aggregate or a window is
  the first `FETCH`'s that asks for a row (or the first `Execute`'s), where
  PostgreSQL gives the rows a `WHERE` passed before it. It is the `DECLARE`'s
  for a `WITH HOLD` cursor, which PostgreSQL fails at the `COMMIT`, and for a
  query that calls a function made with `CREATE FUNCTION`, or that reads a
  view in a database that has such functions.
- **Memory.** A cursor holds up to 1 MB of rows in memory, and the cursors of a
  session 8 MB. The rest goes to a temporary file in the database's directory
  (`RDB_SPILL_DIR` names another), which may take half of the free disk space
  (`RDB_COLUMNAR_TEMP_BYTES` sets the limit; past it the `DECLARE` fails with
  `53400`). A plain read of one table, or of its partitions, goes there while it
  is scanned, and the rows of a join as they are made. The largest table of a
  join is read and joined some MB at a time and the others are held in memory;
  all are held where the largest is the side a `LEFT`, `RIGHT` or `FULL` join
  fills with NULLs, and under an aggregate, a `LIMIT` or an `ORDER BY` that is
  done in memory. `ORDER BY`, `SELECT DISTINCT` and `UNION` over
  tables of 20,000 rows or 4 MB and more are done over that file, a few MB at a
  time. They are done in memory where a column they compare is a `char(n)`, a
  document, an array, an interval or of another rare type, where a table has an
  enum or a case-insensitive column, and for a query with `LIMIT`, `FOR UPDATE`,
  `GROUP BY`, a window, `INTERSECT` or `EXCEPT` without `ORDER BY`, or a function
  made with `CREATE FUNCTION`. A query
  that is gathered whole before it is sent (see "Large results are sent while
  they are read") is gathered whole here too, and is held to
  `statement_memory`, as is what a join holds. What an `Execute`
  with a row limit leaves for the next one (JDBC's `setFetchSize`) waits in a
  temporary file too, past its first MB. Over the native protocol, and for a
  `FETCH` run by an `Execute` with a row limit, one `FETCH` is built whole:
  fetch in parts.
- **A cursor can go backwards unless it is declared `NO SCROLL`** or its query
  locks rows. PostgreSQL also refuses it (`55000`) for some plans when `SCROLL`
  is not given.
- **`UPDATE` and `DELETE … WHERE CURRENT OF`** find the cursor's row by its
  table's key, which the `DECLARE` reads beside the columns asked for. The query
  selects from one table, its columns and simple expressions of them, or joins
  tables and locks them (`FOR UPDATE`); in any order, where PostgreSQL asks for
  an index for it without the lock. Refused (`0A000`) where PostgreSQL takes it:
  a cursor over a derived table, a `WITH` or a `UNION ALL`, one that calls a
  function of the database's own, one of a role that may not read the whole
  table, and a second write of a row whose key the first changed. In a table
  without a key the row is found by its values, and refused where another row
  holds the same.
- `EXPLAIN DECLARE` is not supported.
- **Through a gateway**, a `DECLARE` that reads a sharded table without its shard
  key is refused: it is not gathered from every shard. So `pg_dump --inserts`
  of sharded tables has to be run on each shard, or without `--inserts`.

A `rastcp/2` native connection refuses a `WITH HOLD` cursor left open for a
later request, as it refuses a `PREPARE`.

`pg_dump --inserts`, `--column-inserts` and `--rows-per-insert` read through a
cursor. `pg_dump -j` (a parallel dump) is not supported: its workers share one
snapshot by `pg_export_snapshot()`, which is missing. Dump with one job.

### Subqueries reading outer columns

A subquery may name an outer column without its qualifier, `EXISTS (SELECT 1
FROM ord WHERE customer_id = id)`, as PostgreSQL scopes it: the subquery's own
relations first, then each enclosing query's, nearest first. The name is
qualified with the relation it is found in before the correlated subquery is
planned. Where that cannot be decided for certain (a level whose relations'
columns are not all known, or two relations of one level with the column) the
name is left as written and the statement fails as before, never with
another relation's column.

A subquery with no `FROM` that reads the row around it, `(SELECT cu.id)`, `x IN
(SELECT id)` or `(SELECT cu.v WHERE cu.id > 1)`, is read as the value it
selects, in every place a statement takes a value.

`(a, b) [NOT] IN (SELECT x, y …)` with an uncorrelated subquery runs the
subquery once and compares the row with each of its rows three-valued: a NULL
on either side makes that comparison unknown, so `NOT IN` keeps only the rows
that differ for certain, as in PostgreSQL. A subquery with no rows makes `IN`
false and `NOT IN` true, whatever the row holds.

A match over an array whose elements are written out (`s ~ ANY ('{^a,z$}')`,
`s !~~ ALL ('{a%}')`, `s LIKE ANY (ARRAY[lower(x) || '%'])`) is one match an
element, by any of the match operators or words, and an array may stand in
parentheses of its own (`x = ANY ((ARRAY[1, 2])::int[])`). A match over an array
column, a computed array or a subquery's rows (`s LIKE ANY (patterns)`) works too.

`generate_series` has no most rows. With a `LIMIT` alone it is made as far as
that reads, and `count`, `sum`, `avg`, `min` and `max` over it are computed
500,000 rows at a time; in any other statement its rows are held in memory, and
one the server has no room for fails with `53200`.

A `LATERAL` subquery may be a set operation, name the outer columns without
their table, and stand in the list of an `UPDATE … FROM` or a `DELETE … USING`.
It may be the first item of a subquery's `FROM`. In a `RIGHT` or `FULL JOIN`
it may read nothing outside itself (`42P10` where it reads the other side, as
in PostgreSQL; `0A000` where it reads an earlier item of the `FROM` list).

An aggregate in a subquery that reads outer columns alone (`(SELECT max(t.id)
FROM u)`) is one of the outer query, and is computed over its rows. It is
refused (`0A000`) where that query is itself a correlated subquery, or has
`GROUPING SETS`. A view that holds one keeps it as a query over a derived
table, and `pg_get_viewdef` shows it so.

`x op ANY (SELECT …)` and `x op ALL (SELECT …)` take a correlated subquery of
one column too. A correlated subquery of `IN`, `ANY`, `ALL` or `EXISTS` may
group, limit its rows, be a set operation or start with a `WITH` that reads
the outer row; one that does is run for each outer row. The left operand may
be an aggregate or a window over one relation, or read a subquery in its
arithmetic. In a grouped query a correlated subquery may read the plain
columns of the `GROUP BY`. A window compared with one beside a `*` is refused.

### `LIKE` and `ILIKE`

`LIKE` and `ILIKE` support the full pattern language. Patterns that reduce to a
prefix, suffix, substring or equality still become `STARTSWITH`/`ENDSWITH`/
`CONTAINS`/`=`, because those are cheaper and `STARTSWITH` is the one string
operator the filter index can lower to a range. Anything else — an interior `%`,
or any `_` — carries its wildcards into a `LIKE` operator backed by a pattern
matcher.

That split is not an optimisation detail. `a%b` is **not**
`STARTSWITH 'a' AND CONTAINS 'b'`: that does not require `b` to follow `a`, and
with three segments it loses the ordering entirely, so it would return rows
PostgreSQL does not. The reduction is only applied where it is exact.

`LIKE` is deliberately **not** sargable, and safe by construction rather than by
a rule: `sarg::op_of` accepts only `Token::Op` and five comparisons, while every
string operator arrives as a `Token::Ident`, so a pattern predicate yields an
unfiltered scan. A fingerprint hashes the whole value and zone bounds bracket a
prefix; neither can answer a pattern, and a mask that tried would prune rows that
match — returning *fewer* rows with no error.

## DDL

`CREATE TABLE`, `DROP TABLE`, and `ALTER TABLE` add/rename/drop column all work,
including quoted and schema-qualified names, `IF EXISTS`/`IF NOT EXISTS`, and
types carrying a precision such as `NUMERIC(10,2)`. Table-level constraints in a
`CREATE TABLE` body are kept and checked.

**`ADD COLUMN` on a populated table rewrites the rows.** A row is a fixed-width
record, so a new column would otherwise be read at an offset the existing rows
never wrote. The rewrite reads each row through the old schema and writes it
back through the new one, filling the new column from its `DEFAULT` or with
`NULL`. `ADD COLUMN … NOT NULL` with no `DEFAULT` is refused **on a populated
table**, for the reason PostgreSQL refuses it: there is nothing to put in the
existing rows. On an empty table it succeeds, as it does in PostgreSQL — which
matters, because early migrations add such columns before any data exists.

**`ADD COLUMN … SERIAL` and `… GENERATED … AS IDENTITY` number the rows** that are
there (`BIGSERIAL` and `SMALLSERIAL` too), on row, partitioned, columnar and
column-only tables, also beside other actions of one `ALTER TABLE`. The column's
sequence goes on after the largest number and goes with the column. A `START` or
`INCREMENT` other than 1 is refused here. While a table has rows
and is replicated, by statements or in a shard's Raft group, the statement is
refused (`0A000`), because every node would number the rows in its own order: add
an integer column, fill it with an `UPDATE`, then `SET NOT NULL` and
`ADD GENERATED BY DEFAULT AS IDENTITY`.

**`DROP COLUMN` keeps the column's slot** and marks it deleted, which is cheaper
than the rewrite and invisible to queries.

`INSERT … ON CONFLICT DO NOTHING` works, with or without an arbiter, which is
what makes a seed migration re-runnable against a database that already holds
the rows. The arbiter is consulted as in PostgreSQL: `ON CONFLICT (rid)` or
`ON CONFLICT ON CONSTRAINT t_pkey` absorbs a clash on that key, and a clash on
any other unique key alone is raised (23505). A row clashing on the arbiter and
another key at once is the arbiter's. A targetless `ON CONFLICT DO NOTHING`
absorbs a clash on any key. Until 2026-11-16 every clash was swallowed, so a
second key's violation was reported as 0 rows. `DO UPDATE` follows the same
rule, and finds the conflicting row by its arbiter key as the column stores it
(`1.254` into a `NUMERIC(10,2)` key is `1.25`).

`UNIQUE NULLS NOT DISTINCT` works in a table definition, `ALTER TABLE` and
`CREATE UNIQUE INDEX`, where a `NULL` equals a `NULL`; `ON CONFLICT` finds the
row by it. A server older than 1.3.0 does not open a data directory that has
used it, and a Raft group takes it once every member runs 1.3.0.

**Exclusion constraints** work in a table definition and with `ALTER TABLE …
ADD`, named or not: `EXCLUDE USING gist (room WITH =, during WITH &&) WHERE (NOT
cancelled)` lets no two bookings of a room overlap. A row that conflicts with
another is refused with 23P01, in PostgreSQL's words (`Key (a)=(1) conflicts
with existing key (a)=(1).`); a row with a NULL in the key, or outside the
`WHERE`, conflicts with none. A conflicting row that another transaction has not
finished is waited for, as under a unique key. `ON CONFLICT DO NOTHING` skips a
conflicting row, also `ON CONSTRAINT n`; `DO UPDATE` over an exclusion constraint
is refused (42809) and `ON CONFLICT (columns)` never means one (42P10), as in
PostgreSQL.

- The operators are `=` and, `USING gist`, also `<>`, `&&` and `-|-`, the last two
  over range types. `btree_gist` need not be created for `=` and `<>`. Others are
  refused: `&&` over arrays, networks and geometric types with `0A000`, an operator
  that is not commutative with 42809.
- The methods are `btree` (the default), `hash` and `gist`; `spgist` is refused with
  `0A000`. Whichever is written, a new row is compared with the rows that have the
  same values under the `=` columns, found by an index over those. A constraint with
  no `=` compares it with every row of the table, one writer at a time: give a large
  table one with `=`.
- One that is `DEFERRABLE` is checked as the statement ends, or at `COMMIT` where it
  is deferred ([`DEFERRABLE` keys](#deferrable-keys)). `INCLUDE (…)`, `WITH (…)` and
  `USING INDEX TABLESPACE` are accepted and not shown again. `NOT VALID`, `NOT ENFORCED` and `NO INHERIT` are refused
  (`0A000`), as in PostgreSQL.
- An expression (`lower(name) WITH =`) is kept in a hidden stored column, as a unique
  index's is ([indexes.md](indexes.md)). `DROP CONSTRAINT` leaves that column, which
  the same expression's next constraint or index reuses.
- On a partitioned table every partition key column has to be among the columns
  `WITH =`. A column-only table takes no exclusion constraint (`0A000`).
- `pg_constraint` (`contype` `x`), `pg_index`, `pg_get_constraintdef`, `\d` and
  `pg_dump` show them.
- A server older than 1.3.0 does not open a data directory that has had one, and a
  Raft group takes one once every member runs 1.3.0. Up to 1.2.9 the clause was
  accepted and nothing was kept of it: a table made then has no such constraint
  until it is added.

`[CONSTRAINT n] NOT NULL column` as a constraint of the table, PostgreSQL 18's
form, makes the column `NOT NULL`, as `ALTER COLUMN … SET NOT NULL` does. With `NOT
VALID` it is refused (`0A000`).

Every `NOT NULL` is a constraint, as in PostgreSQL 18: `pg_constraint` lists it
(`contype` `n`) and `information_schema.table_constraints` too, as a `CHECK`. It has
the name given (`c int CONSTRAINT n NOT NULL`, `ADD CONSTRAINT n NOT NULL c`) or
`<table>_<column>_not_null`, and `RENAME CONSTRAINT` and `DROP CONSTRAINT` take it. An
unnamed one follows its table and its column when they are renamed, where
PostgreSQL's keeps the old name. The server says it is version 16, so `pg_dump` of
any version writes a plain `NOT NULL`, without the name. A domain's is
`<domain>_not_null`, whatever name it was declared under. A query that joins
`pg_constraint` by `conkey` with no look at `contype` finds a key's column twice, as
it does on PostgreSQL 18.

The arbiter may name the expressions of a unique index: `ON CONFLICT
(lower(email))`, `ON CONFLICT (org, lower(name)) WHERE deleted_at IS NULL`. An
expression is the index's when it reads as the same one, and one that is no
index's is refused with 42P10, as is a partial index without its predicate.
A partial index is the clause's when the clause's `WHERE` implies the index's
own predicate, as in PostgreSQL: `WHERE n > 15` names an index `WHERE n > 10`,
and `WHERE n > 5` names none (42P10). Of several partial indexes over the same
columns, only those are the arbiter's; a clash on another is raised (23505). A
`DO UPDATE` whose `WHERE` names more than one of them is refused with 0A000.

An `ON CONFLICT DO UPDATE` that would give a row another partition's key is
refused with `0A000`, `invalid ON UPDATE specification`, as in PostgreSQL.
Two rows of one `INSERT … ON CONFLICT DO UPDATE` with the same arbiter key
refuse the statement with 21000, as in PostgreSQL, the keys compared as each
column stores them: `5.0` and `5.00`, `'A0EE…'` and `'a0ee…'`, `'2020-01-01'`
and `'2020-01-01 00:00:00'`, `true` and `'t'` are one key each. A NULL key
equals nothing, and an omitted or `DEFAULT` key is its column's default when
that is a constant (a sequence's is a new value per row).

`SERIAL` and identity columns do not hand out the id of a deleted row again,
nor after a restart. Up to 1.2.8 the counter was seeded after one from the rows
still in the table, so ids deleted from its top came back. How far it may have
got is now recorded with the table, a block of values ahead: a clean stop
leaves no gap, a crash one of up to 1024 values (8192 after statements that
insert many rows). A program that embeds the engine and drops its
`DatabaseCatalog` without a stop leaves none either, inside a tokio runtime or
after it, but for hash-partitioned tables, `CREATE SEQUENCE` sequences, tables
in a key/value store or mirrored, a table being written to at that moment, and
what is not written within 5 seconds. Ids deleted before the upgrade are not
known. Two differences from PostgreSQL are left: an id written explicitly above the
counter is passed over after a restart, and a `setval` is on disk with the next
write to the table or the clean stop, so a crash straight after one forgets it
(not in a Raft group, which records it). Peers with statement replication are
told of both kinds. `setval` of a `CREATE SEQUENCE`
sequence is on disk before it is answered.

A `CREATE SEQUENCE` sequence, and a column's that has a row of its own, reserves
32 values ahead. A clean stop, a handover to a new process, a branch of the
present state and `PROMOTE` write where it is, so that the next value follows
the last one; a crash skips the rest of what was reserved. All values a
transaction took are reserved before it commits; if they cannot be, that
transaction fails with `57P03`, and no other. A sequence that comes round
(`CYCLE`) reserves anew in each round, but not in certified mode or with
statement replication: a crash there begins its round again.

The first insert of a table after a start of the server raises the sequence its column reads by
`DEFAULT nextval('s')` above the ids the table holds, also those written
explicitly, where PostgreSQL's would run into them. Not after a `setval` or a
`RESTART` in the same run of the server: the sequence goes on from there. Nor
one with `CYCLE`, or for an id above its `MAXVALUE`.

Statements accepted without acting, each for a stated reason rather than
silently: extensions, schemas,
`ANALYZE`/`VACUUM`, and storage tuning —
`ALTER TABLE … SET`/`RESET (reloptions)`, `SET TABLESPACE pg_default`,
`SET UNLOGGED` (a table here is always logged), `CLUSTER ON`, and of a column
`SET STATISTICS`, `SET STORAGE` and its options, on an index and a materialized
view too. What such a statement names is looked at all the same: an index, a
tablespace, a column or an option that is not there is PostgreSQL's error.
`CHECK` is enforced; see [CHECK constraints](#check-constraints). A `CHECK` or a
`FOREIGN KEY` that is `NOT ENFORCED` (PostgreSQL 18) is declared, listed and
dumped, and asked of no row; `ALTER CONSTRAINT … ENFORCED` makes a foreign key
one that is, after a check of the rows there are. PostgreSQL has no other
constraint of the kind, and its refusals are given for those. A partition has
those of its parent, a temporary table takes them, and `LIKE … INCLUDING
CONSTRAINTS` copies a check.

The sequence of a serial or identity column is a counter that starts at 1 and
steps by 1. `ALTER SEQUENCE … RESTART [WITH n]` and `ALTER COLUMN … RESTART`
move it, and since 1.3.0 a `ROLLBACK`, or one to a savepoint, puts it back;
until the transaction ends other sessions that want a value of it wait, within
their `lock_timeout`. As in PostgreSQL, a `setval` is not taken back, but for
one that follows a `RESTART` in the same transaction. A transaction with such a
`RESTART` cannot be prepared (`PREPARE TRANSACTION`, 0A000). A `RESTART` below the ids in the table holds until the server is
started again: the counter then goes on after them. Options that
leave it as it is (`AS bigint`, `INCREMENT BY 1`, `CACHE n`, `NO CYCLE`) are
taken. Any other (`INCREMENT BY 5`, `START WITH 100`, `MAXVALUE`, `CYCLE`), in
`ALTER SEQUENCE`, `ALTER COLUMN … SET INCREMENT 5`, `ADD GENERATED … AS IDENTITY
( … )` or the column's `CREATE TABLE`, makes it a sequence of its own that the
column owns and that goes on from where the counter stood; it is refused (0A000)
for a temporary table and for a table spread over shards. The counter's name
follows the table's and the column's when they are renamed, where PostgreSQL
keeps the old one, as a sequence of its own does here.

`COMMENT ON` is stored and read back (`obj_description`, `col_description`,
`psql`'s `\d+`); a comment on an object that does not exist is an error. A
type's or a domain's comment needs a superuser. The comment of an index, a
constraint, a sequence, a function, a type, a trigger, a policy or a role is
lost when that object is renamed.

**Writing through a view.** As in PostgreSQL 18, a view over one table, one
partitioned table or one other view of this kind takes `INSERT`, `UPDATE`,
`DELETE`, `MERGE` and `INSERT … ON CONFLICT`, and `UPDATE … FROM` and `DELETE …
USING` with the view as their target. It has no `DISTINCT`, `GROUP BY`,
`HAVING`, `LIMIT`, `OFFSET`, `WITH`, set operation, aggregate, window function
or function that returns rows.

- A column that is a plain column of the table can be written; a write of
  another is refused (0A000). `UPDATE` and `DELETE` reach only the rows the
  view shows, and an `ON CONFLICT DO UPDATE` of a row it does not show is
  refused (55000).
- `ALTER VIEW v ALTER COLUMN c SET DEFAULT …` gives a view a default of its
  own, which goes before the table's.
- `WITH [LOCAL | CASCADED] CHECK OPTION`, also as the option `check_option`,
  refuses a new row that the view would not show (44000).
- `WITH (security_barrier = true)` is kept and honoured, in reads and in writes
  of the view.
- The writer needs the privilege on the view, and the view's owner on the
  table; with `security_invoker` the writer needs both. The policies of the
  table are those of the same role.
- `INSTEAD OF INSERT`, `UPDATE` and `DELETE` triggers `FOR EACH ROW` do the
  write of any view, one that is not updatable by itself too. A row they
  return `NULL` for is not counted, and `RETURNING` gives the row they
  returned. `COPY v FROM` needs an `INSTEAD OF INSERT` trigger.
- `RETURNING` may name the row as it was and as it is, `old.x` and `new.x`, or by
  names given with `RETURNING WITH (OLD AS o, NEW AS n)`, and a row whole
  (`RETURNING v`, `RETURNING old`), as for a table. A given name may not also be
  the name of a relation in the list, nor may a relation be called `old` or
  `new` beside it (0A000).
- `information_schema.views`, `information_schema.columns`,
  `pg_relation_is_updatable` and `pg_column_is_updatable` tell what can be
  written.

A write that a view's triggers do may be a part of a `WITH`, beside parts that
read or write other tables and views. So may a write through a view with a check
option, or of a table with row-level security, also where a part writes a
partitioned table: each part is held to its own policies and check.

Refused (0A000) where PostgreSQL does it: a `WITH` with a write by a view's
triggers when a part writes a partitioned table, two parts change rows of one
table, a part has a `WITH` that writes of its own, or one locks rows (`FOR
UPDATE`). The same holds for a `WITH` that writes a partitioned table and has a
write held to policies or to a check option; there a `MERGE` is refused too, and
a part that reads or changes the partitioned table's rows after another part
wrote them. (`WHERE CURRENT OF` on a
view is refused by PostgreSQL as well.) A violated check option is told without the row's values. In an
`INSTEAD OF` trigger `NEW` is fitted to the length and the precision that the
view's column has from the table; one that only a cast in the view's query gives
(`n::numeric(4,1)`), or that an array's elements have, is not applied. Version 1.2.9 opens a database
with such views, reads them as before, refuses writes of them and does not fire
their triggers.

**Columns that a view reads.** This holds for views, materialized views and
continuous views:

- `ALTER VIEW v RENAME COLUMN a TO b`, also written `ALTER TABLE v …`, renames
  a column of the view itself. A materialized view's is refused (0A000).
- `RENAME COLUMN` rewrites the views that read the column. Each view keeps the
  names of its own columns. A view written as `SELECT *` is stored with its
  columns written out from then on.
- The rename is refused (0A000) when a view's text does not say which table the
  column is of: a `NATURAL JOIN`, a `USING` list with the old or the new name,
  `(row).column`, or a new name that the view already groups by as an alias.
  Drop the view and make it again after the rename. A rename beside other
  actions in one `ALTER TABLE` is refused too: write it alone.
- `DROP COLUMN` is refused (2BP01). With `CASCADE` the views go too.
- `ALTER COLUMN … TYPE` is refused (0A000), as in PostgreSQL.

`CREATE TABLE … (LIKE t [INCLUDING …])` copies names, types and `NOT NULL`, and
with `INCLUDING` the defaults, generated expressions, identity, checks and
indexes (primary and unique keys among them). Comments, statistics, storage and compression settings are accepted
and not copied. A column of an enum type or a domain needs `INCLUDING
CONSTRAINTS` or `INCLUDING ALL`: a plain `LIKE` copies it as its base type
(`text` for an enum), without the labels or the checks.

Table names made of `crdb_stage_`, an optional `p_` and 16 lower-case
hexadecimal digits are reserved for the server (42939).

`pg_dump` carries tables, views, sequences, functions, procedures, triggers,
enum types, domains, row-level security and comments. It does not carry the
`GRANT`s, and says so in a notice.

**`UNIQUE` and `PRIMARY KEY` are enforced, including composite keys.** Declared
inline, as a table constraint, or through `ALTER TABLE … ADD CONSTRAINT`;
`PRIMARY KEY` counts because it is a `UNIQUE NOT NULL`. An `INSERT` or `UPDATE`
that would duplicate a value fails and names the constraint, its columns and the
key in PostgreSQL's words (`DETAIL: Key (id)=(1) already exists.`), rather than reporting a generic failure an application
cannot branch on. Absent values are exempt, since SQL lets a unique column hold
any number of `NULL`s. An index or constraint over rows that share a key already
fails with `could not create unique index "k"` and `Key (a)=(1) is duplicated.`.
Both carry the schema, table and constraint as fields of their own.

**An error's DETAIL names values as PostgreSQL's does**: a key as above, a foreign
key's (`Key (a)=(77) is not present in table "p".`), and the row that breaks a
`CHECK` or a view's `WITH CHECK OPTION` (`Failing row contains (3, -1, null).`),
each value cut at 64 bytes. A role reads there what it may read in the table: a
key whose every column it may `SELECT`, of a row those columns and the ones its
statement wrote (`Failing row contains (id, n) = (3, -1).`), and nothing where row
security holds it. For a row with a document kept in a table of its own, or in a
table with encrypted columns, there is no DETAIL. A `NOT NULL` violation names its row
the same way.

A text that is no JSON document is refused with PostgreSQL's DETAIL (`Token "a" is
invalid.`) and CONTEXT (`JSON data, line 1: {a...`).

Single-column constraints declared inline live on `SchemaField.is_unique`;
everything table-level lives in a per-table sidecar, because a schema flag
carries no constraint name and `DROP CONSTRAINT` could never have found one.

An inline `UNIQUE` therefore answers to the name the table derives for it now,
`<table>_<column>_key` (cut where long), and to nothing else. **After
`ALTER TABLE old RENAME TO new` it is dropped as `new_<column>_key`;**
PostgreSQL keeps `old_<column>_key`, and asking for that name here is 42704
(a no-op under `IF EXISTS`). Earlier builds matched any name ending in
`_<column>_key`, which on a table with both `id` and `item_id` dropped the
wrong column's constraint, and dropped one for a made-up name.

Two transactions that write the same key wait for each other as in PostgreSQL:
the second goes on when the first ends, with 23505 if it committed.
`CREATE UNIQUE INDEX` enforces its key like a constraint.

## `DEFERRABLE` keys

`UNIQUE`, `PRIMARY KEY` and `EXCLUDE` constraints may be `DEFERRABLE [INITIALLY
DEFERRED]`, and `SET CONSTRAINTS` moves them as it does a foreign key. Such a
key is checked as the statement ends (`UPDATE t SET id = id + 1` works, and so
does a `MERGE` that swaps two values), or at `COMMIT` where it is deferred. As in PostgreSQL it cannot be the target of an
`ON CONFLICT` or of a foreign key (55000), and `ALTER TABLE` waits for the end
of a transaction that has such a check to make (55006). Unlike PostgreSQL,
`TRUNCATE` and `DROP TABLE` do not wait: the check is of the rows there are at
`COMMIT`.

Refused (0A000): a `DEFERRABLE` key of a hash-partitioned or a column-only
table, of a table of a Raft group, and over a case-insensitive column. A key
that was declared `DEFERRABLE` in 1.2.9 or earlier, where the word was ignored,
stays checked row by row until it is declared again. An import from PostgreSQL
keeps `DEFERRABLE` on `UNIQUE` constraints and foreign keys; a primary key
becomes a plain one, and the import says so.

## Foreign keys

Enforced, not merely accepted. Declared inline on a column, as a table
constraint, or through `ALTER TABLE ADD CONSTRAINT`; persisted in a per-table
sidecar so they survive a restart; and droppable by name.

- **Insert and update** check that the referenced row exists. `NULL` is exempt,
  since a foreign key constrains what a value may be, not whether there is one.
- **Delete** applies the declared `ON DELETE` action: `CASCADE` removes the
  referencing rows, `SET NULL` clears the reference, and `RESTRICT`/`NO ACTION`
  refuse while a reference remains: `NO ACTION` with 23503, `RESTRICT` with
  PostgreSQL 18's 23001 ("violates RESTRICT setting of foreign key constraint").

Every check is phrased as a query the engine already runs — a `SELECT` to test
existence, a `DELETE` or `UPDATE` to propagate — so constraint enforcement is
filtered and evaluated by the same paths as anything else, and a cascade that
triggers another cascade works by recursion rather than a second mechanism. A
cycle is caught by a depth limit rather than recursing forever.

**Composite keys** (`FOREIGN KEY (a, b) REFERENCES p (x, y)`, as a table
constraint, named or not, in `CREATE TABLE` or `ALTER TABLE … ADD`) are
enforced on the tuple, never column by column: a row references the one
parent row holding all of its key values at once.

- `REFERENCES p` with no column list is `p`'s primary key, composite or not.
- A role that is not a superuser needs `REFERENCES` on `p`, or on each column
  the key names, unless it owns `p`; otherwise 42501.
- The referenced columns must be exactly some `UNIQUE` or `PRIMARY KEY` of
  `p`, in any order (`REFERENCES p (y, x)` against `PRIMARY KEY (x, y)` is
  accepted, as PostgreSQL accepts it); otherwise 42830, "there is no unique
  constraint matching given keys for referenced table". Lists of different
  lengths are 42830 too ("number of referencing and referenced columns for
  foreign key disagree"), a referenced column listed twice 42830, a missing
  column 42703, and each pair's types are judged as a one-column key's are
  (42804).
- `MATCH SIMPLE` (the default): a row with any key column NULL is exempt.
  `MATCH FULL`: the key's columns are all NULL or none is, else 23503 with
  PostgreSQL's "MATCH FULL does not allow mixing of null and nonnull key
  values". `MATCH PARTIAL` is 0A000, as in PostgreSQL.
- Checked on `INSERT` (multi-row, `ON CONFLICT`, `INSERT … SELECT`, `COPY`),
  on `UPDATE` (each written row's new tuple, an unassigned column keeping its
  value), by `ADD` over the rows already there (23503) unless `NOT VALID`,
  and by `VALIDATE CONSTRAINT`. A key onto the table itself is asked at the
  end of the statement, as a one-column one is.
- The parent's `DELETE`, and an `UPDATE` that moves a referenced tuple, act
  on the referencing rows whole: `NO ACTION` and `RESTRICT` refuse (23503
  and 23001) while a child still references the tuple; `CASCADE` deletes the children,
  or moves each to its parent's new tuple (pairs that chain in one statement
  are applied as the children were); `SET NULL` and `SET DEFAULT` set every
  key column, or, for `ON DELETE`, only the ones listed (PostgreSQL 15's
  `ON DELETE SET NULL (b)`; a list on `ON UPDATE` is 0A000, as there). A
  default that names no parent is 23503, as is a `MATCH FULL` key whose
  `SET NULL (b)` leaves a mix of NULLs. The violation names the tuple:
  `key (a, b)=(2, 2) is not present in table "p"`.
- Dependencies follow PostgreSQL: the `UNIQUE` or `PRIMARY KEY` a key
  references (its columns in any order) is not dropped without `CASCADE`
  (2BP01), which drops the key; neither is a referenced column; dropping a
  referencing column drops the key; `RENAME COLUMN` and `RENAME TO` on
  either side keep it working; `DROP TABLE parent CASCADE` drops it.
- Catalogues: `pg_constraint.conkey`/`confkey` list the columns in key
  order and `confmatchtype` is `s` or `f`; `pg_get_constraintdef` (and so
  psql's `\d` and `pg_dump`) writes `FOREIGN KEY (a, b) REFERENCES p(x, y)
  [MATCH FULL] … [ON DELETE SET NULL (b)]`, every name quoted (PostgreSQL
  quotes only where it must); `information_schema.key_column_usage`,
  `referential_constraints` and `table_constraints` list the keys. A dump
  restores the key, here and on PostgreSQL. The PostgreSQL import carries a
  composite key over whole, with `MATCH FULL` and an `ON DELETE SET` list
  (`confdelsetcols`), where it used to leave it out with a note.
- An unnamed key is `<table>_<a>_<b>_fkey`, numbered on a collision.
- On and onto hash-partitioned tables, as PostgreSQL 17 runs them with
  declarative partitions: a partitioned table's key onto a plain or a
  partitioned parent, and a plain table's key onto a partitioned one,
  declared inline, by `ADD` (validated in every partition), or carried by a
  conversion (`ALTER TABLE … PARTITION BY`, `CREATE INDEX … USING
  partition`), so a `pg_dump` of such a layout restores. The referenced
  columns are a unique key of the parent, which holds every partition key
  column, so each parent lookup hashes the tuple's partition key values and
  reads the one partition they route to, never every partition (a key
  naming a partitioned parent by columns missing one of its partition key
  columns is 42830, and a check of one written behind the DDL is refused,
  0A000, never skipped). Every check, action, dependency and catalogue row
  above holds there too; an action that changes a partitioned child's
  partition key moves its rows to their new partition. The pair of tables
  in `docs/partitioning.md` ("Composite keys on partitioned tables") is the
  `pms` layout this was built for.

Since the partitioning work's phase 3 P4 (`docs/partitioning.md`, "Phase 3 P4
as built") foreign keys also run to and from hash-partitioned tables, and:

- `ALTER TABLE … ADD … FOREIGN KEY` checks the rows already in the table, as
  PostgreSQL does (23503 naming the first value with no parent; it used to add
  the key unchecked). `… NOT VALID` skips that check and enforces new writes
  only; `VALIDATE CONSTRAINT` checks the rows later. The PostgreSQL import adds
  a key its source never validated `NOT VALID`, and a key whose source rows
  break it (loaded with `--disable-triggers`) `NOT VALID` too, with a note in
  the report, rather than stopping at its last step.
- `DROP TABLE` of a table another table's key references is refused (2BP01)
  unless `CASCADE`, which drops those keys and keeps their tables.
- A key between columns PostgreSQL cannot compare is refused with 42804:
  the integer widths, `REAL`/`DOUBLE`, `DATE`/`TIMESTAMP` and the text types
  pair any way round; an integer child may reference a `NUMERIC`, `REAL` or
  `DOUBLE` key and a `NUMERIC` child a `REAL` or `DOUBLE` one, not the
  reverse; any other type only itself. Values are compared in the other
  side's type, so an `INT` 7 finds a `NUMERIC` 7.00, a `DATE` only a
  `TIMESTAMP` midnight; an `INT8` beyond a `DOUBLE`'s precision finds none
  (PostgreSQL rounds it).
- Names are kept as written (UTF-8, spaces, quotes), and an unnamed key is
  PostgreSQL's `<table>_<column>_fkey`, numbered on a collision; a column's own
  `CONSTRAINT n REFERENCES …` is named `n`.

As in PostgreSQL the referenced columns need a unique or primary key (42830)
and the referenced table must exist (42P01).

### Release note: foreign keys from older binaries

**Composite keys and older binaries.** A composite key is stored in the same
sidecar as every other key (`<table>_schema_FK.db`, fixed 519-byte records),
as one record per column pair, back to back, its first pair first. A
one-column key's record is unchanged, so every existing database reads back
as it was. What a composite key adds lives in the spare 129th byte of each
name slot, which no build ever read as part of a name: a flag byte (this
record is a pair of a composite key; `MATCH FULL`), the pair's position, the
key's pair count, and whether `ON DELETE SET … (cols)` names the pair's
column.

An older binary must never read such a key as something weaker (say, a
one-column key on `a` alone), so two things stand in its way:

1. **It refuses to open the directory.** The first composite key written
   sets the `composite_foreign_key_v1` flag in the database's
   `incompat_features` file, durably and before its records; every binary
   since that file exists (2026-10-23; every release from 1.0.0-rc.1 on)
   refuses, at open and before it touches anything, a directory carrying a
   flag it does not know, naming it. A directory that holds a composite key
   without the flag (a point-in-time restore, a replica, both of which bring
   the records and not the flag) is fenced again by this binary when it
   reads the table's schema, and by a restore before it hands the directory
   over.
2. **A binary older than the fence still fails loudly.** Each pair's
   referenced column is stored after a `\x01` marker byte. A build that
   knows foreign keys but not `incompat_features` (development builds of
   2026-08-26 to 2026-10-23; no release) reads every pair as a one-column
   key onto a column named `"\x01x"`, which no table has: an insert or
   update giving the column a value, and a `DELETE` of the parent, fail
   naming that column instead of enforcing `a` against `x` alone. An
   `UPDATE` of the parent's key is the one statement such a build lets
   through unchecked.

What a database written by an older binary holds, read by this one:

- **An unnamed key keeps the name it was stored under**, `fk_<column>_<parent>`
  (the old default). New unnamed keys are `<table>_<column>_fkey`. Drop an old
  one by its stored name: `ALTER TABLE c DROP CONSTRAINT fk_pid_p`; its
  PostgreSQL name is 42704.
- **Names were stored ASCII-filtered**, the referenced table and column too
  (`"my parent"` as `myparent`). Such a key reads back as written. One whose
  parent table or column lost characters names a relation or column that does
  not exist: its checks fail naming it, and it is invisible to `DROP TABLE`'s
  2BP01 check, which matches the stored parent name. Drop it by its stored name
  and add it again.
- **Keys an older `DROP TABLE` left behind** (it dropped a referenced table and
  kept its children's keys) still name that table. Creating a table under the
  name makes it their parent again, and a later `DROP TABLE` of it is refused
  with 2BP01 naming them; drop them (`DROP CONSTRAINT`) or use `DROP TABLE …
  CASCADE`.
- **A key added `NOT VALID` by a release before 1.3.0 looks like any other
  key**: those kept no mark of it. A key added since says so
  (`pg_constraint.convalidated`, `pg_get_constraintdef`) until `VALIDATE
  CONSTRAINT` has checked its rows; that checks an older key's rows too, so
  run it on each of them to find their orphans.

### CHECK constraints

A check refuses a row only when it is FALSE, as in PostgreSQL: a NULL result
passes, so `CHECK (x > 0)` and `CHECK (x IS NULL OR x > 0)` both take a NULL
`x`. It is judged on `INSERT`, on `UPDATE` (against the row as it will be
stored) and over the stored rows by `ALTER TABLE … ADD CONSTRAINT … CHECK`
(with `NOT VALID` they are left for `VALIDATE CONSTRAINT`, and
`pg_constraint.convalidated` is false until then),
all three the same way: a row violates the check when `NOT (check)` holds,
evaluated as a `WHERE` clause would be. An `UPDATE` is judged on the rows it
writes, so one that matches no row breaks no check. A row that breaks several
checks is reported under the first by name, as PostgreSQL reports it, and an
unnamed check takes PostgreSQL's name (`t_check`, `t_check1`,
`t_<column>_check`).

Accepted forms include what `pg_dump` writes — `((status = ANY
(ARRAY['a'::text, 'b'::text])))`, a varchar column's `((status)::text = ANY
((ARRAY[…])::text[]))`, `'…'::timestamp without time zone` — and what ORMs
generate: comparisons, `BETWEEN`, `IN`/`NOT IN`, `IS [NOT] NULL`,
`IS [NOT] DISTINCT FROM`, `IS [NOT] TRUE/FALSE`, `LIKE`/`ILIKE`/`NOT LIKE`,
`SIMILAR TO` (and `pg_dump`'s `~~`, `~~*`, `!~~`), a `CASE` value compared,
`COALESCE`, `length`/`char_length`/`upper`/`lower`/`btrim`, `jsonb_typeof`,
`doc ? 'k'`, `doc @> …`, `doc ->> 'k' IS NOT NULL`, POSIX regular
expressions (`~`, `~*`, `!~`, `!~*`, `regexp_like`, `pg_dump`'s `x ~
similar_to_escape('…')`), and `AND`/`OR`/`NOT` of them. A check no evaluator
here can read is refused where it is declared, always with 0A000, rather than
stored unenforced. Not yet supported: a `CASE` whose branches are themselves
conditions (`CASE WHEN a THEN b > 0 ELSE true END`).

#### Functions that read a table

A `CHECK`, a `GENERATED ALWAYS AS (…) STORED` column and the expression of a
unique index may call a function that reads a table, and a `CHECK` may name
the session (`CHECK (owner = current_user)`). The function is run for each row
that is written, with the rights and the row security of the role that writes,
in the transaction of the write. In a generated column and an index it must be
`IMMUTABLE` (42P17). An `UPDATE` asks such a check again whichever column it
sets, as PostgreSQL does. `ALTER TABLE … ALTER COLUMN … TYPE … USING f(a)`
may call one too; it is run once for each different set of arguments. A
replica and the members of a Raft group get the values, not the call.

What is refused with 0A000:
- in a table whose partitions the engine keeps itself (`PARTITION BY` with a
  number of partitions; a table with `PARTITION OF` partitions takes them);
- a function that is `STABLE` or `IMMUTABLE` and reads the table being
  written: declare it `VOLATILE`;
- a function whose body has a `WITH`, or is PL/pgSQL that cannot be written as
  one query;
- while the table is replicated: such an `ALTER … USING` and `SET EXPRESSION`,
  and `ADD COLUMN … GENERATED` once it has rows. Add a plain column and fill
  it with an `UPDATE`;
- more than 100,000 different sets of arguments in one `ALTER TABLE`;
- the `WHERE` of a unique index;
- an `UPDATE` of several rows by an embedded program that runs without a
  session. Name one row by its key, or use a connection.

A function that `AND`, `OR`, `CASE` or `COALESCE` passes over, as in the second
half of `a IS NULL OR f(a) > 0`, is not called for a row being written. Where
an `ALTER TABLE` asks for the rows that are there, it may be called; an error
it raises counts only where a row comes to it.

#### Regular expressions in a CHECK

A pattern is translated from PostgreSQL's dialect (its ARE) into one this
engine matches exactly as PostgreSQL does, checked against 16674 answers
recorded from PostgreSQL 17 (`core/rql/pg_regex_pg17.tsv`): `.` takes a
newline unless the `n` flag is given, `\d` and `[0-9]` are ASCII,
`[[:<:]]`, `[[:>:]]`, `\m`, `\M`, `\y`, `\Y` are word boundaries, `\b` is a
backspace and `\B` a backslash, and the flags `i c n m s t q` apply. The
shapes regex checks are written in are read: `NOT (s ~ 'x')`, `(s ~ 'a') =
false`, a literal on the left, `COLLATE "C"`, `s ~ ANY (ARRAY[…])`.

A pattern outside that subset neither refuses the table nor its rows: the
table is created (or the constraint added), the constraint is **not
enforced**, and a WARNING (01000) naming it is sent to the client and logged.
Outside the subset: back-references, look-around, `\x`, `\c` and octal
escapes, collating elements other than one ASCII character, equivalence
classes, non-ASCII range endpoints, non-ASCII characters under
case-insensitivity, the flags `x p w b e`, braces that are not a repetition
count, a quantifier on a quantifier or an anchor, and unknown classes. A few
constructs depend on the locale's character classes: `\w`, `\W`, `\s`, `\S`,
`\d`, every bracket class (`[:digit:]` included: under an ICU locale it takes
'١'), word boundaries, and case-insensitive matching. They are answered for
ASCII text, where every locale agrees; for other text the answer is UNKNOWN.
A check whose regular expressions stand under AND, OR and NOT alone is then
still judged, exactly: `s ~ '^\w+$' AND n > 0` refuses `n = -1` whatever `\w`
says. A check that reads that answer as a value (`(s ~ '…') IS TRUE`,
`COALESCE`, `CASE`) is not judged for the row; the statement says so once, as
a WARNING (01000) naming the table and the constraint with how many rows, and
the log says it once per statement.

A pattern or flags read from the row (`CHECK (s ~ t)`) outside the subset
refuse that row with 0A000, and an invalid one with 2201B, as PostgreSQL's.

A check that reads a `character(n)` column (`char`, `char(n)`, `bpchar`) is
enforced, compared blank-padded as PostgreSQL compares it (`'AB '` is
`'AB'`; see *`character(n)`* under Type system). One on a `character(n)`
column an older binary created stays unenforced, with a WARNING, until
`ALTER COLUMN … TYPE character(n)` gives the column a length. The column's
declared type follows it: `RENAME COLUMN` carries it, `DROP COLUMN` retires
it, and `ALTER COLUMN … TYPE` sets or retires it.

`SHOW CHECKS` lists every check, with `enforced`, `enforced (ASCII-exact)` (a
locale-dependent pattern, answered exactly for ASCII text), `not enforced` or
`cannot be compiled` (one stored by an older binary) and why; each that is
not enforced is also logged once when its table is opened. `ALTER TABLE …
ADD CONSTRAINT` says, as a WARNING, how many stored rows went unjudged.

A pattern PostgreSQL itself rejects (`'('`, `'[a'`, `'*a'`) is accepted at
CREATE TABLE, as there, and every row it meets is refused with 2201B; an
unknown flag, or `g`, is 22023.

#### Release note: checks stored by older binaries

Older binaries stored some checks without enforcing them, logging "could not
be compiled" at each write: checks using `COALESCE`, `IS NOT NULL`,
`char_length`, `upper`, `IS DISTINCT FROM` or `->> … IS NOT NULL`, among
others. This binary enforces them. Rows written while they were not enforced
may violate them, and a later `UPDATE` of such a row fails with 23514 even if
it does not touch the checked columns. Find them before upgrading traffic:

```sql
SELECT * FROM <table> WHERE NOT (<check expression>);
```

and fix or delete each row, or drop the check (`ALTER TABLE <table> DROP
CONSTRAINT <name>`) and add it again once the data holds.

### Writes in a WITH

Every part of a `WITH`, and the statement after it, reads what was there when
the statement began, as in PostgreSQL: a part sees what another wrote by its
`RETURNING` alone, and a row two parts change is changed by the first to run.
The statement after the `WITH` runs first, a part when the first that reads it
does, and the parts that write and are read by none at the end, the last of
them first. Foreign keys are asked, and their actions done, after all of them.
(Up to 1.2.9 the parts ran in the order they are written and each saw what
those before it wrote.) What differs:

- A part runs whole when it is read; PostgreSQL takes its rows as they are
  asked for. Row triggers of two such parts fire part by part, not in turns.
- Refused (0A000) where one part writes a table another reads or writes: `FOR
  UPDATE` in a part that reads it, and a `MERGE` on it that is not the first to
  run. A row of it that another transaction changes meanwhile, where the part
  has a subquery or a join, fails the statement with 40001.
- A `RETURNING *` of such a part, or of any `UPDATE … FROM` or `DELETE … USING`
  of a table with triggers or policies, is refused where the relations beside
  the table are joined by `USING` or `NATURAL`; their columns by name are not.
- An `UPDATE` or `DELETE` of a table made with `PARTITION BY`, or an `INSERT`
  into one, may be any part, unless it reads or changes what another part of
  the same `WITH` writes (0A000).

The embedded library's own statement interface runs a `WITH` the same way.

### Triggers of the tables a statement reaches

A foreign key's action (`CASCADE`, `SET NULL`, `SET DEFAULT`) fires the
triggers of the table it writes. A table's statement-level triggers fire once
for a client's statement, whatever number of rows, keys and `WITH` parts reach
it: `BEFORE` when the first does, `AFTER` at the end. A `MERGE` fires those of
each event its clauses may do, whether or not a row takes one. As in PostgreSQL a
statement's actions and its `AFTER` triggers wait in one queue until its rows
are written, and what an action writes joins the end of it: a chain of actions
may be of any length, and a cycle ends where its rows do. A child's row that a
`BEFORE` trigger keeps (`RETURN NULL`), or whose key it puts back, stays as it
is, without a parent.

A table without a primary key takes row triggers and policies too. Its rows are
found by all their values, each with a read of the table, and cannot be locked:
when another session writes one meanwhile the statement fails with `40001`, to be
run again. The rows of a column-only table are locked by their values, so an
`UPDATE`, `DELETE`, `MERGE` or `INSERT … ON CONFLICT … DO UPDATE` of one with row
triggers or policies waits for the other session and goes on from what it left, as
in PostgreSQL. Under `REPEATABLE READ` it gets `40001`, as there. It also gets
`40001` where its rows were changed and reading them again might choose others: a
function of the database's own in the statement, or a `LIMIT` or `random()` in a
search that reads other tables too or in what a `MERGE` reads. So does a part of a `WITH` that writes a
table another part writes.

`INSERT … ON CONFLICT … DO UPDATE` fires the statement-level `UPDATE` triggers
whether or not a row conflicts, and the row-level ones for each row it
changes.

A role that writes a row needs `EXECUTE` on the functions called by the
`DEFAULT`s it leaves columns to, as in PostgreSQL. For the functions of a
`CHECK`, a generated column or an expression index PostgreSQL asks the same;
here they are asked for of the role that declares them only. An
`INSERT INTO t SELECT * …` with no column list counts as leaving every column.

### Subqueries in UPDATE and DELETE

An `UPDATE` or a `DELETE` reads its subqueries (`[NOT] IN (SELECT …)`,
correlated or not `[NOT] EXISTS`, a scalar subquery), its `FROM`/`USING`
source, its CTEs and its derived tables under the snapshot its target rows are
scanned under, as PostgreSQL reads a statement under `READ COMMITTED`: a
transaction committing in between cannot make it write a row that no single
moment had match. When nothing the statement read has been written since
(every table read was last written by a transaction older than that
snapshot's oldest running one), the target is scanned at a fresh snapshot
instead, which holds the same answer for the reads: contention on the target
alone then behaves as it does for a plain write. There is no EvalPlanQual: a
target row changed since its snapshot is a write conflict, replayed whole
(subqueries read again) in autocommit and in a `READ COMMITTED` block, and
reported (40001) when it cannot be. A statement fed by a CTE or a derived
table, which are read before the write starts, is replayed whole outside a
block, its CTEs and derived tables read anew, up to four times. A locking
read in a write's subquery (`… = (SELECT id FROM jobs … FOR UPDATE SKIP
LOCKED)`) reads the latest rows at a snapshot of its own. `UPDATE … FROM` and
`DELETE … USING` still write each joined row back by its key, rechecking the
condition against the row as it is then.

A correlation may name the target schema-qualified (`"public"."t"."id"`), cast
either side (`u.tid = t.id::bigint`, `::numeric(10,1)`), or, in `UPDATE …
FROM`, name the target beside its source; a cast keeps its type modifier
there (`::varchar(1)`, `::char(2)`, `::timestamp(0)`, `::interval(3)`), as it
does everywhere. One that compares an outer
column under arithmetic (`u.x = t.x + 1`) is answered too, and so is an
`EXISTS` used as a value (`x - EXISTS (…)::int`), as the count it asks
about.

### NUMERIC results and display scale

A `NUMERIC` expression is computed as PostgreSQL computes it, with its
display scale: the larger operand scale for `+`, `-` and `%`, their sum for
`*`, `select_div_scale` for `/` (sixteen significant digits at least, never
fewer places than either operand, rounded half away from zero), a written
constant's own places (`2.50` is two), an integer's none, and for `CASE`,
`COALESCE`, `LEAST`, `GREATEST` and `NULLIF` the scale of the value chosen.
`1.0 / 3` is 0.33333333333333333333 and `2.50 * 2` is 5.00 in a select list,
`ORDER BY` key, join item, `RETURNING`, an expression over aggregates
(`min(n) + 1`), `::text`, `||`, a text column it is stored in, and a
comparison (`CASE WHEN x * y > 0`). Stored into a `NUMERIC(p, s)` column the
value is PostgreSQL's, rounded once more to `s`.

An aggregate's NUMERIC argument is computed the same way (`sum(n * 2)` over a
NUMERIC(10,4) is 24.0000), and so are arithmetic in a `WHERE` or `HAVING` clause
and a `GROUP BY` key computed by an expression. A value that
needs more than the 38 digits an `i128` carries is refused (0A000 or 22003),
never rounded — PostgreSQL's `numeric` has no such limit, so a product like a
twenty-place value times `1e30` is refused here; one that ends within 38 places
past a display scale of more than 38 is shown at 38.

#### Unconstrained NUMERIC storage (C6)

An unconstrained `NUMERIC` column keeps each value at its own scale, as
PostgreSQL does: `INSERT 1.50` reads back `1.50`, `'1e-10'` is stored, and
`UPDATE … SET c = 2.0 / 3` stores 0.66666666666666666667. Up to 38 digits and
38 places; past that a value is refused, never rounded. Equal values at
different scales (1.5, 1.50) are one value to `=`, `GROUP BY`, `DISTINCT`, a
join, `UNIQUE` and the indexes; each is shown as written, and `MIN`/`MAX` of
tied values gives the later one, as PostgreSQL's `numeric_larger` does.

Such a column's slot is seventeen bytes (the value and its scale); the
field's recorded width says which format a column holds, and one column never
mixes them. `CREATE TABLE`, `CREATE TABLE … AS`, `SELECT INTO`, `ALTER TABLE … ADD
COLUMN`, a partitioned table, pg-import and a CTE or derived table make every
new unconstrained `NUMERIC` column this way.
Range predicates on such a column are not pruned by zone maps yet; equality
is pruned by the filter index, and both B-tree and hash indexes key it.

A column created before this release keeps the sixteen-byte slot at nine
places, its values and its speed unchanged, and with them the earlier rule: a
value with a nonzero digit past nine places is refused (0A000), and the error
says how to keep them. Convert the column with

    ALTER TABLE t ALTER COLUMN c TYPE NUMERIC;

which rewrites every row into the new slot, all or nothing (a crash or a
failure part-way leaves the old column, `database/rewrite.rs`). Each value
keeps its value and is shown at the places it needs (1.500000000 becomes
1.5; the scale it was written with was never stored). Any other rewrite of
the table converts it the same way: an `ADD COLUMN` on a table with rows,
`DROP NOT NULL`. A partitioned table is rewritten the same way, every
partition in one step (`Database::rewrite_partitioned`).

`ALTER COLUMN c TYPE NUMERIC(p, s)` over an unconstrained column, a scale
change of a `NUMERIC(p, s)` column, a narrower precision, and `TYPE NUMERIC`
over a `NUMERIC(p, s)` column each rewrite every row the same way. Each value
is converted as PostgreSQL's cast converts it: rounded half away from zero to
`s`, refused with 22003 past `p`, and kept whole at its scale into an
unconstrained column (1.50 stays 1.50). The rewrite is refused, leaving the
table as it was, in these cases:
- rounding makes two keys of a unique constraint one (23505);
- a `CHECK` reading the column rejects a rounded row (23514; each check is
  judged over the rows as the new type rounds them);
- a foreign key the column is a side of (parent, child or both, for a
  self-reference) would leave a child key naming no parent (23503);
- a generated column reads the column (0A000, as PostgreSQL refuses).

A check that cannot be judged through a cast to more than nine places is
refused with 0A000 only when rounding changes a value it reads. A wider precision at the same scale only records the
declaration.

A float written into an unconstrained column is its `float8_numeric` value.
One that needs more than the 38 digits or places carried here (`1e-300`,
`1e40`) is refused with 0A000, never stored as 0. Into a `NUMERIC(p, s)` it is
rounded to `s`, as PostgreSQL's assignment rounds it (`1e-200` is 0.00). An
`avg` whose PostgreSQL scale passes 38 places with a nonzero digit there is
refused with 0A000, as `n / 2` is. One whose digits past 38 places are all
zero is shown at 38.

Upgrade and downgrade: no rewrite is needed on upgrade. The first time a
seventeen-byte column is written, the database records the on-disk feature
`numeric_own_scale_v1` in its `incompat_features` file, and from then on a
binary that does not know it refuses to open the database at start, naming
the feature, rather than misreading those columns (an older binary would read
the seventeen bytes at nine places and write sixteen into them). A binary from
before `incompat_features` existed ignores the file and must not be used on
such a database. The flag is written outside the log, so a
snapshot taken before it was set does not carry it. A point-in-time restore
therefore sets the flag itself, before the directory appears, in each
database directory (the root, or a nested `CREATE DATABASE` one) whose tables
hold a seventeen-byte column. Opening a table with such a column in a
directory without the flag sets it too, before anything else reads the table. Replication ships
statements, so a replica must run a binary that knows the feature before the
primary writes a value with more than nine places.

A constant with more than nine places, written either way (`0.000000000001`,
`43e-17`), is `numeric` as in PostgreSQL, carried with its digits (up to 38
places): `SELECT c + 43e-17` is 44812.65000000000000043. So is one too large
for nine places (past about 1.7e29: `1e30`, a 30-digit integer), which was a
`float8`: `n * 1e30` and `1e30 + 1` are exact. A `UNION` of NUMERIC
columns at different scales gives each value at its own scale; one whose
branch types cannot be resolved to NUMERIC is refused with 0A000 rather than
mixed.

Join keys of two numeric types or scales meet by value, in PostgreSQL's
common type: `numeric = float8` as `float8`, `numeric = numeric` whatever the
scales.

A NUMERIC or an integer compared with a `double precision` or `real` is
compared as PostgreSQL compares it, in `float8`: the exact value converted to
its nearest double, a `real` widened. `n = 1234567890.123456789::float8` holds
for a NUMERIC(30,9) 1234567890.123456789 and for 1234567890.1234567 (both
round to that double), and `9007199254740993::bigint = 9007199254740992::float8`
holds. Every operator (`=`, `<`, `CASE`, `NULLIF`, `GREATEST`, `LEAST`), a
`WHERE` and a `CHECK` against a float constant, `IN` lists of floats
(`n IN (SELECT f8 …)`, a NULL among them keeping IN unknown and NOT IN never
true) and the hash join agree. Against a bare column the scan reads such a
constant as the run of the column's values that round to it, so an index still
serves it; in an IN list the floats only one value rounds to are an ordinary
IN list, and those many values round to (a NUMERIC(38,20) near 0.1, a bigint
past 2^52) are matched by the column's nearest double against one hashed set. `ORDER BY` over values of mixed numeric types orders
them at their exact values. An IN list mixing floats and plain numbers
(`w IN ('0.1'::float8, 2.5)`) takes the list's type, float8, so every item is
compared with the column's nearest double. Two columns (`WHERE n = f8`,
`n < f4`) are compared the same way, in a `WHERE`, a select list and
`UPDATE … WHERE`. A `NaN` or infinity constant against an exact column is
answered as PostgreSQL orders them: NaN above every number, `n < 'Infinity'`
true for every value.

A `real` column compared with a `double precision`, a decimal or an integer
constant is widened, as PostgreSQL compares it: a `real` 0.1
(0.10000000149011612) is not `'0.1'::float8` and is greater than it,
`f4 = 0.1` holds for no row, `f4 = 16777217` for none, and `f4 BETWEEN 0 AND
0.1` excludes the `real` 0.1. Against a `real` constant (`'0.1'::real`) it is
compared as a `real`. An IN list follows PostgreSQL's common type: two or
more plain numbers are a `real` list (`f4 IN (0.1, 0.5)` holds for the `real`
0.1), while a `double precision` item or a single item widens; a column in
the list (`f4 IN (f8, 0.1)`) and a subquery's numbers (`f4 IN (SELECT n …)`)
are each compared as the scalar `=`, in double precision. A NULL item counts
as an item but has no type (`f4 IN (0.1, NULL)` is a `real` list, `f4 IN
('0.1'::float8, NULL)` a double one), and NOT IN with a NULL is never true.
`'0.1'::numeric` is the numeric 0.1, and a negative constant is widened as a
positive one is.

Text compared with a float has no operator in PostgreSQL, and is refused
here with its 42883, naming the float's type (`text = real` for a `::real`):
a text, `character` or `character varying` column, a text function's result
(`upper(t)`), a `CASE` of text and a `||` concatenation, under `=`, `IN` and
`BETWEEN`, in a `WHERE` and a select list. So are a timestamp, date, time,
boolean, bytea, inet or interval column against a float. A float parameter
(`$1` bound as float8 or float4) is that float, as PostgreSQL types it, so a
text column compared with it is refused too.

`double` alone is not a type name (42704, as in PostgreSQL); `double precision`
is, in a cast and in a `WHERE`. A DDL column type `DOUBLE` stays accepted, as
the engine's other extension names (`STRING`, `UBIGINT`) are.

A scalar subquery standing as a whole select item is named after its inner
item, as PostgreSQL names it: `(SELECT max(x) FROM t)` is `max`, `(SELECT x AS
y …)` is `y`, an expression is `?column?`.

#### NUMERIC NaN and infinity (a known difference)

PostgreSQL stores `NaN`, `Infinity` and `-Infinity` in a `numeric` (and
refuses an infinity in a `numeric(p, s)`). This engine's NUMERIC is an exact
fixed-point number with no NaN or infinity, so every path in refuses them
with 0A000 "numeric NaN and infinity are not supported", and stores nothing:
a literal (`'NaN'`, `'-inf'`), `'NaN'::numeric`, a float or real NaN or
infinity (`'NaN'::float8`, a float column through `INSERT … SELECT` or
`UPDATE … FROM`), `UPDATE … SET`, `ON CONFLICT … DO UPDATE`, a `DEFAULT`, a
generated column, and pg-import's per-value conversion, into an unconstrained
column of either slot and into a `NUMERIC(p, s)`. An infinity bound for a
`NUMERIC(p, s)` keeps PostgreSQL's own 22003, since PostgreSQL refuses it too.
Supporting them would mean a sentinel in every NUMERIC consumer (comparison,
sort, indexes, filters, arithmetic, aggregates, casts, the wire), each of which
could answer a silent wrong number if it missed one; a float NaN or infinity
compared with a NUMERIC column is answered as PostgreSQL answers it.

### Float text

A `double precision` or `real` value's text is PostgreSQL's (`float8out`):
the shortest digits that read back as the same float, with an exponent past
fifteen digits (six for `real`) or below 10^-4 — `1e+20`, `1e-07`, `3.4e+38`
— and `NaN`, `Infinity`, `-Infinity`, `-0`. The wire, `::text`, `||`, a text
column a float is stored in and `INSERT … SELECT` all agree.

A `real` stored into a `double precision` column is that real widened
exactly, as PostgreSQL stores it: `'0.1'::real` is 0.10000000149011612 in a
`float8` column, through every path in (a typed literal, `INSERT … SELECT`,
`UPDATE`, `UPDATE … FROM`, `ON CONFLICT … DO UPDATE`, a `DEFAULT`, a
generated column) and in `real::float8`. A `real` into a `NUMERIC` is its
six-digit text, rounded to the column's scale, as PostgreSQL's cast reads it.

Release note: older binaries stored such a value as the double nearest the
real's digits (0.1). Those rows are not rewritten — there is no migration — so
a `float8` column written through a `real` before and after the upgrade can
hold both forms, and `f8 = (SELECT f4 …)` finds only the rows written since
(or rewritten: `UPDATE t SET f8 = f8::real`).

Release note: a `STORED` generated column computed from a float's text
(`GENERATED ALWAYS AS (f::text) STORED`) keeps the text an older binary
wrote for rows it wrote (`100000000000000000000`); rows written or updated
since carry PostgreSQL's (`1e+20`), so such a column can hold both forms
until its rows are rewritten (`UPDATE t SET f = f`).

## JSON

`JSON` and `JSONB` are accepted, but nothing stores JSON. Each JSON column is
mapped onto a table of its own, one column per key, and the column on the parent
table holds a `UUID` pointing at the row that holds the document's fields.

The reason is that an opaque blob is invisible to everything that makes this
engine fast. A binary JSON encoding would have to be parsed per row, would sort
by nothing meaningful, and could not be fingerprinted or bounded by a zone map —
so every predicate over a document field would degrade to a full scan. Mapped
onto columns, a field is an ordinary column: the comparison evaluator, the
bit-sliced filter index and the zone maps all see it, and
`WHERE hits > 10` on a document field is planned exactly like
`WHERE hits > 10` on a declared one.

**Type inference.** A key's column type comes from the first value seen for it:

| JSON value | column type |
|---|---|
| `true` / `false` | `BOOL` |
| whole number | `U64` / `I64` |
| fractional number | `F64` |
| string parsing as a timestamp | `DATETIME` |
| string parsing as an address | `INET` |
| any other string | `STRING` |
| array | `ARRAY` |
| object | a table of its own, referenced by `UUID` |
| `null` | no column; the key is simply absent |

A string is only read as a timestamp or an address if it also *looks* like one.
Without that check `"12345"` would become a timestamp, because the epoch parser
accepts a bare integer.

**Auto-migration.** A document carrying a key the table has no column for gets
one, so a schema that grows in the application does not have to be migrated by
hand. A key whose value contradicts its column's type **widens** the column
rather than refusing the document: integer meeting a fraction becomes `F64`, and
anything genuinely incompatible becomes `STRING`. Widening rewrites the existing
values through the new type rather than discarding them — `10` becomes `10.0`,
then `"10.0"` — so no already-stored document loses data to a later one.

**Naming.** The shadow table is `__json_<parent>_<column>_<hash>`, where the
hash is over the qualified name. The prefix keeps it out of the way of user
tables, and the hash keeps two columns from colliding when their names truncate
to the same thing.

**Going back.** `ALTER TABLE t SET (json_storage = inline)` stores every such column of `t` in its rows
again, as `JSONB`, and drops the shadow tables. The documents are what a query shows before it: what
was widened to text stays text. It rewrites the table once.

**Where documents may be assigned.** `INSERT`, `UPDATE` and `ALTER TABLE …
ADD COLUMN … JSONB` all map documents the same way. The `UPDATE` path was added
after it was found writing the document into the `UUID` column as raw text: the
statement reported `UPDATE 1`, the previous contents were gone, and the column
read back as `{}`. When a feature lands on one arm of the executor, the sibling
arms need it too.

**The top level may be an object or an array.** A document's fields become
columns; an array's elements become rows. Both round-trip, including the case
that matters most in practice — an array of uniform records:

```
[]                                  ->  []
[1,2,3]                             ->  [1,2,3]
["alpha","beta"]                    ->  ["alpha","beta"]
[{"a":1,"b":"x"},{"a":2,"b":"y"}]   ->  exact
[{"a":1},{"b":"differs"}]           ->  exact      (ragged keys)
[{"tags":["a","b"]}]                ->  exact      (objects containing arrays)
```

A **bare scalar** is refused in every position — `INSERT`, `UPDATE` and
`DEFAULT` alike — because it has neither fields to become columns nor elements
to become rows. `DEFAULT '[]'` was for a time accepted and silently stored as
`{}`, which is the same value refused in one position and quietly changed in
another; that is fixed, and `[]` is now stored as itself.

An array whose elements are themselves arrays shreds correctly **at the top
level** — `[[1,2],[3,4]]`, `[["a"],["b"]]`, `[[]]` and `[[[1]]]` all round-trip,
each inner array getting its own table and a reference, the same way a nested
object does.

**Known gap: an array of arrays *under a key*.**

```
{"nested":[[1,2],[3,4]]}    ->  {"nested":["[1,2]","[3,4]"]}
```

The inner arrays come back as JSON *strings*. The statement reports success, so
an application storing this loses the value without being told. The top-level
and under-a-key forms went through different rendering paths, and only the first
has been fixed.

**Scope it by the value, not by the column.** The exposure is *any JSON value
containing an array of arrays, at any depth* — not "columns that store an array
of arrays". A survey of the reference workload missed its one affected site by
categorising columns by what they hold at top level; there the array-of-arrays
sits two levels down, under a key, in a column whose top level is an object.

An object holding an array is fine (`[{"tags":["a","b"]}]` round-trips), so this
is specifically an array whose *direct elements* are arrays.

Registration is persisted in a per-table sidecar, so a restart reconnects each
JSON column to its table. See `core/rql/json_map.rs` and
`rasterizeddb_compat/tests/json_columns.rs`.

## Databases

The database named in a connection string selects one. Each is a whole engine
instance — its own tables, write-ahead log and transaction manager — so a
transaction cannot span two, which is PostgreSQL's rule as well.

```
--pg-default-db <name>                         (default: postgres)
```

```
postgres://superuser:secret@host:5432/analytics?sslmode=disable
                                     ^^^^^^^^^ resolved against the catalogue
```

A name that does not exist is refused with `3D000 database "x" does not exist`,
before authentication. That ordering is forced: **roles are per database**, so
which `rdb_roles` a password is checked against depends on which database was
asked for, and the name has to be resolved to have a catalogue to check. The
cost is that an unauthenticated client can tell which database names exist.

`CREATE DATABASE <name>` and `DROP DATABASE [IF EXISTS] <name>` work over the
wire. `CREATE DATABASE` takes `OWNER`, `TEMPLATE` (a copy of that database), and
the options that ask for what every database here already is, so a tool's dialog
works: `ENCODING 'UTF8'`, `TABLESPACE pg_default`, `CONNECTION LIMIT -1`,
`IS_TEMPLATE false`, `ALLOW_CONNECTIONS true`, `LOCALE`, `LC_COLLATE` and
`LC_CTYPE` of `C` or `en_US.UTF-8`, `TEMPLATE template0`. Any other value or
option is refused rather than accepted and ignored. A dropped database is refused while any session is still attached to it,
as in PostgreSQL, and the default database cannot be dropped at all.

Names are stricter than PostgreSQL's: letters, digits and underscores, not
starting with a digit, at most 63 characters. A name is also a directory name,
so it is restricted to what means the same thing on every filesystem and cannot
escape the root. An unquoted name in `CREATE DATABASE` folds to lower case and a
quoted one does not, as with any identifier.

### On disk

**The location directory is the default database**, and every other database is
a subdirectory of it:

```
/var/lib/rdb/            <- the default database (`postgres`)
  db_data_rows.db
  db_data_schema.db
  analytics/             <- database "analytics"
  staging/               <- database "staging"
```

The asymmetry is what makes this a non-migration: a data directory written by a
single-database build *is* a catalogue holding exactly the default database, and
nothing moves. Existing deployments should pass `--pg-default-db` naming
whatever their clients already connect as, since the default is now `postgres`.

Which databases exist is read from the directory rather than from a metadata
file — a subdirectory is a database if it holds the schema file every database
has. A catalogue file could disagree with the directories it lists; this cannot.

### Limits

- **Replication, S3 backups and the rastcp protocol act on the default database
  only.** They are configured per process, and nothing yet gives a named
  database its own peers or bucket.
- **A dropped database's background tasks are not stopped.** Vacuum and filter
  checkpointing run until the process exits, writing to files that have already
  been unlinked. Their work is discarded, but the space is not reclaimed until
  then.
- **No schemas.** `search_path` is not honoured, and a schema-qualified name has
  its qualifier stripped.

### Why the query cache had to change

The query cache is one map for the whole process, keyed by table name, clause
and limit, while the generation counter that retires an entry is per table. Two
databases each holding a `users` table would have shared cache slots and never
invalidated each other's, so a scan in one could have been served the other's
row pointers. Each table's cache key is now qualified by the id of the database
that owns it — an id rather than the name, so a database recreated under a name
does not inherit what its namesake left behind.

## Connection limits and timeouts

```
--max-connections <n>                          (default: 500; must be >= 1)
--authentication-timeout <time>                (default: 60s; bare number = seconds)
--idle-in-transaction-session-timeout <time>   (default: 0 = off; bare number = ms)
--idle-session-timeout <time>                  (default: 0 = off; bare number = ms)
```

These follow PostgreSQL's settings of the same names:

- **Over `max_connections`** a connection is answered, after its startup
  packet and any TLS negotiation, with `FATAL 53300` "sorry, too many clients
  already". Connections still being refused are capped at the same number
  again; past that a socket is closed unanswered. Each connection, admitted
  or being refused, holds two descriptors, so a storm costs at most four per
  unit of `max_connections`. There is no unlimited setting.
- **`max_connections` must fit the open-file limit.** At start-up the server
  needs `4 × max_connections + 256` descriptors (256 kept for table files, the
  WAL and checkpoints). If the soft `RLIMIT_NOFILE` is short of that, it is
  raised as far as needed, up to the hard limit. If the hard limit is short
  too, `max_connections` is lowered to fit, a warning is logged, and
  `SHOW max_connections` reports the lowered value. Without this, a cap the
  limit could not hold ran the process out of descriptors before anyone was
  refused: `accept()` failed with `EMFILE` and the engine's own file opens
  failed inside sessions already admitted.
- **`authentication_timeout`** bounds everything before the session exists —
  the startup packet, TLS and the password exchange. A silent socket is
  closed; one that stalls mid-authentication is told `FATAL 57014`
  "canceling authentication due to timeout".
- **A startup packet** longer than 10,000 bytes (PostgreSQL's
  `MAX_STARTUP_PACKET_LENGTH`), or shorter than 8, is refused before anything
  is allocated, with `FATAL 08P01` "invalid length of startup packet", and the
  connection is closed.
- **`idle_in_transaction_session_timeout`** ends a session that sits inside an
  open block (failed or not) for longer, with `FATAL 25P03`; the block is
  rolled back before the error is sent. **`idle_session_timeout`** does the
  same outside a block, with `FATAL 57P05`. Both run only while the server
  waits for a client that has been sent `ReadyForQuery` — never during a
  statement, and not between `Parse` and `Sync`. Sessions `SET`, `SET LOCAL`,
  `SHOW` and `RESET` them, with PostgreSQL's units (`us`, `ms`, `s`, `min`,
  `h`, `d`); `RESET` returns to the server's flag. `SET LOCAL` is undone when
  the block ends, but not by `ROLLBACK TO SAVEPOINT`. It undoes only the
  setting it named, and a plain `SET` of that setting later in the block
  supersedes it, so the plain `SET` outlives the block as in PostgreSQL.
- A session that is ending gives the client 2 s to take its last bytes — the
  `FATAL`, any output still buffered, a TLS `close_notify` — and closes
  without them after that, so a client that has stopped reading cannot keep a
  terminated session's slot.
- `max_connections` and `authentication_timeout` are shown by `SHOW` and
  refused by `SET` (`55P02`).

A failed `accept()` — `EMFILE` when the process is out of descriptors, for
one — is logged and retried with a backoff of 50 ms growing to 1 s; it never
stops the listener, and a listener that cannot start at all (port taken,
certificate unreadable) exits the process with status 2 rather than 0.
Accepted sockets get TCP keepalive (on Linux: first probe after 60 s idle,
then every 15 s, dead after 4 unanswered), so a peer that vanished without
closing its socket stops holding a slot.

## Large results are sent while they are read

A plain `SELECT` over the PostgreSQL protocol starts sending rows once its scan
has gathered 4 MiB of them. The first rows arrive sooner, and the server holds
a few chunks of the result instead of all of it. A smaller result is sent
after the scan, as before.

A read is sent this way only when each of its rows can be finished by itself:

- it reads one table, or is a `UNION ALL` of such reads, with nothing after its
  last branch;
- it has no `ORDER BY`, `LIMIT`, `DISTINCT`, aggregate, window function or row
  lock. Computed columns are fine.

A join reads its tables first, and sends its rows as it makes them, also where
they are sorted.

A table with partitions is read this way too, all of it under one snapshot. One
partitioned by `RANGE` or `LIST` is read a partition after the other when the
select list calls no function and row-level security does not hold the role;
otherwise its rows are gathered first.

`COPY … TO STDOUT` sends each row as its query gives it, and holds none of them
itself. How much the query holds is as for a `SELECT`.

A large answer that the columnar engine computes (preview), from a columnar or
column-only table, is sent another way: it is written to a temporary file, and
sent from it when the statement has ended. It does not take the server's
memory, and an error comes before the first row.

The MySQL and SQL Server protocols send a result as this one does. Over the
native protocol every result is gathered whole before it is sent, and so is
every other result over the others.

Things to know:

- **An error can follow rows.** A fault met late in the scan is reported after
  some rows were sent, as PostgreSQL does. A client must treat the rows of a
  statement that ended in an error as incomplete.
- **A slow client does not hold the table.** When a chunk waits a second for
  the client, or a writer waits for the table, the scan stops waiting and
  writes the rest to a temporary file in the database's directory
  (`RDB_SPILL_DIR` names another), which is sent when the scan is over. The
  file may take half of the free disk space (`RDB_COLUMNAR_TEMP_BYTES` sets the
  limit). What does not fit there is held in memory.
- **To turn it off,** start the server with `RDB_RESULT_STREAMING=0` in its
  environment. This turns off both ways.

## Statements that store many rows

`INSERT … SELECT`, `CREATE TABLE … AS`, a `WITH` item and a derived table that
is written to a table of its own read all of their rows before they store the
first, because the query may read the table that is written. The rows of a plain
read (the reads that are sent while they run, above) wait in a temporary file
past their first 4 MiB. Those of a query that sorts, groups, joins or limits
are held in memory. Into a table with triggers or row-level security, or into a
columnar table, the rows of every query wait in a file.

`COPY … FROM` into a table with triggers for an `INSERT` is one statement to
them, as in PostgreSQL: its rows wait until the client has sent the last, the
statement triggers fire once, and the `AFTER … FOR EACH ROW` triggers fire when
all rows are stored. The rows that wait for their `AFTER` triggers do so in a
file too. The same goes for a view with an `INSTEAD OF` trigger and for the
triggers of a partitioned table's partitions, whose rows are written 500 at a
time as they come.

An error in the data of a `COPY … FROM STDIN` tells where it is in a CONTEXT
line, as in PostgreSQL: `COPY t, line 2, column a: "x"`. The line is left out
where it is not known: for a constraint that a partition's row breaks, and for
what a trigger raises. Through the gateway, a `COPY` into a sharded table counts
the lines each shard got. `HEADER MATCH` checks the names in the first line.
`FORCE_NULL` and `FORCE_NOT_NULL` read the null string as PostgreSQL does; up to
1.2.9 they were taken and not followed. `ON_ERROR ignore`, `DEFAULT` and a
`WHERE` are refused (0A000).

In the text format a line feed behind a backslash is one of the value, and a
`\.` that is not alone on its line is refused (22P04). In a CSV file a line of
`\.` is a value, as in PostgreSQL 18, unless it is the last line: older versions
of `psql` end the data with it. A file may end its lines in more than one way,
which PostgreSQL refuses, and one whose lines end with a CR alone is not read.

`CREATE TRIGGER` waits for the transactions that have written the table, and
writes that come meanwhile wait for it, as in PostgreSQL. Reads do not.

An `AFTER` trigger may name the rows of its statement: `REFERENCING OLD TABLE AS o NEW TABLE AS n`, for one
event, without a column list, on a table. The body and what it runs by
`EXECUTE` read them as tables, with the columns and types of the trigger's; a
function the body calls does not, as in PostgreSQL. They are kept from the
write to the triggers (past 1 MiB in a file), are made into a relation when
the first of these triggers fires, and count as the statement's memory then. A
partition may have such a trigger `FOR EACH STATEMENT`, not `FOR EACH ROW`, and
a table with one of these cannot be attached as a partition.

## Authentication and encrypted transport

```
--pg-auth scram-sha-256|md5|password|trust     (default: scram-sha-256)
--pg-user <name> --pg-password <password>      bootstrap role
--pg-tls require|prefer|disable                (default: require)
--pg-cert <path> --pg-key <path>               optional; self-signed if omitted
```

**SCRAM-SHA-256** (RFC 5802/7677) is the default and what every modern driver
negotiates. The password never crosses the wire and the server stores only
values derived from it, so a stolen catalogue yields nothing replayable. The
implementation is pinned against the RFC 7677 worked example.

`md5` and cleartext exist for clients that speak nothing else. Both put a
replayable secret on the wire, and cleartext is only safe under TLS.

Four properties are deliberate:

- **An unknown user is indistinguishable from a wrong password.** The SCRAM
  exchange runs to completion for a user that does not exist, using a salt
  derived from the stored secret rather than a random one — a random salt would
  differ between attempts and reveal that the account is missing.
- **A role with no password has none, not an empty one.** Whatever is sent for it
  is refused as a wrong password; it logs in by `trust`, `peer` or `cert` alone. A
  password set to the empty string (`PASSWORD ''`) is one all the same, and the
  role logs in with it; PostgreSQL clears the password instead.
- **Channel binding is refused rather than ignored.** Accepting `p=` and not
  binding would defeat the protection the client asked for.
- **The verifier format follows the configured method**, as `password_encryption`
  does in PostgreSQL. A SCRAM verifier stores nothing an `md5` challenge can be
  answered from, so the two do not silently mix.

Roles live in an ordinary table, `rdb_roles`, which no client statement may
read or write; it holds the password verifiers. Clients read roles through
`pg_roles`, and a superuser can also use `pg_authid`, whose `rolpassword` is always
NULL. **Roles are per database**: an account created in one database is not an
account in another. `CREATE DATABASE` copies in only the creating role and the
`OWNER` it names. A bootstrap role is created only when the catalogue is empty,
so a restart cannot resurrect a deleted account or reset a password. This also
means `--pg-password` does nothing on an existing data directory.

### Roles and privileges

What follows is enforced for every role that is not a superuser, over pgwire,
the native protocol, and the MySQL and SQL Server front ends.

- **Roles:**
  - `CREATE/ALTER/DROP ROLE|USER` with `LOGIN`, `SUPERUSER`, `CREATEDB`,
    `CREATEROLE`, `BYPASSRLS`, `CONNECTION LIMIT` and `VALID UNTIL`;
    `ALTER ROLE … RENAME TO`.
  - `ALTER ROLE … SET|RESET` and `ALTER DATABASE … SET|RESET` for the
    settings a session applies at its start: `timezone` (`SET TIME ZONE`
    too), `application_name`, `statement_timeout`, `lock_timeout`,
    `idle_in_transaction_session_timeout`, `idle_session_timeout`,
    `default_transaction_isolation`, `default_transaction_read_only`,
    `synchronous_commit`, `statement_memory` and `rdb.shape_change`. What the
    client sends wins over the role's value, and the role's over the
    database's. `RESET` in a session returns to them, and the zone and the
    application name are reported to the client at login. Other parameters
    are refused.
  - `ALTER DATABASE … SET` works in the database it names, for a superuser or
    a `CREATEROLE` role. A role belongs to one database, so `ALTER ROLE ALL
    SET` says the same, and `ALTER ROLE … IN DATABASE` is refused.
    `pg_db_role_setting` lists both. `pg_dump` leaves the database's settings
    out of a dump.
  - A client of the native protocol names itself; `application_name` of a
    role is for the other protocols.
  - A role may change its own password. A `CREATEROLE` role manages roles that
    are not superusers. Only a superuser gives `SUPERUSER` or `BYPASSRLS`.
  - A password given in verifier form (`SCRAM-SHA-256$…`, `md5…`) is stored
    as given, so `pg_dumpall --roles-only` output restores.
  - Renaming a role clears an md5 password, as PostgreSQL does.
- **Membership:**
  - `GRANT role TO member [WITH ADMIN|INHERIT|SET {OPTION|TRUE|FALSE}]`,
    `REVOKE [ADMIN|INHERIT|SET OPTION FOR] role FROM member`, and
    `SET ROLE` / `RESET ROLE`.
  - A role's privileges are those of the roles it inherits from.
  - `SET ROLE` reaches the roles a chain of SET memberships leads to.
  - `session_user` stays the login role.
- **Ownership:**
  - Every table, view, sequence, function, procedure, type, domain, index and
    trigger has an owner, who alone alters or drops it.
  - `ALTER … OWNER TO`, `REASSIGN OWNED BY`, and `DROP OWNED BY` are supported.
    There is no `ALTER FUNCTION`, `PROCEDURE` or `ROUTINE … OWNER TO` yet
    (the name in it is taken for a table's, so do not run one):
    drop the function and create it again as the role that should own it
    (`SET ROLE name`), or move all that a role owns with `REASSIGN OWNED BY`.
    `CREATE OR REPLACE` keeps the owner. `pg_proc.proowner` does not show the
    recorded one.
    `DROP OWNED BY` revokes the role's grants, and refuses while the role
    still owns objects, which is stricter than PostgreSQL.
  - `DROP ROLE` is refused while the role owns anything.
- **Privileges:**
  - `GRANT/REVOKE … ON TABLE`, `ALL TABLES IN SCHEMA`, `SEQUENCE`, `FUNCTION`,
    `PROCEDURE` and `ROUTINE`, with `WITH GRANT OPTION` and
    `REVOKE … CASCADE`. A REVOKE that would leave dependent grants is
    refused unless it says `CASCADE`.
  - Column privileges (`GRANT SELECT (a, b) ON t`, a table or a view) are checked by the
    columns a statement reads, in a query and in what an INSERT, UPDATE or
    DELETE reads (`WHERE`, a `SET` value, `ON CONFLICT`, `RETURNING`). A
    role that may write a table but not read it needs SELECT on those
    columns, as in PostgreSQL. `*` and a whole row (`to_jsonb(t)`) read
    every column. `ON CONFLICT … DO UPDATE` needs UPDATE on what it sets.
    `MERGE` needs SELECT on the columns of its target and source that it
    names, and each right its clauses need whether or not a row comes to them;
    one that calls a `CREATE FUNCTION` function needs SELECT on the whole
    target. The same is asked over the MySQL and SQL Server protocols, but
    for the id that a plain `INSERT` reports to its client.
  - `ALTER DEFAULT PRIVILEGES … ON TABLES|SEQUENCES|FUNCTIONS` applies to
    each new object of its kind.
  - A function runs with its caller's privileges, or its owner's when it
    is `SECURITY DEFINER`. PUBLIC may execute a function until
    `REVOKE EXECUTE … FROM PUBLIC`.
  - A function a view calls needs EXECUTE from whoever reads the view, as
    in PostgreSQL. What a materialized view has stored does not.
  - Sequence calls are checked as in PostgreSQL. A SERIAL column's
    sequence follows its table's privileges.
  - A column default that calls `nextval` is checked when it is declared:
    whoever declares it needs USAGE on another role's sequence. Whoever
    writes the row does not, which is laxer than PostgreSQL, unless the
    default computes the sequence's name for each row.
- **Row-level security:**
  - `CREATE/ALTER/DROP POLICY` and `ALTER TABLE … ENABLE|DISABLE|FORCE|NO
    FORCE ROW LEVEL SECURITY`, with PostgreSQL's combination rules.
  - Predicates go in before the scan, so indexes still serve them.
  - New rows are checked as stored, defaults filled.
  - `COPY … FROM` into a table whose policies hold the role is refused
    (0A000), as in PostgreSQL. An `ALTER TABLE … ENABLE ROW LEVEL SECURITY`
    waits for a COPY that is being sent.
  - A statement is held to the policies, the grants and the views as they
    are once it has its tables' locks, in a `REPEATABLE READ` block too. The
    statements that change a table's policies take `ACCESS EXCLUSIVE` on it,
    and those that change a view take it on the view, until their
    transaction ends.
  - `INSERT … ON CONFLICT` checks each proposed row by the `INSERT`
    policies, whether or not it conflicts, and by the `SELECT` ones when
    the clause names a key or a constraint. `DO UPDATE` holds the row there
    to the `UPDATE` policies' `USING` and the changed one to their `WITH
    CHECK`; a row that fails either is an error (42501), not left out.
  - A write in a `WITH`, or after one, is held as the same statement by
    itself. The rows it adds or changes are written a row at a time.
  - `MERGE` matches the rows the `SELECT` policies show. An `UPDATE` or a
    `DELETE` of one the role may read and not write is an error (42501).
  - What a view reads is held to the policies of the view's owner, a
    superuser's read of the view too; `current_user` in a policy is still the
    reader. A view made `WITH (security_invoker = true)`, or changed with
    `ALTER VIEW` or `ALTER TABLE … SET (security_invoker = true)`, reads with
    its reader's policies and privileges, through another view as well. A
    write through a view is held to the same role's.
  - The tables a policy names are read as who it is held for, a view's owner
    among them. A function it calls runs as the reader, and a `SECURITY
    DEFINER` one as its owner, in a view and in a `FROM` list too, where
    `current_user` is that owner. A view made `WITH (security_invoker =
    true)` that a policy reads is read as the session's role there too.
  - A view's owner needs its privileges on what the view reads when a
    superuser reads it as well (42501). An owner that has no role, as on a
    `trust` server before its first `CREATE ROLE`, is not asked.
  - A column `DEFAULT` whose function reads a table is worked out with the
    policies that hold the writer, or the owner of a view or a `SECURITY
    DEFINER` function it goes through. One that a partitioned table's own
    statements work out is refused (0A000). An index over `f()` when `f`
    reads such a table is refused, and `ALTER TABLE … ALTER COLUMN … TYPE …
    USING f(a)`; with constant arguments and a function declared `STABLE` or
    `IMMUTABLE` the `ALTER` works. There a PL/pgSQL body of several statements
    with constant arguments is run once for all rows, and refused (0A000) when
    it writes or calls `random()`, `nextval()` or the like. A `VOLATILE` one
    with such a body is run for each row where its call is a whole item of the
    select list (see `CREATE FUNCTION` below), and is refused in the condition
    or the `SET` of a query over more than one row: `(SELECT f(1))` runs it
    once. A query or a branch of a `UNION` that gives no row, by its
    condition or a `LIMIT 0`, does not run it.
- **Introspection:**
  - `pg_roles`, `pg_authid`, `pg_auth_members`, `pg_class.relacl` and
    `relrowsecurity`, `pg_policy` and `pg_default_acl`, so psql's `\du`,
    `\dp`, `\z` and `\ddp` work.
  - `information_schema.table_privileges`, `role_table_grants`,
    `column_privileges`, `role_column_grants`, `usage_privileges` and
    `routine_privileges` list every grant in the database, not only the
    current role's.
  - `has_table_privilege`, `has_any_column_privilege`,
    `has_sequence_privilege`, `has_function_privilege`,
    `has_column_privilege` (answered at table level),
    `has_schema_privilege`, `has_database_privilege` and `pg_has_role`.
    An unknown role (42704), table (42P01), column (42703) or privilege word
    (22023) is an error, as in PostgreSQL.
    The role may be a constant or `current_user`; the object a name, or
    for a table, a schema or a role the oid column of a catalogue query
    (`has_table_privilege(current_user, c.oid, 'SELECT')` over `pg_class`).
- **CREATE on the schema:**
  - A database made from 1.2.7 on starts as PostgreSQL 15 makes one:
    PUBLIC may not create in `public`. A superuser, the role that ran
    `CREATE DATABASE` and its `OWNER`, the schema's owner (`ALTER SCHEMA
    public OWNER TO role`), a role granted `CREATE ON SCHEMA`, and their
    members may create tables, views, sequences, functions and types;
    anyone else gets `permission denied for schema public` (42501).
    Temporary tables are not affected.
  - A database made before 1.2.7 keeps its old default, every role may
    create, until `REVOKE CREATE ON SCHEMA public FROM PUBLIC`.
    `GRANT CREATE ON SCHEMA public TO PUBLIC` gives that default back.
    The database's owner (`CREATE DATABASE … OWNER role`, or the role that
    made it) may grant on the schema and on the database. Databases made
    before 1.2.9 have no recorded owner: a superuser connected to the
    database sets one with `ALTER DATABASE name OWNER TO role`. A grant by a
    role that may not give it changes nothing and says so in a warning
    (01007; 01006 for `REVOKE`).
  - Schemas are one namespace, so the privilege is one for the database
    whatever schema name the statement gives. `USAGE` is accepted and
    changes nothing: every role may name the objects.
  - `pg_namespace.nspacl` shows the privileges, so `pg_dump` carries them
    (it writes what differs from PostgreSQL 15's default).
- **Privileges on the database:**
  - `GRANT`/`REVOKE CONNECT, TEMPORARY, CREATE ON DATABASE` act on the
    database the session is in. PUBLIC holds CONNECT and TEMPORARY until
    they are revoked from it; then a role needs a grant (to it, to a role
    it is a member of) to log in (42501 otherwise) or to create a
    temporary table. A superuser needs none. CREATE is recorded and shown
    (`has_database_privilege`, `pg_database.datacl`); schemas are one
    namespace, so there is no `CREATE SCHEMA` for it to allow.
  - A grant naming another database is accepted and changes nothing here:
    roles are per database, so run it connected to that database.

There is no `pg_hba.conf` equivalent: one authentication method covers the
whole listener.

**TLS** uses rustls. With no certificate configured a self-signed one is
generated at start-up, so an encrypted listener needs no preparation.
`--pg-tls require` refuses a cleartext connection rather than downgrading it.

## Transactions

`BEGIN`, `COMMIT` and `ROLLBACK` do what they say. They used to be accepted and
ignored — each statement committed as it ran, so an application that rolled a
transaction back had already committed every statement in it, with no way to find
out.

The engine is MVCC: an update writes a new row version rather than overwriting
one a reader might still be looking at, and each statement reads through a
snapshot. Uncommitted work is invisible to other sessions, a rollback undoes
inserts, updates and deletes alike, and two transactions updating the same row
get a serialization failure rather than duplicating it.

Isolation levels: `READ COMMITTED` (default) takes a fresh snapshot per
statement; `REPEATABLE READ` fixes one for the transaction. `SERIALIZABLE` is
serializable snapshot isolation: a transaction that would complete a write
skew fails with 40001 (tracked by table, and by key for `column = constant`
statements, so with more false conflicts than PostgreSQL; `docs/mvcc.md` §9). `READ UNCOMMITTED` behaves as `READ COMMITTED`.

A `TRUNCATE` in a `REPEATABLE READ` block empties the whole table, also of rows
committed after the block's snapshot, and the block sees none of them. After an
`ALTER TABLE` that writes every row again (another type, a generated column, a
`DEFAULT` that differs from row to row) the block reads all committed rows of
that table. Both are as in PostgreSQL. When another session truncates a table or
writes it again, the block goes on reading the rows of its snapshot; in
PostgreSQL the table looks empty to it.

A failure inside a block poisons it: later statements are refused with `25P02`
until the block is closed, and committing a poisoned block rolls it back. A
connection dropped mid-block rolls it back too.

Savepoints work — `SAVEPOINT`, `ROLLBACK TO SAVEPOINT`, `RELEASE`. That is what
an ORM's nested transactions are built from, so `sqlx`'s `outer.begin()` and
sea-orm's nested transactions both work. Rolling back to a savepoint also
un-poisons a failed block, which is the reason the feature exists: recovering
from one failed statement without losing the whole transaction.

**DDL in a block rolls back with it** (`database::block_ddl`): `CREATE TABLE`
(also `AS` a query and `PARTITION BY`), `ALTER TABLE` (`RENAME TO` included),
`CREATE [UNIQUE] INDEX`, `DROP INDEX`, `DROP TABLE` and the role statements, on
plain tables of any backend (a key/value store's too) and on partitioned ones.
Before the statement runs, the files it can change are copied aside and an
intent naming the block's transaction is written; `COMMIT` discards the
copies, and `ROLLBACK`, a failed statement, a dropped connection or a crash
puts them back and drops the tables the block created. `ROLLBACK TO
SAVEPOINT` undoes the DDL since the savepoint. A `DROP TABLE` is deferred: it
runs once the block's commit is durable, so a rolled-back drop never touched
the table, and a `CREATE TABLE` of a name the block dropped sets the dropped
table aside under a hidden name until then. An `ALTER` that rewrites a
partitioned table's rows into new files keeps the old files until the block
ends (2026-11-12). So a migration that fails part-way leaves the schema as it
found it, and its retry does not fail on "already exists". As in PostgreSQL,
the block keeps the statement's ACCESS EXCLUSIVE to its end: another
session's reads and writes of the table wait for it. The copy costs a pass
over the files, so an `ALTER` of a big table in a block takes that much longer
than one outside.

Refused in a block (`25001`, as PostgreSQL refuses its own commands that
cannot roll back): `CREATE`/`DROP DATABASE`, and this engine's partition
restructures, a conversion to a partitioned table (`ALTER TABLE … PARTITION
BY`, `CREATE INDEX … USING partition`) and a reshape (`SPLIT PARTITION`,
`MERGE PARTITIONS`, `ISOLATE KEY`, `SPLIT KEY`). Run those outside a block; a
migration runner's per-migration transaction can be turned off for one (for
sqlx, `-- no-transaction`). Unlike PostgreSQL, a table the block dropped can
still be read by the block until it commits.

At `READ COMMITTED` a writer that meets a row another transaction is changing
waits for it, as PostgreSQL's does, then re-reads the row and applies its own
change to the committed version if the row still qualifies (or skips it).
`REPEATABLE READ` still raises `40001`. The wait ends at `lock_timeout`
(`55P03`), `statement_timeout`, a cancel, or a deadlock (`40P01`).


### `tableoid`

The oid of the table a row is in, as `pg_class` shows it; of a partitioned
table's row, the partition's. It is an `oid` on the wire, and
`tableoid::regclass` a `regclass`, shown as the table's name.
Refused (0A000), of an analytics table, whose partitions are made as rows come:
as the target of a `MERGE`, and returned from an `UPDATE` of its time column.
Refused too: `*` beside it over a partitioned table joined by `USING` or
`NATURAL` with a derived table, a view or a `WITH` query.

### Row locks (`FOR UPDATE`, `FOR SHARE`, `SKIP LOCKED`, `NOWAIT`)

Over a view, a derived table or a partitioned table the rows of the tables it
reads are locked, at every depth, by their primary keys; inside another
statement (`id IN (SELECT … FOR UPDATE SKIP LOCKED)`, a `WITH` query) that is
done first. As in PostgreSQL a view that is a `UNION` leaving out equal rows
gives its rows and locks none; one that is a `UNION ALL` locks the rows of its
tables here, and none in PostgreSQL. A `UNION ALL` written in the statement is
refused as in PostgreSQL. Row-level security holds such a lock as it does in
PostgreSQL: the rows that are given and locked are those that the policies FOR
SELECT and FOR UPDATE both show, the view's owner's for what a view reads.
The clause may stand after a query in parentheses, with an `ORDER BY`, `LIMIT`
or `OFFSET` there, and after a `WITH`: `(SELECT … LIMIT 5) ORDER BY id FOR
UPDATE` sorts first and then takes five, as in PostgreSQL. Of two locks of one
table (`FOR SHARE FOR UPDATE`) the stronger is taken, and each of several
clauses is of the tables it names (`FOR UPDATE OF a FOR SHARE OF b`). A join
with a `LIMIT` locks the rows it gives and no others, as in PostgreSQL. A clause
over `DISTINCT`, groups, aggregates, window functions, a set of rows in the
select list or the side of an outer join that may have no row is refused
(0A000), as in PostgreSQL.
A view whose own query has the clause over a join or a derived table locks all
the rows of its query, also when the statement that reads it has a `LIMIT`. The
view's owner needs UPDATE on those tables. Refused (0A000) here alone: reading
such a view in a `CREATE TABLE … AS` or inside a subquery that reads the
statement around it, or where row-level security holds what is read. Put the
clause in the query that reads the view there.
Also refused here alone: the clause over a view, a derived table or a join
beside a `WITH` query that writes. Write first, then lock.

A table without a key has nothing to name one row by, so it is locked whole:
in EXCLUSIVE mode, or in SHARE mode for `FOR SHARE` and `FOR KEY SHARE`. No row
that was read is left unlocked, but others are held too: a writer of any row of
that table waits. `SKIP LOCKED` of such a table is refused, as is a row lock of
it under `REPEATABLE READ` or `SERIALIZABLE`. Give the table a primary key to
lock its rows one by one.

A locking read takes each row's lock and waits (bounded) for a holder. A
writer honours them, but how it meets one depends on timing:

- When some row is locked anywhere at the statement's start, an `UPDATE` or
  `DELETE` asks for each row's lock first and is refused at once with
  `55P03` on a row another transaction holds. PostgreSQL would wait.
- When no row is locked at the start, the writer skips that pass and marks
  each row just before writing it. A `FOR UPDATE` that locks the row after
  the mark waits for the writer's transaction to end and then reads its
  committed row. If the lock came first, the writer meets it at the mark:
  having written nothing yet, the statement waits for the holder and is
  replayed, which is PostgreSQL's wait; having already written other rows,
  it fails with `55P03`.

A writer's marks are per row until one transaction has written more than
1,024 rows of one table. Past that they become one mark on the whole table,
to bound memory: until that transaction ends, **every** `FOR UPDATE` on the
table waits for it, `NOWAIT` fails with `55P03`, and `SKIP LOCKED` skips
every row. A batch job that updates thousands of rows of a queue table in
one block therefore holds up every worker's `SKIP LOCKED` claim on that
table until it commits; run such a job in smaller transactions.

## Not yet supported

Ordered by how much application traffic each blocks.

### Nullable columns — implemented

See `core/rql/nullable.rs`. Each nullable column `x` carries a companion `BOOL`
column `__null_x`, so nullability needs no change to the row layout, no new
schema field, and nothing from the storage engine — a companion is an ordinary
fixed-width column. A column is nullable exactly when its companion exists.

`IS DISTINCT FROM` and `IS NOT DISTINCT FROM` work, rewritten through the
companion the same way: `a IS DISTINCT FROM v` becomes
`(__null_a = 1 OR a != v)`. They are the null-safe comparison — true or false
where `=` would answer NULL — which is what an ORM emits against a nullable
column. On a `NOT NULL` column there is no third outcome and they degenerate to
`!=` / `=`.

`WHERE` gets SQL's three-valued semantics without a three-valued evaluator: the
rewrite guards each comparison against a nullable column with
`__null_x = 0 AND …`, which reproduces SQL's answers under `AND`, `OR` and
negation, and stops `WHERE country = ''` matching a `NULL` row.

`IS NULL` and `IS NOT NULL` become `__null_x = 1` and `__null_x = 0` before the
tokenizer sees them, so **both are ordinary equalities on a real column and both
are safe to prune on.** Worth stating plainly, because the rejected design below
makes the opposite claim about `IS NOT NULL` and it is easy to carry that warning
across: the `!=` trap is about *complementing* an over-approximating probe, and
an equality against `0` complements nothing. Its mask is a superset of the
matching rows exactly as an equality against `1` is.

**The rest of this section describes an alternative that was rejected and never
built.** It is kept for the reasoning, not as guidance — every bullet below
describes the inline-flag design, and several of its constraints do not apply to
the companion-column design that ships.

The alternative considered was an inline flag byte before each value, at the
same one-byte cost. It was rejected because it changes the row's physical
layout, which means the three width computations, the fetch loop and the
in-place-update path all have to agree about it:

- **Storage** — a flag byte immediately before each **nullable** column's value,
  with `SchemaField.offset` still pointing at the value. Non-nullable columns
  stay byte-identical to today, so tables that use no `NULL` keep exactly the
  current layout and hot paths. Three write-width computations must agree:
  `RowPointer::new`, `RowPointer::calculate_total_bytes` and
  `RowPointer::build_row_data`.
- **Filter API** — `ColumnWritePayload` and `Column` gain an explicit
  `is_null: bool`, and `backfill_row` takes `Option<Vec<u8>>`. NULL must stay a
  third state, distinct from both "absent" and "empty": encoding it as
  zero-length bytes would collide with the empty string, so `WHERE name = ''`
  would match `NULL` rows.
- **Fingerprints** — `NULL` maps to the reserved `CODE_NULL`, not `CODE_EMPTY`,
  which would make it indistinguishable from a deleted row. `NULL` should also
  count as a distinct value in the cardinality estimate, or the selectivity gate
  will decline to index exactly the mostly-`NULL` columns where `IS NULL`
  filtering is worth having.
- **Zone maps** — `NULL` never enters min/max bounds. Same reasoning as `NaN`: a
  value that cannot satisfy a range predicate must not widen the range.
- **Predicate shape** — `rewrite_where` emits a unary
  `ComparerOperation::IsNull` / `IsNotNull` with the column as the sole operand,
  so the tokenizer never learns the `IS`/`NULL` keywords. On the wire that is a
  two-token span, `[Ident, Op]`. `IsNull` is a clean fingerprint probe;
  `IsNotNull` could not be, because with a unary operator the only way to answer
  it is to complement the `IsNull` probe — and the complement of an
  over-approximation *under*-approximates, dropping real results. The same trap
  as `!=`.

  **This constraint died with the design.** The companion-column rewrite turns
  both forms into equalities against a real `BOOL` column, so neither is a
  complement and both prune safely. See the note above.
- **Transactions** — writes on this path must go through
  `append_data_txn`/`write_data_txn` and let the statement's owner call
  `commit_durable` once, or one logical row write splits into several and
  reopens the torn-update window.

### 2. Smaller gaps

Checked against PostgreSQL 17 on 2026-11-19 with the differential harness
(`.claude/reviews/pgdiff`). Correlated subqueries, `ON CONFLICT … DO UPDATE`,
`DISTINCT ON`, `UPDATE … FROM`, window functions (with a `WINDOW` clause; any
aggregate may be one, `array_agg`, `json_agg` and `string_agg` included),
sequences, views, triggers, `MERGE`, `DO` blocks, `PREPARE`/`EXECUTE`,
`RIGHT`/`FULL`/`CROSS JOIN`, `JOIN … USING` (with `AS u`, in a `SELECT`), `NATURAL JOIN`,
`ROLLUP`/`CUBE`/`GROUPING SETS`, `WITH RECURSIVE`, a column list on a table
alias (`FROM t AS x(a, b)`), a `WITH` query's, a function's or a `*`'s over several
tables, `pg_sleep` in the select list of a query over rows (the rows are read
first and sent once all their waits are over; elsewhere it is refused, `0A000`:
in a `WHERE`, a write, a query with `GROUP BY`, an aggregate or `DISTINCT`, or
a join with `LIMIT`), `^@`, `OVERLAPS`, a literal's `::regclass` /
`::regtype` (a name, a name with a modifier, an oid written as a number, an
enum's or a domain's name; 42704 for a name no type has), `to_regclass`
and `to_regtype` (an oid is given back as the name it has, `-` as itself), `CREATE TABLE … [USING method] [WITH (…)] AS` over a `SELECT`, `TABLE`, `VALUES` or a parenthesised
query, `pg_get_viewdef`, and a set operation whose branches are in
parentheses (with correlated subqueries or `EXISTS` in them, as a group
`(a UNION b) INTERSECT c`, as a CTE's body, a derived table or an `INSERT`'s
source) all run now and are no longer gaps. What is still missing:

- **Types**: `CREATE TYPE` for composites and ranges (enums work, see
  "Enum types" above), multirange types (`int4multirange`),
  NUMERIC `NaN`. A `money` column is kept as a `NUMERIC`: it prints `12.5`, where
  PostgreSQL prints `$12.50`, takes no `$1,234.50`, and `::money` is refused (0A000). `::regtype` over a column (`atttypid::regtype`) is the type's
  name, and sorts and compares by its oid as in PostgreSQL, in a grouped or
  `DISTINCT` query and in a set operation too. Under `DISTINCT ON`, and in a
  list with a `*`, such an `ORDER BY` key is refused (0A000) rather than sorted
  by the name. The same over an expression, a
  call or an earlier cast (`(a + 1)::regtype`, `f(a)::regtype`,
  `a::int::regtype`), and for `regoper`, `regoperator`, `regcollation` and
  `regdictionary`. `proargtypes::regtype[]` is the names of the types;
  compared, it is refused (0A000).
- **Catalogue rows**: `pg_proc` and `pg_operator` list the functions and
  operators that PostgreSQL 18 has built in, whether or not this server can run
  each; `pg_get_functiondef` of one is NULL, and `information_schema.routines`
  lists a database's own functions alone. `pg_type.typinput` and the other
  `regproc` columns show the function's name and compare as its oid
  (`p.oid = t.typinput`, `oprcode = 'int4eq'::regproc`, `typinput::oid`). A
  query sorted by one is sorted by the name. A statement that names `pg_proc`
  with no condition on its `oid`, `proname` or schema fills some 3400 rows,
  which takes about a tenth of a second.
- **DDL**:
  `PARTITION BY RANGE`/`LIST` is built with limits (key columns only, no
  sub-partitioning): `docs/declarative-partitioning.md`.
- **Subscripts**: `UPDATE … SET js['k'][0] = …, a[2] = …, a[1:2] = …`,
  `INSERT INTO t (id, a[1], a[2]) …`, slices of arrays of any number of
  dimensions and arrays that do not start at 1 (`'[2:4]={1,2,3}'`) are
  supported. An `INSERT` of elements from a `SELECT *` over a view or a
  temporary table is refused (0A000): write the columns out. `FOREACH …
  SLICE n` gives the parts of an array over its last `n` dimensions.
- **Temporary views**: `CREATE [OR REPLACE] TEMP VIEW` makes a view for its
  session alone. A `CREATE VIEW` over a temporary table or view makes one too,
  with PostgreSQL's notice. It is kept in memory only, and goes when the
  session ends. These are refused (`0A000`): a trigger on a temporary view, a
  materialized view over a temporary relation, and `PREPARE TRANSACTION` after
  a change to a temporary view.
  - A `SECURITY DEFINER` function does not read a temporary view of its caller
    (`0A000`), unless its owner or a superuser made the view. PostgreSQL reads
    it. Give the function `SET search_path = public, pg_temp`, as PostgreSQL
    advises (any schema of the database's own may stand for `public`), or name the permanent relation with its schema in it.
  - A function that a policy calls reads the permanent relations, never a
    temporary one, where PostgreSQL reads the session's: a role could choose
    the rows it sees by a temporary table of its own. One that a `DEFAULT` or
    a `CHECK` calls reads the temporary ones first, as in PostgreSQL. It is
    refused (0A000) where that is a temporary view and the role is no
    superuser, or where row security holds what it reads.
  - `nextval`, `currval`, `setval`, `pg_get_serial_sequence` and `SELECT … FROM
    t_id_seq` find the sequence of a temporary table's `SERIAL` or identity
    column, before a permanent one of the name. The catalogues do not list it.
    `ALTER SEQUENCE … RESTART` of it works outside a block; any other change
    is refused (0A000).
  - `CREATE TEMPORARY SEQUENCE` makes a sequence that goes with its session
    and is listed in `pg_class`. `OWNED BY` a column is refused (0A000) for it.
    `nextval` and `setval` of a temporary sequence, a temporary table's too,
    work in a read-only transaction, as in PostgreSQL; of any other they are
    refused (25006).
  - `GRANT`, `REVOKE`, triggers and policies work on temporary tables.
    `COMMENT` on one, on a constraint, a trigger or a policy of it is refused
    (`0A000`).
- **Queries**: values of different type
  families are refused as in PostgreSQL (42804), two columns before any row
  is read, a `*`'s, a join's or an expression's when the rows meet (over
  empty input such a statement answers); of two equal `NUMERIC` values
  written at different scales,
  `INTERSECT` shows the first branch's digits (`2.25`) where PostgreSQL may
  show the other's (`2.2500`); an outer column
  named bare where the subquery's relations are not all known (a CTE, a
  function in `FROM`, `SELECT *` in a derived table) or two outer relations
  have it, `TABLESAMPLE … REPEATABLE` (0A000: the sample is drawn anew on
  every run; `TABLESAMPLE BERNOULLI|SYSTEM (p)` itself works, `SYSTEM`
  sampling rows rather than pages),
  a `SEARCH`/`CYCLE` clause of a recursive CTE whose columns have no names in
  the text (`SELECT 1 … UNION ALL`, or a `*` over several relations: name them
  after the CTE's), and a `WINDOW` clause no
  window function uses.
- **`MERGE`** may stand after a `WITH` or be an item of one, and its target
  needs no key. Rows without a key are named by all their values and, but in a
  column-only table, cannot be locked: when another session writes one while the `MERGE` runs, the `MERGE`
  fails with `40001`, to be run again, where PostgreSQL would wait and go on.
  A view that can be written is a target too.
  Its `RETURNING` takes a row whole: the target's, the source's, `old` or `new`.
- **Functions**: `pg_get_viewdef` answers the view's query as it was
  written (what `pg_views.definition` shows), where PostgreSQL prints its own
  layout of it, one select item to a line; the pretty flag and the wrap
  column change nothing. A row, `ROW(a, b)`, `(a, b)` or a table's whole row
  (`SELECT t FROM t`), is a value of type `record`: shown, sent and copied as
  PostgreSQL's, compared, sorted, grouped, and taken by `array_agg`,
  `json_agg` and `to_json`. A table's or a view's row is described with the
  type of its name, which `pg_type` lists (`typtype` `c`) and
  `pg_class.reltype` names; the row of a temporary table, of a catalogue and
  what a function gives in a select list are described as `record`. No column
  of a table may be of either (`CREATE TABLE … AS SELECT t FROM t` is refused,
  42P16, where PostgreSQL makes it), and none of a view may be a record; a
  view may have a table's row. A field of a row, `(r).a` or `(r).*`, is read
  from a table's row, a derived table's, one that a `RETURNING` gives (a
  `MERGE`'s too), and `ROW(…)` where each field asked for is a column, a
  constant or a cast; of any other expression it is refused (0A000) until a
  cast is written where the row is made. `NEW`, `OLD`
  and row variables in PL/pgSQL (`record`, `t%ROWTYPE`, or a table's name as
  the type) are values too, and are assigned a row, `NULL` or `ROW(a, b)`; a
  subquery as a whole row (`r := (SELECT u FROM u)`) is refused, where
  `SELECT … INTO r` gives the same. `EXECUTE` runs several statements in one
  text, with `INTO [STRICT]` and `USING`. PL/pgSQL has `FOUND`, `GET [STACKED]
  DIAGNOSTICS` with every item (`PG_CONTEXT` leaves out a function run as one
  expression;
  `PG_EXCEPTION_DETAIL` and `PG_EXCEPTION_HINT` are empty where the server
  sends neither with the error; `PG_EXCEPTION_CONTEXT` ends at the function
  that asks), an error's CONTEXT with its function, line and statement (not of a
  function run as one expression, nor the expression's own text),
  `RETURN NEXT` and `RETURN QUERY [EXECUTE]`, whose columns must have the
  types the function returns.
  PL/pgSQL's cursors work as in PostgreSQL: `DECLARE c [NO SCROLL] CURSOR
  [(a int)] FOR …`, `OPEN` (`FOR EXECUTE … USING` too), `FETCH`, `MOVE`,
  `CLOSE`, `FOR r IN c(1) LOOP`, `WHERE CURRENT OF c` and a function that
  returns a `refcursor`. So do labels, `ALIAS FOR`, `#variable_conflict`,
  parameters written `f.a`, and `WHEN query_canceled`, which takes a statement
  stopped by its `statement_timeout`, not one stopped by a limit the server
  holds the session to. Refused (0A000): a cursor over a write with
  `RETURNING`, a cursor argument that is a row, an `ALIAS FOR` in a nested
  block, and one for a variable that a block or a loop inside the body declares
  again. `CLOSE` of a cursor inside its own `FOR` loop is not refused.
  `CREATE FUNCTION`, `CREATE PROCEDURE` and `ALTER FUNCTION` take `SET name TO
  value`, `SET name FROM CURRENT` and `RESET`; the value holds for the call and
  goes back after it, on an error too. `COST`, `ROWS`, `PARALLEL` and
  `LEAKPROOF` are taken and change nothing, and are not kept. A function that
  returns a set is called in a `FROM` list, or in a select list, as
  `generate_series` and the engine's others are; one that returns `record`
  needs its column definition list (`f(1) AS r(a int, b text)`). A PL/pgSQL
  function's rows are made before the statement runs and are held in
  memory, at most 64 MB for a call (4 MB where customers share the server).
  Where its arguments read the items before it, it is run once for each
  different set of them, however many there are, and its body may not write and may
  not call `random()`, `nextval()` or the like (0A000). In a view the
  arguments are read with the rights and the policies of the view's owner, and
  the body runs as the role that reads the view, as in PostgreSQL.
  Refused (0A000) in one select list: several calls where one is of a
  `CREATE FUNCTION` function and an argument reads a column; and
  in a query with a `GROUP BY` or an aggregate, a set beside `*`, `DISTINCT
  ON` or `FOR UPDATE`.
  Parameters may have a `DEFAULT`, be named in a call (`f(a => 1)`), and be
  `OUT`, `INOUT` or `VARIADIC`; a `LANGUAGE javascript` function has no `OUT`
  or `VARIADIC` ones. Functions of one name are told apart by the number
  and the types of their arguments. A domain counts as its base type, and
  versions before 1.3.0 do not run two functions of one name with as many
  arguments, nor open a database in which a view, a policy, a default, a check
  or a unique index calls one of them.
  A function that cannot be written into the query (a loop, a write, an
  exception handler, a call of itself) and whose argument reads a column is
  run beforehand. One that writes, or calls `random()` or the like, is run
  once for each row, in their order, where its call is a whole item of the
  select list of a `SELECT` or an `INSERT … SELECT` without `DISTINCT`,
  `OFFSET` or a set operation, and in the `SET`, `WHERE` and `RETURNING` of an
  `UPDATE` or a `DELETE` and the `SET` and `WHERE` of an `ON CONFLICT … DO UPDATE`
  (not within an `AND`, `OR`, `CASE` or `COALESCE` of one value or condition); in a
  joined write the table written needs a key, and a condition has to name both
  tables, of which there may be two. Elsewhere it is refused (0A000). Another is
  run once for each different set of arguments, however many there are, also
  for rows that a `LIMIT` leaves out, so an error it raises for one of those
  is reported. Refused with 0A000: such a call in `MERGE`, `WITH RECURSIVE`
  and a `SET (a, b) = (…)`, and one that does not write in an
  `UPDATE`, a `DELETE` or an `INSERT … SELECT` on a node that replicates by
  statements. Calls nest at most 400 deep (54001).
  A `VOLATILE` function that reads the table its statement writes sees the rows
  written before its own in `VALUES`, in the list of an `INSERT … SELECT` (of
  each arm of a `UNION ALL` too, when nothing sorts or cuts the whole) and in
  the `SET` and the `WHERE` of an `UPDATE`, a `DELETE` or an `ON CONFLICT … DO
  UPDATE`, joined ones and those of a partitioned parent included. It may still see the table as it was when
  the statement began where it stands beside a query of the statement's own, in
  a joined write of a table without a key or within a `WITH`, and in the
  condition of an `UPDATE` that changes the partition key; use a trigger or a
  loop in PL/pgSQL where that matters. Such a write is made a row at a time:
  declare a function `STABLE` where it is not to see the rows written.
  In `WITH a AS (DELETE FROM t … RETURNING id) INSERT INTO t SELECT id, f() FROM a`
  the `DELETE` ends before the first row is written, so `f` finds all of its rows
  gone. PostgreSQL leaves that order open and may delete and insert in turns; with
  an `ORDER BY` in the reading query both give the same answer.
  Missing: `range_agg`, the XML functions,
  `NESTED PATH` and `PASSING` in `JSON_TABLE`, `WITH UNIQUE KEYS` in
  `JSON_OBJECT`, `JSON_ARRAY(SELECT …)` and the weights argument of
  `ts_stat`. Not PostgreSQL's, and answered here: `median`, `max_by`,
  `min_by`, `arg_max`, `arg_min`, `time_bucket`, `date_diff`, `try_cast`,
  `approx_count_distinct` (exact), `log2` and `ends_with`.
- **Table functions**: a `jsonb_array_elements` item's alias names the item,
  not its column, so `SELECT x FROM t, jsonb_array_elements_text(t.tags) x`
  fails (write `x.value`). A lateral `jsonb_each(t.j)` runs for every row of
  `t` before the `WHERE`, so a row whose document is not an object fails the
  statement even where the `WHERE` would have excluded it.
- **Errors** carry PostgreSQL's position (`at character N`, the `P` field)
  where the message names something in the statement: an undefined column,
  relation, type, function or `TABLESAMPLE` method, a missing `FROM` entry,
  an ambiguous column, the literal an input error quotes. Its first use in
  the text is taken; where PostgreSQL points elsewhere (a syntax error, an
  expression the reader cannot take) there is no position. The SQLSTATE is in
  the code field alone. The message does not begin with it, as it did for some
  errors up to 1.2.9 (`0A000: …`). The sharding codes `RDB02` and `RDB03` are
  in the message too.
- **Range types** (`int4range`, `int8range`, `numrange`, `daterange`,
  `tsrange`, `tstzrange`) read and print as PostgreSQL's, discrete ones
  canonical (`[1,5]` is `[1,6)`), and take the constructors
  (`int4range(1, 5, '[]')`), `lower`/`upper`, `isempty`, `lower_inc`,
  `upper_inc`, `lower_inf`, `upper_inf`, `range_merge`, the set operators
  `*`, `+`, `-` (a union or difference that is not one range is 22000), and
  `@>`, `<@`, `&&`, `<<`, `>>`, `&<`, `&>`, `-|-`. A lower bound above the
  upper (`'[5,1)'`) is 22000, not `empty`. Ranges are compared and sorted by
  their bounds and by the kinds of their bounds, as in PostgreSQL: the
  `numrange` `[1,2)` is not `(1,2)`. In a `WHERE`, a range column
  against a literal is the scan's own comparison; any other range operand
  (`int4range(lo, hi) @> 5`, `r * '[5,25)' = …`, `'[0,9)'::int4range @> r`)
  is read by the select list's evaluator, NULLs unknown under `NOT`. An
  untyped literal beside a range is that range type (`r * '[5,25)'`,
  `range_merge(r, '[4,5)')`).
- **Undefined names** are PostgreSQL's errors: a name that is no column is
  42703 `column "x" does not exist` (or `column t.x …`) wherever it is
  written — inside an expression, a `CASE`, `HAVING`, `ON`, a subquery — and
  a function PostgreSQL has no such name for, or none taking those
  arguments, is 42883 `function f(integer, unknown) does not exist` —
  `lower(1)` and `upper(now())` among them, since only text has a case. The
  first one in PostgreSQL's reading order is reported (`FROM` and `ON`, the
  select list, `WHERE`, `HAVING`, `ORDER BY`, `GROUP BY`); text its parser
  would refuse first stays a syntax error. A function PostgreSQL has that
  the engine does not is 0A000. Behind a CTE, a derived table, a view or a
  function in `FROM` the engine's own message is kept. A bare name where a
  value belongs — `SET s = nosuch`, `VALUES (…, nosuch)` — is 42703 too; it
  used to be stored as its own text. An `ON CONFLICT … DO UPDATE` is read
  with the statement, conflict or not: a name in its `SET` or `WHERE` that
  names nothing (a column, `excluded.x`, a qualifier) is refused before any
  row is written, where the first run used to insert and succeed.
  In the extended protocol a missing relation (42P01), column or function is
  reported when the statement is described, before it is bound (PostgreSQL
  reports it at Parse, in the same exchange for most drivers); what a CTE, a
  view or a temporary table is named in, and a syntax error, when it runs.

## Statements over the native protocol

A statement sent over the native protocol (`rasterizeddb_client`)
gets the same preparation as an autocommit statement over pgwire: comments,
typed literals (`DATE '…'`), `CREATE UNIQUE INDEX` as a unique constraint,
constant folding, `IN`/`EXISTS`/scalar subqueries, `WITH` and derived tables
(`FROM (SELECT …)`), views, sequences and the other schema objects, a
`SELECT` with no `FROM` (`SELECT 1`, `SELECT now()`), and the catalogue views
(`pg_tables`, `pg_indexes`, `information_schema.*`). A cell arrives typed by
its column: `jsonb`, arrays, `bytea` and a NUMERIC's scale are kept. The
statements that administer the server (`BACKUP`, `RESTORE`, `STORAGE`,
`REPLICATION`, `SET CONFIG`, `KV FLUSHALL`, databases, roles) need a
superuser when the listener requires authentication, as on pgwire.

A `rastcp/1` connection holds one session, as a pgwire connection does. What
a request leaves in it, the next one finds: `SET`, `SET ROLE`, `set_config`,
`PREPARE`, `pg_advisory_lock` and temporary tables last until they are undone
or the connection closes (they used to last one request). A transaction block
(`BEGIN` … `COMMIT`, `SAVEPOINT`, `LOCK TABLE`) runs there too; the client
gives each transaction a connection of its own. One difference: a `SET` made
inside a block ends with the block, committed or not, where PostgreSQL's
lasts. A client's pool hands such connections from caller to caller, and one's
settings must not become another's. A client that makes a setting outside a
block on a pooled connection sends `DISCARD ALL`, or closes it, before another
caller has it.

A multiplexed `rastcp/2` connection carries requests from unrelated callers at
once, so it refuses (0A000) transaction control and a request whose one
statement is only of use to the next: a `SET`, a `PREPARE`, a session's
advisory lock. In one simple-query request with the statements they are for,
they work.

Refused by name rather than run in part:

- **One statement per request.** `INSERT …; INSERT …` is refused whole. Before
  2026-11-16 the first statement ran and the second was dropped with a success
  reply.
- **`LISTEN`** and **`COPY … FROM STDIN`** (0A000): the protocol has no way to
  carry a notification, or rows after a statement. The connection goes on.

## Added surfaces

- **Another session's statement or session**: `pg_cancel_backend(pid)` and
  `pg_terminate_backend(pid [, timeout])`, in a select list, a `WHERE` or
  alone in a `FROM`, over `pg_stat_activity` or any rows, for sessions of every
  protocol. A role may signal its own sessions and those
  of a role it is a member of, a member of `pg_signal_backend` any session but
  a superuser's, and only the server's administrator a session of another
  database (42501 otherwise). An unknown pid answers `f` with a warning. An
  ended native session answers 57P01 from then on; its socket closes when the
  client leaves, or by the idle limit. A call is made for the rows the
  statement reaches and no other, once for each session it names, in a `CASE`,
  a `COALESCE`, a `FILTER`, beside an `OR`, in an `ORDER BY`, a `HAVING`, a
  join's condition, a lateral item and a subquery too. The calls are refused
  (0A000), and nobody is signalled, where the engine may read further than
  PostgreSQL: in a subquery with a `FROM` of its own under a `CASE`, in a
  `WHERE` or beside one (one that reads the row of the one relation around it
  is sent for the rows that ask for it, under the first `THEN` of a `CASE` and
  beside a `WHERE` whose conditions name their columns by the relation), in a
  `WHERE` over a join or a partitioned table beside
  a `LIMIT` without `ORDER BY`, in a lateral item beside a join, outside the
  aggregates of a grouped `SELECT`, and with a timeout where it is not known
  beforehand which rows they are made for. In a `WHERE` they reach only rows the other
  conditions take, whatever the order they are written in.
- **`EXPLAIN` of a view** gives the plan of the view's query under a `Subquery
  Scan` on the view, and names the table that a write of a view goes to.
- **`EXPLAIN (FORMAT JSON)` and `(FORMAT XML)`**: the steps the text form
  prints, as a tree of `Plan` objects with `Node Type`, `Relation Name`,
  `Filter` and the like. A step is named by what this engine does (`Scan`), not
  as PostgreSQL's planner would name it, there are no costs, and `Plan Rows`
  is the table's row count, on scans only and only for a role that may read the
  table. JSON is of type `json`, XML of type `text`; `YAML` is refused (0A000).
- **Rights to `EXPLAIN`**: a role needs the rights the statement itself needs
  (42501 otherwise), on tables, columns, views and functions, also without
  `ANALYZE`, for `EXPLAIN EXECUTE` and `EXPLAIN MERGE` too.
- **Rename and owner**: `ALTER FUNCTION | PROCEDURE | ROUTINE … RENAME TO |
  OWNER TO | SET SCHEMA public` and `ALTER TRIGGER … RENAME TO`, in a block
  too. An owner may be `CURRENT_USER`, `CURRENT_ROLE` or `SESSION_USER`. The
  owner and the grants are those of the one function of several that the
  statement names by its types; without them a name that several have is
  refused (42725), in `GRANT`, `REVOKE` and `COMMENT` too. A function that a
  view or a policy calls is not renamed (0A000): they keep their query as
  text. `ALTER SCHEMA … RENAME TO` is refused, as there is one schema.
- **Functions in what is kept**: a `DEFAULT`, a `CHECK`, a generated column,
  an index on an expression or with a condition, the `WHEN` of a trigger, a
  view and a policy go on calling the function that their call meant when it
  was written, whatever others of the name are made later, and `DROP FUNCTION`
  knows which one that is. An `ON CONFLICT (f(a))` names the index over the
  function that is meant when it runs, and is refused (42P10) where the index
  calls another. Refused
  (0A000): a second function that takes just the arguments a kept call gives
  the first one, whose other parameters have defaults.
  A server older than 1.3.0 does not open a data directory in which such a
  call was told by the types of its arguments, and a Raft group takes one
  once every member runs 1.3.0.
- **Triggers switched off**: `ALTER TABLE t DISABLE TRIGGER a | ALL | USER`
  and `ENABLE [ALWAYS] TRIGGER`, in a block too, by the table's owner; up to
  1.2.9 they were accepted and did nothing. Foreign keys are no triggers here:
  `ALL` leaves them checked. Written alone: beside other actions of an `ALTER
  TABLE`, and as `ENABLE REPLICA TRIGGER`, they are refused (0A000). Version
  1.2.9 fires a trigger that is switched off. `ALTER TABLE … INHERIT` is
  refused (0A000).
- **`REINDEX TABLE | INDEX | SCHEMA | DATABASE`** checks each index against
  its table's rows and rebuilds what does not agree, as `rdb_index_check` does.
- **Text search languages (1.2.9)**: `pg_ts_config` lists PostgreSQL 17's 29
  configurations, and each can be named wherever `english` can: in
  `to_tsvector`, the `to_tsquery` family, `ts_headline`, a generated column
  and `USING gin (to_tsvector('german', col))`. A name that is none of them is
  refused with 42704; it used to be read as `english`. Differences:
  - The stemmers are a later Snowball than PostgreSQL 17's 2.2, so some stems
    of German, French, Italian and others print differently. Documents and
    queries use the same one here; a `tsvector` computed by PostgreSQL and
    stored as it is may hold the older spelling.
  - The one-argument forms are `english` always: `SET
    default_text_search_config` changes nothing.
  - A hyphenated word is its parts; PostgreSQL adds the whole word.
  - `CREATE TEXT SEARCH CONFIGURATION` and dictionaries are not supported.

- **Full-text search (1.2.7)**: a `tsvector` column; `to_tsvector`,
  `to_tsquery`, `plainto_tsquery`, `'…'::tsquery` (keeping each word's case, as
  PostgreSQL's input does) and `@@`, including a `tsvector` column against
  text (`search_vector @@ 'paid & invoice'`). `CREATE INDEX … USING gin
  (search_vector)` serves `@@`, and `USING gin (to_tsvector('english', col))`
  over a text column. A `search_text` column (`docs/search.md`) is this
  engine's own higher-level search; the two do not mix.
- **Arrays in a `WHERE` (1.2.7)**: `@>`, `<@`, `&&`, `=` and `x = ANY(col)` on
  a `text[]` or other array column, with `ARRAY[…]` or `'{…}'` on the other
  side. `CREATE INDEX … USING gin (tags)` serves `@>` and `&&`; `=` and `<@`
  read the rows.
- **Hash partitions written PostgreSQL's way (1.2.7)**: `CREATE TABLE c
  PARTITION OF t FOR VALUES WITH (MODULUS m, REMAINDER r)` over a table
  partitioned `BY HASH` is checked and answered with a NOTICE, since the
  engine places rows itself (`docs/partitioning.md`). A partition key column
  may be nullable.
- **Catalogue answers (1.2.7)**: `pg_tables.tableowner`, `pg_indexes_size`,
  `pg_database_size` (never 0, and for another database to a superuser),
  `pg_stat_user_tables.n_tup_ins` / `n_tup_del`, `pg_stat_database.
  xact_commit` / `xact_rollback` / `stats_reset`, and a `pg_control_system()`
  identifier that stays the same across restarts. `seq_scan`, `idx_scan`,
  `n_tup_upd`, the vacuum columns and `pg_stat_database`'s `tup_*` are still
  NULL. `n_live_tup` leaves out rows of rolled-back inserts.
- **Logical replication**: publications, logical replication slots and a
  `pgoutput` / `test_decoding` walsender; slots are durable unless made `TEMPORARY`
  (`docs/logical-replication.md`).
- **Vector search**: pgvector's type, operators and functions; `USING hnsw`
  / `ivfflat` build an in-memory HNSW graph whose shape is saved beside the
  table (`docs/vector-search.md`).
- **Trigram index**: `CREATE INDEX … USING gin (col gin_trgm_ops)` serves
  `LIKE` / `ILIKE '%text%'` (`docs/indexes.md`).

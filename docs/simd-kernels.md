# SIMD kernels

From 1.2.5 the engine does several of its inner loops a column at a time,
through a crate of small kernels, `rasterizeddb_asm`. A kernel takes a run of
cells of one type, laid end to end, and does one thing to all of them:
compares them, adds them, finds a string in them. Each has a form in plain
Rust, one for AVX2 and, where it pays, one for AVX-512; 128-bit add and
subtract with overflow are written in assembly.

Nothing has to be set up. The engine picks the widest level the processor
and operating system run at start (`--simd auto|scalar|avx2|avx512` forces
one), and every kernel gives the same answer at every level: the test suite
holds each to its plain Rust form at each level the test machine runs.

## What the kernels do

| Module | Kernels |
|---|---|
| `cmp` | a column against a value, or against another column: `= <> < <= > >=` for every integer width, `NUMERIC` cells and floats (in PostgreSQL's order, NaN last) |
| `arith` | checked `+ - * /` and remainder on 32-, 64- and 128-bit integers and on floats, column with column or column with value; each says whether every row came out exactly |
| `bytes` | strings: equal, ordered, starts with, ends with, contains, ASCII lower-casing, one string or a whole column of them |
| `gather` | one cell out of each of many rows, into a column |
| `select` | 16 cells against a value, answering which of the 16 match |
| `sum` | sums, minimum and maximum, counts of NULL flags |
| `table` | a hash table that keeps each 8- or 16-byte key beside its row number, with a prefetch for probes to come |

## Where the engine uses them

**Scans.** Before a row is read, the scan tests a batch of rows against the
parts of the `WHERE` it can decide from a few columns' cells. Since 1.2.5
those parts include:

| Predicate | Example |
|---|---|
| two columns of one type | `l_commitdate < l_receiptdate` |
| text against a literal | `status = 'open'`, `name < 'm'`, `name <> 'x'` |
| `LIKE` with a literal at the start, the end or anywhere | `LIKE 'abc%'`, `LIKE '%abc'`, `LIKE '%abc%'` |
| `ILIKE` of the same shapes, for an ASCII literal | `ILIKE 'abc%'` |
| an `IN` list of up to 64 values | `l_shipmode IN (3, 7)` |
| arithmetic compared with a value or a column | `a + b > 10`, `price * 2 < limit`, `x / y < 1` |

Arithmetic is decided for `INTEGER`, `BIGINT` and `DOUBLE PRECISION`
columns (`/` for doubles only). A batch in which some row overflows or
divides by zero is not decided there at all: its rows go to the row
evaluator, which answers or raises the error as it always did. A text cell
that is compressed or stored in its row's tail is likewise left for the row
evaluator.

**Aggregates.** An aggregate over an expression, such as
`sum(l_extendedprice * (1 - l_discount))`, computes the expression for a
chunk of rows as columns of `NUMERIC` cells. If any row's result does not
fit, or the expression divides, the chunk is done a row at a time.

**Grouping.** `GROUP BY` on one integer key of up to eight bytes looks a
row's group up directly from the key's cell. It used to stop at 65,536
groups; it now carries on while keys repeat (four rows a key or more).

**Joins.** A join on integer keys builds a table that holds each key beside
its row number, so a probe compares keys without following a pointer, and
the table is asked for the memory of the probes a dozen rows ahead.

**`IN (SELECT …)` and `EXISTS`.** When the subquery gives 20,000 or more
integer keys, the engine first reads the keys the outer rows can hold (the
operand's values under the rest of the `WHERE`), puts them in a key table,
and keeps only the subquery's keys found there. TPC-H Q4 listed 1.4 million
order keys to test 57,000 orders against; it now carries the few that
matter. It applies where the `IN` is one `AND` term of a `SELECT`'s `WHERE`
beside at least one other term. A NULL among the subquery's keys is kept,
so `NOT IN` answers as before.

## The switch

`RDB_ASM_KERNELS=0` in the server's environment turns every path above off;
the engine then runs as 1.2.4 did. It is on by default. There is no SQL
setting: it is read once, at start.

## What it measured

TPC-H at scale factor 1, one machine with AVX2, against 1.2.4, timings
interleaved, every answer compared.

| Query | 1.2.4 | 1.2.5 | |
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

The other twelve are within run-to-run noise of 1.2.4.

## Limits

- `NUMERIC` and `REAL` arithmetic in a `WHERE` is still evaluated a row at a
  time.
- The `IN (SELECT …)` cut reads integer keys only, and not an `IN` under
  `OR` or `NOT`, in a join's `ON`, or beside another subquery.
- On ARM the kernels run in their plain Rust form.
- A change to a kernel needs the crate's version raised by hand; see
  [releasing.md](releasing.md).

# Vector search

Nearest-neighbour search over embeddings, with pgvector's SQL surface.

Cargo feature `vector` (in the default set).

```sql
CREATE TABLE items (id BIGINT PRIMARY KEY, embedding vector(3));
INSERT INTO items VALUES (1, '[1,2,3]'), (2, '[4,5,6]');
SELECT id FROM items ORDER BY embedding <-> '[3,1,2]' LIMIT 5;
CREATE INDEX ON items USING hnsw (embedding vector_cosine_ops);
```

## What there is

| | |
|---|---|
| `vector`, `vector(n)` | a column type of its own, stored as four bytes an element (pgvector's binary form); `vector(n)` adds a check that the value has `n` dimensions |
| `halfvec`, `halfvec(n)` | pgvector's half-precision vector: two bytes an element, so half the space; every element is rounded to the nearest IEEE half and one past ±65504 is refused. Every operator, function, aggregate and index takes it (`halfvec_l2_ops` and the others), and it casts to and from `vector` |
| `sparsevec`, `sparsevec(n)` | pgvector's sparse vector, written `'{1:0.5,30522:2}/30522'` (positions from one): only the elements that are not zero are stored, up to 16,000 of them in up to 1,000,000,000 dimensions. The four distances, `vector_dims`, `l2_norm`, and casts to and from `vector` |
| `'[1,2,3]'` | a vector literal (the array form `'{1,2,3}'` reads too); a value prints as `[1,2,3]` |
| `a <-> b`, `l2_distance(a, b)` | Euclidean distance |
| `a <=> b`, `cosine_distance(a, b)` | cosine distance |
| `a <#> b` | negative inner product; `inner_product(a, b)` is the product |
| `a <+> b`, `l1_distance(a, b)` | taxicab distance |
| `vector_dims(a)`, `vector_norm(a)` / `l2_norm(a)` | |
| `a + b`, `a - b`, `a * b` | element by element, as pgvector; two widths are "different vector dimensions", a result past `real` is an overflow error |
| `sum(a)`, `avg(a)` | element by element, a vector (`avg` is the centroid); NULLs skipped, vectors of two widths an error |
| `CREATE INDEX … USING hnsw (col [opclass])`, `USING ivfflat (…)` | an approximate index |

The operators are rewritten to the functions before a statement is planned,
so they work wherever an expression does.

## Exact by default

Without an index, `ORDER BY embedding <-> '…' LIMIT k` computes the distance
of every row the `WHERE` keeps and returns the true nearest `k`. That is the
right answer for tens of thousands of rows and for any query whose filter is
selective.

The scan does not hand every row to the sort. When the only sort key is the
distance between a `vector` column and a written vector, ascending, with a
`LIMIT`, each scan worker keeps the `k` smallest distances it has seen and
leaves out a row that is farther than all of them; the sort then orders the
few rows that are left. The answer is the full sort's (two rows at exactly
the same distance may come in either order, as in PostgreSQL).
`--vector-nearest-scan off` hands every row to the sort, as before.

The vector may come from a subquery: `ORDER BY embedding <-> (SELECT
embedding FROM items WHERE id = 5) LIMIT 10`.

## The approximate index

`USING hnsw` builds a hierarchical navigable small world graph, the
structure pgvector's `hnsw` builds (`M` 16, 32 links on the lowest layer,
`ef_construction` 100). `USING ivfflat` is accepted and builds the same
graph.

The index is built for **one distance**, named by its operator class, and
serves only the operator of that distance:

| operator class | operator |
|---|---|
| `vector_l2_ops` (the default) | `<->` |
| `vector_cosine_ops` | `<=>` |
| `vector_ip_ops` | `<#>` |
| `vector_l1_ops` | `<+>` |

A query of the shape

```sql
SELECT … FROM t [WHERE …] ORDER BY col <op> <vector> LIMIT k
```

over a column indexed for `<op>` walks the graph for candidates, reads
those rows and orders them by their **exact** distance. `<vector>` is a
literal or a bound parameter (`$1`, `$1::vector`): a parameter's value is
in the statement before the index is looked for. So:

- results are always real, visible rows with their true distances; what
  can be missed is a true neighbour the walk did not reach;
- without a `WHERE`, the walk is `max(400, 4 × candidates)` wide and the
  nearest `max(64, 4·k)` candidates are read;
- with a `WHERE`, which drops candidates after the index chose them,
  `64·k` (at least 2,000, at most 20,000) are read;
- when the candidates leave the page short — fewer rows than `LIMIT` plus
  `OFFSET` — the statement is answered again by the scan, exactly, as it
  is without the index. A very selective filter, or deleted rows the graph
  still holds, can drop every candidate while other rows match; such a
  query costs the walk and then the scan, and returns every row it should.
  A query that has fewer matching rows than its `LIMIT` always pays both;
- any other shape (`GROUP BY`, `DISTINCT`, a join, a second order key) is
  answered exactly, by the scan.

### What it costs

- **Memory.** The graph lives in memory and keeps its own copy of every
  indexed vector as 4-byte floats: about `4·dimensions + 300` bytes a row.
  A million 1,536-dimension embeddings is about 6.5 GB.
  `--vector-index-quantize on` (embedded: `vector_index_quantize`) keeps
  one signed byte an element instead, with a scale per row: about
  `dimensions + 304` bytes a row, 1.8 GB for that million. The walk compares
  the query, kept whole, with the bytes, so the rows it proposes move a
  little (recall at 10 stays above 0.93 in the tests, against 0.95 whole);
  the rows proposed are still ordered by their exact distances from the
  table. Read when an index is built or opened: restart to change an
  existing one. A `halfvec` column is indexed at four bytes an element
  unless quantised: its graph holds the floats it reads.
- **Its shape is saved, its vectors are not.** `CREATE INDEX` returns
  while the graph is being built (single-threaded: 100,000 vectors of 128
  dimensions take about 20 seconds), and until the build is done queries
  are answered exactly by the scan. Once built, the graph's links are
  written to `<table>.<index>.hnsw` beside the table (about 120 bytes a
  row, whatever the dimensions), and again whenever a fifth of it is new.
  At the next start each saved node is confirmed against its row as the
  table's rows are read, by a hash of the vector: a row that changed, went
  or came since the save is linked afresh, so a stale or damaged file costs
  time and never an answer. With the file, the 100,000-row index above is
  ready 0.3 seconds after a restart instead of 20. `--vector-index-cache
  off` turns the file off. It is left out of backups; a restore builds.
- **Writes.** An insert or an update of the column adds a node (a graph
  search of its own, a fraction of a millisecond); inserts into one index
  take turns. Deleted rows stay in the graph as tombstones until the next
  rebuild; a page they leave short is answered by the scan (above).

Index options (`WITH (m = …, ef_construction = …, lists = …)`) are read and
not used.

`SET hnsw.ef_search = n` (1 to 1000, pgvector's setting) walks the graph
`n` wide for the session, or `SET LOCAL` for a transaction. Unset, the walk
is at least 400 wide: slower than pgvector's default of 40 and with better
recall on hard data.

### Measured

100,000 vectors of 128 dimensions in 1,000 loose clusters, 50 queries with
`LIMIT 10`, each server over the wire with `psql` on one machine (an
i9-11900K with other work running): pgvector 0.8 on PostgreSQL 17 in Docker
at its defaults (`maintenance_work_mem` 1 GB for the build), and this
server's release build.

| | PostgreSQL + pgvector | here |
|---|---|---|
| load (200 inserts of 500 rows) | 10.1 s | 8-12 s |
| table on disk | 58 MB | 58 MB |
| exact search, no index | 58 ms | 12 ms (58 ms with `--vector-nearest-scan off`) |
| HNSW build | 20 s | 18-27 s |
| indexed search | 0.6 ms (`ef_search` 40), 2.2 ms (400) | 0.6 ms (`ef_search` 40), 1.1 ms (unset, 400 wide) |
| recall@10 with the index | 1.00 | 1.00 |
| index ready after a restart | at once | 0.3 s |

The exact answers were identical on all 50 queries. One data set and one
machine: read the ratios, not the numbers.

Recall on harder data, in process (`vector_recall_measurement`, an ignored
test), before the candidate count was halved to what it is now: 1.00 on
1,000 tight clusters, 1.00 on 1,000 loose ones, 0.84 on uniform random
vectors, which have no structure and are the worst case for any such index.

## Limits

- An approximate index is built on one thread: 100,000 vectors of 128
  dimensions take about 20 seconds, and a larger table proportionally
  longer. Queries are answered exactly by the scan until it is done.
- Inserts and updates into one approximate index take turns: concurrent
  writers to the column add their nodes one at a time.
- A `real[]` column is read as a vector too, but stores its elements as
  text, as every array does: three times the space and a slower scan. Use
  `vector`.
- Vectors compare for equality; `<`, `>` and `ORDER BY` a vector column
  order by the stored bytes, not element by element as pgvector does.
- At most 16,000 dimensions.
- The `bit` distances (`<~>`, `<%>`) are not built.
- An approximate index over a `sparsevec` column is refused: its
  nearest-neighbour queries are exact scans.
- `halfvec` and `sparsevec` keep their type OIDs (8492, 8494) fixed, as
  `vector`'s.
- A value computed from a `vector` and a `halfvec` together is a `vector`,
  where pgvector asks for a cast.
- The type's OID is fixed (8490) where pgvector's is assigned at `CREATE
  EXTENSION`; clients that look `vector` up in `pg_type` by name find it.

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
| `vector`, `vector(n)` | a column type: stored as `real[]`; `vector(n)` adds a check that the value has `n` dimensions |
| `'[1,2,3]'` | a vector literal (the array form `'{1,2,3}'` reads too) |
| `a <-> b`, `l2_distance(a, b)` | Euclidean distance |
| `a <=> b`, `cosine_distance(a, b)` | cosine distance |
| `a <#> b` | negative inner product; `inner_product(a, b)` is the product |
| `a <+> b`, `l1_distance(a, b)` | taxicab distance |
| `vector_dims(a)`, `vector_norm(a)` / `l2_norm(a)` | |
| `CREATE INDEX … USING hnsw (col [opclass])`, `USING ivfflat (…)` | an approximate index |

The operators are rewritten to the functions before a statement is planned,
so they work wherever an expression does.

## Exact by default

Without an index, `ORDER BY embedding <-> '…' LIMIT k` computes the distance
of every row the `WHERE` keeps and returns the true nearest `k`. That is the
right answer for tens of thousands of rows and for any query whose filter is
selective.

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
  nearest `max(128, 8·k)` candidates are read;
- with a `WHERE`, which drops candidates after the index chose them,
  `64·k` (at least 2,000, at most 20,000) are read. A very selective
  filter can keep fewer than `k` of them, and the query then returns fewer
  than `k` rows although more match: for such a filter leave the column
  without this index, and the scan answers exactly;
- any other shape (`GROUP BY`, `DISTINCT`, a join, a second order key) is
  answered exactly, by the scan.

### What it costs

- **Memory.** The graph lives in memory and keeps its own copy of every
  indexed vector as 4-byte floats: about `4·dimensions + 300` bytes a row.
  A million 1,536-dimension embeddings is about 6.5 GB.
- **It is not stored.** The graph is rebuilt from the rows whenever the
  table is opened, and `CREATE INDEX` returns while it is being built.
  Until the build is done queries are answered exactly by the scan, and are
  correct but slow. Building is single-threaded: 100,000 vectors of 128
  dimensions take 10 to 20 seconds, and the time grows with both the row
  count and the dimensions, so a large table pays minutes after each
  restart.
- **Writes.** An insert or an update of the column adds a node (a graph
  search of its own, a fraction of a millisecond); inserts into one index
  take turns. Deleted rows stay in the graph as tombstones until the next
  rebuild.

Index options (`WITH (m = …, ef_construction = …, lists = …)`) are read and
not used; there is no `hnsw.ef_search`.

### Measured

100,000 vectors of 128 dimensions, `LIMIT 10`, 50 queries, in process on a
release build (`vector_recall_measurement`, an ignored test; no network, no
client):

| data | recall@10 | exact scan | with the index |
|---|---|---|---|
| 1,000 tight clusters | 1.00 | ~1,000 ms | 2.3 ms |
| 1,000 loose clusters | 1.00 | ~1,000 ms | 2.7 ms |
| uniform random (no structure; the worst case for any such index) | 0.84 | ~1,000 ms | 2.9 ms |

Real embeddings behave like the clustered rows. These numbers have not
been set beside pgvector on the same data and machine.

## Limits

- Elements are stored as text inside the array, as every array's are: a
  1,536-dimension embedding takes roughly 12-18 kB, about twice pgvector's.
- At most 16,000 dimensions.
- `halfvec`, `sparsevec`, `bit` distances, vector arithmetic (`+`, `-`,
  `*`), `avg(vector)` and `sum(vector)` are not built.
- The exact scan is slow, about a second per 100,000 rows of 128
  dimensions, because every element is parsed from text for every row.
- No comparison with pgvector has been run; measure on your data.

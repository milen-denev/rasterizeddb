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

`USING hnsw` and `USING ivfflat` are both accepted and build **the same
index, which is neither**: a locality-sensitive hash (random hyperplane
signatures, 12 tables of 14 bits, multi-probe), stored in the engine's
inverted-index machinery, so it is durable, crash-safe and maintained by
every write like any other index. It is not a graph index.

A query of the shape

```sql
SELECT … FROM t [WHERE …] ORDER BY col <op> '<literal>' LIMIT k
```

over an indexed column reads the index for candidates (at least 2,000, at
most 50,000, about `64·k`), then orders those candidates **exactly**. So:

- a table smaller than the candidate floor is answered exactly;
- results are always real rows with their true distances; what can be
  missed is a true neighbour the hash did not propose;
- recall is best for cosine and inner-product on normalised embeddings
  (the hash is angular) and lower for L2 on vectors of very different
  lengths;
- the query vector must be a literal for the index to be used; a parameter
  (`$1`) is answered exactly.

Index options (`WITH (m = …, ef_construction = …, lists = …)`) are read and
not used.

## Limits

- Elements are stored as text inside the array, as every array's are: a
  1,536-dimension embedding takes roughly 12-18 kB, about twice pgvector's.
- At most 16,000 dimensions.
- `halfvec`, `sparsevec`, `bit` distances, vector arithmetic (`+`, `-`,
  `*`), `avg(vector)` and `sum(vector)` are not built.
- The recall of the index has not been benchmarked against pgvector's HNSW;
  treat it as a candidate filter, and measure on your data.

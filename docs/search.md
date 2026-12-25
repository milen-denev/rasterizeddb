# Search

A search box over a column: declare the column `search_text`, write to it as
text, and ask it with `search(...)`. Typos are forgiven, the word being typed
is completed, results come ranked, and a column declared `semantic` is also
found by what its text means.

Cargo features `search` and `semantic` (both in the default set).

```sql
CREATE TABLE products (
  id    bigint PRIMARY KEY,
  title search_text,                        -- English, typo tolerance on
  body  search_text('english', semantic),   -- also searched by meaning
  price numeric(10,2)
);

INSERT INTO products VALUES (1, 'Dark Knight', 'A vigilante in a cape …', 12.50);

SELECT id, title, search_score(), search_highlight(body)
FROM products
WHERE search(title, body, 'dark knigth') AND price < 50
ORDER BY search_score() DESC
LIMIT 20;
```

There is nothing else to set up: no index to create, no vector to compute,
no service to run. The surface is SQL, the Rust client and the .NET client.

## The type

| | |
|---|---|
| `search_text` | text, searched by its words under the `english` configuration (stemming, stop words) |
| `search_text('simple')` | words as written, lowercased: names, codes, any language without a stemmer |
| `search_text('english', semantic)` | also embedded, so a search finds it by meaning; the table needs a primary key |
| `search_text('simple', semantic, embed => 'immediate')` | the embedding is computed by the statement that writes the row, not in the background |

A `search_text` column is a `text` column everywhere else: it takes and gives
strings, compares, sorts, and has `text`'s type in every driver. What makes it
searchable is kept beside it in hidden columns and in two indexes the engine
names and maintains (`rdb_search_<table>_<column>`, and for a semantic
column `rdb_searchv_<table>_<column>`).

```sql
ALTER TABLE t ADD COLUMN notes search_text;
ALTER TABLE t ALTER COLUMN c SET SEARCH;                         -- a text column becomes searchable
ALTER TABLE t ALTER COLUMN c SET SEARCH ('english', semantic);   -- or changes how
ALTER TABLE t ALTER COLUMN c DROP SEARCH;                        -- text again
```

Each is an `ALTER TABLE` of its own. Dropping the column drops what it made.
Renaming a `search_text` column is refused: `DROP SEARCH`, rename, `SET
SEARCH`.

`pg_rdb_search_columns` lists them: `table_name`, `column_name`,
`configuration`, `embedding` (`none`, `background`, `immediate`), the
`declaration` as it would be written, and `pending`: how many of a semantic
column's texts still wait for their vector (0 when all are embedded, NULL
for a column that is not semantic or not counted yet).

A dump lists the columns as `text` and their indexes by name; restoring those
indexes declares the columns again.

## Asking

```sql
WHERE search(title, body, 'dark knigth')
```

The columns, then the text as it was typed. The text is read as a search box
reads it:

| typed | finds |
|---|---|
| `dark knight` | rows with both words, in any of the columns, in any order |
| `dark knigth` | the same: a word of five letters or more may be one edit away, nine or more two |
| `dark kni` | the last word is taken as unfinished: `knight`, `knife` |
| `"dark knight"` | the two words side by side |
| `dark -batman` | rows with `dark` and without `batman` |
| `c++`, `c#`, `notepad++`, `.net` | the word with that punctuation: `+` and `#` after a word and a dot before it are part of it. `notepad` finds both |

Options follow the text, by name:

| option | default | |
|---|---|---|
| `mode => 'keyword' \| 'semantic' \| 'hybrid'` | `hybrid` when one of the columns is semantic, `keyword` otherwise | what a row is found and scored by |
| `match => 'all' \| 'any'` | `all` | every word, or one of them |
| `typos => true \| false` | `true` | |
| `prefix => true \| false` | `true` | completing the last word |
| `ratio => 0.0 … 1.0` | `0.5` | the meaning's share of a hybrid score |

The text may be a bind parameter. A statement has one search: `search_score()`
and the two functions below speak of it.

| | |
|---|---|
| `search_score()` | 0 to 1, how well the row answers; `ORDER BY search_score() DESC` |
| `search_highlight(col [, start, stop])` | the column's text with the found words wrapped, `<mark>` and `</mark>` unless given |
| `search_snippet(col [, words [, start, stop]])` | the part of the text where the found words are densest, about `words` words (30), wrapped the same way |

### The score

Per word, the best of what it found over the columns: a rarer word weighs
more, a column earlier in the call weighs more, an exact word more than a
completed one and that more than a misspelled one, and a word is worth more
in a short text than in a long one. The sum is divided by what a perfect row
would get, then raised a little when the words begin close together.

In `hybrid` mode the row's vector is compared with the query's and the two
scores are mixed by `ratio`. A row is found when its words match or when its
meaning is near enough, so `something to keep coffee warm` finds the vacuum
flask whose text has none of those words.

### The best rows first

`ORDER BY search_score() DESC LIMIT k` is the statement a search box sends,
and it does not read every row the words find. Beside its words, a
`search_text` column's index keeps how often each word occurs in each row
and how long each text is, in memory and in a `.rnk` file beside the table.
The best rows are found there, by the arithmetic the score itself uses, and
only those rows are read; they are then matched, scored and sorted as any
row is, so the page is the same page. A search for a word most rows have
takes about as long as one for a rare word.

It holds for a search by words that is a condition of its own in the
`WHERE` (`search(...) AND price < 100`, not under `OR` or `NOT`), with any
further sort keys after the score. A search by words and meaning together
(the default on a semantic column) takes its page from both: the best rows
by the words, several pages deep, and the nearest by meaning, each then
scored by both. A row that is neither among the best by its words nor among
the nearest by its meaning is not looked at, as in any search that joins
the two. A search with a quoted phrase, or with a word such as `c++`, reads the
rows its index proposes, as
does a statement that counts or has no `LIMIT`.

A page is never short because of another condition. When `price < 100` drops
so many of the proposed rows that fewer than `k` are left, more are asked
for, and at last every row that the search finds and the other conditions
keep is read and scored.

| setting | |
|---|---|
| `--search-rank-index on\|off` | `off`: nothing is kept to rank by, and the best rows are found by reading every row that matches. Turning it on again builds the columns' indexes at the next start. |

The file is a cache: it is left out of backups and written again from the
rows when it is missing.

`EXPLAIN` shows the search as it was written, and says when the best rows
come from the index:

```
Filter: ((search(title, body, 'harbour wall')) AND year > 1990)
Search: the best rows are proposed by the search indexes' ranking, then read, matched and scored
```

### On a cluster

Through a gateway, each shard finds its own best `k` rows and the gateway
merges them by score, so `ORDER BY search_score() DESC LIMIT k` over a
sharded table is one round to every shard. `search_score()` need not be in
the select list. A shard scores a row against its own rows: how rare a word
is, and how long a text usually is, are that shard's figures, so two shards
can score the same text a little differently when their rows differ a lot.

## Meaning

A semantic column's text is written as a vector of 384 numbers by a model
that ships with the engine: `granite-embedding-97m-multilingual-r2`
(Apache-2.0), multilingual, run on the CPU by the engine's own code. There is
one model and no setting to choose another: vectors of two models do not
compare.

The model's files (`model.safetensors`, `tokenizer.json`, `config.json`) are
looked for in `--semantic-model-dir`, then `RDB_SEMANTIC_MODEL_DIR`, then
`share/rasterizeddb/model` beside the binary's directory, `model` in it, and
`/usr/share/rasterizeddb/model`. They are checked against the release's
hashes before use. Nothing is read until a statement needs a vector. A server
without the files runs, and its semantic columns answer by their words.

The release archives whose name ends in `-semantic` carry the model as
`model/` beside the binary, and so do the Docker images whose tag ends in
`-semantic` ([docker.md](docker.md)). The other archives and images do not:
they are about 220 MB smaller.

**Background embedding** (the default). An `INSERT` or `UPDATE` stores the
text and returns; a task embeds the rows whose vector is missing, a page at a
time, and stores each vector if the text is still the one it read. Until
then the row is found by its words. There is no queue to lose: a text without
a vector is the work, and the task finds it again after a restart.

```sql
SELECT table_name, column_name, pending FROM pg_rdb_search_columns WHERE embedding <> 'none';
```

**Immediate embedding** (`embed => 'immediate'`). The writing statement
computes the vector, so the row is found by meaning as soon as it commits,
and the statement takes as long as the model does.

| setting | |
|---|---|
| `--semantic on\|off`, `SET CONFIG semantic.enabled` | off: nothing is embedded and semantic columns answer by their words |
| `--semantic-threads N`, `SET CONFIG semantic.threads` | texts embedded at once (default: half the cores) |
| `--semantic-exact on\|off`, `SET CONFIG semantic.exact` | on: every product of the model in `f32`, as the model was published. Off (the default) the large products are made from eight-bit numbers: nearly twice as fast, and a vector moves by about a thousandth of its length (cosine 0.997 or more to the exact one) |
| `--semantic-model-dir DIR` | where the model's files are |

### How many rows a search by meaning finds

A row is near enough in meaning when the cosine of its vector and the
query's is above 0.75. How many of those rows a statement gets depends on
what stands beside the search:

| the statement | the rows its meaning finds |
|---|---|
| `ORDER BY search_score() DESC LIMIT k` | the best `k`, whatever other conditions there are |
| a search with another condition, a row security policy, a join, or inside another query | every row near enough that the rest of the statement keeps |
| a search that is the only condition of a statement about one table, with no `LIMIT` or another order: `SELECT id … WHERE search(…)`, `count(*)` | of the near rows, the nearest 100 (with a `LIMIT k`, the nearest `4 * k`, from 100 to 1000) |

So `SELECT count(*) FROM products WHERE search(body, 'warm drinks', mode =>
'semantic')` counts 100 at most on a large table: it says that there are
many, not how many. Rows that match by their words (`hybrid`) are counted
whole. To count every near row, add a condition all rows meet (`AND id IS
NOT NULL`). A table small enough to be read whole answers with every near
row in any case.

With another condition the index's nearest rows are not enough: they may all
belong to another tenant. If an index on the other condition's column leaves
at most 4,096 rows, those are read and scored. Otherwise the vector index
compares the query with every vector it holds, in memory, and the near rows
are read. That grows with the table, so for a search by tenant, index the
tenant's column.

## Row-level security

A search works under policies as any other condition does: the role finds
the rows its policies let it see, and `search_highlight()`,
`search_snippet()` and `search_score()` are of those rows. The search index
is used when the search is one of the conditions joined by `AND`; under `OR`
or `NOT` the rows the policies let through are read and searched one by one.

- **Fastest** is a query of the one table whose other conditions compare its
  columns with constants (`price < 100`, `kind IN ('a', 'b')`). With a
  function, a cast or a subquery beside the search, or a join, the found
  rows are first copied, with their vectors. Index the column the policy
  compares.
- **Scores do not use the figures of the whole table.** How rare a word is,
  and how long a text usually is, would be told by rows the role does not
  see: every word weighs the same, and a text is long or short against a
  fixed length. The scores of a role held to policies are therefore not those
  of the table's owner. For the same reason a word is forgiven typing errors
  by the length of its stem alone (`running` is `run`, too short for any); for
  other searches the length as typed counts too when no text has the word. The
  words that typing errors are corrected to and unfinished words completed
  with are the whole table's; where there are very many, the ones the most
  texts have are taken.
- A search is refused, with `0A000`, over rows that come without the
  column's search data: a `WITH` query, or a view or derived table that
  joins, groups, makes distinct or renames the column. Put the search inside
  it. A view or derived table that is the rows of one table can be searched,
  and so can a partitioned table.

## Clients

Rust (`rasterizeddb_client`):

```rust
#[derive(Model)]
struct Product {
    #[rdb(primary_key)]
    id: i64,
    #[rdb(search)]
    title: String,
    #[rdb(search = "semantic")]
    body: String,
}

let hits = Product::query()
    .search(Search::text("dark knigth").on(Product::title).on(Product::body))
    .limit(20)
    .hits(&client)
    .await?;   // Vec<SearchHit<Product>>: the row and its score, best first
```

.NET (`RasterizedDb.EntityFrameworkCore`):

```csharp
modelBuilder.Entity<Product>().Property(p => p.Body).IsSearchText(semantic: true);

var hits = await db.Products
    .Where(p => EF.Functions.Search(p.Title, p.Body, text))
    .OrderByDescending(p => EF.Functions.SearchScore())
    .Take(20)
    .ToListAsync();
```

## Limits

- One `search(...)` per statement, in its `WHERE`.
- Stemming and stop words are English's (`'english'`) or none (`'simple'`).
  The semantic side is multilingual.
- A text's first 4,096 tokens are embedded (16 pieces of 256, averaged into
  one vector); all of it is indexed by its words.
- A word's document count only grows until the column's index is rebuilt, so
  after heavy deletes a rare word weighs a little less than it should.

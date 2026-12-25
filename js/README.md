# rasterizeddb

The TypeScript client for [RasterizedDB](https://github.com/milen-denev/rasterizeddb). It speaks the database's native protocol (`rastcp`) and includes:

- a Prisma-style ORM whose schema is written in TypeScript (no code generation);
- a driver with tagged-template SQL;
- dialects for [Kysely](https://kysely.dev) and [Drizzle](https://orm.drizzle.team).

```sh
npm install rasterizeddb
```

It runs on Node.js 20+, Bun and Deno, and on Cloudflare Workers with limits (see [Runtimes](#runtimes)). It has no runtime dependencies.

## The ORM

```ts
import { createClient, model, int, text, boolean, timestamp, uuid, one, many } from 'rasterizeddb';

const schema = {
  user: model('users', {
    id: int().id().autoincrement(),
    email: text().unique(),
    name: text().optional(),
    createdAt: timestamp().defaultNow().map('created_at'),
    posts: many('post', { fields: ['id'], references: ['authorId'] }),
  }),
  post: model('posts', {
    id: uuid().id().defaultRandom(),
    title: text(),
    published: boolean().default(false),
    authorId: int().map('author_id'),
    author: one('user', { fields: ['authorId'], references: ['id'], onDelete: 'Cascade' }),
  }),
};

const db = createClient({ url: 'rasterizeddb://app:secret@db.example:61170/shop', schema });
await db.$push(); // creates the tables and indexes that are missing

const ann = await db.user.create({
  data: { email: 'ann@example.com', posts: { create: [{ title: 'Hello' }] } },
  include: { posts: true },
});

const page = await db.post.findMany({
  where: { published: true, author: { is: { email: { endsWith: '@example.com' } } } },
  orderBy: { title: 'asc' },
  take: 20,
  select: { id: true, title: true, author: { select: { name: true } } },
});
```

Result types come from the schema: `page` above is `{ id: string; title: string; author: { name: string | null } }[]`.

**Model methods:** `findUnique`, `findUniqueOrThrow`, `findFirst`, `findFirstOrThrow`, `findMany` (with `cursor`, negative `take`, `distinct`), `create`, `createMany`, `createManyAndReturn`, `update`, `updateMany`, `upsert`, `delete`, `deleteMany`, `count`, `aggregate` and `groupBy`.

**Reads** take `where`, `orderBy`, `skip`, `take`, `cursor`, `distinct`, and one of `select`, `include` or `omit`. `relationLoadStrategy: 'join'` reads a row and its relations in one statement, with the relations nested as JSON. The default, `'query'`, sends one statement per relation level. Both return the same result.

**Filters:**

- `equals`, `not`, `in`, `notIn`, `lt`/`lte`/`gt`/`gte`;
- `contains`/`startsWith`/`endsWith`, with `mode: 'insensitive'`;
- `search`: full-text search in `to_tsquery` syntax (`'cat & (dog | fox)'`). Sort by its rank with `orderBy: { _relevance: { fields: ['title'], search: 'cat', sort: 'desc' } }`;
- on JSON columns: `path`, then `equals`, `not`, `string_contains`/`string_starts_with`/`string_ends_with`, `array_contains`/`array_starts_with`/`array_ends_with`, `lt`/`lte`/`gt`/`gte`;
- `AND`/`OR`/`NOT`, and relation filters `some`/`every`/`none`/`is`/`isNot`.

```ts
await db.user.findMany({ where: { meta: { path: ['plan', 'tier'], equals: 'pro' } } });
```

**Updates:** `set`, `increment`, `decrement`, `multiply`, `divide` and `push`.

**Nested writes**, in `create`, `update` and `upsert`, as in Prisma:

| Relation | Writes |
|---|---|
| list (`many`) | `create`, `createMany`, `connect`, `connectOrCreate`; in updates also `set`, `disconnect`, `delete`, `deleteMany`, `update`, `updateMany`, `upsert` |
| single (`one`) | `create`, `connect`, `connectOrCreate`; in updates also `disconnect`, `delete`, `update`, `upsert` |

A write with nested writes runs in one transaction. A nested create may leave out the foreign key: the parent fills it.

```ts
await db.user.update({
  where: { id: 1 },
  data: {
    posts: {
      create: { title: 'Draft' },
      updateMany: { where: { published: false }, data: { published: true } },
      disconnect: { id: 7 },
    },
  },
});
```

**Leaving fields out.** `omit: { password: true }` on a read leaves the field out of the result and its type. To leave it out of every read, give `omit` to `createClient`: `createClient({ url, schema, omit: { user: { password: true } } })`. A read that names the field in `select` or `omit: { password: false }` still gets it.

**Enums:**

```ts
import { enumType } from 'rasterizeddb';

const Role = enumType('role', ['USER', 'ADMIN']);
const schema = { member: model('members', { id: int().id(), role: Role.column().default('USER') }) };
// member.role is 'USER' | 'ADMIN'; Role.ADMIN is 'ADMIN'
```

`$push` creates the type and adds new values to it.

**Client methods:**

- `$transaction(async (tx) => …)`, or `$transaction([q1, q2])`: queries do not run until awaited, so an array of them runs as one transaction. Both take `{ isolationLevel }`. A `$transaction(fn)` inside a transaction runs `fn` under a savepoint;
- `$queryRaw` and `$executeRaw` (tagged templates), plus their `…Unsafe` forms;
- `$executeScript`;
- `$push`, `$diff` and `$pushSql`, and `$migrateDeploy` (see [Schema changes](#schema-changes));
- `$extends` and `$use` (see [Extensions](#extensions));
- `$replica()` and `$primary()` (see [Replicas](#replicas-and-several-hosts));
- `$connect` and `$disconnect`;
- `$client`, which gives you the driver underneath.

### Schema changes

`$push()` reads the database's tables, columns, constraints, indexes and enums, and brings them to the schema: it creates what is missing and alters what differs. `$diff()` returns the same statements without running them.

```ts
const diff = await db.$diff();
// { statements: ['ALTER TABLE "users" ADD COLUMN "age" INTEGER', …], dataLoss: [], warnings: [] }

await db.$push({ renameColumns: { users: { full_name: 'name' } } });
await db.$push({ acceptDataLoss: true, dropTables: true });
```

- **Data loss.** `$push` refuses changes that lose data, such as a dropped column or a narrowed type, and names them in the error. Pass `acceptDataLoss: true` to run them anyway.
- **Tables.** It drops tables the schema does not name only with `dropTables: true`.
- **Renames.** Without `renameColumns` or `renameTables`, a rename reads as a dropped column plus a new one.

For reviewed SQL files instead, `$migrateDeploy([{ name, sql }, …])` applies each migration once, in order. Each one runs in its own transaction and is recorded in `_rdb_migrations` with a checksum. A recorded migration whose SQL has changed is refused.

### Extensions

`$extends` returns a new client. The client it came from is unchanged.

```ts
const xdb = db.$extends({
  result: { user: { label: { needs: { email: true, name: true }, compute: (u) => u.name ?? u.email } } },
  model: { user: { byEmail(email: string) { return db.user.findUnique({ where: { email } }); } } },
  client: { $now: () => new Date() },
  query: {
    $allModels: {
      async $allOperations({ model, operation, args, query }) {
        const t = performance.now();
        try { return await query(args); } finally { console.log(model, operation, performance.now() - t); }
      },
    },
  },
});
const u = await xdb.user.findFirstOrThrow(); // u.label: string
```

- **Computed fields** are typed, and `select` can ask for them.
- **Query hooks.** They can change `args`, or answer without calling `query`.
- **`$use((params, next) => next(params))`** adds a Prisma-style middleware to the client it is called on. Middleware runs outside every extension, and the first one added runs outermost.

**Errors** use Prisma's codes: `P2002` unique violation, `P2003` foreign key, `P2011` not-null, `P2025` record not found (`NotFoundError`). Every error is a `RasterizedDbError`, with `kind`, `sqlState`, `code` and `safeToRetry` fields.

**Column types:**

| Builder | Notes |
|---|---|
| `int`, `smallint`, `bigint` | `bigint` returns `bigint` |
| `real`, `float` | |
| `decimal(p, s)` | returns an exact `string` |
| `text`, `varchar` | |
| `boolean` | |
| `uuid` | |
| `timestamp`, `timestampNoTz`, `date`, `time`, `interval` | |
| `json`, `jsonb` | |
| `bytes` | |

Each builder takes `.optional()`, `.unique()`, `.map(name)`, `.default(…)`, `.defaultSql(…)`, `.updatedAt()`, `.array()` and `.$type<T>()`.

## The driver

```ts
import { connect, sql, join, raw } from 'rasterizeddb';

const db = connect('rasterizeddb://app:secret@db.example:61170/shop');

const { rows } = await db.query<{ id: number; email: string }>(
  sql`SELECT id, email FROM users WHERE id IN (${join([1, 2, 3])}) ${raw('ORDER BY id')}`,
);

await db.transaction(async (tx) => {
  await tx.query(sql`UPDATE accounts SET balance = balance - ${10} WHERE id = ${1}`);
  await tx.query(sql`UPDATE accounts SET balance = balance + ${10} WHERE id = ${2}`);
});

await db.close();
```

Values are never pasted into the SQL text. They travel as separate literals, and the server reuses its parse of the statement text.

A `bigint` keeps its type in arithmetic, beside a bit operator and in a select list: `${5000000n} * 100000` does not overflow an `INTEGER`, and `${1n} << 40` is not computed in 32 bits. In a `SUM` it stays a plain number, because the sum of a `BIGINT` is a `NUMERIC`. JavaScript has one type for 5 and 5.0, so a whole `number` is sent as an integer, and `${5} / 2` is 2. Where a fraction is wanted, write the type: `${5}::numeric / 2` or `${5}::float8 / 2`. A decimal passed as a string needs the cast too.

Outside a transaction, statements share a few multiplexed connections (`rastcp/2`), many in flight on each, so `Promise.all` over thousands of queries does not need a large pool. Transactions take a connection of their own from the pool.

A session statement (`SET`, `SET ROLE`, `PREPARE`, `pg_advisory_lock`) needs a connection of its own, so the server refuses it on a multiplexed one: run it inside a transaction or in a `script`. Settings made in a transaction end with it. A connection whose session was changed is closed when it is given back, so the next caller never finds another's settings.

`query` takes these options:

- `rowMode: 'array'`;
- `signal` (an `AbortSignal`) and `timeout`. Either one cancels the statement on the server (SQLSTATE `57014`), and the connection stays usable. Inside a transaction, a cancelled statement aborts the transaction, as in PostgreSQL;
- `replica: true`: run on a read replica (see below).

**Savepoints:** `tx.savepoint(async (sp) => …)` rolls back only its own work when `fn` throws.

**Many rows in:** `bulkInsert(table, columns, rows)` takes an array or an (async) iterable of rows. It sends multi-row `INSERT`s, about 30 000 values each, in one transaction, and returns the number of rows inserted.

```ts
await db.bulkInsert('events', ['id', 'kind', 'at'], readRows(), { batchSize: 500 });
```

**Many rows out:** `stream(sql, { pageSize })` is an async iterator over the rows of a query. It reads a page at a time, inside one `REPEATABLE READ` transaction, so every page comes from the same snapshot. The query needs an `ORDER BY` that picks a single order, and no `LIMIT` or `OFFSET`.

```ts
for await (const row of db.stream(sql`SELECT * FROM events ORDER BY id`, { pageSize: 5000 })) {
  …
}
```

**Other calls:**

- `script(text)` runs statements separated by `;` as one implicit transaction.
- `serverVersion()` returns `{ version, major, minor, patch, text }`.

### When the server is updated or restarted

A connection that the server closed while it was idle is replaced, and a statement that had not left the client yet goes out on the new one. A statement that was sent is never sent again by the client: when its connection is lost, it may have run.

`error.safeToRetry` says whether you may run the work again without doing it twice. Outside a transaction that is the statement, inside one the whole transaction from its start.

| Failure | `safeToRetry` |
|---|---|
| `40001` (serialization failure), `40P01` (deadlock) | true |
| no connection could be opened, or it closed before the statement was sent | true |
| `57P03` from a gateway that says its refusals are exact (1.2.10 and later) | true |
| `57P03` from anything else | false |
| `57P01`, `08006`, `08007`, a timeout, a connection lost after the statement was sent, a lost `COMMIT` | false |

```ts
async function withRetry<T>(work: () => Promise<T>, tries = 5): Promise<T> {
  for (let i = 1; ; i++) {
    try {
      return await work();
    } catch (e) {
      if (i >= tries || !(e instanceof RasterizedDbError) || !e.safeToRetry) throw e;
      await new Promise((r) => setTimeout(r, 100 * 2 ** i));
    }
  }
}
await withRetry(() => db.transaction(async (tx) => { /* … */ }));
```

The client learns that a gateway's refusals are exact from its first answer in the simple-query form (`script`), or when the connection opens if `onNotice` is set. Before that `57P03` counts as not safe.

### `.crdb` files (preview)

`exportCrdb(db, table, path, { drain })` writes a table's rows to a compressed columnar file and
`importCrdb(db, table, path, { once, set, setNow, publishTo })` takes one into a table, each in one
transaction; `crdbInfo(path)` reads a file's header and `crdbVerify(path)` checks it against its
hash. Node.js, Bun and Deno only. A preview; see `docs/crdb-files.md`.

### Replicas and several hosts

```ts
const db = connect({
  url: 'rasterizeddb://app:secret@db1.example,db2.example:61170/shop', // tried in order
  replicas: ['rasterizeddb://app:secret@ro1.example/shop', { host: 'ro2.example' }],
});
```

- **`hosts`.** A new connection tries the hosts in order. It keeps to the host that last answered, and moves on only when a host cannot be reached. A failed login does not move it on.
- **`replicas`.** Each replica inherits the client's settings unless it overrides them. Replicas take turns.
- **Driver routing.** The driver runs a statement on a replica only when you pass `replica: true`, and never inside a transaction.
- **ORM routing.** The ORM sends reads outside transactions to the replicas by default. `db.$primary()` gives a client that reads from the primary. `db.$replica()` gives one that runs everything on a replica.

### Connecting

| Field | Purpose |
|---|---|
| `url` | `rasterizeddb://user:pass@host:port/db?trust=pinned&fingerprint=…`, `rasterizeddb+unix:///run/rdb.sock?database=db`, or `unix:/run/rdb.sock` |
| `host`, `port` (default 61170), `socket` | where the server is |
| `hosts` | several servers, tried in order: `['db1:61170', { host: 'db2' }]` |
| `replicas` | read replicas: URLs or configs that inherit this one |
| `user`, `password` | log in with SCRAM-SHA-256, bound to the TLS session (`tls-exporter`) |
| `database`, `role` | the database, and the role a trust connection runs as |
| `applicationName` | what `pg_stat_activity` lists the connections as (in a URL too); `rastcp` by default, and always on servers before 1.2.10 |
| `tls` | `{ trust: 'system' \| 'ca' \| 'pinned' \| 'any', ca, fingerprints, cert, key, servername }`; TLS 1.3 only |
| `pool` | `{ max, multiplex, multiplexConnections, multiplexDepth, idleTimeout }` |
| `bigint` | `'bigint'` (default), `'number'` or `'string'` |
| `numeric` | `'string'` (default) or `'number'` |
| `statementTimeout`, `connectTimeout` | |
| `onNotice` | called for each server notice |
| `log` | called after every statement with its SQL, parameters and duration |

## Kysely

```ts
import { Kysely } from 'kysely';
import { connect } from 'rasterizeddb';
import { RasterizedDbDialect } from 'rasterizeddb/kysely';

const db = new Kysely<Database>({ dialect: new RasterizedDbDialect({ client: connect(url) }) });
```

- **Streaming.** `.stream()` uses the driver's `stream` when the query has an `ORDER BY` and no `LIMIT`. Otherwise it reads everything first.
- **Introspection.** `db.introspection` reads `information_schema`.
- **Migrations.** Kysely's `Migrator` works. The dialect locks migrations with a row lock (`SELECT … FOR UPDATE` on Kysely's lock table) instead of advisory locks, which the native protocol lacks. Concurrent migrators wait for each other.

## Drizzle

```ts
import { connect } from 'rasterizeddb';
import { drizzle } from 'rasterizeddb/drizzle';
import * as schema from './schema'; // drizzle-orm/pg-core tables

const db = drizzle(connect(url), { schema });
const rows = await db.query.users.findMany({ with: { notes: true } });
```

Both are optional peer dependencies. Install `kysely` (≥ 0.27) or `drizzle-orm` (≥ 0.36) yourself.

## Runtimes

| Import | Transport |
|---|---|
| `rasterizeddb` | Node.js, Bun and Deno: TCP with TLS, or unix sockets. Picks `/cloudflare` under `workerd` and `/web` in browsers. |
| `rasterizeddb/cloudflare` | Workers `connect()`. It cannot export TLS keying material, so it supports only trust logins, one statement per connection at a time. **Untested.** |
| `rasterizeddb/web` | Bring a transport. `websocketTransport(url)` tunnels bytes to a WebSocket bridge in front of the server's unix socket. **Experimental, untested.** |
| `rasterizeddb/core` | Everything with no runtime imports, for writing your own transport. |

## Known server limits (RasterizedDB ≤ 1.2)

- **No LISTEN/NOTIFY, COPY or server-side cursors over the native protocol.** Those exist only on the PostgreSQL listener. Use `bulkInsert` and `stream` instead.
- **`information_schema` reports enum columns as `text`, and every array as `_text`.** `$diff` reads the real types from `pg_type` instead.
- **`generate_series` in `FROM` is not supported.**

- **`RETURNING` returns stored cell images.**
  - A `NUMERIC(p,s)` column comes back without its scale.
  - A `JSONB` column comes back in its stored binary form.
  - The ORM is not affected, because it reads these columns as text.
  - The driver gets the scale from `DESCRIBE` where it can. For `INSERT … RETURNING` it can't, and it throws an error saying so: cast the column (`RETURNING amount::text`) or select it afterwards.
- **Some errors carry no SQLSTATE.** Unique, foreign-key, not-null and check violations are recognised by their wording, so `P2002` and the related codes still work. Other errors (for example, a missing table) have `sqlState` undefined.

## Benchmark

`npm run bench` starts a local server listening on both protocols and compares this client with [node-postgres](https://node-postgres.com) (pgwire) over unix sockets. Both log in as the same superuser role. The two run in alternating rounds, and the result is the median of 5. Sample results:

| Workload | rasterizeddb | node-postgres | Ratio |
|---|---|---|---|
| Point select, 64 concurrent, per second | 69 194 | 24 044 | **2.88×** |
| Point select, sequential, per second | 19 999 | 10 930 | **1.83×** |
| 1000 rows × 8 columns, per second | 638 | 258 | **2.47×** |

On servers up to 1.2, a role that is not a superuser paid about 3× per statement on the native protocol, because of a privilege check. The fix is in the next server release.

## Development

```sh
cargo build --release -p rasterizeddb_core   # tests start a real server
cd js
npm ci
npm run check && npm run check:types && npm test
```

The tests look for the server at `../target/release/rasterizeddb_core`. Set `RDB_SERVER_BIN` to use another binary.

## Releasing

Push a tag named `js-v<version>`, matching `package.json`. `.github/workflows/release-js.yml` then:

1. tests on Node 20, 22 and 24;
2. publishes to npm with provenance, using the `NPM_TOKEN` secret (versions with a `-` go to the `next` tag);
3. creates a GitHub release.

## License

GPL-3.0-only.

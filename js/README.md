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

**Filters:** `equals`, `not`, `in`, `notIn`, `lt`/`lte`/`gt`/`gte`, `contains`/`startsWith`/`endsWith` (with `mode: 'insensitive'`), `AND`/`OR`/`NOT`, and relation filters `some`/`every`/`none`/`is`/`isNot`.

**Updates:** `set`, `increment`, `decrement`, `multiply`, `divide` and `push`.

**Client methods:**

- `$transaction(async (tx) => …)`, or `$transaction([q1, q2])`: queries do not run until awaited, so an array of them runs as one transaction;
- `$queryRaw` and `$executeRaw` (tagged templates), plus their `…Unsafe` forms;
- `$executeScript`;
- `$push` and `$pushSql` (the DDL as text);
- `$connect` and `$disconnect`;
- `$client`, which gives you the driver underneath.

**Errors** use Prisma's codes: `P2002` unique violation, `P2003` foreign key, `P2011` not-null, `P2025` record not found (`NotFoundError`). Every error is a `RasterizedDbError`, with `kind`, `sqlState` and `code` fields.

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

Outside a transaction, statements share a few multiplexed connections (`rastcp/2`), many in flight on each, so `Promise.all` over thousands of queries does not need a large pool. Transactions take a connection of their own from the pool.

`query` takes these options:

- `rowMode: 'array'`;
- `signal` (an `AbortSignal`);
- `timeout`.

### Connecting

| Field | Purpose |
|---|---|
| `url` | `rasterizeddb://user:pass@host:port/db?trust=pinned&fingerprint=…`, `rasterizeddb+unix:///run/rdb.sock?database=db`, or `unix:/run/rdb.sock` |
| `host`, `port` (default 61170), `socket` | where the server is |
| `user`, `password` | log in with SCRAM-SHA-256, bound to the TLS session (`tls-exporter`) |
| `database`, `role` | the database, and the role a trust connection runs as |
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

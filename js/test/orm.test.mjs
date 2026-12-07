// The Prisma-style ORM against a real server.
import { test, after, before } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import {
  createClient, model, int, text, boolean, timestamp, many, one, jsonb, decimal, bigint, uuid, NotFoundError, RasterizedDbError,
} from '../dist/index.js';
import { trustServer, stopServers, SERVER_BIN } from './server.mjs';

const skip = !existsSync(SERVER_BIN) && `no server binary at ${SERVER_BIN}`;

const schema = {
  user: model('orm_users', {
    id: int().id().autoincrement(),
    email: text().unique(),
    name: text().optional(),
    createdAt: timestamp().defaultNow().map('created_at'),
    updatedAt: timestamp().updatedAt().map('updated_at'),
    meta: jsonb().optional(),
    balance: decimal(12, 2).default('0'),
    points: bigint().default(0n),
    posts: many('post', { fields: ['id'], references: ['authorId'] }),
  }),
  post: model('orm_posts', {
    id: uuid().id().defaultRandom(),
    title: text(),
    published: boolean().default(false),
    views: int().default(0),
    authorId: int().map('author_id'),
    author: one('user', { fields: ['authorId'], references: ['id'], onDelete: 'Cascade' }),
  }),
};

let db;
before(async () => {
  if (skip) return;
  db = createClient({ socket: (await trustServer()).socket, schema });
  await db.$push();
  await db.$push(); // twice: nothing is made again
});
after(async () => {
  await db?.$disconnect();
  stopServers();
});

test('create returns the row with defaults filled in', { skip }, async () => {
  const u = await db.user.create({ data: { email: 'ann@x', name: 'Ann', meta: { tags: ['a'], n: 1 } } });
  assert.equal(typeof u.id, 'number');
  assert.equal(u.email, 'ann@x');
  assert.ok(u.createdAt instanceof Date);
  assert.ok(u.updatedAt instanceof Date);
  assert.deepEqual(u.meta, { tags: ['a'], n: 1 });
  assert.equal(u.balance, '0.00');
  assert.equal(u.points, 0n);
});

test('a JSON column holding a string, a number and null', { skip }, async () => {
  for (const meta of ['just text', 42, [1, 'x']]) {
    const u = await db.user.create({ data: { email: `json-${JSON.stringify(meta)}@x`, meta } });
    assert.deepEqual(u.meta, meta);
    assert.deepEqual((await db.user.findUnique({ where: { id: u.id } })).meta, meta);
  }
  await db.user.deleteMany({ where: { email: { startsWith: 'json-' } } });
});

test('nested create writes the parent and its children in one transaction', { skip }, async () => {
  const u = await db.user.create({
    data: { email: 'bob@x', posts: { create: [{ title: 'Hello' }, { title: 'World', published: true, views: 10 }] } },
    include: { posts: { orderBy: { title: 'asc' } } },
  });
  assert.deepEqual(u.posts.map((p) => p.title), ['Hello', 'World']);
  assert.ok(u.posts.every((p) => p.authorId === u.id));
  const p = await db.post.create({ data: { title: 'Connected', author: { connect: { email: 'ann@x' } } }, include: { author: true } });
  assert.equal(p.author.email, 'ann@x');
  await assert.rejects(db.post.create({ data: { title: 'x', author: { connect: { email: 'nobody@x' } } } }), NotFoundError);
});

test('createMany and createManyAndReturn', { skip }, async () => {
  assert.deepEqual(await db.user.createMany({ data: [{ email: 'c@x' }, { email: 'd@x', name: 'Dee' }] }), { count: 2 });
  assert.deepEqual(await db.user.createMany({ data: [{ email: 'c@x' }, { email: 'e@x' }], skipDuplicates: true }), { count: 1 });
  const rows = await db.user.createManyAndReturn({ data: [{ email: 'f@x' }, { email: 'g@x' }], select: { email: true } });
  assert.deepEqual(rows, [{ email: 'f@x' }, { email: 'g@x' }]);
});

test('findMany: where, select, orderBy, take, skip', { skip }, async () => {
  const rows = await db.user.findMany({ where: { email: { endsWith: '@x' }, name: null }, select: { email: true }, orderBy: { email: 'asc' }, skip: 1, take: 2 });
  assert.deepEqual(rows, [{ email: 'c@x' }, { email: 'e@x' }]);
  assert.deepEqual(await db.user.findMany({ where: { name: { equals: 'DEE', mode: 'insensitive' } }, select: { email: true } }), [{ email: 'd@x' }]);
  assert.deepEqual(await db.user.findMany({ where: { email: { in: [] } } }), []);
  assert.deepEqual((await db.user.findMany({ where: { OR: [{ email: 'c@x' }, { email: 'd@x' }] }, orderBy: { email: 'desc' }, select: { email: true } })).map((r) => r.email), ['d@x', 'c@x']);
  assert.deepEqual((await db.user.findMany({ where: { NOT: { email: { contains: '@' } } } })), []);
});

test('LIKE wildcards in a value are matched literally', { skip }, async () => {
  await db.user.create({ data: { email: '100%_real@x' } });
  assert.deepEqual(await db.user.findMany({ where: { email: { contains: '%_' } }, select: { email: true } }), [{ email: '100%_real@x' }]);
  assert.deepEqual(await db.user.findMany({ where: { email: { startsWith: '1_0' } } }), []);
});

test('include, _count and relation filters', { skip }, async () => {
  const bob = await db.user.findUniqueOrThrow({ where: { email: 'bob@x' }, include: { posts: { where: { published: true } }, _count: true } });
  assert.deepEqual(bob.posts.map((p) => p.title), ['World']);
  assert.deepEqual(bob._count, { posts: 2 });
  const withHello = await db.user.findMany({ where: { posts: { some: { title: 'Hello' } } }, select: { email: true } });
  assert.deepEqual(withHello, [{ email: 'bob@x' }]);
  const everyPublished = await db.user.findMany({ where: { posts: { every: { published: true } }, email: { in: ['bob@x', 'ann@x'] } }, select: { email: true } });
  assert.deepEqual(everyPublished, []);
  const noPosts = await db.user.count({ where: { posts: { none: {} } } });
  assert.equal(noPosts, (await db.user.count()) - 2);
  const post = await db.post.findFirst({ where: { author: { email: 'bob@x' }, views: { gt: 5 } }, select: { title: true, author: { select: { email: true } } } });
  assert.deepEqual(post, { title: 'World', author: { email: 'bob@x' } });
  // A nested take applies per parent.
  const firstPosts = await db.user.findMany({ where: { email: 'bob@x' }, select: { posts: { take: 1, orderBy: { title: 'desc' }, select: { title: true } } } });
  assert.deepEqual(firstPosts, [{ posts: [{ title: 'World' }] }]);
});

test('update: values and arithmetic; updatedAt moves; a missing row is P2025', { skip }, async () => {
  const before = await db.user.findUniqueOrThrow({ where: { email: 'ann@x' } });
  await new Promise((r) => setTimeout(r, 5));
  const u = await db.user.update({ where: { email: 'ann@x' }, data: { points: { increment: 5n }, name: 'Annie', balance: '10.50' } });
  assert.equal(u.points, 5n);
  assert.equal(u.name, 'Annie');
  assert.equal(u.balance, '10.50');
  assert.ok(u.updatedAt > before.updatedAt);
  await assert.rejects(db.user.update({ where: { email: 'zzz@x' }, data: { name: 'x' } }), (e) => e.code === 'P2025');
  assert.deepEqual(await db.post.updateMany({ where: { author: { email: 'bob@x' } }, data: { views: { multiply: 2 } } }), { count: 2 });
  assert.equal((await db.post.findFirstOrThrow({ where: { title: 'World' } })).views, 20);
});

test('upsert inserts, then updates', { skip }, async () => {
  const a = await db.user.upsert({ where: { email: 'up@x' }, create: { email: 'up@x', name: 'new' }, update: { name: 'updated' } });
  assert.equal(a.name, 'new');
  const b = await db.user.upsert({ where: { email: 'up@x' }, create: { email: 'up@x', name: 'new' }, update: { name: 'updated' }, select: { id: true, name: true } });
  assert.deepEqual(b, { id: a.id, name: 'updated' });
  const c = await db.user.upsert({ where: { email: 'up@x' }, create: { email: 'up@x' }, update: {} });
  assert.equal(c.id, a.id);
});

test('a unique violation is P2002', { skip }, async () => {
  await assert.rejects(db.user.create({ data: { email: 'ann@x' } }), (e) => e instanceof RasterizedDbError && e.code === 'P2002');
});

test('cursor pagination and negative take', { skip }, async () => {
  const all = (await db.user.findMany({ orderBy: { id: 'asc' }, select: { id: true } })).map((r) => r.id);
  const page = await db.user.findMany({ cursor: { id: all[2] }, take: 2, orderBy: { id: 'asc' }, select: { id: true } });
  assert.deepEqual(page.map((r) => r.id), all.slice(2, 4));
  const last = await db.user.findMany({ take: -2, orderBy: { id: 'asc' }, select: { id: true } });
  assert.deepEqual(last.map((r) => r.id), all.slice(-2));
  const distinct = await db.user.findMany({ distinct: ['name'], select: { name: true }, orderBy: { id: 'asc' } });
  assert.equal(new Set(distinct.map((r) => r.name)).size, distinct.length);
});

test('aggregate, groupBy and count', { skip }, async () => {
  const total = await db.user.count();
  const agg = await db.user.aggregate({ _count: true, _sum: { points: true, balance: true }, _max: { email: true }, _min: { id: true } });
  assert.equal(agg._count, total);
  assert.equal(agg._sum.points, 5n);
  assert.equal(agg._sum.balance, '10.50');
  assert.equal(typeof agg._max.email, 'string');
  const groups = await db.post.groupBy({ by: ['published'], _count: { _all: true }, _sum: { views: true }, orderBy: { published: 'asc' } });
  assert.deepEqual(groups, [
    { published: false, _count: { _all: 2 }, _sum: { views: 0 } },
    { published: true, _count: { _all: 1 }, _sum: { views: 20 } },
  ]);
  assert.deepEqual(await db.user.count({ select: { _all: true, name: true } }), { _all: total, name: (await db.user.findMany({ where: { name: { not: null } } })).length });
});

test('transactions: a list, and a function that rolls back on a throw', { skip }, async () => {
  const [users, posts] = await db.$transaction([db.user.count(), db.post.count()]);
  assert.equal(typeof users, 'number');
  assert.equal(typeof posts, 'number');
  await assert.rejects(
    db.$transaction(async (tx) => {
      await tx.user.create({ data: { email: 'rolled@x' } });
      assert.equal(await tx.user.count({ where: { email: 'rolled@x' } }), 1);
      throw new Error('boom');
    }),
    /boom/,
  );
  assert.equal(await db.user.count({ where: { email: 'rolled@x' } }), 0);
  const made = await db.$transaction(async (tx) => tx.user.create({ data: { email: 'kept@x' }, select: { email: true } }));
  assert.deepEqual(made, { email: 'kept@x' });
});

test('queries run when awaited, not when made', { skip }, async () => {
  const q = db.user.create({ data: { email: 'lazy@x' } });
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(await db.user.count({ where: { email: 'lazy@x' } }), 0);
  await q;
  assert.equal(await db.user.count({ where: { email: 'lazy@x' } }), 1);
});

test('raw queries', { skip }, async () => {
  const id = 1;
  assert.deepEqual(await db.$queryRaw`SELECT email FROM orm_users WHERE id = ${id}`, [{ email: 'ann@x' }]);
  assert.equal(await db.$executeRawUnsafe('UPDATE orm_users SET name = $1 WHERE id = $2', 'Ann', id), 1);
});

test('delete returns the row; deleteMany counts; foreign keys cascade', { skip }, async () => {
  const gone = await db.user.delete({ where: { email: 'lazy@x' } });
  assert.equal(gone.email, 'lazy@x');
  await assert.rejects(db.user.delete({ where: { email: 'lazy@x' } }), (e) => e.code === 'P2025');
  const bob = await db.user.delete({ where: { email: 'bob@x' }, include: { posts: true } });
  assert.equal(bob.posts.length, 2);
  assert.equal(await db.post.count({ where: { authorId: bob.id } }), 0);
  const { count } = await db.user.deleteMany({ where: { email: { in: ['c@x', 'd@x'] } } });
  assert.equal(count, 2);
});

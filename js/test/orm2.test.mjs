// The ORM's nested writes, omit, enums, JSON filters, search, the join
// strategy, distinct, extensions, migrations and replicas, on a real server.
import { test, after, before } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import {
  createClient, model, int, text, boolean, many, one, jsonb, decimal, bigint, date, bytes, interval, varchar, enumType, NotFoundError,
} from '../dist/index.js';
import { trustServer, namedTrustServer, stopServers, SERVER_BIN } from './server.mjs';

const skip = !existsSync(SERVER_BIN) && `no server binary at ${SERVER_BIN}`;

const Role = enumType('o2_role', ['USER', 'ADMIN']);

const schema = {
  user: model('o2_users', {
    id: int().id().autoincrement(),
    email: text().unique(),
    name: text().optional(),
    role: Role.column().default('USER'),
    password: text().default('secret'),
    meta: jsonb().optional(),
    bio: text().optional(),
    balance: decimal(12, 2).default('0'),
    big: bigint().default(0n),
    born: date().optional(),
    tags: text().array().optional(),
    blob: bytes().optional(),
    wait: interval().optional(),
    posts: many('post', { fields: ['id'], references: ['authorId'] }),
    profile: one('profile', { fields: ['id'], references: ['userId'] }).optional(),
  }),
  profile: model('o2_profiles', {
    id: int().id().autoincrement(),
    userId: int().unique().map('user_id'),
    about: text(),
    user: one('user', { fields: ['userId'], references: ['id'], onDelete: 'Cascade' }),
  }),
  post: model('o2_posts', {
    id: int().id().autoincrement(),
    title: text(),
    body: text().default(''),
    views: int().default(0),
    published: boolean().default(false),
    authorId: int().optional().map('author_id'),
    author: one('user', { fields: ['authorId'], references: ['id'], onDelete: 'SetNull' }).optional(),
    categoryId: int().optional().map('category_id'),
    category: one('category', { fields: ['categoryId'], references: ['id'] }).optional(),
    comments: many('comment', { fields: ['id'], references: ['postId'] }),
  }),
  category: model('o2_categories', {
    id: int().id().autoincrement(),
    name: text().unique(),
    posts: many('post', { fields: ['id'], references: ['categoryId'] }),
  }),
  comment: model('o2_comments', {
    id: int().id().autoincrement(),
    text: text(),
    postId: int().map('post_id'),
    post: one('post', { fields: ['postId'], references: ['id'], onDelete: 'Cascade' }),
  }),
};

let db;
before(async () => {
  if (skip) return;
  db = createClient({ socket: (await trustServer()).socket, schema });
  await db.$push();
});
after(async () => {
  await db?.$disconnect();
  stopServers();
});

const titles = (posts) => posts.map((p) => p.title).sort();

test('$push made everything, and a second diff finds nothing to do', { skip }, async () => {
  const d = await db.$diff();
  assert.deepEqual(d.statements, [], d.statements.join('\n'));
});

test('enums: values of the type go in; others are refused', { skip }, async () => {
  const u = await db.user.create({ data: { email: 'enum@x', role: Role.ADMIN } });
  assert.equal(u.role, 'ADMIN');
  assert.equal((await db.user.create({ data: { email: 'enum2@x' } })).role, 'USER');
  await assert.rejects(db.user.create({ data: { email: 'enum3@x', role: 'ROOT' } }), (e) => e.sqlState === '22P02' || /enum/.test(e.message));
  assert.equal(await db.user.count({ where: { role: { in: ['ADMIN'] } } }), 1);
});

test('omit leaves fields out, per query and for the whole client', { skip }, async () => {
  const u = await db.user.findUnique({ where: { email: 'enum@x' }, omit: { password: true, meta: true } });
  assert.ok(!('password' in u) && !('meta' in u) && 'email' in u);
  const quiet = createClient({ socket: (await trustServer()).socket, schema, omit: { user: { password: true } } });
  try {
    const v = await quiet.user.findUnique({ where: { email: 'enum@x' } });
    assert.ok(!('password' in v));
    const w = await quiet.user.findUnique({ where: { email: 'enum@x' }, omit: { password: false } });
    assert.equal(w.password, 'secret');
    const p = await quiet.post.create({ data: { title: 'omit', author: { connect: { email: 'enum@x' } } }, include: { author: true } });
    assert.ok(!('password' in p.author));
  } finally {
    await quiet.$disconnect();
  }
});

test('JSON filters', { skip }, async () => {
  await db.user.createMany({
    data: [
      { email: 'j1@x', meta: { plan: { name: 'pro', seats: 10 }, flags: ['a', 'b'], note: 'hello world' } },
      { email: 'j2@x', meta: { plan: { name: 'free', seats: 1 }, flags: ['b'], note: 'bye' } },
      { email: 'j3@x', meta: [1, 2, 3] },
    ],
  });
  const emails = async (where) => (await db.user.findMany({ where: { AND: [{ email: { startsWith: 'j' } }, where] }, orderBy: { email: 'asc' } })).map((u) => u.email);
  assert.deepEqual(await emails({ meta: { path: ['plan', 'name'], equals: 'pro' } }), ['j1@x']);
  assert.deepEqual(await emails({ meta: { path: 'plan.seats', gt: 5 } }), ['j1@x']);
  assert.deepEqual(await emails({ meta: { path: ['note'], string_contains: 'world' } }), ['j1@x']);
  assert.deepEqual(await emails({ meta: { path: ['flags'], array_contains: ['b'] } }), ['j1@x', 'j2@x']);
  assert.deepEqual(await emails({ meta: { array_starts_with: 1 } }), ['j3@x']);
  assert.deepEqual(await emails({ meta: { array_ends_with: 3 } }), ['j3@x']);
  assert.deepEqual(await emails({ meta: { equals: [1, 2, 3] } }), ['j3@x']);
  assert.deepEqual(await emails({ meta: { path: ['note'], string_starts_with: 'BY', mode: 'insensitive' } }), ['j2@x']);
});

test('full-text search, and ordering by relevance', { skip }, async () => {
  await db.post.createMany({
    data: [
      { title: 'fts one', body: 'the quick brown fox jumps' },
      { title: 'fts two', body: 'a lazy dog sleeps' },
      { title: 'fts three', body: 'fox and fox and fox' },
    ],
  });
  const found = await db.post.findMany({ where: { body: { search: 'fox' } } });
  assert.deepEqual(titles(found), ['fts one', 'fts three']);
  const ranked = await db.post.findMany({
    where: { body: { search: 'fox' } },
    orderBy: { _relevance: { fields: ['body'], search: 'fox', sort: 'desc' } },
  });
  assert.equal(ranked[0].title, 'fts three');
});

test('nested writes in update: a list relation', { skip }, async () => {
  const u = await db.user.create({ data: { email: 'nest@x', posts: { create: [{ title: 'n1' }, { title: 'n2' }, { title: 'n3' }] } } });
  const loose = await db.post.create({ data: { title: 'loose' } });
  const posts = async () => titles((await db.user.findUnique({ where: { id: u.id }, include: { posts: true } })).posts);

  await db.user.update({ where: { id: u.id }, data: { posts: { create: { title: 'n4' }, connect: { id: loose.id } } } });
  assert.deepEqual(await posts(), ['loose', 'n1', 'n2', 'n3', 'n4']);

  await db.user.update({ where: { id: u.id }, data: { posts: { disconnect: { id: loose.id }, update: { where: { title: 'n1' }, data: { views: { increment: 5 } } } } } });
  assert.deepEqual(await posts(), ['n1', 'n2', 'n3', 'n4']);
  assert.equal((await db.post.findFirst({ where: { title: 'n1' } })).views, 5);
  assert.equal((await db.post.findUnique({ where: { id: loose.id } })).authorId, null);

  await db.user.update({ where: { id: u.id }, data: { posts: { updateMany: { where: { title: { in: ['n2', 'n3'] } }, data: { published: true } }, delete: { title: 'n4' } } } });
  assert.equal(await db.post.count({ where: { authorId: u.id, published: true } }), 2);
  assert.deepEqual(await posts(), ['n1', 'n2', 'n3']);
  await assert.rejects(db.user.update({ where: { id: u.id }, data: { posts: { delete: { title: 'never' } } } }), NotFoundError);

  await db.user.update({
    where: { id: u.id },
    data: {
      posts: {
        upsert: [
          { where: { title: 'n1' }, create: { title: 'n1' }, update: { body: 'upserted' } },
          { where: { title: 'n5' }, create: { title: 'n5' }, update: { body: 'never' } },
        ],
        connectOrCreate: [{ where: { id: loose.id }, create: { title: 'unused' } }, { where: { id: 999999 }, create: { title: 'n6' } }],
        createMany: { data: [{ title: 'n7' }, { title: 'n8' }] },
      },
    },
  });
  assert.deepEqual(await posts(), ['loose', 'n1', 'n2', 'n3', 'n5', 'n6', 'n7', 'n8']);
  assert.equal((await db.post.findFirst({ where: { title: 'n1' } })).body, 'upserted');

  await db.user.update({ where: { id: u.id }, data: { posts: { set: [{ title: 'n1' }, { title: 'n2' }] } } });
  assert.deepEqual(await posts(), ['n1', 'n2']);
  await db.user.update({ where: { id: u.id }, data: { posts: { deleteMany: { title: 'n2' } } } });
  assert.deepEqual(await posts(), ['n1']);
  assert.equal(await db.post.count({ where: { title: 'n2' } }), 0);
  // Every nested write of one update is one transaction: a failing part undoes the rest.
  await assert.rejects(db.user.update({ where: { id: u.id }, data: { name: 'changed', posts: { create: { title: 'n9' }, connect: { id: 424242 } } } }), NotFoundError);
  assert.deepEqual(await posts(), ['n1']);
  assert.equal((await db.user.findUnique({ where: { id: u.id } })).name, null);
});

test('nested writes in update: relations this model holds the key of, and the other side of one-to-one', { skip }, async () => {
  const u = await db.user.create({ data: { email: 'own@x' } });
  const other = await db.user.create({ data: { email: 'own2@x' } });
  const p = await db.post.create({ data: { title: 'own post' } });
  const read = () => db.post.findUnique({ where: { id: p.id }, include: { author: true, category: true } });

  await db.post.update({ where: { id: p.id }, data: { author: { connect: { email: 'own@x' } }, category: { create: { name: 'c1' } } } });
  let r = await read();
  assert.equal(r.author.email, 'own@x');
  assert.equal(r.category.name, 'c1');

  await db.post.update({ where: { id: p.id }, data: { author: { update: { name: 'Owner' } }, category: { connectOrCreate: { where: { name: 'c2' }, create: { name: 'c2' } } } } });
  r = await read();
  assert.equal(r.author.name, 'Owner');
  assert.equal(r.category.name, 'c2');

  await db.post.update({ where: { id: p.id }, data: { author: { upsert: { create: { email: 'never@x' }, update: { bio: 'upserted' } } } } });
  assert.equal((await read()).author.bio, 'upserted');

  await db.post.update({ where: { id: p.id }, data: { author: { disconnect: true }, category: { delete: true } } });
  r = await read();
  assert.equal(r.author, null);
  assert.equal(r.category, null);
  assert.equal(await db.category.count({ where: { name: 'c2' } }), 0);

  await db.post.update({ where: { id: p.id }, data: { author: { upsert: { create: { email: 'made@x' }, update: { bio: 'never' } } } } });
  assert.equal((await read()).author.email, 'made@x');

  // The other side of a one-to-one: the profile holds the key.
  await db.user.update({ where: { id: other.id }, data: { profile: { create: { about: 'first' } } } });
  const withProfile = () => db.user.findUnique({ where: { id: other.id }, include: { profile: true } });
  assert.equal((await withProfile()).profile.about, 'first');
  await db.user.update({ where: { id: other.id }, data: { profile: { update: { about: 'second' } } } });
  assert.equal((await withProfile()).profile.about, 'second');
  await db.user.update({ where: { id: other.id }, data: { profile: { delete: true } } });
  assert.equal((await withProfile()).profile, null);
  await db.user.update({ where: { id: other.id }, data: { profile: { upsert: { create: { about: 'third' }, update: { about: 'never' } } } } });
  assert.equal((await withProfile()).profile.about, 'third');
});

test('connectOrCreate in create, and upsert with nested writes', { skip }, async () => {
  const a = await db.post.create({ data: { title: 'coc', category: { connectOrCreate: { where: { name: 'coc' }, create: { name: 'coc' } } } }, include: { category: true } });
  const b = await db.post.create({ data: { title: 'coc2', category: { connectOrCreate: { where: { name: 'coc' }, create: { name: 'coc' } } } }, include: { category: true } });
  assert.equal(a.category.id, b.category.id);
  const made = await db.user.upsert({
    where: { email: 'ups@x' },
    create: { email: 'ups@x', posts: { create: { title: 'ups1' } } },
    update: { posts: { create: { title: 'never' } } },
    include: { posts: true },
  });
  assert.deepEqual(titles(made.posts), ['ups1']);
  const again = await db.user.upsert({
    where: { email: 'ups@x' },
    create: { email: 'ups@x' },
    update: { name: 'Ups', posts: { create: { title: 'ups2' } } },
    include: { posts: true },
  });
  assert.equal(again.name, 'Ups');
  assert.deepEqual(titles(again.posts), ['ups1', 'ups2']);
});

test('distinct runs in the database, with order, take and skip', { skip }, async () => {
  await db.comment.deleteMany();
  const p1 = await db.post.create({ data: { title: 'd1' } });
  const p2 = await db.post.create({ data: { title: 'd2' } });
  await db.comment.createMany({ data: [{ text: 'a', postId: p1.id }, { text: 'b', postId: p1.id }, { text: 'c', postId: p2.id }, { text: 'd', postId: p2.id }] });
  const firstPer = await db.comment.findMany({ distinct: ['postId'], orderBy: { text: 'desc' } });
  assert.deepEqual(firstPer.map((c) => c.text), ['d', 'b']);
  const page = await db.comment.findMany({ distinct: ['postId'], orderBy: { text: 'asc' }, take: 1, skip: 1 });
  assert.deepEqual(page.map((c) => c.text), ['c']);
  const last = await db.comment.findMany({ distinct: ['postId'], orderBy: { text: 'asc' }, take: -1 });
  assert.deepEqual(last.map((c) => c.text), ['c']);
});

test('the join strategy returns what the query strategy does', { skip }, async () => {
  const u = await db.user.create({
    data: {
      email: 'join@x', name: "O'Join", meta: { deep: [1, { x: 'y' }] }, balance: '1234.50', big: 9007199254740993n, born: new Date('1990-05-06T00:00:00Z'),
      tags: ['a', 'b,c'], blob: new Uint8Array([0, 255, 7]), wait: { months: 1, days: 2, microseconds: 3_000_000 },
      profile: { create: { about: 'joined' } },
      posts: { create: [{ title: 'j1', views: 3 }, { title: 'j2', views: 1 }, { title: 'j3', views: 2 }] },
    },
  });
  const j3 = await db.post.findFirst({ where: { title: 'j3' } });
  await db.comment.createMany({ data: [{ text: 'x', postId: j3.id }, { text: 'y', postId: j3.id }] });
  const args = {
    where: { id: u.id },
    include: {
      profile: true,
      _count: true,
      posts: {
        where: { views: { gte: 2 } },
        orderBy: { views: 'desc' },
        include: { comments: { orderBy: { text: 'desc' }, take: 1 }, author: { select: { email: true, big: true } }, _count: { select: { comments: true } } },
      },
    },
  };
  const viaQuery = await db.user.findMany(args);
  const viaJoin = await db.user.findMany({ ...args, relationLoadStrategy: 'join' });
  assert.deepEqual(viaJoin, viaQuery);
  assert.equal(viaJoin[0].posts[0].title, 'j1');
  assert.deepEqual(viaJoin[0].posts[1].comments.map((c) => c.text), ['y']);
  assert.equal(viaJoin[0].posts[0].author.big, 9007199254740993n);
  const paged = { where: { id: u.id }, select: { posts: { orderBy: { title: 'asc' }, skip: 1, take: -1 } } };
  assert.deepEqual(await db.user.findMany({ ...paged, relationLoadStrategy: 'join' }), await db.user.findMany(paged));
  // A client that joins by default.
  const joined = createClient({ socket: (await trustServer()).socket, schema, relationLoadStrategy: 'join' });
  try {
    assert.deepEqual(await joined.user.findMany(args), viaQuery);
  } finally {
    await joined.$disconnect();
  }
});

test('$extends: computed fields, model and client methods, query hooks; $use', { skip }, async () => {
  const seen = [];
  const x = db.$extends({
    result: { user: { label: { needs: { email: true, name: true }, compute: (u) => `${u.name ?? '?'} <${u.email}>` } } },
    model: { user: { byEmail(email) { return this.findUnique({ where: { email } }); } }, $allModels: { async exists(where) { return (await this.count({ where })) > 0; } } },
    client: { $hello() { return 'hello'; } },
    query: {
      post: { async findMany({ args, query }) { return query({ ...args, where: { ...args.where, title: { startsWith: 'j' } } }); } },
      $allModels: { async $allOperations({ model, operation, args, query }) { seen.push(`${model}.${operation}`); return query(args); } },
    },
  });
  const u = await x.user.byEmail('join@x');
  assert.equal(u.label, "O'Join <join@x>");
  const picked = await x.user.findUnique({ where: { email: 'join@x' }, select: { label: true, id: true } });
  assert.deepEqual(Object.keys(picked).sort(), ['id', 'label']);
  const nested = await x.post.findFirst({ where: { title: 'j1' }, include: { author: true } });
  assert.equal(nested.author.label, "O'Join <join@x>");
  assert.ok(await x.post.exists({ title: 'j2' }));
  assert.equal(x.$hello(), 'hello');
  assert.ok((await x.post.findMany()).every((p) => p.title.startsWith('j')));
  assert.ok(seen.includes('user.findUnique') && seen.includes('post.count'));
  assert.ok(!('label' in (await db.user.findUnique({ where: { email: 'join@x' } }))), 'the base client is unchanged');

  const order = [];
  const m = createClient({ socket: (await trustServer()).socket, schema });
  try {
    m.$use(async (params, next) => { order.push('first in'); const r = await next(params); order.push('first out'); return r; });
    m.$use(async (params, next) => { order.push('second'); return next({ ...params, args: { ...params.args, take: 1 } }); });
    assert.equal((await m.post.findMany()).length, 1);
    assert.deepEqual(order, ['first in', 'second', 'first out']);
  } finally {
    await m.$disconnect();
  }
});

test('$transaction takes an isolation level, and nests as a savepoint', { skip }, async () => {
  await db.$transaction(async (tx) => {
    await tx.category.create({ data: { name: 'iso' } });
    await assert.rejects(
      tx.$transaction(async (inner) => {
        await inner.category.create({ data: { name: 'iso-inner' } });
        throw new Error('undo inner');
      }),
      /undo inner/,
    );
  }, { isolationLevel: 'Serializable' });
  assert.equal(await db.category.count({ where: { name: { startsWith: 'iso' } } }), 1);
});

test('$push changes a table to the schema, refusing lost data unless told', { skip }, async () => {
  const v1 = { thing: model('o2_things', { id: int().id(), name: varchar(10), old: text().optional() }) };
  const a = createClient({ socket: (await trustServer()).socket, schema: v1 });
  const Size = enumType('o2_size', ['S', 'M']);
  const Size2 = enumType('o2_size', ['S', 'M', 'L']);
  const v2 = {
    thing: model('o2_things', { id: int().id(), name: varchar(40), size: Size.column().default('S'), count: int().default(0), code: text().optional().unique() }, { indexes: [['count']] }),
  };
  const v3 = { thing: model('o2_things', { id: int().id(), name: varchar(40), size: Size2.column().default('S'), count: int().default(0), code: text().optional().unique() }) };
  const b = createClient({ socket: (await trustServer()).socket, schema: v2 });
  const c = createClient({ socket: (await trustServer()).socket, schema: v3 });
  try {
    await a.$push();
    await a.thing.create({ data: { id: 1, name: 'ten chars!', old: 'gone soon' } });
    const d = await b.$diff();
    assert.deepEqual(d.dataLoss, ['column o2_things.old is dropped']);
    await assert.rejects(b.$push(), /lose data/);
    assert.equal((await a.thing.findUnique({ where: { id: 1 } })).old, 'gone soon', 'nothing ran');
    await b.$push({ acceptDataLoss: true });
    assert.deepEqual((await b.$diff()).statements, []);
    await b.thing.create({ data: { id: 2, name: 'a name longer than ten', code: 'c' } });
    const row = await b.thing.findUnique({ where: { id: 1 } });
    assert.deepEqual(row, { id: 1, name: 'ten chars!', size: 'S', count: 0, code: null });
    await assert.rejects(b.thing.create({ data: { id: 3, name: 'x', code: 'c' } }), (e) => e.code === 'P2002');
    const idx = await b.$queryRaw`SELECT indexname FROM pg_indexes WHERE tablename = 'o2_things'`;
    assert.ok(idx.some((i) => i.indexname === 'o2_things_count_idx'));
    await c.$push();
    assert.deepEqual((await c.$diff()).statements, []);
    await c.thing.create({ data: { id: 4, name: 'large', size: 'L' } });
    assert.ok(!(await c.$queryRaw`SELECT indexname FROM pg_indexes WHERE tablename = 'o2_things'`).some((i) => i.indexname === 'o2_things_count_idx'));
    // A rename, said, keeps the data.
    const v4 = { thing: model('o2_things', { id: int().id(), title: varchar(40), size: Size2.column().default('S'), count: int().default(0), code: text().optional().unique() }) };
    const e = createClient({ socket: (await trustServer()).socket, schema: v4 });
    try {
      await e.$push({ renameColumns: { o2_things: { name: 'title' } } });
      assert.equal((await e.thing.findUnique({ where: { id: 1 } })).title, 'ten chars!');
    } finally {
      await e.$disconnect();
    }
  } finally {
    await Promise.all([a, b, c].map((x) => x.$disconnect()));
  }
});

test('$migrateDeploy applies each migration once and refuses an edited one', { skip }, async () => {
  const migrations = [
    { name: '001_init', sql: 'CREATE TABLE o2_mig (id INT PRIMARY KEY); INSERT INTO o2_mig VALUES (1);' },
    { name: '002_more', sql: 'ALTER TABLE o2_mig ADD COLUMN note TEXT; INSERT INTO o2_mig VALUES (2, \'two\')' },
  ];
  assert.deepEqual(await db.$migrateDeploy(migrations), { applied: ['001_init', '002_more'] });
  assert.deepEqual(await db.$migrateDeploy(migrations), { applied: [] });
  assert.deepEqual(await db.$queryRaw`SELECT id, note FROM o2_mig ORDER BY id`, [{ id: 1, note: null }, { id: 2, note: 'two' }]);
  await assert.rejects(db.$migrateDeploy([{ ...migrations[0], sql: 'CREATE TABLE something_else (x INT)' }]), /other SQL/);
  // A failing migration leaves nothing behind, its record included.
  await assert.rejects(db.$migrateDeploy([...migrations, { name: '003_bad', sql: 'INSERT INTO o2_mig VALUES (3); INSERT INTO o2_mig VALUES (3)' }]));
  assert.equal((await db.$queryRaw`SELECT count(*) AS n FROM o2_mig`)[0].n, 2n);
  assert.equal((await db.$queryRaw`SELECT count(*) AS n FROM _rdb_migrations`)[0].n, 2n);
});

test('reads go to a replica; $primary and transactions stay on the primary', { skip }, async () => {
  const replica = await namedTrustServer('ormreplica');
  const small = { category: schema.category, post: schema.post, user: schema.user, profile: schema.profile, comment: schema.comment };
  const seed = createClient({ socket: replica.socket, schema: small });
  await seed.$push();
  await seed.category.create({ data: { name: 'only on the replica' } });
  await seed.$disconnect();
  const r = createClient({ socket: (await trustServer()).socket, schema, replicas: [{ socket: replica.socket }] });
  try {
    assert.ok(await r.category.findUnique({ where: { name: 'only on the replica' } }));
    assert.equal(await r.$primary().category.findUnique({ where: { name: 'only on the replica' } }), null);
    const made = await r.category.create({ data: { name: 'written to the primary' } });
    assert.ok(await r.$primary().category.findUnique({ where: { id: made.id } }));
    await r.$transaction(async (tx) => assert.equal(await tx.category.findUnique({ where: { name: 'only on the replica' } }), null));
    assert.ok(await r.$replica().category.findUnique({ where: { name: 'only on the replica' } }));
  } finally {
    await r.$disconnect();
  }
});

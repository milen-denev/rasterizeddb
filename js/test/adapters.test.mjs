// Kysely and Drizzle over the driver, against a real server.
import { test, after, before } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { Kysely, sql as ksql } from 'kysely';
import { pgTable, serial, text, integer, timestamp, boolean, bigint as pgBigint, numeric, jsonb } from 'drizzle-orm/pg-core';
import { eq, gt, and, sql as dsql, relations } from 'drizzle-orm';
import { connect } from '../dist/index.js';
import { RasterizedDbDialect } from '../dist/kysely.js';
import { drizzle } from '../dist/drizzle.js';
import { trustServer, stopServers, SERVER_BIN } from './server.mjs';

const skip = !existsSync(SERVER_BIN) && `no server binary at ${SERVER_BIN}`;
let client;
before(async () => {
  if (skip) return;
  client = connect({ socket: (await trustServer()).socket });
});
after(async () => {
  await client?.close();
  stopServers();
});

test('Kysely: schema, inserts, selects, joins, transactions', { skip }, async () => {
  const db = new Kysely({ dialect: new RasterizedDbDialect({ client }) });
  await db.schema.createTable('k_person').addColumn('id', 'serial', (c) => c.primaryKey()).addColumn('first_name', 'text', (c) => c.notNull()).addColumn('age', 'integer').execute();
  await db.schema.createTable('k_pet').addColumn('id', 'serial', (c) => c.primaryKey()).addColumn('name', 'text').addColumn('owner_id', 'integer').execute();
  const inserted = await db.insertInto('k_person').values([{ first_name: 'Jennifer', age: 40 }, { first_name: "O'Hara", age: 31 }]).returning(['id', 'first_name']).execute();
  assert.equal(inserted.length, 2);
  const res = await db.insertInto('k_pet').values({ name: 'Catto', owner_id: inserted[0].id }).executeTakeFirst();
  assert.equal(res.numInsertedOrUpdatedRows, 1n);
  const rows = await db
    .selectFrom('k_person')
    .innerJoin('k_pet', 'k_pet.owner_id', 'k_person.id')
    .select(['k_person.first_name', 'k_pet.name as pet'])
    .where('k_person.age', '>', 35)
    .execute();
  assert.deepEqual(rows, [{ first_name: 'Jennifer', pet: 'Catto' }]);
  const up = await db.updateTable('k_person').set({ age: ksql`age + 1` }).where('first_name', '=', "O'Hara").executeTakeFirst();
  assert.equal(up.numUpdatedRows, 1n);
  await assert.rejects(
    db.transaction().execute(async (trx) => {
      await trx.deleteFrom('k_pet').execute();
      throw new Error('undo');
    }),
    /undo/,
  );
  assert.equal((await db.selectFrom('k_pet').selectAll().execute()).length, 1);
  await db.transaction().execute(async (trx) => {
    await trx.insertInto('k_pet').values({ name: 'Doggo', owner_id: inserted[1].id }).execute();
  });
  const count = await db.selectFrom('k_pet').select((eb) => eb.fn.countAll().as('n')).executeTakeFirstOrThrow();
  assert.equal(Number(count.n), 2);
});

const users = pgTable('d_users', {
  id: serial('id').primaryKey(),
  name: text('name').notNull(),
  active: boolean('active').default(true),
  score: integer('score').default(0),
  big: pgBigint('big', { mode: 'bigint' }),
  price: numeric('price'),
  meta: jsonb('meta'),
  createdAt: timestamp('created_at', { withTimezone: true }).defaultNow(),
});
const notes = pgTable('d_notes', { id: serial('id').primaryKey(), userId: integer('user_id').notNull(), body: text('body').notNull() });
const usersRelations = relations(users, ({ many }) => ({ notes: many(notes) }));
const notesRelations = relations(notes, ({ one }) => ({ user: one(users, { fields: [notes.userId], references: [users.id] }) }));

test('Drizzle: query builder, relational queries, transactions', { skip }, async () => {
  const db = drizzle(client, { schema: { users, notes, usersRelations, notesRelations } });
  await db.execute(dsql`CREATE TABLE d_users (id SERIAL PRIMARY KEY, name TEXT NOT NULL, active BOOLEAN DEFAULT true, score INTEGER DEFAULT 0, big BIGINT, price NUMERIC(10,2), meta JSONB, created_at TIMESTAMPTZ DEFAULT now())`);
  await db.execute(dsql`CREATE TABLE d_notes (id SERIAL PRIMARY KEY, user_id INTEGER NOT NULL, body TEXT NOT NULL)`);
  // NUMERIC(p,s) and JSONB are left out of RETURNING: servers up to 1.2 send their stored form there.
  const [ann] = await db
    .insert(users)
    .values({ name: 'Ann', big: 9007199254740993n, price: '12.30', meta: { a: [1, 2] } })
    .returning({ id: users.id, name: users.name, big: users.big, active: users.active, createdAt: users.createdAt });
  assert.deepEqual(await db.select({ price: users.price, meta: users.meta }).from(users).where(eq(users.id, ann.id)), [{ price: '12.30', meta: { a: [1, 2] } }]);
  assert.equal(ann.name, 'Ann');
  assert.equal(ann.big, 9007199254740993n);
  assert.equal(ann.active, true);
  assert.ok(ann.createdAt instanceof Date && !Number.isNaN(ann.createdAt.getTime()));
  await db.insert(users).values([{ name: 'Bob', score: 5 }, { name: 'Cid', score: 9 }]);
  await db.insert(notes).values([{ userId: ann.id, body: 'one' }, { userId: ann.id, body: 'two' }]);

  const high = await db.select({ name: users.name }).from(users).where(and(gt(users.score, 4), eq(users.active, true))).orderBy(users.name);
  assert.deepEqual(high, [{ name: 'Bob' }, { name: 'Cid' }]);
  const joined = await db.select({ user: users.name, note: notes.body }).from(notes).innerJoin(users, eq(notes.userId, users.id)).orderBy(notes.body);
  assert.deepEqual(joined, [{ user: 'Ann', note: 'one' }, { user: 'Ann', note: 'two' }]);
  const updated = await db.update(users).set({ score: dsql`${users.score} + 1` }).where(eq(users.name, 'Bob')).returning({ score: users.score });
  assert.deepEqual(updated, [{ score: 6 }]);

  await assert.rejects(
    db.transaction(async (tx) => {
      await tx.delete(notes);
      throw new Error('undo');
    }),
    /undo/,
  );
  assert.equal((await db.select().from(notes)).length, 2);
  await db.transaction(async (tx) => {
    await tx.insert(notes).values({ userId: ann.id, body: 'three' });
  });
  assert.equal((await db.select().from(notes)).length, 3);
  const exec = await db.execute(dsql`SELECT count(*)::int AS n FROM d_notes`);
  assert.deepEqual(exec.rows, [{ n: 3 }]);
});

test('Drizzle relational queries', { skip }, async () => {
  const db = drizzle(client, { schema: { users, notes, usersRelations, notesRelations } });
  const found = await db.query.users.findFirst({ where: eq(users.name, 'Ann'), with: { notes: { columns: { body: true } } } });
  assert.equal(found?.name, 'Ann');
  assert.deepEqual(found?.notes.map((n) => n.body).sort(), ['one', 'three', 'two']);
});

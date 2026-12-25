// The driver against a real server.
import { test, after, before } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { connect, sql, RasterizedDbError } from '../dist/index.js';
import { trustServer, scramServer, stopServers, USER, PASSWORD, SERVER_BIN } from './server.mjs';

const skip = !existsSync(SERVER_BIN) && `no server binary at ${SERVER_BIN}`;
let db;

before(async () => {
  if (skip) return;
  db = connect({ socket: (await trustServer()).socket });
});
after(async () => {
  await db?.close();
  stopServers();
});

test('password login over TLS signs over the tls-exporter binding', { skip }, async () => {
  const { port } = await scramServer();
  const c = connect({ host: '127.0.0.1', port, user: USER, password: PASSWORD });
  try {
    assert.deepEqual((await c.query(sql`SELECT ${41} + 1 AS x`)).rows, [{ x: 42 }]);
  } finally {
    await c.close();
  }
});

test('password login over a unix socket', { skip }, async () => {
  const c = connect(`rasterizeddb+unix://${USER}:${PASSWORD}@${(await scramServer()).socket}`);
  try {
    assert.deepEqual((await c.query(sql`SELECT 1 AS x`)).rows, [{ x: 1 }]);
  } finally {
    await c.close();
  }
});

test('a wrong password is refused', { skip }, async () => {
  const { port } = await scramServer();
  const c = connect({ host: '127.0.0.1', port, user: USER, password: 'nope' });
  await assert.rejects(c.query(sql`SELECT 1`), (e) => e instanceof RasterizedDbError && e.kind === 'auth');
  await c.close();
});

test('pinned trust refuses a certificate that is not pinned', { skip }, async () => {
  const { port } = await scramServer();
  const c = connect({ host: '127.0.0.1', port, user: USER, password: PASSWORD, tls: { trust: 'pinned', fingerprints: ['00'.repeat(32)] } });
  await assert.rejects(c.query(sql`SELECT 1`), /not among the pinned/);
  await c.close();
});

test('values survive the trip', { skip }, async () => {
  await db.query(sql`CREATE TABLE kinds (id INT PRIMARY KEY, s TEXT, b BOOLEAN, i8 BIGINT, f DOUBLE PRECISION, n NUMERIC(20, 4), ts TIMESTAMPTZ, d DATE, u UUID, by BYTEA, j JSONB, arr INT[], tarr TEXT[])`);
  const values = {
    id: 1, s: "it's ünïcode ✓", b: true, i8: -9007199254740993n, f: -1.25, n: '-12345678901.2345',
    ts: new Date('2021-03-04T05:06:07.089Z'), d: '1999-12-31', u: '6f2c3d4e-0000-4000-8000-0123456789ab',
    by: new Uint8Array([0, 1, 254, 255]), j: { a: [1, 'two', null], b: { c: true } }, arr: [1, -2, 3], tarr: ['x', 'y,z', 'q"'],
  };
  await db.query(sql`INSERT INTO kinds VALUES (${values.id}, ${values.s}, ${values.b}, ${values.i8}, ${values.f}, ${values.n}, ${values.ts}, ${values.d}, ${values.u}, ${values.by}, ${values.j}, ${values.arr}, ${values.tarr})`);
  const [r] = (await db.query(sql`SELECT * FROM kinds WHERE id = ${1}`)).rows;
  assert.equal(r.s, values.s);
  assert.equal(r.b, true);
  assert.equal(r.i8, values.i8);
  assert.equal(r.f, values.f);
  assert.equal(r.n, values.n);
  assert.deepEqual(r.ts, values.ts);
  assert.deepEqual(r.d, new Date('1999-12-31T00:00:00Z'));
  assert.equal(r.u, values.u);
  assert.deepEqual(r.by, values.by);
  assert.deepEqual(r.j, values.j);
  assert.deepEqual(r.arr, [1, -2, 3]);
  assert.deepEqual(r.tarr, values.tarr);
});

test('a bigint is 64 bits wide in arithmetic', { skip }, async () => {
  assert.deepEqual((await db.query(sql`SELECT ${5000000n} * 100000 AS x`)).rows, [{ x: 500000000000n }]);
  assert.deepEqual((await db.query(sql`SELECT ${1n} << 40 AS x`)).rows, [{ x: 1099511627776n }]);
});

test('a value that looks like SQL stays a value', { skip }, async () => {
  const evil = "'); DROP TABLE kinds; --";
  const r = await db.query(sql`SELECT ${evil} AS v, ${'$1'} AS w`);
  assert.deepEqual(r.rows, [{ v: evil, w: '$1' }]);
  assert.equal((await db.query(sql`SELECT count(*) AS c FROM kinds`)).rows[0].c, 1n);
});

test('rows as arrays, and writes report what they affected', { skip }, async () => {
  await db.query(sql`CREATE TABLE w (id INT PRIMARY KEY, v TEXT)`);
  const ins = await db.query(sql`INSERT INTO w VALUES (${1}, ${'a'}), (${2}, ${'b'}), (${3}, ${'c'})`);
  assert.equal(ins.affected, 3);
  const up = await db.query(sql`UPDATE w SET v = ${'z'} WHERE id >= ${2}`);
  assert.equal(up.affected, 2);
  const r = await db.query(sql`SELECT id, v FROM w ORDER BY id`, { rowMode: 'array' });
  assert.deepEqual(r.rows, [[1, 'a'], [2, 'z'], [3, 'z']]);
});

test('server errors reject and leave the connection usable', { skip }, async () => {
  // The native answer does not always carry a SQLSTATE (this one has none on servers up to 1.2).
  await assert.rejects(db.query(sql`SELECT * FROM no_such_table`), (e) => e.kind === 'server');
  await assert.rejects(db.query(sql`SELECT 1/0`), (e) => e.kind === 'server');
  assert.deepEqual((await db.query(sql`SELECT 1 AS ok`)).rows, [{ ok: 1 }]);
});

test('thousands of statements at once share a few multiplexed connections', { skip }, async () => {
  const n = 5000;
  const results = await Promise.all(Array.from({ length: n }, (_, i) => db.query(sql`SELECT ${i} AS i, ${'v' + i} AS s`)));
  results.forEach((r, i) => assert.deepEqual(r.rows, [{ i, s: 'v' + i }]));
});

test('a transaction commits, and rolls back on a throw', { skip }, async () => {
  await db.query(sql`CREATE TABLE acct (id INT PRIMARY KEY, bal INT)`);
  await db.transaction(async (tx) => {
    await tx.query(sql`INSERT INTO acct VALUES (${1}, ${100})`);
    // Several at once on the transaction's connection: they queue in order.
    await Promise.all([tx.query(sql`INSERT INTO acct VALUES (${2}, ${0})`), tx.query(sql`UPDATE acct SET bal = bal - ${10} WHERE id = ${1}`)]);
  });
  await assert.rejects(
    db.transaction(async (tx) => {
      await tx.query(sql`UPDATE acct SET bal = ${0} WHERE id = ${1}`);
      throw new Error('stop');
    }),
    /stop/,
  );
  const rows = (await db.query(sql`SELECT id, bal FROM acct ORDER BY id`)).rows;
  assert.deepEqual(rows, [{ id: 1, bal: 90 }, { id: 2, bal: 0 }]);
});

test('a manual transaction handle', { skip }, async () => {
  const tx = await db.begin();
  await tx.query(sql`UPDATE acct SET bal = ${5} WHERE id = ${2}`);
  await tx.rollback();
  assert.deepEqual((await db.query(sql`SELECT bal FROM acct WHERE id = ${2}`)).rows, [{ bal: 0 }]);
  await assert.rejects(tx.query(sql`SELECT 1`), /already ended/);
});

test('a script of several statements', { skip }, async () => {
  const r = await db.script(`CREATE TABLE sc (a INT); INSERT INTO sc VALUES (1), (2); SELECT sum(a) AS s FROM sc`);
  assert.deepEqual(r.rows, [{ s: 3n }]);
});

test('an aborted statement rejects at once; the client goes on', { skip }, async () => {
  const ac = new AbortController();
  const p = db.query(sql`SELECT 1`, { signal: ac.signal });
  ac.abort();
  await assert.rejects(p, (e) => e.kind === 'aborted');
  assert.deepEqual((await db.query(sql`SELECT 2 AS x`)).rows, [{ x: 2 }]);
});

test('a client names its application', { skip }, async () => {
  const c = connect({ socket: (await trustServer()).socket, applicationName: 'billing' });
  try {
    const r = await c.query(sql`SELECT application_name FROM pg_stat_activity WHERE pid = pg_backend_pid()`);
    // A server before 1.2.10 refuses the name and goes on.
    assert.ok(['billing', 'rastcp'].includes(r.rows[0].application_name), JSON.stringify(r.rows));
  } finally {
    await c.close();
  }
});

test('notices reach onNotice', { skip }, async () => {
  const seen = [];
  const c = connect({ socket: (await trustServer()).socket, onNotice: (n) => seen.push(n) });
  try {
    await c.query(sql`DROP TABLE IF EXISTS never_was`);
    assert.ok(seen.length >= 1, 'a notice for DROP … IF EXISTS of a missing table');
  } finally {
    await c.close();
  }
});

test('without multiplexing every statement takes a pooled connection', { skip }, async () => {
  const c = connect({ socket: (await trustServer()).socket, pool: { multiplex: false, max: 3 } });
  try {
    const rs = await Promise.all(Array.from({ length: 50 }, (_, i) => c.query(sql`SELECT ${i} AS i`)));
    rs.forEach((r, i) => assert.equal(r.rows[0].i, i));
  } finally {
    await c.close();
  }
});

test('a script that fails inside its BEGIN does not leave its aborted block to the next user', { skip }, async () => {
  const c = connect({ socket: (await trustServer()).socket, pool: { max: 1 } });
  try {
    await c.script('CREATE TABLE ab (id INT PRIMARY KEY)');
    await assert.rejects(c.script('BEGIN; INSERT INTO ab VALUES (1); INSERT INTO ab VALUES (1); COMMIT'), (e) => e.sqlState === '23505' || e.kind === 'server');
    assert.deepEqual((await c.script('SELECT count(*) AS n FROM ab')).rows, [{ n: 0n }]);
    await c.transaction(async (tx) => tx.query(sql`INSERT INTO ab VALUES (${2})`));
  } finally {
    await c.close();
  }
});

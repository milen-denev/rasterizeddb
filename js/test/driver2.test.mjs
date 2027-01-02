// The driver's cancel, streaming, bulk insert, savepoints, failover and
// replicas; the WebSocket and Workers transports; Kysely's migrator.
import { test, after, before } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import net from 'node:net';
import tls from 'node:tls';
import { register } from 'node:module';
import { connect, sql, Client, RasterizedDbError } from '../dist/index.js';
import { websocketTransport } from '../dist/web.js';
import { trustServer, scramServer, namedTrustServer, tcpTrustServer, stopServers, USER, PASSWORD, SERVER_BIN } from './server.mjs';

const skip = !existsSync(SERVER_BIN) && `no server binary at ${SERVER_BIN}`;
let db;

before(async () => {
  if (skip) return;
  db = connect({ socket: (await trustServer()).socket });
  await db.query(sql`CREATE TABLE d2 (id INT PRIMARY KEY, v TEXT)`);
});
after(async () => {
  await db?.close();
  stopServers();
});

test('an aborted statement is stopped on the server, and the connection goes on', { skip }, async () => {
  const ac = new AbortController();
  const started = performance.now();
  setTimeout(() => ac.abort(), 100);
  await assert.rejects(db.query(sql`SELECT pg_sleep(${10}) AS s`, { signal: ac.signal }), (e) => e.kind === 'aborted' && e.sqlState === '57014');
  assert.ok(performance.now() - started < 3000, 'stopped long before the sleep ended');
  await assert.rejects(db.query(sql`SELECT pg_sleep(${10}) AS s`, { timeout: 100 }), (e) => e.kind === 'timeout' && e.sqlState === '57014');
  assert.deepEqual((await db.query(sql`SELECT ${1} AS x`)).rows, [{ x: 1 }]);
});

test('a stopped statement inside a transaction fails the block, and the transaction can still roll back', { skip }, async () => {
  const c = connect({ socket: (await trustServer()).socket, pool: { multiplex: false, max: 1 } });
  try {
    const tx = await c.begin();
    await tx.query(sql`INSERT INTO d2 VALUES (${900}, ${'x'})`);
    await assert.rejects(tx.query(sql`SELECT pg_sleep(${10}) AS s`, { timeout: 100 }), (e) => e.sqlState === '57014');
    await tx.rollback();
    assert.deepEqual((await c.query(sql`SELECT count(*) AS n FROM d2 WHERE id = ${900}`)).rows, [{ n: 0n }]);
  } finally {
    await c.close();
  }
});

test('a script can be stopped too', { skip }, async () => {
  await assert.rejects(db.script('SELECT pg_sleep(10)', { timeout: 100 }), (e) => e.kind === 'timeout' && e.sqlState === '57014');
});

test('bulkInsert takes arrays and async iterables, in batches, in one transaction', { skip }, async () => {
  async function* gen() {
    for (let i = 0; i < 2500; i++) yield [i, `v${i}`];
  }
  assert.equal(await db.bulkInsert('d2', ['id', 'v'], gen(), { batchSize: 700 }), 2500);
  assert.equal(await db.bulkInsert('d2', ['id', 'v'], [[5000, 'a'], [5001, null]]), 2);
  // One bad row: nothing of the call stays.
  await assert.rejects(db.bulkInsert('d2', ['id', 'v'], [[6000, 'ok'], [0, 'duplicate']]));
  assert.deepEqual((await db.query(sql`SELECT count(*) AS n FROM d2`)).rows, [{ n: 2502n }]);
});

test('stream pages through an ordered query in one snapshot', { skip }, async () => {
  const seen = [];
  for await (const row of db.stream(sql`SELECT id, v FROM d2 WHERE id < ${2500} ORDER BY id`, { pageSize: 300 })) seen.push(row.id);
  assert.equal(seen.length, 2500);
  assert.deepEqual(seen.slice(0, 3), [0, 1, 2]);
  assert.equal(new Set(seen).size, 2500);
  // Stopping early ends the transaction.
  let n = 0;
  for await (const _ of db.stream(sql`SELECT id FROM d2 ORDER BY id`, { pageSize: 10 })) if (++n === 15) break;
  assert.equal(n, 15);
  await assert.rejects(async () => {
    for await (const _ of db.stream(sql`SELECT id FROM d2`)) break;
  }, /ORDER BY/);
});

test('savepoints undo what a nested part did', { skip }, async () => {
  await db.transaction(async (tx) => {
    await tx.query(sql`INSERT INTO d2 VALUES (${7001}, ${'kept'})`);
    await assert.rejects(
      tx.savepoint(async (sp) => {
        await sp.query(sql`INSERT INTO d2 VALUES (${7002}, ${'undone'})`);
        throw new Error('inner');
      }),
      /inner/,
    );
    await tx.transaction(async (sp) => sp.query(sql`INSERT INTO d2 VALUES (${7003}, ${'nested ok'})`));
  });
  const rows = (await db.query(sql`SELECT id FROM d2 WHERE id > ${7000} ORDER BY id`)).rows;
  assert.deepEqual(rows, [{ id: 7001 }, { id: 7003 }]);
});

test('several hosts: a connection goes to the first that answers', { skip }, async () => {
  const { port } = await scramServer();
  const c = connect({ hosts: ['127.0.0.1:1', `127.0.0.1:${port}`], user: USER, password: PASSWORD });
  try {
    assert.deepEqual((await c.query(sql`SELECT ${2} AS x`)).rows, [{ x: 2 }]);
  } finally {
    await c.close();
  }
  const url = connect(`rasterizeddb://${USER}:${PASSWORD}@127.0.0.1:1,127.0.0.1:${port}/`);
  try {
    assert.deepEqual((await url.query(sql`SELECT ${3} AS x`)).rows, [{ x: 3 }]);
  } finally {
    await url.close();
  }
});

test('reads go to a replica only when asked', { skip }, async () => {
  const replica = await namedTrustServer('replica');
  // The "replica" is a server of its own here, so what it answers shows where a read went.
  const seed = connect({ socket: replica.socket });
  await seed.query(sql`CREATE TABLE whoami (name TEXT)`);
  await seed.query(sql`INSERT INTO whoami VALUES (${'replica'})`);
  await seed.close();
  await db.query(sql`CREATE TABLE whoami (name TEXT)`);
  await db.query(sql`INSERT INTO whoami VALUES (${'primary'})`);
  const c = connect({ socket: (await trustServer()).socket, replicas: [{ socket: replica.socket }] });
  try {
    assert.deepEqual((await c.query(sql`SELECT name FROM whoami`)).rows, [{ name: 'primary' }]);
    assert.deepEqual((await c.query(sql`SELECT name FROM whoami`, { replica: true })).rows, [{ name: 'replica' }]);
    assert.deepEqual((await c.replica().query(sql`SELECT name FROM whoami`)).rows, [{ name: 'replica' }]);
  } finally {
    await c.close();
  }
});

test('inet, cidr and SHOW SESSIONS come back whole', { skip }, async () => {
  const { rows } = await db.query({ sql: "SELECT inet '10.0.0.1' AS a, inet '2001:db8::1/64' AS b, cidr '10.1.2.3/32' AS c" });
  assert.deepEqual(rows, [{ a: '10.0.0.1', b: '2001:db8::1/64', c: '10.1.2.3/32' }]);
  // DESCRIBE once named one column of thirteen, and reading the row threw.
  const sessions = await db.query({ sql: 'SHOW SESSIONS' });
  assert.equal(sessions.columns.length, 13);
  assert.ok(sessions.rows.length >= 1);
  assert.equal(Object.keys(sessions.rows[0]).length, 13);
});

test("one caller's settings are not the next caller's", { skip }, async () => {
  const own = connect({ socket: (await trustServer()).socket, pool: { multiplex: false, max: 1 } });
  try {
    const before = (await own.query({ sql: 'SHOW search_path' })).rows;
    await own.query({ sql: 'SET search_path = elsewhere' });
    assert.deepEqual((await own.query({ sql: 'SHOW search_path' })).rows, before);
  } finally {
    await own.close();
  }
});

test('the server version', { skip }, async () => {
  const v = await db.serverVersion();
  assert.match(v.version, /^\d+\.\d+\.\d+$/);
  assert.ok(v.major >= 1);
});

// ----------------------------------------------------------- transports

test('the WebSocket transport, through a bridge to the unix socket', { skip: skip || (typeof WebSocket === 'undefined' && 'no WebSocket in this Node') }, async () => {
  const { WebSocketServer } = await import('ws');
  const { socket } = await trustServer();
  const wss = new WebSocketServer({ port: 0, host: '127.0.0.1' });
  await new Promise((r) => wss.once('listening', r));
  wss.on('connection', (ws) => {
    const s = net.connect({ path: socket });
    ws.on('message', (data) => s.write(data));
    s.on('data', (d) => ws.send(d));
    s.on('close', () => ws.close());
    ws.on('close', () => s.destroy());
  });
  const c = new Client({ transport: websocketTransport(`ws://127.0.0.1:${wss.address().port}`) }, websocketTransport('ws://unused'));
  try {
    const rs = await Promise.all(Array.from({ length: 50 }, (_, i) => c.query(sql`SELECT ${i} AS i, ${'é' + i} AS s`)));
    rs.forEach((r, i) => assert.deepEqual(r.rows, [{ i, s: 'é' + i }]));
    await c.transaction((tx) => tx.query(sql`SELECT 1`));
  } finally {
    await c.close();
    wss.close();
  }
});

test('the Workers transport, with cloudflare:sockets played by Node TLS', { skip }, async () => {
  const { port } = await tcpTrustServer();
  // `cloudflare:sockets` resolves to a stand-in: a Node TLS socket behind Web streams.
  const shim = `
    import tls from 'node:tls';
    import { Readable, Writable } from 'node:stream';
    export function connect(address, options) {
      const s = tls.connect({ host: address.hostname, port: address.port, rejectUnauthorized: false, minVersion: 'TLSv1.3' });
      const opened = new Promise((resolve, reject) => { s.once('secureConnect', resolve); s.once('error', reject); });
      return { readable: Readable.toWeb(s), writable: Writable.toWeb(s), opened, close: async () => s.destroy() };
    }`;
  register(
    'data:text/javascript,' +
      encodeURIComponent(`
      export async function resolve(specifier, context, next) {
        if (specifier === 'cloudflare:sockets') return { url: 'data:text/javascript,' + ${JSON.stringify(encodeURIComponent(shim))}, shortCircuit: true };
        return next(specifier, context);
      }`),
  );
  const cf = await import('../dist/cloudflare.js');
  const c = cf.connect({ host: '127.0.0.1', port, pool: { max: 2 } });
  try {
    const rs = await Promise.all(Array.from({ length: 20 }, (_, i) => c.query(sql`SELECT ${i} AS i`)));
    rs.forEach((r, i) => assert.deepEqual(r.rows, [{ i }]));
    await c.transaction(async (tx) => {
      await tx.query(sql`CREATE TABLE cfw (id INT PRIMARY KEY)`);
      await tx.query(sql`INSERT INTO cfw VALUES (${1})`);
    });
    assert.deepEqual((await c.query(sql`SELECT id FROM cfw`)).rows, [{ id: 1 }]);
    // A password login cannot sign over a Workers socket.
    const p = cf.connect({ host: '127.0.0.1', port, user: 'u', password: 'p' });
    await assert.rejects(p.query(sql`SELECT 1`), (e) => e instanceof RasterizedDbError && e.kind === 'auth');
    await p.close();
  } finally {
    await c.close();
  }
});

// ---------------------------------------------------------------- Kysely

test("Kysely's migrator takes its lock and runs each migration once", { skip }, async () => {
  const { Kysely, sql: ksql } = await import('kysely');
  // Kysely 0.29 moved the migrator to its own entry point.
  const Migrator = (await import('kysely')).Migrator ?? (await import('kysely/migration')).Migrator;
  const { RasterizedDbDialect } = await import('../dist/kysely.js');
  const k = new Kysely({ dialect: new RasterizedDbDialect({ client: connect({ socket: (await trustServer()).socket }) }) });
  const migrations = {
    '001_people': {
      up: (db) => db.schema.createTable('k_people').addColumn('id', 'integer', (c) => c.primaryKey()).addColumn('name', 'text').execute(),
      down: (db) => db.schema.dropTable('k_people').execute(),
    },
    '002_age': {
      up: (db) => db.schema.alterTable('k_people').addColumn('age', 'integer').execute(),
      down: (db) => db.schema.alterTable('k_people').dropColumn('age').execute(),
    },
  };
  const migrator = new Migrator({ db: k, provider: { getMigrations: async () => migrations } });
  try {
    const first = await migrator.migrateToLatest();
    assert.equal(first.error, undefined, String(first.error));
    assert.deepEqual(first.results.map((r) => [r.migrationName, r.status]), [['001_people', 'Success'], ['002_age', 'Success']]);
    const again = await migrator.migrateToLatest();
    assert.equal(again.error, undefined);
    assert.deepEqual(again.results, []);
    await k.insertInto('k_people').values({ id: 1, name: 'Ann', age: 30 }).execute();
    // Streaming an ordered select.
    const rows = [];
    for await (const r of k.selectFrom('k_people').selectAll().orderBy('id').stream(1)) rows.push(r);
    assert.deepEqual(rows, [{ id: 1, name: 'Ann', age: 30 }]);
    // Two migrators at once: the lock lets one run the migration, and the other finds it done.
    const k2 = new Kysely({ dialect: new RasterizedDbDialect({ client: connect({ socket: (await trustServer()).socket }) }) });
    const more = { ...migrations, '003_pets': { up: (db) => db.schema.createTable('k_pets').addColumn('id', 'integer', (c) => c.primaryKey()).execute(), down: (db) => db.schema.dropTable('k_pets').execute() } };
    const both = await Promise.all([k, k2].map((d) => new Migrator({ db: d, provider: { getMigrations: async () => more } }).migrateToLatest()));
    await k2.destroy();
    assert.deepEqual(both.map((r) => r.error), [undefined, undefined]);
    assert.deepEqual(both.map((r) => r.results.length).sort(), [0, 1]);
    await new Migrator({ db: k, provider: { getMigrations: async () => more } }).migrateDown();
    const down = await migrator.migrateDown();
    assert.equal(down.error, undefined, String(down.error));
    const cols = await ksql`SELECT column_name FROM information_schema.columns WHERE table_name = 'k_people'`.execute(k);
    assert.ok(!cols.rows.some((c) => c.column_name === 'age'));
  } finally {
    await k.destroy();
  }
});

test('a connection that closes before the column names came leaves no rejection behind', { skip }, async () => {
  const unhandled = [];
  const note = (e) => unhandled.push(e);
  const describe = Client.prototype.describe;
  const db = connect({ socket: (await trustServer()).socket });
  process.on('unhandledRejection', note);
  try {
    await db.query(sql`CREATE TABLE late_names (n TEXT)`);
    // The names are asked for beside the statement; here that answer fails after the statement's own came.
    Client.prototype.describe = function (...a) {
      return describe.apply(this, a).then(() => new Promise((_, no) => setTimeout(() => no(new Error('connection closed')), 20)));
    };
    assert.equal((await db.query(sql`INSERT INTO late_names VALUES (${'x'})`)).affected, 1);
    await new Promise((r) => setTimeout(r, 60));
    assert.deepEqual(unhandled, []);
  } finally {
    Client.prototype.describe = describe;
    process.off('unhandledRejection', note);
    await db.close();
  }
});

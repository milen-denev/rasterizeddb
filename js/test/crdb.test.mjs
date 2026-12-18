// .crdb files against a real server: a table's rows out to a file and into another table.
import { test, after, before } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, statSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { connect, sql, exportCrdb, importCrdb, crdbInfo, crdbVerify } from '../dist/index.js';
import { trustServer, stopServers, SERVER_BIN } from './server.mjs';

const skip = !existsSync(SERVER_BIN) && `no server binary at ${SERVER_BIN}`;
const path = join(tmpdir(), `rdbjs_${process.pid}.crdb`);
let db;

before(async () => {
  if (skip) return;
  db = connect({ socket: (await trustServer()).socket });
});
after(async () => {
  await db?.close();
  stopServers();
  rmSync(path, { force: true });
});

test('a file carries rows out of a table and into another', { skip }, async () => {
  await db.query(sql`CREATE TABLE spool (id BIGINT NOT NULL, dev UUID, note TEXT) USING column_only`);
  await db.query(sql`INSERT INTO spool SELECT i, md5(i::text)::uuid, 'n' || (i % 50) FROM generate_series(1, 30000) i`);
  await db.query(sql`CREATE TABLE kept (id BIGINT NOT NULL, dev UUID, note TEXT, site TEXT, taken_at TIMESTAMPTZ) USING column_only`);
  const fileId = Uint8Array.from({ length: 16 }, (_, i) => i + 1);
  const written = await exportCrdb(db, 'spool', path, { drain: true, meta: Uint8Array.of(1, 2, 3), fileId });
  assert.equal(written.rows, 30000);
  assert.equal(written.bytes, statSync(path).size);
  assert.equal(written.fileId, '0102030405060708090a0b0c0d0e0f10');
  assert.ok(!existsSync(`${path}.part`));
  assert.deepEqual((await db.query(sql`SELECT count(*) AS n FROM spool`)).rows, [{ n: 0n }]);

  const info = await crdbInfo(path);
  assert.deepEqual([info.fileId, info.rows, info.table], [written.fileId, 30000, 'spool']);
  assert.deepEqual([...info.meta], [1, 2, 3]);
  assert.deepEqual(info.columns.map((c) => c.name), ['id', 'dev', 'note']);
  assert.ok(Math.abs(info.madeAt.getTime() - Date.now()) < 600_000);
  assert.equal(await crdbVerify(path), written.sha256);

  const options = { once: true, set: { site: 'north' }, setNow: ['taken_at'] };
  assert.deepEqual(await importCrdb(db, 'kept', path, options), { rows: 30000, repeat: false });
  assert.deepEqual(await importCrdb(db, 'kept', path, options), { rows: 0, repeat: true });
  const check = await db.query(sql`SELECT count(*) AS n, sum(id) AS s, count(DISTINCT site) AS sites, count(taken_at) AS stamped FROM kept`, { rowMode: 'array' });
  assert.deepEqual(check.rows[0].map(Number), [30000, 450015000, 1, 30000]);
  // Nothing made for the calls outlives them.
  assert.deepEqual((await db.query(sql`SELECT count(*) AS n FROM pg_class WHERE relname LIKE 'rdb_crdb_pieces_%'`)).rows, [{ n: 0n }]);
});

test('a file that is not one is refused, and a failed import leaves the table as it was', { skip }, async () => {
  const junk = `${path}.junk`;
  writeFileSync(junk, 'not a file of rows');
  try {
    await assert.rejects(importCrdb(db, 'kept', junk), (e) => e.kind === 'usage');
    await assert.rejects(crdbInfo(junk), (e) => e.kind === 'usage');
  } finally {
    rmSync(junk, { force: true });
  }
  // A column the table does not have refuses the file.
  await db.query(sql`CREATE TABLE narrow (id BIGINT NOT NULL) USING column_only`);
  await assert.rejects(importCrdb(db, 'narrow', path), (e) => e.sqlState === '42703');
  assert.deepEqual((await db.query(sql`SELECT count(*) AS n FROM narrow`)).rows, [{ n: 0n }]);
});

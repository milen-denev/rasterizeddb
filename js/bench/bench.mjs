// This client (native protocol) against node-postgres (pgwire) on one server,
// both over unix sockets. Rounds alternate A/B so load elsewhere on the box
// falls on both alike. `npm run build && node bench/bench.mjs`.
import pg from 'pg';
import { spawn } from 'node:child_process';
import { existsSync, mkdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { connect, sql } from '../dist/index.js';
import { SERVER_BIN } from '../test/server.mjs';

const dir = `/tmp/rdbjs_bench_${process.pid}`;
mkdirSync(join(dir, 'db'), { recursive: true });
const server = spawn(SERVER_BIN, [
  '--location', join(dir, 'db'), '--protocol', 'both', '--log-level', 'error',
  '--rdb-socket', join(dir, 'n.sock'), '--rdb-tcp', 'off', '--rdb-socket-auth', 'trust',
  '--pg-socket-dir', dir, '--pg-port', '5999', '--pg-tcp', 'off', '--pg-socket-auth', 'trust', '--pg-tls', 'disable',
], { stdio: 'ignore' });
process.on('exit', () => {
  server.kill();
  rmSync(dir, { recursive: true, force: true });
});
for (let i = 0; i < 300 && !(existsSync(join(dir, 'n.sock')) && existsSync(join(dir, '.s.PGSQL.5999'))); i++) await new Promise((r) => setTimeout(r, 100));
await new Promise((r) => setTimeout(r, 300));

// The same role on both sides: node-postgres logs in as the bootstrap superuser.
const rdb = connect({ socket: join(dir, 'n.sock'), user: 'rasterized' });
const pool = new pg.Pool({ host: dir, port: 5999, user: 'rasterized', database: 'postgres', max: 16 });

await rdb.query(sql`CREATE TABLE bench (id INT PRIMARY KEY, name TEXT, email TEXT, score DOUBLE PRECISION, active BOOLEAN, created TIMESTAMPTZ, n BIGINT, note TEXT)`);
const rows = Array.from({ length: 2000 }, (_, i) => [i, `user ${i}`, `u${i}@example.com`, i * 1.5, i % 2 === 0, new Date(1700000000000 + i * 1000), BigInt(i) * 1000n, 'x'.repeat(40)]);
for (let i = 0; i < rows.length; i += 200) {
  const chunk = rows.slice(i, i + 200);
  const values = chunk.map((_, j) => `(${Array.from({ length: 8 }, (_, k) => `$${j * 8 + k + 1}`).join(', ')})`).join(', ');
  await rdb.query({ sql: `INSERT INTO bench VALUES ${values}`, params: chunk.flat() });
}

const scenarios = {
  'point select, 64 at once': {
    n: 20000,
    rdb: async (n) => {
      let i = 0;
      await Promise.all(Array.from({ length: 64 }, async () => {
        while (i < n) await rdb.query(sql`SELECT id, name, email FROM bench WHERE id = ${i++ % 2000}`);
      }));
    },
    pg: async (n) => {
      let i = 0;
      await Promise.all(Array.from({ length: 64 }, async () => {
        while (i < n) await pool.query('SELECT id, name, email FROM bench WHERE id = $1', [i++ % 2000]);
      }));
    },
  },
  'point select, one at a time': {
    n: 4000,
    rdb: async (n) => { for (let i = 0; i < n; i++) await rdb.query(sql`SELECT id, name, email FROM bench WHERE id = ${i % 2000}`); },
    pg: async (n) => { for (let i = 0; i < n; i++) await pool.query('SELECT id, name, email FROM bench WHERE id = $1', [i % 2000]); },
  },
  '1000 rows x 8 columns': {
    n: 200,
    rdb: async (n) => { for (let i = 0; i < n; i++) await rdb.query(sql`SELECT * FROM bench WHERE id < ${1000}`); },
    pg: async (n) => { for (let i = 0; i < n; i++) await pool.query('SELECT * FROM bench WHERE id < $1', [1000]); },
  },
};

const time = async (fn, n) => {
  const t = performance.now();
  await fn(n);
  return performance.now() - t;
};
const median = (a) => a.slice().sort((x, y) => x - y)[Math.floor(a.length / 2)];
for (const [name, s] of Object.entries(scenarios)) {
  await s.rdb(Math.ceil(s.n / 10));
  await s.pg(Math.ceil(s.n / 10));
  const a = [], b = [];
  for (let r = 0; r < 5; r++) {
    a.push(await time(s.rdb, s.n));
    b.push(await time(s.pg, s.n));
  }
  const ra = median(a), rb = median(b);
  console.log(`${name.padEnd(30)} rasterizeddb ${((s.n / ra) * 1000).toFixed(0).padStart(7)}/s   pg ${((s.n / rb) * 1000).toFixed(0).padStart(7)}/s   ${(rb / ra).toFixed(2)}x`);
}
await rdb.close();
await pool.end();
process.exit(0);

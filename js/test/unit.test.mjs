// Tests that need no server.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { sql, join, raw, RasterizedDbError, IntervalValue } from '../dist/index.js';
import { scanSql } from '../dist/core/sqlscan.js';
import { literalString } from '../dist/core/literals.js';
import { renderStatement, writeStatement, readRows, rowBuilder } from '../dist/core/protocol.js';
import { cidrText, parseArrayText, decimalText, DEFAULT_DECODE, Tag } from '../dist/core/values.js';
import { parseUrl, resolveConfig } from '../dist/core/config.js';
import { Writer } from '../dist/core/bytes.js';
import { leavesSessionState } from '../dist/core/client.js';
import { normalDefault } from '../dist/orm/migrate.js';
import { nodeTransport } from '../dist/index.js';

test('placeholders are found outside strings, identifiers, comments and dollar quotes', () => {
  const s = scanSql(`SELECT $1, '$2', "$3", E'\\'$4', $$ $5 $$, $tag$ $6 $tag$ -- $7\n /* $8 /* $9 */ */ $10, x$11`);
  assert.deepEqual(s.spans.map((x) => x.param + 1), [1, 10]);
  assert.equal(s.paramCount, 10);
  assert.equal(s.secondStatementAt, -1);
});

test('placeholder spans count UTF-8 bytes', () => {
  const s = scanSql(`SELECT 'é', $1`);
  // S E L E C T space ' é(2 bytes) ' , space = 13 bytes before $1
  assert.equal(s.spans[0].start, 13);
  assert.equal(s.spans[0].end, 15);
});

test('a second statement is seen; a trailing comment or semicolon is not one', () => {
  assert.ok(scanSql('SELECT 1; SELECT 2').secondStatementAt > 0);
  assert.equal(scanSql('SELECT 1; -- done').secondStatementAt, -1);
  assert.equal(scanSql('SELECT 1;  ').secondStatementAt, -1);
  assert.equal(scanSql("SELECT ';' ").secondStatementAt, -1);
});

test('literals', () => {
  assert.equal(literalString("O'Brien"), "'O''Brien'");
  assert.equal(literalString(-5), '(-5)');
  assert.equal(literalString(-5n), '(-5)');
  assert.equal(literalString(1.5), '1.5');
  assert.equal(literalString(NaN), "'NaN'");
  assert.equal(literalString(null), 'NULL');
  assert.equal(literalString(undefined), 'NULL');
  assert.equal(literalString(true), 'true');
  assert.equal(literalString(new Date('2024-01-02T03:04:05.006Z')), "'2024-01-02 03:04:05.006+00'");
  assert.equal(literalString(new Uint8Array([0, 255])), "'\\x00ff'");
  assert.equal(literalString(['a', 'b"c', null, 1]), `'{"a","b\\"c",NULL,1}'`);
  assert.equal(literalString({ a: "it's" }), `'{"a":"it''s"}'`);
  assert.equal(literalString(new IntervalValue(1, 2, 3)), "'1 mons 2 days 3 microseconds'");
  assert.throws(() => literalString('a\0b'), RasterizedDbError);
});

test('tagged templates flatten nested fragments', () => {
  const where = sql`id = ${5}`;
  const q = sql`SELECT * FROM t WHERE ${where} AND name IN (${join(['a', 'b'])}) ${raw('ORDER BY id')}`;
  assert.deepEqual(q.toStatement(), { sql: 'SELECT * FROM t WHERE id = $1 AND name IN ($2, $3) ORDER BY id', params: [5, 'a', 'b'] });
  assert.equal(renderStatement(q.toStatement()), "SELECT * FROM t WHERE id = 5 AND name IN ('a', 'b') ORDER BY id");
});

test('the EXEC form: text, literals, spans', () => {
  const w = new Writer(16);
  writeStatement(w, { sql: 'SELECT $1, $1, $2', params: [7, 'x'] }, true);
  const b = w.take();
  const dv = new DataView(b.buffer);
  assert.equal(new TextDecoder().decode(b.subarray(0, 6)), '\x01EXEC;');
  const sqlLength = dv.getUint32(6, true);
  assert.equal(new TextDecoder().decode(b.subarray(10, 10 + sqlLength)), 'SELECT $1, $1, $2');
  let at = 10 + sqlLength;
  assert.equal(dv.getUint16(at, true), 2);
  at += 2;
  const lits = [];
  for (let i = 0; i < 2; i++) {
    const n = dv.getUint32(at, true);
    lits.push(new TextDecoder().decode(b.subarray(at + 4, at + 4 + n)));
    at += 4 + n;
  }
  assert.deepEqual(lits, ['7', "'x'"]);
  assert.equal(dv.getUint16(at, true), 3);
  // Without EXEC: the values written in.
  const t = new Writer(16);
  writeStatement(t, { sql: 'SELECT $1, $2', params: [7, "it's"] }, false);
  assert.equal(new TextDecoder().decode(t.take()), "SELECT 7, 'it''s'");
});

// `$1 * 100000` with 5000000n was "integer out of range". `@` is where a
// bigint is cast, `#` where only a NaN is; the Rust client's cases.
test('a bigint keeps its type where no column says it', () => {
  for (const marked of [
    'SELECT $1@ / 2',
    'SELECT 2 * -$1@',
    'SELECT ($1@) / 2, a FROM t',
    'SELECT DISTINCT a, $1@ AS c FROM t',
    'SELECT 1 UNION ALL SELECT $1@',
    'SELECT coalesce($1@, 0), to_hex($1@), sum(coalesce(a, $1#)) FROM t',
    'SELECT coalesce($1@, 0) /* c */ * 9 FROM t',
    'SELECT 9 * (abs($1@)), 9 * abs($1@) FROM t',
    'SELECT CASE WHEN a = $1 THEN $1@ ELSE $1@ END, $1@ FROM t',
    'SELECT CASE WHEN a THEN $1@ END / 2 FROM t',
    'SELECT ARRAY[$1#, 2]',
    'SELECT x.p / 2 FROM (VALUES (1, $1@), (2, $1@)) x(id, p)',
    'SELECT a IS DISTINCT FROM $1, $1@ FROM t',
    "SELECT 'é''s (' || a, $1@ -- don't (\n FROM t",
    'SELECT a FROM t WHERE b = $1@ * 100000 AND c = $1',
    'SELECT a FROM t GROUP BY coalesce(a, $1@) HAVING sum(a) / $1@ > $1 AND coalesce(a, $1@) * 2 > 5',
    'SELECT coalesce(a, $1@) * 2, sum(a * $1#) * $1@ FROM t GROUP BY coalesce(a, $1@) ORDER BY coalesce(a, $1@)',
    'SELECT a FROM t WHERE b = coalesce($1#, 0) AND c = coalesce($1@, 0) * 2',
    'SELECT round($1@, 2), round(a, $1), trunc(a / $1@, $1 + 1) * 2 FROM t',
    'SELECT n AS offset, a AS limit, $1@ / 2 FROM t',
    'CREATE TABLE u AS SELECT $1@ AS n',
    "SELECT a FROM t WHERE d < '2026-01-01'::date + $1 AND e > now() - interval '1 day' * $1 AND f < $1 * INTERVAL '1 day'",
    "SELECT date '2026-01-01' + $1@ * 2, 1 / $1@ * interval '1 day', '5'::int * $1@, b.date + $1@ FROM b",
    'UPDATE t SET p = $1@ / 2, q = $1 WHERE id = $1',
    'UPDATE t SET p = q + $1@ WHERE id = $1',
    'UPDATE t SET p = p + $1@ / 2',
    'INSERT INTO t (a, b) VALUES ($1, $1@ / 2), ($1, coalesce($1#, 0)) RETURNING a + $1@',
    'SELECT * FROM t WHERE id = $1 AND $1 < b AND c IN ($1, $1) AND d BETWEEN $1 AND $1',
    'SELECT * FROM t WHERE (a, b) > ($1, $1) AND c = ($1) AND d = ANY ($1) AND e = -$1',
    'SELECT * FROM t ORDER BY a, $1 LIMIT $1 OFFSET ($1 - 1) * $1',
    'SELECT * FROM generate_series(1, $1) g',
    'SELECT lag(a, $1) OVER (ORDER BY b ROWS $1 PRECEDING), j -> $1, r[$1] FROM t',
    'SELECT now() - make_interval(days => $1), $1::int / 2',
    'UPDATE t SET a = 1, "n" = n + $1 WHERE id = $1',
    'INSERT INTO t VALUES ($1, -$1), ($1, $1) ON CONFLICT (a) DO UPDATE SET n = $1',
    'EXECUTE p($1, 2)',
  ]) {
    const text = marked.replace(/[@#]/g, '');
    const want = (value, bigint, alone) => marked.replaceAll('$1', value).replaceAll('@', bigint).replaceAll('#', alone);
    for (const [value, expected] of [
      [5n, want('5', '::bigint', '')],
      [-5n, want('(-5)', '::bigint', '')],
      [2n ** 64n, want('18446744073709551616', '', '')],
      [NaN, want("'NaN'", '::float8', '::float8')],
      [5, want('5', '', '')],
      [null, want('NULL', '', '')],
    ]) {
      const st = { sql: text, params: [value] };
      assert.equal(renderStatement(st), expected);
      const plain = new Writer(16);
      writeStatement(plain, st, false);
      assert.equal(new TextDecoder().decode(plain.take()), expected);
      assert.equal(renderExec(st), expected);
    }
  }
});

// `1 << 40` is 256 in 32 bits. A decimal is no operand of these.
test('a bigint is 64 bits wide beside a bit operator', () => {
  for (const marked of [
    'SELECT $1@ << 40, ($1@) >> 2, a << $1, sum($1@ << a), sum(a & $1) FROM t',
    'SELECT a & $1@, $1@ | a, a # $1@, ~$1@, a & -$1@, a & ($1@ | 1)',
    'UPDATE t SET mask = $1@ << a WHERE b = $1@ << 4 AND (c & $1@) <> 0 AND d = ~$1@',
    // Beside a column there `<<` is a network's operator to the server.
    'SELECT a FROM t WHERE b = $1 << a AND c = ($1@ << a)',
    "SELECT a FROM t WHERE b && $1 AND c ~ $1 AND d #- $1 AND e || $1 = 'x' AND f #> $1 = g",
  ]) {
    const text = marked.replaceAll('@', '');
    assert.equal(renderStatement({ sql: text, params: [1n] }), marked.replaceAll('$1', '1').replaceAll('@', '::bigint'));
    assert.equal(renderStatement({ sql: text, params: [NaN] }), text.replaceAll('$1', "'NaN'"));
  }
});

/** The text a server makes of a statement's EXEC form. */
function renderExec(st) {
  const w = new Writer(16);
  writeStatement(w, st, true);
  const b = w.take();
  const dv = new DataView(b.buffer);
  const text = (from, to) => new TextDecoder().decode(b.subarray(from, to));
  const start = 10;
  const length = dv.getUint32(6, true);
  let at = start + length;
  const literals = [];
  const count = dv.getUint16(at, true);
  at += 2;
  for (let i = 0; i < count; i++) {
    const n = dv.getUint32(at, true);
    literals.push(text(at + 4, at + 4 + n));
    at += 4 + n;
  }
  const spans = dv.getUint16(at, true);
  at += 2;
  let out = '';
  let from = 0;
  for (let i = 0; i < spans; i++, at += 10) {
    out += text(start + from, start + dv.getUint32(at, true)) + literals[dv.getUint16(at + 8, true)];
    from = dv.getUint32(at + 4, true);
  }
  assert.equal(at, b.length);
  return out + text(start + from, start + length);
}

test('more placeholders than values is refused', () => {
  assert.throws(() => writeStatement(new Writer(), { sql: 'SELECT $2', params: [1] }, true), /uses \$2/);
});

test('array literals', () => {
  assert.deepEqual(parseArrayText('{1,2,NULL,"a,b","q\\"x"}', undefined), ['1', '2', null, 'a,b', 'q"x']);
  assert.deepEqual(parseArrayText('{{1,2},{3,4}}', Number), [[1, 2], [3, 4]]);
  assert.deepEqual(parseArrayText('[0:1]={7,8}', Number), [7, 8]);
  assert.deepEqual(parseArrayText('{}', Number), []);
});

test('decimal text', () => {
  assert.equal(decimalText(12345n, 2), '123.45');
  assert.equal(decimalText(-5n, 3), '-0.005');
  assert.equal(decimalText(7, 0), '7');
});

function cell(tag, data) {
  const out = new Uint8Array(16 + data.length + 1);
  const dv = new DataView(out.buffer);
  dv.setUint32(0, data.length, true);
  out.set(data, 16);
  out[16 + data.length] = tag;
  return out;
}

function row(...cells) {
  const size = cells.reduce((n, c) => n + c.length, 0);
  const out = new Uint8Array(4 + size);
  new DataView(out.buffer).setUint32(0, size, true);
  let at = 4;
  for (const c of cells) {
    out.set(c, at);
    at += c.length;
  }
  return out;
}

test('native cells', () => {
  const i32 = new Uint8Array(4);
  new DataView(i32.buffer).setInt32(0, -7, true);
  const i64 = new Uint8Array(8);
  new DataView(i64.buffer).setBigInt64(0, 9007199254740993n, true);
  const num = new Uint8Array(17);
  new DataView(num.buffer).setBigInt64(0, -12345n, true);
  new DataView(num.buffer).setBigInt64(8, -1n, true);
  num[16] = 2;
  const ts = new Uint8Array(8);
  new DataView(ts.buffer).setBigInt64(0, 1704164645006000n, true);
  const date = new Uint8Array(4);
  new DataView(date.buffer).setInt32(0, 8767, false); // 2024-01-02
  const uuid = Uint8Array.from({ length: 16 }, (_, i) => i);
  const text = new TextEncoder().encode('héllo');
  const buf = row(cell(Tag.I32, i32), cell(Tag.I64, i64), cell(Tag.Numeric, num), cell(Tag.TimestampTz, ts), cell(Tag.Date, date), cell(Tag.Uuid, uuid), cell(Tag.String, text), cell(Tag.Null, new Uint8Array(0)));
  const build = rowBuilder(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h']);
  const [r] = readRows(buf, 0, build, DEFAULT_DECODE);
  assert.deepEqual(r, {
    a: -7, b: 9007199254740993n, c: '-123.45', d: new Date('2024-01-02T03:04:05.006Z'), e: new Date('2024-01-02T00:00:00Z'),
    f: '00010203-0405-0607-0809-0a0b0c0d0e0f', g: 'héllo', h: null,
  });
  const [t] = readRows(buf, 0, rowBuilder(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h']), { ...DEFAULT_DECODE, temporal: 'text', bigint: 'string' });
  assert.equal(t.b, '9007199254740993');
  assert.equal(t.d, '2024-01-02 03:04:05.006+00');
  assert.equal(t.e, '2024-01-02');
});

// The server's layout (`value_codec::parse_inet`): a family byte, sixteen
// address bytes with an IPv4 address in the first four, the prefix length.
// Reading the last four instead made every IPv4 address 0.0.0.0.
test('inet cells: IPv4, IPv6, and a prefix length', () => {
  const inet = (family, address, bits) => {
    const out = new Uint8Array(18);
    out[0] = family;
    out.set(address, 1);
    out[17] = bits;
    return cell(Tag.Inet, out);
  };
  const v6 = [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
  const mapped = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 1, 2, 3, 4];
  const buf = row(inet(4, [10, 0, 0, 1], 32), inet(4, [192, 168, 0, 0], 16), inet(6, v6, 128), inet(6, v6, 64), inet(6, mapped, 128), inet(4, [10, 1, 2, 3], 32));
  const post = [undefined, undefined, undefined, undefined, undefined, cidrText];
  const [r] = readRows(buf, 0, rowBuilder(['a', 'b', 'c', 'd', 'e', 'f'], post), DEFAULT_DECODE);
  assert.deepEqual(r, { a: '10.0.0.1', b: '192.168.0.0/16', c: '2001:db8::1', d: '2001:db8::1/64', e: '::ffff:1.2.3.4', f: '10.1.2.3/32' });
  assert.equal(cidrText('10.0.0.0/8'), '10.0.0.0/8');
  assert.equal(cidrText('::1'), '::1/128');
  assert.equal(cidrText(null), null);
});

// A connection whose session was changed must not go to the pool's next
// caller: without this one caller's SET ROLE would be another's.
test('statements that leave something in the session are known', () => {
  for (const s of ["SET ROLE bob", "  -- x\n/* y */ set search_path = a", 'SELECT 1; SET a.b = 1', 'RESET ALL', 'PREPARE p AS SELECT 1',
    "SELECT set_config('a.b', 'c', false)", 'SELECT pg_try_advisory_lock(1)', 'CREATE TEMP TABLE t (i INT)', 'create local temporary table t (i int)']) {
    assert.equal(leavesSessionState(s), true, s);
  }
  for (const s of ['UPDATE t\nSET x = 1', 'SET  LOCAL ROLE bob', 'SET TRANSACTION ISOLATION LEVEL SERIALIZABLE', 'SELECT pg_advisory_xact_lock(1)',
    'SELECT * FROM settings', "PREPARE TRANSACTION 'x'", 'CREATE TABLE temp (i INT)']) {
    assert.equal(leavesSessionState(s), false, s);
  }
  // A block's settings end with the block; its session lock does not.
  assert.equal(leavesSessionState('SET ROLE bob', true), false);
  assert.equal(leavesSessionState('COMMIT; SET ROLE bob', true), true);
  assert.equal(leavesSessionState(`SELECT "set_config"('a.b', 'c', false)`), true);
  assert.equal(leavesSessionState('SELECT pg_advisory_lock(1)', true), true);
});

test('a row with more cells than names is refused', () => {
  const one = new Uint8Array(4);
  const buf = row(cell(Tag.I32, one), cell(Tag.I32, one));
  assert.throws(() => readRows(buf, 0, rowBuilder(['a']), DEFAULT_DECODE), /more cells/);
  assert.throws(() => readRows(row(cell(Tag.I32, one)), 0, rowBuilder(['a', 'b']), DEFAULT_DECODE), /fewer cells/);
});

test('a column named __proto__ does not change the prototype', () => {
  const one = new Uint8Array(4);
  const [r] = readRows(row(cell(Tag.I32, one)), 0, rowBuilder(['__proto__']), DEFAULT_DECODE);
  assert.equal(Object.getPrototypeOf(r), Object.prototype);
  assert.equal(Object.getOwnPropertyDescriptor(r, '__proto__').value, 0);
});

test('connection URLs', () => {
  assert.deepEqual(parseUrl('rasterizeddb://al%40ce:p%3Ass@db.example:7000/app?trust=pinned&fingerprint=ab'), {
    user: 'al@ce', password: 'p:ss', host: 'db.example', port: 7000, database: 'app', tls: { trust: 'pinned', fingerprints: ['ab'] },
  });
  assert.deepEqual(parseUrl('unix:/run/rdb.sock'), { socket: '/run/rdb.sock' });
  assert.deepEqual(parseUrl('rasterizeddb+unix:///run/rdb.sock?database=x'), { socket: '/run/rdb.sock', database: 'x' });
  const c = resolveConfig({ url: 'rasterizeddb://u:p@h/d', pool: { max: 3 } }, nodeTransport);
  assert.equal(c.connection.login, 'password');
  assert.equal(c.pool.max, 3);
  assert.equal(resolveConfig({ socket: '/s', user: 'app' }, nodeTransport).connection.role, 'app');
  assert.throws(() => resolveConfig({ host: 'h', login: 'password', user: 'u' }, nodeTransport), /needs user and password/);
});

test('server errors keep their SQLSTATE; integrity errors without one are known by their words', () => {
  const e = RasterizedDbError.fromServer('relation "x" does not exist (SQLSTATE 42P01)');
  assert.equal(e.sqlState, '42P01');
  assert.equal(e.message, 'relation "x" does not exist');
  const u = RasterizedDbError.fromServer('duplicate key value violates unique constraint "k"');
  assert.equal(u.sqlState, '23505');
  assert.equal(u.code, 'P2002');
  // A client value that happens to hold the words does not count.
  assert.equal(RasterizedDbError.fromServer(`Column 'duplicate key value' not found`).sqlState, undefined);
});

test('unix socket URLs with credentials', () => {
  assert.deepEqual(parseUrl('rasterizeddb+unix://u:p%40w@/tmp/x/s.sock?database=d'), { socket: '/tmp/x/s.sock', database: 'd', user: 'u', password: 'p@w' });
});

test('a default is the same with and without the cast the server prints after it', () => {
  for (const shown of [`'USER'::o2_role`, `'USER'::"Role"`, `'USER'::app.role`, `'USER'::"My app"."Ro""le"`, `'USER'::character varying`, `'USER'::character varying(20)`, `('USER'::o2_role)`]) {
    assert.equal(normalDefault(shown), `'USER'`, shown);
  }
  assert.equal(normalDefault(`'{}'::o2_role[]`), `'{}'`);
  assert.equal(normalDefault(`'{}'::int4[]`), `'{}'`);
  assert.equal(normalDefault('1.50::numeric(10, 2)'), '1.50');
  assert.equal(normalDefault(`'a::b2'`), `'a::b2'`);
  assert.equal(normalDefault(`nextval('s'::regclass)`), `nextval('s'::regclass)`);
});

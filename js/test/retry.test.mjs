// What a server's or a gateway's update looks like to the client: which
// failures it hides, and which it may call safe to run again. Needs no server.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Client, RasterizedDbError } from '../dist/index.js';

const enc = new TextEncoder();
const dec = new TextDecoder();
const ACK = new Uint8Array([0]);
const errorAnswer = (text) => new Uint8Array([3, ...enc.encode(text)]);
/** A simple-form answer of PostgreSQL messages, each `[kind, body]`. */
const simple = (...messages) => {
  const out = [4];
  for (const [kind, body] of messages) {
    const b = enc.encode(body);
    const n = b.length + 4;
    out.push(kind.charCodeAt(0), n >>> 24, (n >>> 16) & 255, (n >>> 8) & 255, n & 255, ...b);
  }
  return new Uint8Array(out);
};
const EXACT = simple(['S', 'rdb.refusals\0exact\0'], ['Z', 'I']);

/**
 * A transport whose server is `answer(text, connection)`: it returns an
 * answer, or 'close' to end the connection instead. `requests` is all that
 * reached it.
 */
function fake(answer) {
  const requests = [];
  const channels = [];
  const transport = {
    name: 'fake',
    multiplex: true,
    refuse: false,
    async connect({ protocol }) {
      if (transport.refuse) throw new RasterizedDbError('transport', 'connection refused');
      const header = protocol === 'rastcp/2' ? 9 : 4;
      const n = channels.length;
      const channel = {
        binding: undefined,
        onData: () => {},
        onClose: () => {},
        close() {},
        write(data) {
          let at = 0;
          const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
          while (at < data.length) {
            const length = view.getUint32(at, true);
            const head = data.slice(at, at + header);
            const text = dec.decode(data.subarray(at + header, at + header + length));
            at += header + length;
            requests.push(text);
            const a = answer(text, n);
            queueMicrotask(() => {
              if (a === 'close') return channel.onClose();
              const frame = new Uint8Array(header + a.length);
              frame.set(head);
              new DataView(frame.buffer).setUint32(0, a.length, true);
              frame.set(a, header);
              channel.onData(frame);
            });
          }
        },
      };
      channels.push(channel);
      return channel;
    },
  };
  return { transport, requests, channels };
}

const client = (transport, more) => new Client({ host: 'h', login: 'trust', ...more }, transport);
const failure = async (p) => {
  try {
    await p;
  } catch (e) {
    return e;
  }
  return assert.fail('it did not fail');
};
/** Answers a statement's DESCRIBE with nothing known and the rest as `answer` says. */
const statements = (answer) => (text, n) => (text.startsWith('\x01DESCRIBE') ? errorAnswer('no') : answer(text, n));

// Catches a write run twice: sent, then lost, then called safe or sent again.
test('a statement lost after it was sent is reported, not sent again', async () => {
  const f = fake(statements(() => 'close'));
  const c = client(f.transport);
  const e = await failure(c.query({ sql: 'INSERT INTO t VALUES (1)' }));
  assert.equal(e.kind, 'transport');
  assert.equal(e.safeToRetry, false);
  assert.equal(f.requests.filter((r) => r.startsWith('INSERT')).length, 1);
  await c.close();
});

// Catches an error shown for a connection that closed while it was idle.
test('a statement whose connection closed before it left goes out on another', async () => {
  const f = fake(statements(() => ACK));
  const c = client(f.transport);
  await c.query({ sql: 'INSERT INTO t VALUES (1)' });
  const p = c.query({ sql: 'INSERT INTO t VALUES (2)' });
  // The query has taken the connection and not written yet.
  await Promise.resolve();
  f.channels[0].onClose();
  await p;
  assert.equal(f.channels.length, 2);
  assert.equal(f.requests.filter((r) => r === 'INSERT INTO t VALUES (2)').length, 1);
  await c.close();
});

test('a server that refuses connections ran nothing', async () => {
  const f = fake(() => ACK);
  f.transport.refuse = true;
  const c = client(f.transport);
  const e = await failure(c.query({ sql: 'INSERT INTO t VALUES (1)' }));
  assert.equal(e.kind, 'transport');
  assert.equal(e.safeToRetry, true);
  await c.close();
});

// Catches 57P03 trusted from a gateway before 1.2.10, which also said it of a
// statement that may have run.
test('57P03 is safe only when the gateway says its refusals are exact', async () => {
  for (const [notices, safe] of [[EXACT, true], [simple(['Z', 'I']), false], [errorAnswer('no such request'), false]]) {
    const f = fake(statements((text) => (text.startsWith('\x01NOTICES') ? notices : errorAnswer('57P03: shard 0 is held'))));
    const c = client(f.transport, { onNotice: () => {} });
    const e = await failure(c.query({ sql: 'INSERT INTO t VALUES (1)' }));
    assert.equal(e.sqlState, '57P03');
    assert.equal(e.message, 'shard 0 is held');
    assert.equal(e.safeToRetry, safe);
    await c.close();
  }
});

// Catches a script run a second time because its last statement was refused,
// while the ones before it had run.
test('57P03 inside a script is not safe', async () => {
  const held = ['E', 'SERROR\0C57P03\0Mheld\0\0'];
  for (const [messages, safe] of [[[held], true], [[['C', 'INSERT 0 1\0'], held], false]]) {
    const f = fake(statements((text) => (text.startsWith('\x01NOTICES') ? EXACT : simple(...messages, ['Z', 'I']))));
    const c = client(f.transport, { onNotice: () => {} });
    const e = await failure(c.script('INSERT INTO t VALUES (1); UPDATE t SET a = 1'));
    assert.equal(e.sqlState, '57P03');
    assert.equal(e.safeToRetry, safe);
    await c.close();
  }
});

test('57P01 is never safe; a conflict is', async () => {
  for (const [text, safe] of [
    ['57P01: terminating connection', false],
    ['the server is stopping (SQLSTATE 57P01)', false],
    ['08007: shard 0: lost', false],
    ['could not serialize access (SQLSTATE 40001)', true],
    ['deadlock detected (SQLSTATE 40P01)', true],
  ]) {
    const f = fake(statements((t) => (t.startsWith('\x01NOTICES') ? EXACT : errorAnswer(text))));
    const c = client(f.transport, { onNotice: () => {} });
    assert.equal((await failure(c.query({ sql: 'INSERT INTO t VALUES (1)' }))).safeToRetry, safe, text);
    await c.close();
  }
});

test('a transaction opens on another connection when a kept one has gone', async () => {
  const f = fake((text, n) => (text === 'BEGIN' && n === 1 ? 'close' : ACK));
  const c = client(f.transport, { pool: { multiplex: false } });
  await c.transaction((tx) => tx.script('x').catch(() => {})); // connection 0, not kept or kept
  f.channels.forEach((ch) => ch.onClose());
  await c.transaction(async () => {});
  assert.equal(f.channels.length, 3);
  await c.close();
});

// Catches a COMMIT whose answer was lost called safe to run again.
test('a lost COMMIT is not safe to retry', async () => {
  const f = fake((text) => (text === 'COMMIT' ? 'close' : ACK));
  const c = client(f.transport);
  const e = await failure(c.transaction(async () => {}));
  assert.equal(e.safeToRetry, false);
  assert.equal(f.requests.filter((r) => r === 'COMMIT').length, 1);
  await c.close();
});

test('a word before a colon is no code', () => {
  assert.equal(RasterizedDbError.fromServer('ERROR: it broke').sqlState, undefined);
  assert.equal(RasterizedDbError.fromServer('08006: shard 0 is down').sqlState, '08006');
  assert.equal(RasterizedDbError.fromServer('57P03: quoted (SQLSTATE P0001)').sqlState, 'P0001');
});

// Starts real servers for the tests from the binary RDB_SERVER_BIN names
// (default: ../target/release/rasterizeddb_core). Each runs under a bash
// watcher that kills it when this process goes away, so a killed test run
// leaves no server and no data directory behind.
import { spawn } from 'node:child_process';
import { existsSync, mkdirSync, rmSync } from 'node:fs';
import { createServer, connect } from 'node:net';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = fileURLToPath(new URL('.', import.meta.url));
export const SERVER_BIN = process.env.RDB_SERVER_BIN || resolve(here, '../../target/release/rasterizeddb_core');
export const USER = 'alice';
export const PASSWORD = 'hunter2';

const started = [];

function freePort() {
  return new Promise((res, rej) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => {
      const { port } = s.address();
      s.close(() => res(port));
    });
    s.on('error', rej);
  });
}

function probe(socket) {
  return new Promise((res) => {
    const c = connect(socket);
    c.on('connect', () => {
      c.destroy();
      res(true);
    });
    c.on('error', () => res(false));
  });
}

async function start(name, args, password, tcpPort) {
  if (!existsSync(SERVER_BIN)) throw new Error(`no server binary at ${SERVER_BIN}; set RDB_SERVER_BIN`);
  // Under /tmp: a unix socket's path must fit in 107 bytes.
  const dir = join('/tmp', `rdbjs_${name}_${process.pid}`);
  rmSync(dir, { recursive: true, force: true });
  mkdirSync(join(dir, 'db'), { recursive: true });
  const socket = join(dir, 's.sock');
  // Stopping the watcher (SIGTERM) or losing this process stops the server too.
  const watch =
    '"$@" & server=$!; ' +
    'trap \'kill $server 2>/dev/null; wait $server; rm -rf "$RDB_TEST_DIRECTORY"; exit 0\' TERM INT; ' +
    'while kill -0 $PPID 2>/dev/null && kill -0 $server 2>/dev/null; do sleep 1; done; ' +
    'if kill -0 $server 2>/dev/null; then kill $server; wait $server; rm -rf "$RDB_TEST_DIRECTORY"; exit 0; fi; wait $server';
  const child = spawn(
    '/bin/bash',
    ['-c', watch, 'server', SERVER_BIN, '--location', join(dir, 'db'), '--rdb-socket', socket, '--socket-mode', '600', '--log-level', 'warn', ...args],
    { env: { ...process.env, RDB_TEST_DIRECTORY: dir, ...(password ? { RASTERIZEDDB_PASSWORD: password } : {}) }, stdio: ['ignore', 'ignore', 'inherit'] },
  );
  started.push({ child, dir });
  for (let i = 0; i < 600; i++) {
    if (child.exitCode !== null) throw new Error(`the server exited with code ${child.exitCode}`);
    if (existsSync(socket) && (await probe(socket)) && (!tcpPort || (await probe({ host: '127.0.0.1', port: tcpPort })))) return socket;
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`the server did not open ${socket} within 60 s`);
}

let trust, scram;

/** A server whose unix socket lets anyone in. */
export async function trustServer() {
  trust ??= start('trust', ['--rdb-tcp', 'off', '--rdb-socket-auth', 'trust']);
  return { socket: await trust };
}

/** A server with a password: on the unix socket and on TCP (TLS). */
export async function scramServer() {
  scram ??= (async () => {
    const port = await freePort();
    const socket = await start('scram', ['--rdb-socket-auth', 'scram-sha-256', '--rdb-addr', '127.0.0.1', '--rdb-port', String(port), '--rdb-user', USER], PASSWORD, port);
    return { socket, port };
  })();
  return scram;
}

const named = new Map();

/** Another trust server of its own, by name (a replica, say). */
export async function namedTrustServer(name) {
  if (!named.has(name)) named.set(name, start(name, ['--rdb-tcp', 'off', '--rdb-socket-auth', 'trust']));
  return { socket: await named.get(name) };
}

let tcpTrust;

/** A trust server on TCP (TLS with a self-signed certificate) too. */
export async function tcpTrustServer() {
  tcpTrust ??= (async () => {
    const port = await freePort();
    const socket = await start('tcptrust', ['--rdb-socket-auth', 'trust', '--rdb-auth', 'trust', '--rdb-addr', '127.0.0.1', '--rdb-port', String(port)], undefined, port);
    return { socket, port };
  })();
  return tcpTrust;
}

export function stopServers() {
  for (const { child, dir } of started.splice(0)) {
    try {
      child.kill('SIGTERM');
    } catch {}
    // The watcher removes the directory once the server has exited; this is
    // only a fallback, and the server may still be writing there, so a
    // failure here is not an error of the test.
    setTimeout(() => {
      try {
        rmSync(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
      } catch {}
    }, 500).unref();
  }
}

process.on('exit', stopServers);

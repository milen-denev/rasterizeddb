import { RasterizedDbError } from './errors.js';
import type { Notice } from './protocol.js';
import type { BigIntMode } from './values.js';
import type { TlsOptions, Transport } from '../transport/types.js';
import type { ConnectionSettings } from './connection.js';

export interface PoolOptions {
  /** Connections for transactions (and for every statement when multiplexing is off). Default 10. */
  max?: number;
  /**
   * Run statements outside transactions on multiplexed (`rastcp/2`)
   * connections, many at once on each. Default true where the transport can.
   */
  multiplex?: boolean;
  /** How many multiplexed connections at most. Default 4. */
  multiplexConnections?: number;
  /** In-flight statements on a multiplexed connection before another is opened. Default 64. */
  multiplexDepth?: number;
  /** Milliseconds an idle transaction connection is kept. Default 20 000 (the server closes at 30 s). */
  idleTimeout?: number;
}

export interface QueryEvent {
  sql: string;
  params: readonly unknown[];
  durationMs: number;
  error?: Error;
}

export interface ClientConfig {
  /**
   * `rasterizeddb://user:password@host:61170/database?trust=any`, or
   * `rasterizeddb+unix:///path/to/socket?database=db`, or `unix:/path/to/socket`.
   * Fields given beside it take precedence.
   */
  url?: string;
  host?: string;
  port?: number;
  /** A unix socket path. */
  socket?: string;
  user?: string;
  password?: string;
  database?: string;
  /** The role a trust connection runs as. */
  role?: string;
  /** Default: `password` when a password is given, else `trust`. */
  login?: 'password' | 'peer' | 'trust';
  tls?: TlsOptions;
  pool?: PoolOptions;
  /** Milliseconds to open and log in a connection. Default 10 000. */
  connectTimeout?: number;
  /** Milliseconds to wait for a statement's answer before giving up. Default: none (the server's own limit applies). */
  statementTimeout?: number;
  /** How int8 and wider integers are returned. Default `bigint`. */
  bigint?: BigIntMode;
  /** How NUMERIC is returned. Default `string` (exact). */
  numeric?: 'string' | 'number';
  /** The largest answer accepted, in bytes. Default 1 GiB. */
  maxMessageSize?: number;
  onNotice?: (notice: Notice) => void;
  /** Called after every statement. */
  log?: (event: QueryEvent) => void;
  /** Overrides the transport the entry point chose. */
  transport?: Transport;
}

export interface ResolvedConfig {
  connection: ConnectionSettings;
  pool: Required<PoolOptions>;
  statementTimeout: number | undefined;
  bigint: BigIntMode;
  numeric: 'string' | 'number';
  log: ((e: QueryEvent) => void) | undefined;
  /** For messages: where the server is. */
  where: string;
}

export function parseUrl(url: string): Partial<ClientConfig> {
  if (url.startsWith('unix:') && !url.startsWith('unix://')) return { socket: url.slice(5) };
  if (url.startsWith('/')) return { socket: url };
  // A socket path where the host goes: `rasterizeddb+unix://user:pass@/run/rdb.sock?…`.
  const unix = /^(rasterizeddb|rdb)\+unix:\/\/(?:([^:@/]*)(?::([^@/]*))?@)?(\/[^?]*)(?:\?(.*))?$/.exec(url);
  if (unix) {
    const rest = parseUrl(`rasterizeddb+unix://${unix[4]}${unix[5] ? '?' + unix[5] : ''}`.replace('+unix://', '+unix://localhost'));
    if (unix[2]) rest.user = decodeURIComponent(unix[2]);
    if (unix[3]) rest.password = decodeURIComponent(unix[3]);
    return rest;
  }
  let u: URL;
  try {
    u = new URL(url);
  } catch {
    throw new RasterizedDbError('usage', `"${url}" is not a connection URL`);
  }
  const out: Partial<ClientConfig> = {};
  const scheme = u.protocol.replace(/:$/, '');
  if (!['rasterizeddb', 'rdb', 'rasterizeddb+unix', 'rdb+unix', 'unix'].includes(scheme)) {
    throw new RasterizedDbError('usage', `unknown URL scheme "${scheme}:"; use rasterizeddb:// or rasterizeddb+unix://`);
  }
  if (u.username) out.user = decodeURIComponent(u.username);
  if (u.password) out.password = decodeURIComponent(u.password);
  const q = u.searchParams;
  if (scheme.endsWith('unix')) {
    out.socket = decodeURIComponent(u.pathname);
  } else {
    if (u.hostname) out.host = u.hostname.replace(/^\[|\]$/g, '');
    if (u.port) out.port = Number(u.port);
    const db = decodeURIComponent(u.pathname.replace(/^\//, ''));
    if (db) out.database = db;
  }
  const get = (...names: string[]) => names.map((n) => q.get(n)).find((v) => v !== null) ?? undefined;
  const database = get('database', 'db');
  if (database) out.database = database;
  const role = get('role');
  if (role) out.role = role;
  const login = get('login');
  if (login) out.login = login as ClientConfig['login'];
  const socket = get('socket', 'host');
  if (socket?.startsWith('/')) out.socket = socket;
  const trust = get('trust', 'sslmode');
  const fingerprint = get('fingerprint', 'certificateFingerprint');
  if (trust || fingerprint) {
    out.tls = { trust: (trust as TlsOptions['trust']) ?? 'pinned' };
    if (fingerprint) out.tls.fingerprints = fingerprint.split(',');
  }
  const n = (name: string) => (q.get(name) !== null ? Number(q.get(name)) : undefined);
  if (n('connectTimeout') !== undefined) out.connectTimeout = n('connectTimeout');
  if (n('statementTimeout') !== undefined) out.statementTimeout = n('statementTimeout');
  const pool: PoolOptions = {};
  if (n('poolMax') !== undefined) pool.max = n('poolMax');
  if (q.get('multiplex') !== null) pool.multiplex = q.get('multiplex') !== 'false';
  if (Object.keys(pool).length) out.pool = pool;
  return out;
}

export function resolveConfig(input: ClientConfig | string, transport: Transport): ResolvedConfig {
  const given = typeof input === 'string' ? { url: input } : input;
  const fromUrl = given.url ? parseUrl(given.url) : {};
  const c: ClientConfig = { ...fromUrl, ...stripUndefined(given), tls: { ...fromUrl.tls, ...given.tls }, pool: { ...fromUrl.pool, ...given.pool } };
  const t = c.transport ?? transport;
  if (!c.socket && !c.host) c.host = '127.0.0.1';
  const login = c.login ?? (c.password !== undefined ? 'password' : 'trust');
  if (login === 'password' && (c.user === undefined || c.password === undefined)) {
    throw new RasterizedDbError('usage', 'a password login needs user and password');
  }
  if (login === 'peer' && c.user === undefined) throw new RasterizedDbError('usage', 'a peer login needs user');
  let role = c.role;
  // `user` with nothing to prove it by, on a server that asks for nothing: the role.
  if (login === 'trust' && role === undefined && c.user !== undefined) role = c.user;
  if (role !== undefined && login !== 'trust') {
    throw new RasterizedDbError('usage', 'role names the role of a trust connection; a password or peer login names its own with user');
  }
  const p = c.pool ?? {};
  return {
    connection: {
      host: c.socket ? undefined : c.host,
      port: c.socket ? undefined : (c.port ?? 61170),
      socket: c.socket,
      user: c.user,
      password: c.password,
      database: c.database,
      role,
      login,
      tls: c.tls ?? {},
      connectTimeout: c.connectTimeout ?? 10_000,
      maxMessageSize: c.maxMessageSize ?? 1024 * 1024 * 1024,
      onNotice: c.onNotice,
      transport: t,
    },
    pool: {
      max: Math.max(1, p.max ?? 10),
      multiplex: (p.multiplex ?? true) && t.multiplex,
      multiplexConnections: Math.max(1, p.multiplexConnections ?? 4),
      multiplexDepth: Math.max(1, p.multiplexDepth ?? 64),
      idleTimeout: Math.min(p.idleTimeout ?? 20_000, 25_000),
    },
    statementTimeout: c.statementTimeout,
    bigint: c.bigint ?? 'bigint',
    numeric: c.numeric ?? 'string',
    log: c.log,
    where: c.socket ?? `${c.host}:${c.port ?? 61170}`,
  };
}

function stripUndefined<T extends object>(o: T): Partial<T> {
  const out: Partial<T> = {};
  for (const [k, v] of Object.entries(o)) if (v !== undefined) (out as Record<string, unknown>)[k] = v;
  return out;
}

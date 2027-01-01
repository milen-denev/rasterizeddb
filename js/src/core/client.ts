/**
 * The driver: a pool of connections and the statements run on them.
 *
 * Statements outside a transaction go to multiplexed connections, where many
 * run at once on one socket and requests made in the same turn of the event
 * loop leave in one write. Transactions take a connection of their own.
 */
import { Writer, utf8 } from './bytes.js';
import { Connection, unsentError } from './connection.js';
import { RasterizedDbError } from './errors.js';
import { replicaConfig, resolveConfig, type ClientConfig, type ResolvedConfig } from './config.js';
import { quoteIdent } from './literals.js';
import { scanSql } from './sqlscan.js';
import {
  Answer, arrayRow, readRows, readSimple, renderStatement, rowBuilder, takeNotices, u64At, writeStatement,
  type ColumnInfo, type RowBuilder, type Statement,
} from './protocol.js';
import { Sql } from './sql.js';
import { arrayElementOid, cidrText, MissingScale, Oid, textParser, type DecodeOptions, type ElementParser } from './values.js';
import type { Transport } from '../transport/types.js';

export interface QueryOptions {
  /** `object` (default) keys each row by column name; `array` gives the cells in order. */
  rowMode?: 'object' | 'array';
  /** Builds each row; skips the column-name lookup. The ORM passes one. */
  build?: RowBuilder;
  signal?: AbortSignal;
  /** Milliseconds; overrides the client's statementTimeout. */
  timeout?: number;
  /** Overrides how integers and NUMERIC are returned. */
  decode?: DecodeOptions;
  /** Runs on a read replica, when the client has any (outside transactions only). */
  replica?: boolean;
}

export interface StreamOptions extends Omit<QueryOptions, 'build'> {
  /** Rows fetched per request. Default 1000. */
  pageSize?: number;
}

export interface BulkInsertOptions {
  /** Rows per INSERT. Default: as many as fit about 30 000 values, at most 1000. */
  batchSize?: number;
  signal?: AbortSignal;
}

export interface ServerVersion {
  /** `1.2.0`. */
  version: string;
  major: number;
  minor: number;
  patch: number;
  /** What `version()` says. */
  text: string;
}

export interface QueryResult<R = Record<string, unknown>> {
  rows: R[];
  /** Rows a write affected, or rows returned. */
  affected: number;
  /** Column names, when known. */
  columns?: string[];
}

/** Something statements run on: the client, or a transaction. */
export interface Executor {
  query<R = Record<string, unknown>>(statement: Statement | Sql, options?: QueryOptions): Promise<QueryResult<R>>;
}

type IsolationLevel = 'READ UNCOMMITTED' | 'READ COMMITTED' | 'REPEATABLE READ' | 'SERIALIZABLE';

export interface TransactionOptions {
  isolationLevel?: IsolationLevel | 'ReadUncommitted' | 'ReadCommitted' | 'RepeatableRead' | 'Serializable';
  /** Milliseconds to wait for a free connection. Default 10 000. */
  maxWait?: number;
  /** Milliseconds the whole transaction may take before it is rolled back. Default none. */
  timeout?: number;
}

/** How long a stopped statement's answer is waited for, after the cancel was first sent, before it is given up. */
const CANCEL_GRACE_MS = 5_000;

const TOKEN_CHARS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';

function cancelToken(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(20));
  let t = 'js';
  for (const b of bytes) t += TOKEN_CHARS[b % TOKEN_CHARS.length];
  return t;
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => unref(setTimeout(r, ms)));
}

/** Whether an answer reports a statement stopped by a cancel (SQLSTATE 57014). */
function wasCanceled(answer: Uint8Array): boolean {
  return utf8(answer, 0, Math.min(answer.length, 64 * 1024)).includes('57014');
}

const ISOLATION: Record<string, IsolationLevel> = {
  ReadUncommitted: 'READ UNCOMMITTED', ReadCommitted: 'READ COMMITTED', RepeatableRead: 'REPEATABLE READ', Serializable: 'SERIALIZABLE',
};

function toStatement(s: Statement | Sql): Statement {
  return s instanceof Sql ? s.toStatement() : s;
}

const START = String.raw`(?:^|;)(?:\s|--[^\n]*(?:\n|$)|\/\*[\s\S]*?\*\/)*`;
/** Settings: made outside a block they last; made inside one they end with it. */
const SETTING = new RegExp(START + String.raw`(?:set\s+(?!\s|local\b|transaction\b|constraints\b)|reset\s)|\bset_config"?\s*\(`, 'i');
/** What ends the block, so that a setting after it in the same text lasts. */
const BLOCK_END = new RegExp(START + String.raw`(?:commit|end|rollback|abort)\b`, 'i');
/** Prepared statements, temporary tables and session locks outlive the block too. */
const KEPT = new RegExp(START + String.raw`(?:prepare\s+(?!\s|transaction\b)|create\s+(?:(?:local|global)\s+)?temp(?:orary)?\s)|\bpg_(?:try_)?advisory_lock(?:_shared)?"?\s*\(`, 'i');

/**
 * Whether `sql` leaves something in its connection's session. The server keeps
 * a rastcp/1 connection's session, so the pool does not hand such a connection
 * to the next caller. A false yes costs one new connection.
 */
export function leavesSessionState(sql: string, inBlock = false): boolean {
  return KEPT.test(sql) || (SETTING.test(sql) && (!inBlock || BLOCK_END.test(sql)));
}

// ----------------------------------------------------------------- pool

interface Waiter {
  resolve(c: Connection): void;
  reject(e: Error): void;
  timer: ReturnType<typeof setTimeout>;
}

function unref(t: ReturnType<typeof setInterval> | ReturnType<typeof setTimeout>): void {
  (t as { unref?: () => void }).unref?.();
}

class Pool {
  private readonly idle: Connection[] = [];
  private total = 0;
  private readonly waiters: Waiter[] = [];
  private mux: Connection[] = [];
  private muxOpening: Promise<Connection> | undefined;
  private timer: ReturnType<typeof setInterval> | undefined;
  closed = false;

  constructor(private readonly config: ResolvedConfig) {}

  private startTimer(): void {
    if (this.timer) return;
    // Multiplexed connections are pinged before the server's 30 s idle close;
    // idle transaction connections are closed instead.
    this.timer = setInterval(() => {
      const now = Date.now();
      for (const c of this.mux) if (c.inFlight === 0 && now - c.lastUsed > 15_000) void c.ping();
      for (let i = this.idle.length - 1; i >= 0; i--) {
        const c = this.idle[i]!;
        if (now - c.lastUsed > this.config.pool.idleTimeout) {
          this.idle.splice(i, 1);
          this.total--;
          c.close();
        }
      }
    }, 5_000);
    unref(this.timer);
  }

  /** Which of several hosts answered last; tried first next time. */
  private preferred = 0;

  /** Opens a connection. No statement has gone anywhere when this fails, and the error says so. */
  private async open(protocol: 'rastcp/1' | 'rastcp/2'): Promise<Connection> {
    try {
      return await this.openAny(protocol);
    } catch (e) {
      if (!(e instanceof RasterizedDbError) || e.safeToRetry || (e.kind !== 'transport' && e.kind !== 'timeout')) throw e;
      throw new RasterizedDbError(e.kind, e.message, e.sqlState, { cause: e.cause ?? e, safeToRetry: true });
    }
  }

  private async openAny(protocol: 'rastcp/1' | 'rastcp/2'): Promise<Connection> {
    this.startTimer();
    const hosts = this.config.hosts;
    if (hosts.length <= 1) return Connection.open(this.config.connection, protocol);
    const errors: string[] = [];
    for (let i = 0; i < hosts.length; i++) {
      const at = (this.preferred + i) % hosts.length;
      const h = hosts[at]!;
      try {
        const c = await Connection.open({ ...this.config.connection, host: h.host, port: h.port, socket: h.socket }, protocol);
        this.preferred = at;
        return c;
      } catch (e) {
        // A refused login would be refused by the next host too.
        if (e instanceof RasterizedDbError && (e.kind === 'auth' || e.kind === 'usage')) throw e;
        errors.push(`${h.socket ?? `${h.host}:${h.port}`}: ${(e as Error).message}`);
      }
    }
    throw new RasterizedDbError('transport', `no server answered: ${errors.join('; ')}`);
  }

  /** A connection opened outside the pool's count: for cancel requests. */
  openSide(protocol: 'rastcp/1' | 'rastcp/2'): Promise<Connection> {
    return this.open(protocol);
  }

  /** A multiplexed connection with room, opening another when all are busy. */
  async multiplexed(): Promise<Connection> {
    if (this.closed) throw new RasterizedDbError('usage', 'the client is closed');
    let best: Connection | undefined;
    for (const c of this.mux) if (!c.broken && (!best || c.inFlight < best.inFlight)) best = c;
    const { multiplexConnections, multiplexDepth } = this.config.pool;
    if (best && (best.inFlight < multiplexDepth || this.mux.length >= multiplexConnections)) return best;
    if (!this.muxOpening) {
      this.muxOpening = this.open('rastcp/2').then(
        (c) => {
          this.muxOpening = undefined;
          if (this.closed) {
            c.close();
            throw new RasterizedDbError('usage', 'the client is closed');
          }
          c.onBroken = (gone) => (this.mux = this.mux.filter((x) => x !== gone));
          this.mux.push(c);
          return c;
        },
        (e) => {
          this.muxOpening = undefined;
          throw e;
        },
      );
    }
    // A busy connection now beats a free one later.
    return best ?? this.muxOpening;
  }

  /** A connection of one's own, for a transaction or a non-multiplexed statement. */
  acquire(maxWait = 10_000): Promise<Connection> {
    if (this.closed) return Promise.reject(new RasterizedDbError('usage', 'the client is closed'));
    while (this.idle.length) {
      const c = this.idle.pop()!;
      if (!c.broken && Date.now() - c.lastUsed < this.config.pool.idleTimeout) return Promise.resolve(c);
      this.total--;
      c.close();
    }
    if (this.total < this.config.pool.max) {
      this.total++;
      return this.open('rastcp/1').catch((e) => {
        this.total--;
        this.wake();
        throw e;
      });
    }
    return new Promise((resolve, reject) => {
      const waiter: Waiter = {
        resolve,
        reject,
        timer: setTimeout(() => {
          const i = this.waiters.indexOf(waiter);
          if (i >= 0) this.waiters.splice(i, 1);
          reject(new RasterizedDbError('timeout', `no connection came free within ${maxWait} ms (pool.max is ${this.config.pool.max})`, undefined, { safeToRetry: true }));
        }, maxWait),
      };
      this.waiters.push(waiter);
    });
  }

  release(c: Connection): void {
    if (c.broken || c.inBlock || c.touched || this.closed) {
      this.total--;
      c.close();
      this.wake();
      return;
    }
    const waiter = this.waiters.shift();
    if (waiter) {
      clearTimeout(waiter.timer);
      waiter.resolve(c);
    } else this.idle.push(c);
  }

  /** A slot came free with nobody to hand a connection to: open one for the next waiter. */
  private wake(): void {
    if (!this.waiters.length || this.total >= this.config.pool.max) return;
    const waiter = this.waiters.shift()!;
    clearTimeout(waiter.timer);
    this.total++;
    this.open('rastcp/1').then(waiter.resolve, (e) => {
      this.total--;
      waiter.reject(e);
    });
  }

  close(): void {
    this.closed = true;
    if (this.timer) clearInterval(this.timer);
    for (const c of [...this.mux, ...this.idle]) c.close();
    this.mux = [];
    this.idle.length = 0;
    for (const w of this.waiters.splice(0)) {
      clearTimeout(w.timer);
      w.reject(new RasterizedDbError('usage', 'the client is closed'));
    }
  }
}

// ---------------------------------------------------------------- client

/** Rows whose columns the server could not name: `column1`, `column2` …. */
const unnamedRow: RowBuilder = (c) => {
  const row: Record<string, unknown> = {};
  for (let i = 1; c.p < c.end; i++) row['column' + i] = c.next();
  return row;
};

interface Description {
  columns: ColumnInfo[];
  build: RowBuilder;
  /** Declared NUMERIC scales by column. */
  scales: (number | undefined)[];
}

export class Client implements Executor {
  readonly config: ResolvedConfig;
  readonly decode: DecodeOptions;
  private readonly pool: Pool;
  /** Whether the server takes the EXEC form; settled by the first connection's probe. */
  private exec: Promise<boolean> | undefined;
  /** Column names by statement text, from DESCRIBE; null when the server could not say. */
  private readonly described = new Map<string, Description | null>();
  /** Whether the server takes `\x01CANCELABLE:`; settled by its first probe. */
  private cancelable: Promise<boolean> | undefined;
  /** Where cancel requests go when statements are not multiplexed. */
  private side: Promise<Connection> | undefined;
  private version: Promise<ServerVersion> | undefined;
  /** Read replicas, each a client of its own. */
  readonly replicas: Client[];
  private nextReplica = 0;

  constructor(config: ClientConfig | string, transport: Transport) {
    this.config = resolveConfig(config, transport);
    this.decode = { bigint: this.config.bigint, numeric: this.config.numeric };
    this.pool = new Pool(this.config);
    const given = typeof config === 'string' ? { url: config } : config;
    this.replicas = (given.replicas ?? []).map((r) => new Client(replicaConfig(given, r), transport));
  }

  /** A read replica, in turn; the client itself when it has none. */
  replica(): Client {
    if (!this.replicas.length) return this;
    return this.replicas[this.nextReplica++ % this.replicas.length]!;
  }

  /** Opens a connection now, so the first statement does not pay for it. */
  async connect(): Promise<void> {
    if (this.config.pool.multiplex) await this.pool.multiplexed();
    else this.pool.release(await this.pool.acquire());
    await this.execSupported(undefined);
  }

  async close(): Promise<void> {
    this.pool.close();
    const side = this.side;
    this.side = undefined;
    side?.then((c) => c.close(), () => {});
    await Promise.all(this.replicas.map((r) => r.close()));
  }

  /** The server's version, from `version()`; asked once. */
  serverVersion(): Promise<ServerVersion> {
    this.version ??= (async () => {
      const r = await this.query<{ v: string }>({ sql: 'SELECT version() AS v' });
      const text = String(r.rows[0]?.v ?? '');
      const m = /RasterizedDB (\d+)\.(\d+)\.(\d+)/.exec(text);
      if (!m) return { version: '0.0.0', major: 0, minor: 0, patch: 0, text };
      return { version: `${m[1]}.${m[2]}.${m[3]}`, major: Number(m[1]), minor: Number(m[2]), patch: Number(m[3]), text };
    })().catch((e) => {
      this.version = undefined;
      throw e;
    });
    return this.version;
  }

  // ------------------------------------------------------------ cancel

  /** A connection for requests beside the statements: a multiplexed one, or one kept aside. */
  private sideConnection(): Promise<Connection> {
    if (this.config.pool.multiplex) return this.pool.multiplexed();
    if (!this.side) {
      const opening = this.pool.openSide('rastcp/1');
      this.side = opening;
      opening.then(
        (c) => (c.onBroken = () => this.side === opening && (this.side = undefined)),
        () => this.side === opening && (this.side = undefined),
      );
    }
    return this.side;
  }

  private cancelSupported(): Promise<boolean> {
    if (!this.cancelable) {
      this.cancelable = (async () => {
        const c = await this.sideConnection();
        const a = await c.request((w) => {
          w.ascii(`\x01CANCELABLE:${cancelToken()};`);
          w.ascii('SELECT 1');
        });
        return a[takeNotices(a, undefined)] === Answer.Rows;
      })().catch(() => {
        this.cancelable = undefined;
        return false;
      });
    }
    return this.cancelable;
  }

  /** Asks the server to stop the statement under `token`, again and again, until it is answered. */
  private async cancelUntil(token: string, done: () => boolean): Promise<void> {
    for (let delay = 0, tries = 0; !done() && tries < 60; tries++) {
      if (delay) await sleep(delay);
      if (done()) return;
      try {
        const c = await this.sideConnection();
        const a = await c.request((w) => w.ascii(`\x01CANCEL;${token}`), { timeout: CANCEL_GRACE_MS });
        const at = takeNotices(a, undefined);
        if (a[at] === Answer.Simple && readSimple(a, at + 1, this.decode, undefined).results.some((r) => r.command === 'CANCEL 1')) return;
      } catch {
        // The grace timer still ends the wait.
      }
      delay = Math.min(200, delay ? delay * 2 : 5);
    }
  }

  /**
   * Sends one request. With a signal or a timeout, on a server that can stop
   * statements, the request is sent cancelable: an abort or a timeout asks the
   * server to stop it, and the answer is still read, so the connection (and a
   * transaction on it) lives on. `stopped` is the error to report then.
   */
  private async send(
    conn: Connection,
    build: (w: Writer, token: string | undefined) => void,
    options: { signal?: AbortSignal; timeout?: number } | undefined,
  ): Promise<{ answer: Uint8Array; stopped: RasterizedDbError | undefined }> {
    const signal = options?.signal;
    const timeout = options?.timeout ?? this.config.statementTimeout;
    if (!signal && !timeout) return { answer: await conn.request((w) => build(w, undefined)), stopped: undefined };
    if (signal?.aborted) throw new RasterizedDbError('aborted', 'the statement was aborted before it was sent', undefined, { cause: signal.reason, safeToRetry: true });
    if (!(await this.cancelSupported())) {
      return { answer: await conn.request((w) => build(w, undefined), { signal, timeout }), stopped: undefined };
    }
    const token = cancelToken();
    const hard = new AbortController();
    let why: 'aborted' | 'timeout' | undefined;
    let settled = false;
    let grace: ReturnType<typeof setTimeout> | undefined;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const stop = (reason: 'aborted' | 'timeout') => {
      if (settled || why) return;
      why = reason;
      void this.cancelUntil(token, () => settled);
      grace = setTimeout(() => hard.abort(), CANCEL_GRACE_MS);
    };
    const onAbort = () => stop('aborted');
    signal?.addEventListener('abort', onAbort, { once: true });
    if (timeout) timer = setTimeout(() => stop('timeout'), timeout);
    const stoppedError = (canceled: boolean, cause?: unknown) =>
      new RasterizedDbError(
        why!,
        (why === 'timeout' ? `no answer came within ${timeout} ms; ` : 'the statement was aborted; ') +
          (canceled ? 'the server stopped it' : cause ? 'the server did not answer the cancel in time, so the answer was given up and whether it ran is unknown' : 'it had already finished, and what it did stands'),
        canceled ? '57014' : undefined,
        { cause: cause ?? signal?.reason },
      );
    try {
      const answer = await conn.request((w) => build(w, token), { signal: hard.signal });
      return { answer, stopped: why ? stoppedError(wasCanceled(answer)) : undefined };
    } catch (e) {
      if (why) throw stoppedError(false, e);
      throw e;
    } finally {
      settled = true;
      if (grace) clearTimeout(grace);
      if (timer) clearTimeout(timer);
      signal?.removeEventListener('abort', onAbort);
    }
  }

  private execSupported(conn: Connection | undefined): Promise<boolean> {
    if (!this.exec) {
      this.exec = (async () => {
        const c = conn ?? (this.config.pool.multiplex ? await this.pool.multiplexed() : undefined);
        const probe = async (on: Connection) => {
          const a = await on.request((w) => {
            w.ascii('\x01EXEC;');
            w.u32(8);
            w.ascii('SELECT 1');
            w.u16(0);
            w.u16(0);
          });
          return a[takeNotices(a, undefined)] === Answer.Rows;
        };
        if (c) return probe(c);
        const own = await this.pool.acquire();
        try {
          return await probe(own);
        } finally {
          this.pool.release(own);
        }
      })().catch((e) => {
        this.exec = undefined;
        throw e;
      });
    }
    return this.exec;
  }

  /** Runs one statement on a connection and reads its answer. */
  async run<R>(conn: Connection, statement: Statement, options: QueryOptions | undefined): Promise<QueryResult<R>> {
    const started = this.config.log ? performance.now() : 0;
    const params = statement.params ?? [];
    let describe: Promise<Description | null> | undefined;
    let asked = false;
    if (!conn.tagged && !conn.touched) conn.touched = leavesSessionState(statement.sql, conn.inBlock);
    try {
      const exec = params.length > 0 ? await this.execSupported(conn) : false;
      const rowMode = options?.rowMode ?? 'object';
      let build = options?.build ?? (rowMode === 'array' ? arrayRow : undefined);
      if (!build) {
        const known = this.described.get(statement.sql);
        if (known) build = known.build;
        else if (known === undefined) {
          describe = this.describe(conn, statement.sql); // sent beside the statement
          // A statement without rows never waits for it, and the connection may close before its answer.
          describe.catch(() => {});
        }
      }
      asked = true;
      const { answer, stopped } = await this.send(
        conn,
        (w, token) => {
          if (token) w.ascii(`\x01CANCELABLE:${token};`);
          writeStatement(w, statement, exec);
        },
        options,
      );
      if (stopped) throw stopped;
      let at = takeNotices(answer, this.config.connection.onNotice);
      const kind = answer[at++];
      let result: QueryResult<R>;
      switch (kind) {
        case Answer.Rows: {
          let columns: string[] | undefined;
          if (describe) {
            const d = await describe;
            describe = undefined;
            build = d?.build;
            columns = d?.columns.map((c) => c.name);
          }
          // A server that could not name the columns (one without DESCRIBE):
          // the statement is not run again to learn them, which could repeat a write.
          build ??= unnamedRow;
          const decode = options?.decode ?? this.decode;
          let rows: R[];
          try {
            rows = readRows(answer, at, build, decode) as R[];
          } catch (e) {
            if (!(e instanceof MissingScale)) throw e;
            // The declared scales, from DESCRIBE; the answer is read again, the statement is not run again.
            const known = this.described.get(statement.sql);
            const d = known === undefined ? await this.describe(conn, statement.sql) : known;
            if (!d) throw e;
            rows = readRows(answer, at, build, decode, d.scales) as R[];
          }
          result = { rows, affected: rows.length, columns };
          break;
        }
        case Answer.Ack:
          result = { rows: [], affected: answer.length - at >= 8 ? u64At(new DataView(answer.buffer, answer.byteOffset, answer.byteLength), at) : 0 };
          break;
        case Answer.Count:
          if (answer.length - at < 8) throw new RasterizedDbError('protocol', 'a row count with no count in it');
          result = { rows: [], affected: u64At(new DataView(answer.buffer, answer.byteOffset, answer.byteLength), at) };
          break;
        case Answer.Error:
          throw RasterizedDbError.fromServer(new TextDecoder().decode(answer.subarray(at)), conn.refusalsExact);
        case Answer.Simple: {
          const scan = readSimple(answer, at, options?.decode ?? this.decode, this.config.connection.onNotice, rowMode === 'object', conn);
          if (scan.error) throw scan.error;
          const last = scan.results[scan.results.length - 1];
          result = { rows: (last?.rows ?? []) as R[], affected: last?.affected ?? 0, columns: last?.columns?.map((c) => c.name) };
          break;
        }
        default:
          throw new RasterizedDbError('protocol', `an answer of unknown kind ${kind}`);
      }
      this.config.log?.({ sql: statement.sql, params, durationMs: performance.now() - started });
      return result;
    } catch (thrown) {
      // What failed before the statement's turn was a question of the client's own.
      const e = !asked && thrown instanceof RasterizedDbError && thrown.kind === 'transport' && !thrown.safeToRetry ? unsentError(thrown) : thrown;
      this.config.log?.({ sql: statement.sql, params, durationMs: performance.now() - started, error: e as Error });
      throw e;
    }
  }

  /**
   * Asks for a statement's column names and types without running it
   * (`\x01DESCRIBE;`). Kept by statement text.
   */
  private async describe(conn: Connection, sql: string): Promise<Description | null> {
    let d: Description | null = null;
    try {
      const a = await conn.request((w) => {
        w.ascii('\x01DESCRIBE;');
        w.utf8(sql);
      });
      const at = takeNotices(a, undefined);
      if (a[at] === Answer.Simple) {
        const scan = readSimple(a, at + 1, this.decode, undefined);
        const columns = scan.error ? undefined : scan.results.find((r) => r.columns)?.columns;
        if (columns) {
          const element: (ElementParser | undefined)[] = columns.map((c) => {
            const inner = arrayElementOid(c.oid);
            return inner === undefined ? undefined : textParser(inner, this.decode) ?? ((t: string) => t);
          });
          const scales = columns.map((c) => (c.oid === Oid.numeric && c.typmod >= 4 ? (c.typmod - 4) & 0xffff : undefined));
          const post = columns.map((c) => (c.oid === Oid.cidr ? cidrText : undefined));
          d = { columns, build: rowBuilder(columns.map((c) => c.name), post, element), scales };
        }
      }
    } catch (e) {
      if (!(e instanceof RasterizedDbError) || e.kind === 'transport') throw e;
    }
    if (this.described.size > 4096) this.described.clear();
    this.described.set(sql, d);
    return d;
  }

  /** The simple-query form: rendered text, names and types from the server. Several statements are fine. */
  async runSimple<R>(conn: Connection, statement: Statement, options?: QueryOptions): Promise<QueryResult<R>> {
    const text = renderStatement(statement);
    if (!conn.touched) conn.touched = leavesSessionState(text, conn.inBlock);
    const { answer, stopped } = await this.send(
      conn,
      (w, token) => {
        w.ascii(token ? `\x01SIMPLE:cancel=${token};` : '\x01SIMPLE;');
        w.utf8(text);
      },
      options,
    );
    const at = takeNotices(answer, this.config.connection.onNotice);
    if (answer[at] !== Answer.Simple) {
      if (answer[at] === Answer.Error) throw RasterizedDbError.fromServer(new TextDecoder().decode(answer.subarray(at + 1)), conn.refusalsExact);
      throw new RasterizedDbError('unsupported', 'this server does not answer the simple-query form over the native protocol');
    }
    const scan = readSimple(answer, at + 1, this.decode, this.config.connection.onNotice, (options?.rowMode ?? 'object') === 'object', conn);
    // Before the error is thrown: a script that failed inside its BEGIN leaves
    // an aborted block, and the pool must not hand that connection on.
    conn.inBlock = scan.status === 'T' || scan.status === 'E';
    if (stopped) throw stopped;
    if (scan.error) throw scan.error;
    const withRows = scan.results.filter((r) => r.columns);
    const last = withRows[withRows.length - 1] ?? scan.results[scan.results.length - 1];
    const affected = scan.results.reduce((n, r) => n + (r.columns ? 0 : r.affected), 0);
    return { rows: (last?.rows ?? []) as R[], affected: last?.columns ? last.rows.length : affected, columns: last?.columns?.map((c) => c.name) };
  }

  // ------------------------------------------------------------- public

  async query<R = Record<string, unknown>>(statement: Statement | Sql, options?: QueryOptions): Promise<QueryResult<R>> {
    if (options?.replica && this.replicas.length) return this.replica().query<R>(statement, { ...options, replica: false });
    const st = toStatement(statement);
    return this.whileUnsent(async (again) => {
      if (this.config.pool.multiplex) {
        const conn = await this.pool.multiplexed();
        return this.run<R>(conn, st, options).catch((e) => again(conn, e));
      }
      const conn = await this.pool.acquire();
      try {
        return await this.run<R>(conn, st, options).catch((e) => again(conn, e));
      } finally {
        this.pool.release(conn);
      }
    });
  }

  /**
   * Runs `work`, and once more when its connection was lost before the
   * statement left this side: a server or gateway that was replaced closes its
   * idle connections, and a statement may be about to go out on one. What was
   * sent is never sent again.
   */
  private async whileUnsent<T>(work: (again: (conn: Connection, e: unknown) => never) => Promise<T>): Promise<T> {
    let lost = false;
    const again = (conn: Connection, e: unknown): never => {
      lost = conn.broken !== undefined && e instanceof RasterizedDbError && e.kind === 'transport' && e.safeToRetry;
      throw e;
    };
    try {
      return await work(again);
    } catch (e) {
      if (!lost) throw e;
      return work((_, failed) => {
        throw failed;
      });
    }
  }

  /**
   * Runs SQL text holding any number of statements, as one implicit
   * transaction (the simple-query form). For scripts and migrations.
   */
  async script(text: string, options?: Pick<QueryOptions, 'signal' | 'timeout'>): Promise<QueryResult> {
    const conn = await this.pool.acquire();
    try {
      return await this.runSimple(conn, { sql: text }, options);
    } finally {
      this.pool.release(conn);
    }
  }

  /**
   * Rows of a query, a page at a time, without holding them all: `for await
   * (const row of client.stream(sql`SELECT … ORDER BY id`))`. The pages are
   * read in one REPEATABLE READ transaction, so they are of one snapshot.
   * The statement needs an ORDER BY that puts every row in one place (end it
   * with a unique key), and no LIMIT or OFFSET of its own.
   */
  async *stream<R = Record<string, unknown>>(statement: Statement | Sql, options?: StreamOptions): AsyncGenerator<R, void, undefined> {
    const tx = await this.begin({ isolationLevel: 'RepeatableRead' });
    try {
      yield* pages<R>(tx, toStatement(statement), options);
      await tx.commit();
    } finally {
      if (!tx.done) await tx.rollback();
    }
  }

  /**
   * Inserts rows in batches of multi-row INSERTs, in one transaction, and
   * returns how many went in. `rows` may be an array, any iterable, or an
   * async iterable (a file being read, a stream).
   */
  async bulkInsert(table: string, columns: readonly string[], rows: Iterable<readonly unknown[]> | AsyncIterable<readonly unknown[]>, options?: BulkInsertOptions): Promise<number> {
    return this.transaction((tx) => tx.bulkInsert(table, columns, rows, options));
  }

  /**
   * Opens a transaction on a connection of its own. The caller must end it
   * with commit() or rollback(), which give the connection back.
   */
  async begin(options?: TransactionOptions): Promise<Transaction> {
    const level = options?.isolationLevel ? (ISOLATION[options.isolationLevel] ?? options.isolationLevel) : undefined;
    if (level && !Object.values(ISOLATION).includes(level as IsolationLevel)) {
      throw new RasterizedDbError('usage', `unknown isolation level ${level}`);
    }
    let conn: Connection;
    for (let first = true; ; first = false) {
      conn = await this.pool.acquire(options?.maxWait);
      try {
        await this.run(conn, { sql: level ? `BEGIN ISOLATION LEVEL ${level}` : 'BEGIN' }, undefined);
        break;
      } catch (e) {
        this.pool.release(conn);
        if (!(e instanceof RasterizedDbError) || e.kind !== 'transport') throw e;
        // A kept connection whose server has gone since. A BEGIN did nothing
        // that outlives its connection, so another one is asked, sent or not.
        if (first) continue;
        throw new RasterizedDbError('transport', `the connection failed while a transaction was being opened, so nothing of it ran: ${e.message}`, undefined, { cause: e, safeToRetry: true });
      }
    }
    conn.inBlock = true;
    return new Transaction(this, conn, (c) => this.pool.release(c));
  }

  /**
   * Runs `fn` inside a transaction on a connection of its own; commits when
   * it returns and rolls back when it throws.
   */
  async transaction<T>(fn: (tx: Transaction) => Promise<T>, options?: TransactionOptions): Promise<T> {
    const tx = await this.begin(options);
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      let result: T;
      if (options?.timeout) {
        result = await Promise.race([
          fn(tx),
          new Promise<never>((_, reject) => {
            timer = setTimeout(() => reject(new RasterizedDbError('timeout', `the transaction ran past its timeout of ${options.timeout} ms and was rolled back`)), options.timeout);
          }),
        ]);
      } else result = await fn(tx);
      await tx.commit();
      return result;
    } catch (e) {
      await tx.rollback();
      throw e;
    } finally {
      if (timer) clearTimeout(timer);
    }
  }
}

/** Statements inside one transaction, all on its connection. */
export class Transaction implements Executor {
  /** Whether commit or rollback has run. */
  done = false;
  constructor(
    private readonly client: Client,
    private readonly conn: Connection,
    private readonly release: (c: Connection) => void,
  ) {}

  query<R = Record<string, unknown>>(statement: Statement | Sql, options?: QueryOptions): Promise<QueryResult<R>> {
    if (this.done) return Promise.reject(new RasterizedDbError('usage', 'the transaction has already ended'));
    return this.client.run<R>(this.conn, toStatement(statement), options);
  }

  /**
   * Text sent in the simple-query form inside this transaction: the count is
   * the one the statement's own tag says (`EXPORT 12`, `IMPORT 12`).
   */
  script(text: string, options?: Pick<QueryOptions, 'signal' | 'timeout'>): Promise<QueryResult> {
    if (this.done) return Promise.reject(new RasterizedDbError('usage', 'the transaction has already ended'));
    return this.client.runSimple(this.conn, { sql: text }, options);
  }

  private savepoints = 0;

  /**
   * Runs `fn` under a savepoint: what it did is undone when it throws, and
   * the transaction goes on. Nests.
   */
  async savepoint<T>(fn: (tx: Transaction) => Promise<T>): Promise<T> {
    const name = `rdb_sp_${++this.savepoints}`;
    await this.query({ sql: `SAVEPOINT ${name}` });
    let result: T;
    try {
      result = await fn(this);
    } catch (e) {
      try {
        await this.query({ sql: `ROLLBACK TO SAVEPOINT ${name}` });
        await this.query({ sql: `RELEASE SAVEPOINT ${name}` });
      } catch {
        // The transaction is failed; its own rollback ends it.
      }
      throw e;
    }
    await this.query({ sql: `RELEASE SAVEPOINT ${name}` });
    return result;
  }

  /** A nested transaction: a savepoint. */
  transaction<T>(fn: (tx: Transaction) => Promise<T>): Promise<T> {
    return this.savepoint(fn);
  }

  /** Rows of a query a page at a time, inside this transaction (see Client.stream). */
  stream<R = Record<string, unknown>>(statement: Statement | Sql, options?: StreamOptions): AsyncGenerator<R, void, undefined> {
    return pages<R>(this, toStatement(statement), options);
  }

  /** Inserts rows in batches, inside this transaction (see Client.bulkInsert). */
  async bulkInsert(table: string, columns: readonly string[], rows: Iterable<readonly unknown[]> | AsyncIterable<readonly unknown[]>, options?: BulkInsertOptions): Promise<number> {
    if (!columns.length) throw new RasterizedDbError('usage', 'bulkInsert needs at least one column');
    const per = Math.max(1, Math.min(options?.batchSize ?? 1000, Math.floor(30_000 / columns.length)));
    const head = `INSERT INTO ${table.split('.').map(quoteIdent).join('.')} (${columns.map(quoteIdent).join(', ')}) VALUES `;
    const tuple = (at: number) => '(' + columns.map((_, i) => '$' + (at * columns.length + i + 1)).join(', ') + ')';
    const texts = new Map<number, string>();
    const textFor = (n: number) => {
      let t = texts.get(n);
      if (!t) texts.set(n, (t = head + Array.from({ length: n }, (_, i) => tuple(i)).join(', ')));
      return t;
    };
    let count = 0;
    let batch: unknown[] = [];
    let n = 0;
    const flush = async () => {
      if (!n) return;
      count += (await this.query({ sql: textFor(n), params: batch }, { signal: options?.signal })).affected;
      batch = [];
      n = 0;
    };
    for await (const row of rows as AsyncIterable<readonly unknown[]>) {
      if (row.length !== columns.length) throw new RasterizedDbError('usage', `a row of ${row.length} values for ${columns.length} columns`);
      for (const v of row) batch.push(v);
      if (++n === per) await flush();
    }
    await flush();
    return count;
  }

  async commit(): Promise<void> {
    if (this.done) throw new RasterizedDbError('usage', 'the transaction has already ended');
    this.done = true;
    try {
      // A failed COMMIT ends the block too: the server rolled it back.
      await this.client.run(this.conn, { sql: 'COMMIT' }, undefined);
      this.conn.inBlock = false;
    } finally {
      this.release(this.conn);
    }
  }

  /** Rolls back; never throws (a connection that cannot is closed instead). */
  async rollback(): Promise<void> {
    if (this.done) return;
    this.done = true;
    if (!this.conn.broken) {
      try {
        await this.client.run(this.conn, { sql: 'ROLLBACK' }, undefined);
        this.conn.inBlock = false;
      } catch {
        this.conn.close();
      }
    }
    this.release(this.conn);
  }
}

/** Strings, quoted names and comments blanked out, to look for keywords in the rest. */
function codeOf(sql: string): string {
  return sql.replace(/'(?:[^']|'')*'|"(?:[^"]|"")*"|--[^\n\r]*|\/\*[\s\S]*?\*\//g, (m) => ' '.repeat(m.length));
}

async function* pages<R>(exec: Executor, st: Statement, options: StreamOptions | undefined): AsyncGenerator<R, void, undefined> {
  const size = Math.max(1, options?.pageSize ?? 1000);
  const sql = st.sql.replace(/[\s;]+$/, '');
  const code = codeOf(sql);
  if (!/\border\s+by\b/i.test(code)) {
    throw new RasterizedDbError('usage', 'stream needs an ORDER BY that puts every row in one place (end it with a unique key), or pages could repeat or skip rows');
  }
  if (/\b(limit|offset|fetch\s+first)\b/i.test(code.slice(code.search(/\border\s+by\b(?![\s\S]*\border\s+by\b)/i)))) {
    throw new RasterizedDbError('usage', 'stream adds its own LIMIT and OFFSET; leave them out of the statement');
  }
  const params = [...(st.params ?? [])];
  const n = Math.max(params.length, scanSql(sql).paramCount);
  while (params.length < n) params.push(null);
  const text = `${sql} LIMIT $${n + 1} OFFSET $${n + 2}`;
  const { pageSize: _, ...query } = options ?? {};
  for (let offset = 0; ; offset += size) {
    const r = await exec.query<R>({ sql: text, params: [...params, size, offset] }, query);
    for (const row of r.rows) yield row;
    if (r.rows.length < size) return;
  }
}

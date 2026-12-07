/**
 * The driver: a pool of connections and the statements run on them.
 *
 * Statements outside a transaction go to multiplexed connections, where many
 * run at once on one socket and requests made in the same turn of the event
 * loop leave in one write. Transactions take a connection of their own.
 */
import { Connection } from './connection.js';
import { RasterizedDbError } from './errors.js';
import { resolveConfig, type ClientConfig, type ResolvedConfig } from './config.js';
import {
  Answer, arrayRow, readRows, readSimple, renderStatement, rowBuilder, takeNotices, u64At, writeStatement,
  type ColumnInfo, type RowBuilder, type Statement,
} from './protocol.js';
import { Sql } from './sql.js';
import { arrayElementOid, MissingScale, Oid, textParser, type DecodeOptions, type ElementParser } from './values.js';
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

const ISOLATION: Record<string, IsolationLevel> = {
  ReadUncommitted: 'READ UNCOMMITTED', ReadCommitted: 'READ COMMITTED', RepeatableRead: 'REPEATABLE READ', Serializable: 'SERIALIZABLE',
};

function toStatement(s: Statement | Sql): Statement {
  return s instanceof Sql ? s.toStatement() : s;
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

  private open(protocol: 'rastcp/1' | 'rastcp/2'): Promise<Connection> {
    this.startTimer();
    return Connection.open(this.config.connection, protocol);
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
          reject(new RasterizedDbError('timeout', `no connection came free within ${maxWait} ms (pool.max is ${this.config.pool.max})`));
        }, maxWait),
      };
      this.waiters.push(waiter);
    });
  }

  release(c: Connection): void {
    if (c.broken || c.inBlock || this.closed) {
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

  constructor(config: ClientConfig | string, transport: Transport) {
    this.config = resolveConfig(config, transport);
    this.decode = { bigint: this.config.bigint, numeric: this.config.numeric };
    this.pool = new Pool(this.config);
  }

  /** Opens a connection now, so the first statement does not pay for it. */
  async connect(): Promise<void> {
    if (this.config.pool.multiplex) await this.pool.multiplexed();
    else this.pool.release(await this.pool.acquire());
    await this.execSupported(undefined);
  }

  async close(): Promise<void> {
    this.pool.close();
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
    try {
      const exec = params.length > 0 ? await this.execSupported(conn) : false;
      const rowMode = options?.rowMode ?? 'object';
      let build = options?.build ?? (rowMode === 'array' ? arrayRow : undefined);
      if (!build) {
        const known = this.described.get(statement.sql);
        if (known) build = known.build;
        else if (known === undefined) describe = this.describe(conn, statement.sql); // sent beside the statement
      }
      const timeout = options?.timeout ?? this.config.statementTimeout;
      const answer = await conn.request((w) => writeStatement(w, statement, exec), { timeout, signal: options?.signal });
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
          throw RasterizedDbError.fromServer(new TextDecoder().decode(answer.subarray(at)));
        case Answer.Simple: {
          const scan = readSimple(answer, at, options?.decode ?? this.decode, this.config.connection.onNotice, rowMode === 'object');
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
    } catch (e) {
      // A DESCRIBE sent beside a statement that failed is still read, so its answer is not left unclaimed.
      describe?.catch(() => {});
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
          d = { columns, build: rowBuilder(columns.map((c) => c.name), undefined, element), scales };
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
    const answer = await conn.request(
      (w) => {
        w.ascii('\x01SIMPLE;');
        w.utf8(text);
      },
      { timeout: options?.timeout ?? this.config.statementTimeout, signal: options?.signal },
    );
    const at = takeNotices(answer, this.config.connection.onNotice);
    if (answer[at] !== Answer.Simple) {
      if (answer[at] === Answer.Error) throw RasterizedDbError.fromServer(new TextDecoder().decode(answer.subarray(at + 1)));
      throw new RasterizedDbError('unsupported', 'this server does not answer the simple-query form over the native protocol');
    }
    const scan = readSimple(answer, at + 1, this.decode, this.config.connection.onNotice, (options?.rowMode ?? 'object') === 'object');
    if (scan.error) throw scan.error;
    conn.inBlock = scan.status === 'T' || scan.status === 'E';
    const withRows = scan.results.filter((r) => r.columns);
    const last = withRows[withRows.length - 1] ?? scan.results[scan.results.length - 1];
    const affected = scan.results.reduce((n, r) => n + (r.columns ? 0 : r.affected), 0);
    return { rows: (last?.rows ?? []) as R[], affected: last?.columns ? last.rows.length : affected, columns: last?.columns?.map((c) => c.name) };
  }

  // ------------------------------------------------------------- public

  async query<R = Record<string, unknown>>(statement: Statement | Sql, options?: QueryOptions): Promise<QueryResult<R>> {
    const st = toStatement(statement);
    if (this.config.pool.multiplex) return this.run<R>(await this.pool.multiplexed(), st, options);
    const conn = await this.pool.acquire();
    try {
      return await this.run<R>(conn, st, options);
    } finally {
      this.pool.release(conn);
    }
  }

  /**
   * Runs SQL text holding any number of statements, as one implicit
   * transaction (the simple-query form). For scripts and migrations.
   */
  async script(text: string): Promise<QueryResult> {
    const conn = await this.pool.acquire();
    try {
      return await this.runSimple(conn, { sql: text });
    } finally {
      this.pool.release(conn);
    }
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
    const conn = await this.pool.acquire(options?.maxWait);
    try {
      await this.run(conn, { sql: level ? `BEGIN ISOLATION LEVEL ${level}` : 'BEGIN' }, undefined);
    } catch (e) {
      this.pool.release(conn);
      throw e;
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

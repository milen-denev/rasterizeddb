/**
 * One physical connection, logged in and set up.
 *
 * `rastcp/1` frames are `[u32 length][payload]` and answers come in request
 * order; the connection can hold a transaction block. `rastcp/2` frames are
 * `[u32 length][u32 id][u8 kind][payload]`; answers come in any order, so one
 * connection carries many callers' statements at once.
 */
import { Writer, encodeUtf8, utf8 } from './bytes.js';
import { RasterizedDbError } from './errors.js';
import { Answer, readSimple, type Notice } from './protocol.js';
import { ScramClient } from './scram.js';
import { DEFAULT_DECODE } from './values.js';
import type { Channel, TlsOptions, Transport } from '../transport/types.js';

export interface ConnectionSettings {
  host?: string;
  port?: number;
  socket?: string;
  user?: string;
  password?: string;
  database?: string;
  role?: string;
  applicationName?: string;
  login: 'password' | 'peer' | 'trust';
  tls: TlsOptions;
  /** Milliseconds a connection may take to open and log in. */
  connectTimeout: number;
  /** The largest answer accepted, in bytes. */
  maxMessageSize: number;
  onNotice?: (n: Notice) => void;
  transport: Transport;
}

interface Pending {
  resolve(answer: Uint8Array): void;
  reject(e: Error): void;
  /** Its request was given to the socket: from then on it may run. */
  sent: boolean;
}

const MAX_AUTH_MESSAGE = 64 * 1024;
const HELLO = 0x01, SASL_INITIAL = 0x02, SASL_FINAL = 0x03;
const SERVER_OK = 0x00, SERVER_SASL = 0x01, SERVER_CONTINUE = 0x02, SERVER_ERROR = 0xff;

const authFailed = (m: string) => new RasterizedDbError('auth', m);
const closedError = () => new RasterizedDbError('transport', 'the connection is closed; whether an unanswered statement ran is unknown');

/** For a request that never left: the connection was gone first. */
export const unsentError = (cause: Error) =>
  new RasterizedDbError('transport', `the connection closed before the request was sent, so nothing of it ran: ${cause.message}`, undefined, { cause, safeToRetry: true });

export class Connection {
  readonly tagged: boolean;
  /** Bytes before a request's payload: 4, or 9 on a multiplexed connection once it is set up. */
  private header = 4;
  private readonly writer = new Writer(4096);

  // Frame reassembly.
  private readonly head = new Uint8Array(9);
  private headHave = 0;
  private body: Uint8Array | null = null;
  private bodyHave = 0;
  private bodyId = 0;
  private bodyKind = 0;

  // Waiters: in order on rastcp/1, by id on rastcp/2.
  private readonly fifo: Pending[] = [];
  private fifoHead = 0;
  private readonly byId = new Map<number, Pending>();
  private nextId = 0;

  // Writes made in one turn of the event loop leave in one write.
  private outbox: Uint8Array[] = [];
  private outboxOf: Pending[] = [];
  private outboxBytes = 0;
  private flushScheduled = false;

  broken: Error | undefined;
  lastUsed = Date.now();
  /** On rastcp/1: whether a transaction block is open, as far as answers have said. */
  inBlock = false;
  /** On rastcp/1: whether a statement left something in its session that the next user must not find. */
  touched = false;
  /** The gateway at the other end said that its `57P03` means nothing ran (`rdb.refusals`). */
  refusalsExact = false;
  onBroken: ((c: Connection) => void) | undefined;

  private constructor(
    private readonly channel: Channel,
    readonly settings: ConnectionSettings,
    protocol: 'rastcp/1' | 'rastcp/2',
  ) {
    this.tagged = protocol === 'rastcp/2';
    channel.onData = (chunk) => this.feed(chunk);
    channel.onClose = (e) => this.fail(e ? new RasterizedDbError('transport', `the connection failed: ${e.message}`, undefined, { cause: e }) : closedError());
  }

  static async open(settings: ConnectionSettings, protocol: 'rastcp/1' | 'rastcp/2', signal?: AbortSignal): Promise<Connection> {
    const timeout = AbortSignal.timeout(settings.connectTimeout);
    const combined = signal ? AbortSignal.any([signal, timeout]) : timeout;
    const where = settings.socket ?? `${settings.host ?? '127.0.0.1'}:${settings.port ?? 61170}`;
    let connection: Connection | undefined;
    const onAbort = () => connection?.close();
    combined.addEventListener('abort', onAbort, { once: true });
    try {
      const channel = await settings.transport.connect({
        host: settings.host,
        port: settings.port,
        socket: settings.socket,
        protocol,
        tls: settings.tls,
        needBinding: settings.login === 'password',
        signal: combined,
      });
      connection = new Connection(channel, settings, protocol);
      await connection.authenticate();
      await connection.setUp();
      return connection;
    } catch (e) {
      connection?.close();
      if (timeout.aborted && !signal?.aborted) {
        throw new RasterizedDbError('timeout', `connecting to ${where} took longer than ${settings.connectTimeout} ms`, undefined, { cause: e });
      }
      if (signal?.aborted) throw new RasterizedDbError('aborted', 'connecting was aborted', undefined, { cause: e });
      throw e;
    } finally {
      combined.removeEventListener('abort', onAbort);
    }
  }

  get inFlight(): number {
    return this.tagged ? this.byId.size : this.fifo.length - this.fifoHead;
  }

  // ------------------------------------------------------------- login

  private async authenticate(): Promise<void> {
    const s = this.settings;
    if (s.login === 'trust') return;
    const user = encodeUtf8(s.user ?? '');
    const database = s.database === undefined ? undefined : encodeUtf8(s.database);
    if (user.length > 0xffff || (database && database.length > 0xffff)) throw authFailed('the user or database name is too long');

    let [tag, text] = await this.authExchange((w) => {
      w.u8(HELLO);
      w.u8(database ? 2 : 1);
      w.u16(user.length);
      w.bytes(user);
      if (database) {
        w.u16(database.length);
        w.bytes(database);
      }
    }).catch((e: unknown) => {
      if (e instanceof RasterizedDbError && e.kind === 'transport') {
        throw authFailed('the server did not take part in the login (it closed the connection): it most likely asks for none, as a unix socket under --rdb-socket-auth trust does; connect with login: "trust"');
      }
      throw e;
    });
    if (tag !== SERVER_OK && tag !== SERVER_SASL && tag !== SERVER_ERROR) {
      throw authFailed(`the server did not take part in the login (it answered with a message of kind ${tag}); connect with login: "trust" if that server is meant`);
    }
    if (s.login === 'peer') {
      if (tag === SERVER_OK) return;
      throw authFailed(tag === SERVER_SASL ? 'the server asks for a password: peer login needs a unix socket under --rdb-socket-auth peer' : text);
    }
    if (tag === SERVER_OK) {
      throw authFailed('the server let the connection in without a password exchange, so it never proved who it is; use login: "trust" if that server is meant');
    }
    if (tag !== SERVER_SASL) throw authFailed(text);

    const binding = this.channel.binding;
    if (!binding) {
      throw authFailed(`this runtime's TLS (${s.transport.name} transport) cannot give out the channel binding a password login signs over; use a unix socket, a trust login, or the node transport`);
    }
    const scram = new ScramClient(s.user!, s.password!, binding);
    [tag, text] = await this.authExchange((w) => {
      w.u8(SASL_INITIAL);
      w.utf8(scram.clientFirst);
    });
    if (tag !== SERVER_CONTINUE) throw authFailed(text);
    const clientFinal = await scram.respond(text);
    [tag, text] = await this.authExchange((w) => {
      w.u8(SASL_FINAL);
      w.utf8(clientFinal);
    });
    if (tag !== SERVER_OK) throw authFailed(text);
    scram.verify(text);
  }

  /** One message of the login: a plain frame whatever the protocol. */
  private async authExchange(build: (w: Writer) => void): Promise<[number, string]> {
    const w = this.writer;
    w.reset();
    w.skip(4);
    build(w);
    w.patchU32(0, w.length - 4);
    const answer = await this.enqueue(w.take(), undefined, MAX_AUTH_MESSAGE);
    if (answer.length === 0) throw authFailed('the server sent an empty authentication message');
    return [answer[0]!, utf8(answer, 1, answer.length)];
  }

  /** The requests before any statement: the database or role of a trust login, the application's name, then notices. */
  private async setUp(): Promise<void> {
    this.header = this.tagged ? 9 : 4;
    const s = this.settings;
    let selection: string | undefined;
    if (s.login === 'trust') {
      const check = (name: string, what: string) => {
        if (/[\0\x1f]/.test(name)) throw new RasterizedDbError('usage', `the ${what} name holds a control character`);
      };
      if (s.role !== undefined) {
        check(s.role, 'role');
        selection = `\x01ROLE;${s.role}` + (s.database !== undefined ? `\x1f${s.database}` : '');
      } else if (s.database !== undefined) {
        check(s.database, 'database');
        selection = `\x01DATABASE;${s.database}`;
      }
    }
    if (selection !== undefined) {
      const answer = await this.request((w) => w.utf8(selection), { id: 0 });
      const what = s.role !== undefined ? `name role "${s.role}" on a trust connection` : `select database "${s.database}" over the native protocol`;
      if (answer[0] !== Answer.Simple) {
        const detail = answer[0] === Answer.Error ? utf8(answer, 1, answer.length) : 'an answer of another kind';
        throw authFailed(`this server cannot ${what} (it predates the request): ${detail}`);
      }
      const scan = readSimple(answer, 1, DEFAULT_DECODE, undefined, true, this);
      if (scan.error) {
        throw scan.error.sqlState === '0A000' ? authFailed(`this server cannot ${what}: ${scan.error.message}`) : new RasterizedDbError('auth', scan.error.message, scan.error.sqlState);
      }
    }
    if (s.applicationName !== undefined) {
      const name = s.applicationName;
      // A server that does not know the request runs nothing of it, and lists the connection as before.
      await this.request((w) => w.utf8(`\x01APPLICATION;${name}`), { id: 0 });
    }
    if (s.onNotice) {
      // A server that predates notices refuses the request without running anything, and sends none.
      const answer = await this.request((w) => w.ascii('\x01NOTICES;'), { id: 0 });
      if (answer[0] === Answer.Simple) readSimple(answer, 1, DEFAULT_DECODE, undefined, true, this);
    }
  }

  // --------------------------------------------------------- requests

  /**
   * Sends one request and resolves with its answer. A request is never sent
   * twice: if the connection fails, whether it ran is unknown, unless it
   * failed before the request left (`safeToRetry` on the error).
   */
  request(build: (w: Writer) => void, options?: { timeout?: number; signal?: AbortSignal; id?: number }): Promise<Uint8Array> {
    if (this.broken) return Promise.reject(unsentError(this.broken));
    const w = this.writer;
    const header = this.header;
    w.reset();
    w.skip(header);
    try {
      build(w);
    } catch (e) {
      w.reset();
      return Promise.reject(e);
    }
    w.patchU32(0, w.length - header);
    let id = 0;
    if (header === 9) {
      id = options?.id ?? this.allocateId();
      w.view.setUint32(4, id, true);
      w.buf[8] = 0;
    }
    return this.enqueue(w.take(), options, this.settings.maxMessageSize, id);
  }

  private allocateId(): number {
    do {
      this.nextId = this.nextId === 0xffffffff ? 1 : this.nextId + 1;
    } while (this.byId.has(this.nextId));
    return this.nextId;
  }

  private enqueue(frame: Uint8Array, options: { timeout?: number; signal?: AbortSignal } | undefined, _max: number, id = 0): Promise<Uint8Array> {
    return new Promise<Uint8Array>((resolve, reject) => {
      const tagged = this.header === 9;
      let timer: ReturnType<typeof setTimeout> | undefined;
      const signal = options?.signal;
      const cleanup = () => {
        if (timer !== undefined) clearTimeout(timer);
        signal?.removeEventListener('abort', onAbort);
      };
      const pending: Pending = {
        resolve: (a) => {
          cleanup();
          resolve(a);
        },
        reject: (e) => {
          cleanup();
          reject(e);
        },
        sent: false,
      };
      // Giving up on an answer: a multiplexed connection drops it when it
      // comes; an in-order one cannot be followed past it, so it is closed.
      const giveUp = (e: RasterizedDbError) => {
        if (tagged) {
          if (this.byId.get(id) === pending) {
            this.byId.delete(id);
            pending.reject(e);
          }
        } else {
          this.fail(e);
        }
      };
      const onAbort = () => giveUp(new RasterizedDbError('aborted', 'the statement was aborted; whether it ran is unknown', undefined, { cause: signal?.reason }));
      if (signal) {
        if (signal.aborted) return reject(new RasterizedDbError('aborted', 'the statement was aborted before it was sent', undefined, { safeToRetry: true }));
        signal.addEventListener('abort', onAbort, { once: true });
      }
      if (options?.timeout) {
        timer = setTimeout(() => giveUp(new RasterizedDbError('timeout', `no answer came within ${options.timeout} ms; whether the statement ran is unknown`)), options.timeout);
      }
      if (tagged) this.byId.set(id, pending);
      else this.fifo.push(pending);
      this.lastUsed = Date.now();
      this.send(frame, pending);
    });
  }

  private send(frame: Uint8Array, pending: Pending): void {
    this.outbox.push(frame);
    this.outboxOf.push(pending);
    this.outboxBytes += frame.length;
    if (!this.flushScheduled) {
      this.flushScheduled = true;
      queueMicrotask(() => this.flush());
    }
  }

  private flush(): void {
    this.flushScheduled = false;
    const out = this.outbox;
    if (out.length === 0 || this.broken) return;
    let frame: Uint8Array;
    if (out.length === 1) frame = out[0]!;
    else {
      frame = new Uint8Array(this.outboxBytes);
      let at = 0;
      for (const f of out) {
        frame.set(f, at);
        at += f.length;
      }
    }
    // Before the write: what a failing write got out is unknown.
    for (const p of this.outboxOf) p.sent = true;
    this.outbox = [];
    this.outboxOf = [];
    this.outboxBytes = 0;
    try {
      this.channel.write(frame);
    } catch (e) {
      this.fail(new RasterizedDbError('transport', `the connection failed: ${(e as Error).message}`, undefined, { cause: e }));
    }
  }

  // ------------------------------------------------------------ answers

  private feed(chunk: Uint8Array): void {
    let p = 0;
    const n = chunk.length;
    const h = this.header;
    while (p < n) {
      if (this.body) {
        const take = Math.min(this.body.length - this.bodyHave, n - p);
        this.body.set(chunk.subarray(p, p + take), this.bodyHave);
        this.bodyHave += take;
        p += take;
        if (this.bodyHave === this.body.length) {
          const b = this.body;
          this.body = null;
          this.deliver(b, this.bodyId, this.bodyKind);
        }
        continue;
      }
      let length: number, id = 0, kind = 0;
      if (this.headHave === 0 && n - p >= h) {
        length = (chunk[p]! | (chunk[p + 1]! << 8) | (chunk[p + 2]! << 16)) + chunk[p + 3]! * 16777216;
        if (h === 9) {
          id = (chunk[p + 4]! | (chunk[p + 5]! << 8) | (chunk[p + 6]! << 16)) + chunk[p + 7]! * 16777216;
          kind = chunk[p + 8]!;
        }
        p += h;
      } else {
        const take = Math.min(h - this.headHave, n - p);
        this.head.set(chunk.subarray(p, p + take), this.headHave);
        this.headHave += take;
        p += take;
        if (this.headHave < h) return;
        const hd = this.head;
        length = (hd[0]! | (hd[1]! << 8) | (hd[2]! << 16)) + hd[3]! * 16777216;
        if (h === 9) {
          id = (hd[4]! | (hd[5]! << 8) | (hd[6]! << 16)) + hd[7]! * 16777216;
          kind = hd[8]!;
        }
        this.headHave = 0;
      }
      if (length > this.settings.maxMessageSize) {
        return this.fail(new RasterizedDbError('transport', `an answer of ${length} bytes is past the limit of ${this.settings.maxMessageSize} (maxMessageSize); raise it, or page the read`));
      }
      if (n - p >= length) {
        // The whole frame is in this chunk: handed on without a copy.
        this.deliver(chunk.subarray(p, p + length), id, kind);
        p += length;
      } else {
        this.body = new Uint8Array(length);
        this.bodyHave = 0;
        this.bodyId = id;
        this.bodyKind = kind;
      }
    }
  }

  private deliver(body: Uint8Array, id: number, kind: number): void {
    this.lastUsed = Date.now();
    if (this.header !== 9) {
      if (this.fifoHead >= this.fifo.length) {
        return this.fail(new RasterizedDbError('protocol', 'the server sent an answer nobody asked for'));
      }
      const waiter = this.fifo[this.fifoHead++]!;
      if (this.fifoHead > 64 && this.fifoHead * 2 > this.fifo.length) {
        this.fifo.splice(0, this.fifoHead);
        this.fifoHead = 0;
      }
      return waiter.resolve(body);
    }
    const waiter = this.byId.get(id);
    if (!waiter) return; // its caller gave up waiting
    this.byId.delete(id);
    if (kind === 0) waiter.resolve(body);
    else if (kind === 1) waiter.reject(new RasterizedDbError('timeout', "the server's handler did not finish within its timeout"));
    else waiter.reject(new RasterizedDbError('server', `the server could not answer the request: ${utf8(body, 0, body.length)}`));
  }

  private fail(e: Error): void {
    if (this.broken) return;
    this.broken = e;
    this.channel.close();
    const waiters = this.fifo.slice(this.fifoHead);
    this.fifo.length = 0;
    this.fifoHead = 0;
    const unsent = unsentError(e);
    for (const w of waiters) w.reject(w.sent ? e : unsent);
    for (const w of this.byId.values()) w.reject(w.sent ? e : unsent);
    this.byId.clear();
    this.outbox = [];
    this.outboxOf = [];
    this.outboxBytes = 0;
    this.onBroken?.(this);
  }

  /** Sends an empty simple query: keeps a quiet connection open and says whether it still is. */
  async ping(): Promise<boolean> {
    try {
      await this.request((w) => w.ascii('\x01SIMPLE;'), { timeout: 10_000 });
      return true;
    } catch {
      return false;
    }
  }

  close(): void {
    this.fail(closedError());
  }
}

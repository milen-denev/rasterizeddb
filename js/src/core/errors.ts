/** What kind of failure an error is. */
export type ErrorKind =
  /** The server ran the statement and refused it; `sqlState` says why. */
  | 'server'
  /** The login was refused or could not run. */
  | 'auth'
  /** The connection failed or closed. Whether an in-flight statement ran is unknown. */
  | 'transport'
  /** The server answered with something this client does not understand. */
  | 'protocol'
  /** No answer came in time. Whether the statement ran is unknown. */
  | 'timeout'
  /** The caller aborted the statement. */
  | 'aborted'
  /** The server lacks a feature this client asked for. */
  | 'unsupported'
  /** A value or argument this client cannot send. */
  | 'usage';

/**
 * Codes in the style of Prisma's known request errors, for the failures an
 * application usually branches on.
 */
const ORM_CODES: Record<string, string> = {
  '23505': 'P2002', // unique constraint
  '23503': 'P2003', // foreign key
  '23502': 'P2011', // not null
  '23514': 'P2004', // check constraint
  '22001': 'P2000', // value too long
  '40001': 'P2034', // write conflict / serialization failure
};

const INTEGRITY_PHRASES: [string, string][] = [
  ['duplicate value for unique', '23505'],
  ['duplicate key value', '23505'],
  ['insert or update on table', '23503'],
  ['update or delete on table', '23503'],
  ['null value in column', '23502'],
  ['new row for relation', '23514'],
];

export class RasterizedDbError extends Error {
  override name = 'RasterizedDbError';
  readonly kind: ErrorKind;
  /** The SQLSTATE the server gave, when it gave one. */
  readonly sqlState: string | undefined;
  /** A Prisma-style code (P2002, P2025 …) when the failure has one, else the SQLSTATE. */
  readonly code: string | undefined;
  /** Extra context, such as the fields of a unique violation. */
  meta?: Record<string, unknown>;
  /**
   * Whether it is certain that nothing of the work took effect, so that
   * running it again cannot do it twice. Outside a transaction that is the
   * statement; inside one it is the whole transaction, from its start.
   *
   * True for a serialization failure (`40001`), a deadlock (`40P01`), a
   * failure before anything was sent (no connection could be opened, or it
   * closed first), and a gateway's "not now" (`57P03`) when that gateway says
   * that its refusals are exact. False for every failure after a statement
   * was sent, `57P01` among them: it may have run.
   */
  readonly safeToRetry: boolean;

  constructor(kind: ErrorKind, message: string, sqlState?: string, options?: { cause?: unknown; code?: string; safeToRetry?: boolean }) {
    super(message, options?.cause === undefined ? undefined : { cause: options.cause });
    this.kind = kind;
    this.sqlState = sqlState;
    this.code = options?.code ?? (sqlState ? (ORM_CODES[sqlState] ?? sqlState) : undefined);
    this.safeToRetry = options?.safeToRetry ?? (kind === 'server' && (sqlState === '40001' || sqlState === '40P01'));
  }

  /** What the server said with its code. `exact`: its `57P03` means that nothing ran. */
  static server(message: string, sqlState: string | undefined, exact = false): RasterizedDbError {
    return new RasterizedDbError('server', message, sqlState, exact && sqlState === '57P03' ? { safeToRetry: true } : undefined);
  }

  /**
   * An error answer's text: the message, ending in ` (SQLSTATE xxxxx)` when
   * the server knew a code. A gateway's own errors begin with theirs instead
   * (`57P03: …`); every code has a digit, which a word before a colon has not.
   */
  static fromServer(text: string, exact = false): RasterizedDbError {
    const m = /\s*\(SQLSTATE ([0-9A-Z]{5})\)\s*$/.exec(text);
    if (m) return RasterizedDbError.server(text.slice(0, m.index), m[1], exact);
    const g = /^(?=[A-Z]*[0-9])([0-9A-Z]{5}): /.exec(text);
    if (g) return RasterizedDbError.server(text.slice(g[0].length), g[1], exact);
    // No code given: an integrity violation is known by the engine's own
    // words, which open its message (a value the client wrote cannot).
    const lower = text.toLowerCase();
    const phrase = INTEGRITY_PHRASES.find(([p]) => lower.startsWith(p));
    return new RasterizedDbError('server', text, phrase?.[1]);
  }
}

/** Thrown when a `…OrThrow` read, or a write by unique key, finds no row (Prisma's P2025). */
export class NotFoundError extends RasterizedDbError {
  override name = 'NotFoundError';
  constructor(message: string) {
    super('usage', message, undefined, { code: 'P2025' });
  }
}

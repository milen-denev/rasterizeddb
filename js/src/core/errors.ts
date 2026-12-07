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

  constructor(kind: ErrorKind, message: string, sqlState?: string, options?: { cause?: unknown; code?: string }) {
    super(message, options?.cause === undefined ? undefined : { cause: options.cause });
    this.kind = kind;
    this.sqlState = sqlState;
    this.code = options?.code ?? (sqlState ? (ORM_CODES[sqlState] ?? sqlState) : undefined);
  }

  /** An error answer's text: the message, ending in ` (SQLSTATE xxxxx)` when the server knew a code. */
  static fromServer(text: string): RasterizedDbError {
    const m = /\s*\(SQLSTATE ([0-9A-Z]{5})\)\s*$/.exec(text);
    if (m) return new RasterizedDbError('server', text.slice(0, m.index), m[1]);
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

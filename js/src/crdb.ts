/**
 * `.crdb` files: a table's rows written to a file, and a file taken into a
 * table. Node.js, Bun and Deno only: the file is on disk.
 *
 * A `.crdb` file holds rows column by column, encoded and compressed as the
 * server's columnar tables hold them, with a header of its own and a SHA-256
 * over all of it.
 *
 * ```ts
 * // Every row of `events` into a file; `drain` deletes them once the file is safely on disk.
 * const written = await exportCrdb(db, 'events', 'events-2026-01.crdb', { drain: true });
 * // And into a table of another database, one time only.
 * const taken = await importCrdb(other, 'events', 'events-2026-01.crdb', { once: true });
 * ```
 */
import { createHash, randomBytes } from 'node:crypto';
import { lstat, open, rename, rm } from 'node:fs/promises';
import { dirname } from 'node:path';
import type { Client, Transaction } from './core/client.js';
import { RasterizedDbError } from './core/errors.js';
import { literalString, quoteIdent } from './core/literals.js';

/** The bytes of a file one statement carries to the server. */
const PIECE = 256 << 10;
/** The pieces of a file read from the server at a time. */
const PIECES_AT_ONCE = 4;
const MAGIC = Uint8Array.from([0x43, 0x52, 0x44, 0x42, 0x01, 0x0d, 0x0a, 0x00]);

export interface CrdbExport {
  /**
   * Delete the rows from the table once the file is safely on disk. The file
   * may then be the only copy of them, so a drain does not replace a file
   * already at the path: it fails and deletes nothing.
   */
  drain?: boolean;
  /** Let a `drain` replace a file already at the path. Any other export always does. */
  replace?: boolean;
  /** Bytes of the caller's own kept in the file's header (at most 1 MiB). */
  meta?: Uint8Array;
  /** The file's id, sixteen bytes; the server makes one when this is not given. */
  fileId?: Uint8Array;
}

export interface CrdbImport {
  /** Take a file's id one time only: a file imported into the table before stores nothing. */
  once?: boolean;
  /** One value per named column, in every row the file brings. */
  set?: Record<string, unknown>;
  /** Columns that take the time of the import in every row. */
  setNow?: readonly string[];
  /** A broker topic that gets one message when the import commits. */
  publishTo?: string;
}

export interface CrdbExported {
  rows: number;
  bytes: number;
  /** The file's id, as hex. */
  fileId: string;
  /** The SHA-256 the file ends with, over all that precedes it, as hex. */
  sha256: string;
}

export interface CrdbImported {
  rows: number;
  /** The file was imported before and `once` was asked: nothing was taken. */
  repeat: boolean;
}

export interface CrdbInfo {
  /** The file's id, as hex. */
  fileId: string;
  madeAt: Date;
  rows: number;
  groups: number;
  meta: Uint8Array;
  /** The table it was written from. */
  table: string;
  /** Each column's name and its type as SQL writes it. */
  columns: { name: string; type: string }[];
}

const hex = (bytes: Uint8Array) => Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('hex');

function bad(path: string, what: string): RasterizedDbError {
  return new RasterizedDbError('usage', `${path}: ${what}`);
}

function crc32(bytes: Uint8Array): number {
  let crc = ~0;
  for (const b of bytes) {
    crc ^= b;
    for (let i = 0; i < 8; i++) crc = (crc >>> 1) ^ (0xedb88320 & -(crc & 1));
  }
  return ~crc >>> 0;
}

/** Reads the header of the `.crdb` file at `path`. */
export async function crdbInfo(path: string): Promise<CrdbInfo> {
  const file = await open(path, 'r');
  try {
    const head = Buffer.alloc(12);
    if ((await file.read(head, 0, 12, 0)).bytesRead < 12 || !head.subarray(0, 8).equals(MAGIC)) throw bad(path, 'is not a .crdb file');
    const length = head.readUInt32LE(8);
    if (length > 16 << 20) throw bad(path, `is not a .crdb file: a header of ${length} bytes`);
    const h = Buffer.alloc(length + 4);
    if ((await file.read(h, 0, h.length, 12)).bytesRead < h.length) throw bad(path, 'ends early');
    if (crc32(h.subarray(0, length)) !== h.readUInt32LE(length)) throw bad(path, "is damaged: its header's checksum does not match");
    let at = 0;
    const take = (n: number) => {
      if (at + n > length) throw bad(path, 'is damaged: its header cannot be read');
      at += n;
      return h.subarray(at - n, at);
    };
    const text = () => new TextDecoder('utf-8', { fatal: true }).decode(take(take(2).readUInt16LE(0)));
    const version = take(2).readUInt16LE(0);
    take(2);
    if (version !== 1) throw bad(path, 'is damaged: its header cannot be read');
    const fileId = hex(take(16));
    const madeAt = new Date(Number(take(8).readBigInt64LE(0) / 1000n));
    const rows = Number(take(8).readBigUInt64LE(0));
    const groups = take(4).readUInt32LE(0);
    const meta = new Uint8Array(take(take(4).readUInt32LE(0)));
    const table = text();
    const columns: { name: string; type: string }[] = [];
    for (let n = take(2).readUInt16LE(0); n > 0; n--) {
      const name = text();
      const type = text();
      take(3);
      columns.push({ name, type });
    }
    return { fileId, madeAt, rows, groups, meta, table, columns };
  } catch (e) {
    if (e instanceof TypeError) throw bad(path, 'is damaged: its header cannot be read');
    throw e;
  } finally {
    await file.close();
  }
}

/** Checks the file at `path` against the SHA-256 it ends with, and returns it as hex. */
export async function crdbVerify(path: string): Promise<string> {
  const file = await open(path, 'r');
  try {
    const { size } = await file.stat();
    if (size < 8 + 4 + 4 + 1 + 32) throw bad(path, 'is not a .crdb file: it is too short');
    const hash = createHash('sha256');
    const buf = Buffer.alloc(1 << 20);
    let at = 0;
    while (at < size - 32) {
      const { bytesRead } = await file.read(buf, 0, Math.min(buf.length, size - 32 - at), at);
      if (!bytesRead) throw bad(path, 'ends early');
      hash.update(buf.subarray(0, bytesRead));
      at += bytesRead;
    }
    const said = Buffer.alloc(32);
    await file.read(said, 0, 32, size - 32);
    if (!hash.digest().equals(said)) throw bad(path, 'is damaged: its SHA-256 does not match its content');
    return said.toString('hex');
  } finally {
    await file.close();
  }
}

/** Refuses a path something is at: what a drain wrote may be nowhere else. */
async function nothingAt(path: string): Promise<void> {
  try {
    await lstat(path);
  } catch (e) {
    if ((e as { code?: string }).code === 'ENOENT') return;
    throw e;
  }
  throw new RasterizedDbError(
    'usage',
    `${path}: there is a file already, and a drain does not replace one: it may be the only copy of its rows (nothing was deleted; allow it with \`replace\`)`,
  );
}

const piecesName = () => `rdb_crdb_pieces_${randomBytes(8).toString('hex')}`;

async function within<T>(client: Client, fn: (tx: Transaction) => Promise<T>): Promise<T> {
  const tx = await client.begin();
  try {
    const result = await fn(tx);
    await tx.commit();
    return result;
  } catch (e) {
    try {
      await tx.rollback();
    } catch {
      // The first failure is the one to report.
    }
    throw e;
  }
}

/**
 * Writes every row of `table` to a `.crdb` file at `path`, replacing a file
 * already there unless it drains the table (`replace` allows that too).
 *
 * Runs in one transaction on a connection of its own. The file is written
 * beside `path` under another name, checked against the hash it ends with,
 * synced and renamed into place; only then does the transaction commit,
 * which is when `drain`'s delete takes effect. A failure before that leaves
 * the table as it was and no file.
 */
export async function exportCrdb(client: Client, table: string, path: string, options: CrdbExport = {}): Promise<CrdbExported> {
  const keep = !!options.drain && !options.replace;
  if (keep) await nothingAt(path);
  const pieces = piecesName();
  let text = `EXPORT CRDB FROM ${quoteIdent(table)} INTO ${pieces}`;
  if (options.drain) text += ' DRAIN';
  if (options.meta?.length) text += ` META '${hex(options.meta)}'`;
  if (options.fileId) {
    if (options.fileId.length !== 16) throw new RasterizedDbError('usage', 'a .crdb file id is sixteen bytes');
    text += ` FILE ID '${hex(options.fileId)}'`;
  }
  const part = `${path}.part`;
  try {
    return await within(client, async (tx) => {
      const rows = (await tx.script(text)).affected;
      const file = await open(part, 'w');
      const hash = createHash('sha256');
      // The last 32 bytes are the hash itself: held back from it.
      let tail = Buffer.alloc(0);
      let bytes = 0;
      try {
        for (let at = 0; ; at += PIECES_AT_ONCE) {
          const got = await tx.query<[Uint8Array]>(
            { sql: `SELECT piece FROM ${pieces} WHERE seq >= ${at} AND seq < ${at + PIECES_AT_ONCE} ORDER BY seq` },
            { rowMode: 'array' },
          );
          for (const [piece] of got.rows) {
            if (!(piece instanceof Uint8Array)) throw new RasterizedDbError('protocol', 'a piece of the file was not answered as bytes');
            await file.write(piece);
            bytes += piece.length;
            tail = Buffer.concat([tail, piece]);
            if (tail.length > 32) {
              hash.update(tail.subarray(0, tail.length - 32));
              tail = Buffer.from(tail.subarray(tail.length - 32));
            }
          }
          if (got.rows.length < PIECES_AT_ONCE) break;
        }
        if (tail.length !== 32 || !hash.digest().equals(tail)) throw bad(part, 'is not the file the server wrote: its SHA-256 does not match its content');
        await file.sync();
      } finally {
        await file.close();
      }
      const { fileId } = await crdbInfo(part);
      // Again: another export may have put one there meanwhile.
      if (keep) await nothingAt(path);
      await rename(part, path);
      // The rename itself, where a directory can be synced.
      try {
        const dir = await open(dirname(path) || '.', 'r');
        await dir.sync().catch(() => {});
        await dir.close();
      } catch {
        // Not every platform opens a directory.
      }
      await tx.query({ sql: `DROP TABLE ${pieces}` });
      return { rows, bytes, fileId, sha256: tail.toString('hex') };
    });
  } catch (e) {
    await rm(part, { force: true });
    throw e;
  }
}

/**
 * Takes the `.crdb` file at `path` into `table`: all of it or none of it.
 *
 * Runs in one transaction on a connection of its own. The file's columns
 * are matched to the table's by name: a column the table does not have
 * refuses the file; one the file does not have takes the column's default,
 * or NULL. The server checks the file, chunk by chunk and against the hash
 * it ends with, before the import commits.
 */
export async function importCrdb(client: Client, table: string, path: string, options: CrdbImport = {}): Promise<CrdbImported> {
  const pieces = piecesName();
  let text = `IMPORT CRDB INTO ${quoteIdent(table)} FROM ${pieces}`;
  if (options.once) text += ' ONCE';
  const pairs = [
    ...Object.entries(options.set ?? {}).map(([column, value]) => `${quoteIdent(column)} = ${literalString(value)}`),
    ...(options.setNow ?? []).map((column) => `${quoteIdent(column)} = now()`),
  ];
  if (pairs.length) text += ` SET (${pairs.join(', ')})`;
  if (options.publishTo) text += ` PUBLISH TO ${quoteIdent(options.publishTo)}`;
  const held = (await crdbInfo(path)).rows;
  const file = await open(path, 'r');
  try {
    return await within(client, async (tx) => {
      await tx.query({ sql: `CREATE TABLE ${pieces} (seq INTEGER PRIMARY KEY, piece BYTEA NOT NULL)` });
      const buf = Buffer.alloc(PIECE);
      for (let seq = 0, at = 0; ; seq++) {
        let n = 0;
        while (n < PIECE) {
          const { bytesRead } = await file.read(buf, n, PIECE - n, at + n);
          if (!bytesRead) break;
          n += bytesRead;
        }
        if (!n) break;
        at += n;
        await tx.query({ sql: `INSERT INTO ${pieces} (seq, piece) VALUES (${seq}, ${literalString(new Uint8Array(buf.subarray(0, n)))})` });
        if (n < PIECE) break;
      }
      const rows = (await tx.script(text)).affected;
      await tx.query({ sql: `DROP TABLE ${pieces}` });
      return { rows, repeat: !!options.once && rows === 0 && held > 0 };
    });
  } finally {
    await file.close();
  }
}

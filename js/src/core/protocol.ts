/**
 * Requests and answers of the native protocol (docs/native-protocol.md).
 */
import { utf8, Writer } from './bytes.js';
import { RasterizedDbError } from './errors.js';
import { castOf, literalString, writeLiteral } from './literals.js';
import { scanSql } from './sqlscan.js';
import { decodeArray, decodeCell, textParser, Tag, type DecodeOptions, type ElementParser } from './values.js';

/** The first byte of an answer. */
export const Answer = { Ack: 0, Count: 1, Rows: 2, Error: 3, Simple: 4, Notices: 5 } as const;

export interface Notice {
  severity: string;
  sqlState: string;
  message: string;
}

/** A statement whose values travel apart from its text. */
export interface Statement {
  /** SQL with `$1 … $n` placeholders. */
  sql: string;
  params?: readonly unknown[];
}

/** What a request past this many bytes of rendered SQL is sent as instead: plain text. */
const MAX_RENDERED = 8 * 1024 * 1024;

const EXEC = new TextEncoder().encode('\x01EXEC;');

/**
 * Writes a statement after the frame header: the EXEC form when the server
 * knows it and the statement has values, else the statement with its values
 * written in.
 */
export function writeStatement(w: Writer, st: Statement, exec: boolean): void {
  const params = st.params ?? [];
  const scanned = scanSql(st.sql);
  if (scanned.secondStatementAt >= 0) {
    throw new RasterizedDbError('usage', `the text holds more than one statement (a second starts at byte ${scanned.secondStatementAt}); send each on its own, or use $executeScript`);
  }
  if (scanned.paramCount > params.length) {
    throw new RasterizedDbError('usage', `the statement uses $${scanned.paramCount} but ${params.length} value(s) were given`);
  }
  const spans = scanned.spans;
  if (spans.length === 0) {
    w.bytes(scanned.utf8);
    return;
  }
  const casts = spans.map((s) => castOf(params[s.param], s.keeps));
  if (exec && params.length <= 0xffff && spans.length <= 0xffff) {
    const start = w.length;
    w.bytes(EXEC);
    // A value has one literal and may be cast in one place alone, so its cast
    // is written on the placeholder.
    const textLength = scanned.utf8.length + casts.reduce((sum, cast) => sum + cast.length, 0);
    w.u32(textLength);
    let copied = 0;
    spans.forEach((s, i) => {
      if (!casts[i]) return;
      w.bytes(scanned.utf8.subarray(copied, s.end));
      w.ascii(casts[i]!);
      copied = s.end;
    });
    w.bytes(scanned.utf8.subarray(copied));
    w.u16(params.length);
    const used = new Uint8Array(params.length);
    for (const s of spans) used[s.param] = 1;
    const lengths = new Array<number>(params.length);
    for (let i = 0; i < params.length; i++) {
      const lengthAt = w.skip(4);
      if (used[i]) writeLiteral(w, params[i]);
      lengths[i] = w.length - lengthAt - 4;
      w.patchU32(lengthAt, lengths[i]!);
    }
    w.u16(spans.length);
    let rendered = textLength;
    let shift = 0;
    spans.forEach((s, i) => {
      w.u32(s.start + shift);
      w.u32(s.end + shift);
      w.u16(s.param);
      shift += casts[i]!.length;
      rendered += lengths[s.param]! - (s.end - s.start);
    });
    if (rendered <= MAX_RENDERED) return;
    w.length = start;
  }
  // Plain text: the literals spliced in where the placeholders were.
  const text = scanned.utf8;
  let from = 0;
  spans.forEach((s, i) => {
    w.bytes(text.subarray(from, s.start));
    writeLiteral(w, params[s.param]);
    w.ascii(casts[i]!);
    from = s.end;
  });
  w.bytes(text.subarray(from));
}

/** The statement as the text the server would run, for logs and errors. */
export function renderStatement(st: Statement): string {
  const scanned = scanSql(st.sql);
  if (scanned.spans.length === 0) return st.sql;
  const parts: string[] = [];
  const dec = new TextDecoder();
  let from = 0;
  for (const s of scanned.spans) {
    parts.push(dec.decode(scanned.utf8.subarray(from, s.start)), literalString(st.params?.[s.param]) + castOf(st.params?.[s.param], s.keeps));
    from = s.end;
  }
  parts.push(dec.decode(scanned.utf8.subarray(from)));
  return parts.join('');
}

// ------------------------------------------------------------- answers

/** Splits notices off the front of an answer; returns where the answer starts. */
export function takeNotices(a: Uint8Array, sink: ((n: Notice) => void) | undefined): number {
  if (a.length === 0 || a[0] !== Answer.Notices) return 0;
  if (a.length < 5) throw truncated();
  const count = new DataView(a.buffer, a.byteOffset, a.byteLength).getUint32(1, true);
  let at = 5;
  const field = () => {
    const end = a.indexOf(0, at);
    if (end < 0) throw truncated();
    const s = utf8(a, at, end);
    at = end + 1;
    return s;
  };
  for (let i = 0; i < count; i++) {
    const severity = field();
    const sqlState = field();
    const message = field();
    sink?.({ severity, sqlState, message });
  }
  if (at >= a.length) throw truncated();
  return at;
}

const truncated = () => new RasterizedDbError('protocol', 'an answer is truncated');

export function u64At(dv: DataView, at: number): number {
  return dv.getUint32(at + 4, true) * 4294967296 + dv.getUint32(at, true);
}

// -------------------------------------------------------------- rows

/** Reads the cells of one row in order. Generated row builders call `next()`. */
export class Cells {
  buf!: Uint8Array;
  dv!: DataView;
  p = 0;
  end = 0;
  /** The index of the next cell in its row. */
  col = 0;
  /** Declared NUMERIC scales by column, for cells sent without one. */
  scales: readonly (number | undefined)[] | undefined;
  constructor(readonly o: DecodeOptions) {}

  next(): unknown {
    const p = this.p;
    if (p + 17 > this.end) throw new RasterizedDbError('protocol', 'a row has fewer cells than its columns');
    const dv = this.dv;
    const size = dv.getUint32(p, true);
    if (dv.getUint32(p + 4, true) !== 0 || p + 17 + size > this.end) throw new RasterizedDbError('protocol', 'a cell runs past its row');
    const at = p + 16;
    this.p = at + size + 1;
    return decodeCell(this.buf[at + size]!, this.buf, dv, at, size, this.o, this.scales?.[this.col++]);
  }

  /** The next cell as an array whose elements are read by `element`. */
  nextArray(element: ElementParser): unknown {
    const p = this.p;
    if (p + 17 > this.end) throw new RasterizedDbError('protocol', 'a row has fewer cells than its columns');
    const dv = this.dv;
    const size = dv.getUint32(p, true);
    const at = p + 16;
    this.p = at + size + 1;
    const tag = this.buf[at + size]!;
    const col = this.col++;
    if (tag === Tag.Array) return decodeArray(this.buf, dv, at, size, element);
    return decodeCell(tag, this.buf, dv, at, size, this.o, this.scales?.[col]);
  }
}

/** Turns the cells of a row into a value: an object keyed by column, or an array. */
export type RowBuilder = (cells: Cells) => unknown;

let codegen: boolean | undefined;
function canGenerate(): boolean {
  if (codegen === undefined) {
    try {
      codegen = new Function('return 1')() === 1;
    } catch {
      // Cloudflare Workers and strict CSP refuse eval.
      codegen = false;
    }
  }
  return codegen;
}

const builders = new Map<string, RowBuilder>();

/**
 * A row builder for these column names. Where the runtime allows it the
 * builder is generated code that makes an object literal of a fixed shape,
 * which V8, JSC and SpiderMonkey all optimise to a single hidden class.
 * `post[i]`, when given, converts column i's value after it is read; `element[i]`
 * reads column i's array elements.
 */
export function rowBuilder(names: readonly string[], post?: readonly (((v: unknown) => unknown) | undefined)[], element?: readonly (ElementParser | undefined)[]): RowBuilder {
  const plain = !post?.some(Boolean) && !element?.some(Boolean);
  const key = plain ? names.join('\u0000') : undefined;
  if (key !== undefined) {
    const hit = builders.get(key);
    if (hit) return hit;
  }
  let built: RowBuilder;
  const read = (i: number) => (element?.[i] ? `c.nextArray(e[${i}])` : 'c.next()');
  if (canGenerate() && !names.includes('__proto__') && new Set(names).size === names.length) {
    const fields = names.map((n, i) => `${JSON.stringify(n)}:${post?.[i] ? `p[${i}](${read(i)})` : read(i)}`);
    built = new Function('p', 'e', `return function(c){return {${fields.join(',')}}}`)(post, element) as RowBuilder;
  } else {
    built = (c) => {
      const row: Record<string, unknown> = {};
      for (let i = 0; i < names.length; i++) {
        let v = element?.[i] ? c.nextArray(element[i]!) : c.next();
        if (post?.[i]) v = post[i]!(v);
        if (names[i] === '__proto__') Object.defineProperty(row, '__proto__', { value: v, enumerable: true, writable: true, configurable: true });
        else row[names[i]!] = v;
      }
      return row;
    };
  }
  if (key !== undefined) {
    if (builders.size > 4096) builders.clear();
    builders.set(key, built);
  }
  return built;
}

/** Builds each row as an array of its cells. */
export const arrayRow: RowBuilder = (c) => {
  const out: unknown[] = [];
  while (c.p < c.end) out.push(c.next());
  return out;
};

/** The rows of a rows answer, starting after its tag byte. */
export function readRows(a: Uint8Array, at: number, build: RowBuilder, o: DecodeOptions, scales?: readonly (number | undefined)[]): unknown[] {
  const rows: unknown[] = [];
  const dv = new DataView(a.buffer, a.byteOffset, a.byteLength);
  const c = new Cells(o);
  c.buf = a;
  c.dv = dv;
  c.scales = scales;
  const n = a.length;
  while (at < n) {
    if (at + 4 > n) throw truncated();
    const end = at + 4 + dv.getUint32(at, true);
    if (end > n) throw truncated();
    c.p = at + 4;
    c.end = end;
    c.col = 0;
    rows.push(build(c));
    if (c.p !== end) throw new RasterizedDbError('protocol', 'a row has more cells than its columns');
    at = end;
  }
  return rows;
}

// ---------------------------------------------------- the simple-query form

export interface ColumnInfo {
  name: string;
  oid: number;
  /** The type modifier: for NUMERIC(p,s), ((p << 16) | s) + 4; -1 when none. */
  typmod: number;
}

export interface SimpleResult {
  columns: ColumnInfo[] | undefined;
  rows: unknown[];
  command: string | undefined;
  affected: number;
}

export interface SimpleAnswerScan {
  results: SimpleResult[];
  error: RasterizedDbError | undefined;
  /** `I` idle, `T` in a block, `E` in a failed one; '' when the answer never said. */
  status: string;
}

function errorFields(a: Uint8Array, at: number, end: number): { message: string; code: string | undefined; severity: string } {
  let message = '', code: string | undefined, severity = 'NOTICE';
  while (at < end && a[at] !== 0) {
    const f = a[at++];
    const stop = a.indexOf(0, at);
    if (stop < 0 || stop > end) throw new RasterizedDbError('protocol', 'a simple-query answer is damaged');
    const v = utf8(a, at, stop);
    at = stop + 1;
    if (f === 0x43) code = v;
    else if (f === 0x4d) message = v;
    else if (f === 0x53) severity = v;
  }
  return { message, code: code || undefined, severity };
}

function tagCount(tag: string): number | undefined {
  const m = /^(INSERT|UPDATE|DELETE|MERGE|COPY|EXPORT|IMPORT|SELECT)\b.*?(\d+)$/.exec(tag);
  return m && m[1] !== 'SELECT' ? Number(m[2]) : undefined;
}

/** What an answer says of the connection it came on. */
export interface LinkFacts {
  /** The gateway said `rdb.refusals = exact`: its `57P03` means that nothing ran. */
  refusalsExact: boolean;
}

/**
 * Reads a simple-query answer (after its tag byte): PostgreSQL backend
 * messages, each a kind byte, a big-endian i32 length that counts itself, and a body.
 */
export function readSimple(a: Uint8Array, at: number, o: DecodeOptions, notices: ((n: Notice) => void) | undefined, objects = true, link?: LinkFacts): SimpleAnswerScan {
  const dv = new DataView(a.buffer, a.byteOffset, a.byteLength);
  const results: SimpleResult[] = [];
  let error: RasterizedDbError | undefined;
  let status = '';
  let current: SimpleResult | undefined;
  let parsers: (ElementParser | undefined)[] = [];
  while (at < a.length) {
    if (a.length - at < 5) throw new RasterizedDbError('protocol', 'a simple-query answer is cut short');
    const kind = a[at]!;
    const length = dv.getInt32(at + 1, false) - 4;
    const body = at + 5;
    const end = body + length;
    if (length < 0 || end > a.length) throw new RasterizedDbError('protocol', "a simple-query message's length runs past the answer");
    at = end;
    switch (kind) {
      case 0x54: { // T
        const count = dv.getInt16(body, false);
        const columns: ColumnInfo[] = [];
        let p = body + 2;
        for (let i = 0; i < count; i++) {
          const stop = a.indexOf(0, p);
          const name = utf8(a, p, stop);
          p = stop + 1;
          const oid = dv.getInt32(p + 6, false);
          const typmod = dv.getInt32(p + 12, false);
          p += 18;
          columns.push({ name, oid, typmod });
        }
        current = { columns, rows: [], command: undefined, affected: 0 };
        parsers = columns.map((c) => textParser(c.oid, o));
        break;
      }
      case 0x44: { // D
        if (!current?.columns) break;
        const count = dv.getInt16(body, false);
        let p = body + 2;
        const values: unknown[] = new Array(count);
        for (let i = 0; i < count; i++) {
          const n = dv.getInt32(p, false);
          p += 4;
          if (n < 0) values[i] = null;
          else {
            const text = utf8(a, p, p + n);
            p += n;
            const parse = parsers[i];
            values[i] = parse ? parse(text) : text;
          }
        }
        if (objects) {
          const row: Record<string, unknown> = {};
          current.columns.forEach((c, i) => (row[c.name] = values[i]));
          current.rows.push(row);
        } else current.rows.push(values);
        break;
      }
      case 0x43: { // C
        let stop = a.indexOf(0, body);
        if (stop < 0 || stop > end) stop = end;
        const tag = utf8(a, body, stop);
        const r = current ?? { columns: undefined, rows: [], command: undefined, affected: 0 };
        r.command = tag;
        r.affected = tagCount(tag) ?? r.rows.length;
        results.push(r);
        current = undefined;
        break;
      }
      case 0x45: { // E
        const f = errorFields(a, body, end);
        // Of a script, what came before the refused statement did run.
        const e = RasterizedDbError.server(f.message, f.code, link?.refusalsExact && results.length === 0);
        error = error ? new RasterizedDbError('server', `${error.message}; then: ${f.message}`, error.sqlState, { safeToRetry: false }) : e;
        current = undefined;
        break;
      }
      case 0x4e: { // N
        if (notices) {
          const f = errorFields(a, body, end);
          notices({ severity: f.severity, sqlState: f.code ?? '00000', message: f.message });
        }
        break;
      }
      case 0x53: { // S: ParameterStatus, two strings
        const stop = a.indexOf(0, body);
        if (link && stop >= 0 && stop < end && utf8(a, body, stop) === 'rdb.refusals') {
          const close = a.indexOf(0, stop + 1);
          link.refusalsExact = utf8(a, stop + 1, close < 0 || close > end ? end : close) === 'exact';
        }
        break;
      }
      case 0x5a: // Z
        // A description with no CommandComplete after it (DESCRIBE's answer) is a result too.
        if (current) {
          current.affected = current.rows.length;
          results.push(current);
          current = undefined;
        }
        status = length > 0 ? String.fromCharCode(a[body]!) : 'I';
        break;
      case 0x49: // I: EmptyQueryResponse
        break;
    }
  }
  return { results, error, status };
}

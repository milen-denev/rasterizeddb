/**
 * JavaScript values as SQL literals. The native protocol has no Bind
 * message: a value travels as the literal the client would have written, in
 * the `\x01EXEC;` form beside the statement text rather than inside it, so it
 * is never parsed as SQL.
 */
import { hex, Writer } from './bytes.js';
import { RasterizedDbError } from './errors.js';
import { BARE, TYPED, WIDE } from './places.js';
import type { Interval } from './values.js';

const usage = (m: string) => new RasterizedDbError('usage', m);

/** Marks an interval value; plain objects are sent as JSON. */
export class IntervalValue implements Interval {
  constructor(
    readonly months: number,
    readonly days: number,
    readonly microseconds: number,
  ) {}
}

export function quoteText(w: Writer, s: string): void {
  if (s.indexOf('\0') >= 0) throw usage('a text value cannot contain a NUL character');
  w.u8(0x27);
  let from = 0;
  for (;;) {
    const q = s.indexOf("'", from);
    if (q < 0) break;
    w.utf8(s.slice(from, q + 1));
    w.u8(0x27);
    from = q + 1;
  }
  w.utf8(from === 0 ? s : s.slice(from));
  w.u8(0x27);
}

function pad(n: number, width: number): string {
  return String(n).padStart(width, '0');
}

/** `YYYY-MM-DD HH:MM:SS[.fff]+00`, in UTC. */
export function timestampText(d: Date): string {
  const t = d.getTime();
  if (Number.isNaN(t)) throw usage('an Invalid Date has no SQL literal');
  const year = d.getUTCFullYear();
  if (year < 1 || year > 9999) throw usage(`a timestamp in year ${year} has no literal here: years 1 to 9999 are written`);
  let s = `${pad(year, 4)}-${pad(d.getUTCMonth() + 1, 2)}-${pad(d.getUTCDate(), 2)} ${pad(d.getUTCHours(), 2)}:${pad(d.getUTCMinutes(), 2)}:${pad(d.getUTCSeconds(), 2)}`;
  const ms = d.getUTCMilliseconds();
  if (ms) s += '.' + pad(ms, 3);
  return s + '+00';
}

export function intervalText(v: Interval): string {
  const parts: string[] = [];
  if (v.months) parts.push(`${v.months} mons`);
  if (v.days) parts.push(`${v.days} days`);
  if (v.microseconds || parts.length === 0) parts.push(`${v.microseconds} microseconds`);
  return parts.join(' ');
}

function numberLiteral(w: Writer, v: number): void {
  if (Number.isNaN(v)) return w.ascii("'NaN'");
  if (!Number.isFinite(v)) return w.ascii(v < 0 ? "'-Infinity'" : "'Infinity'");
  // Negative values in parentheses: `x-$1` must not become the comment `x--1`.
  if (v < 0 || Object.is(v, -0)) {
    w.u8(0x28);
    w.ascii(String(v));
    w.u8(0x29);
  } else w.ascii(String(v));
}

/**
 * The cast that `value` needs where a placeholder keeps its type
 * (`places.ts`), or `''`: a small bigint alone is an `integer`, and `'NaN'` a
 * text. A `number` has none: whether 5 is an integer or a float is not known.
 */
export function castOf(value: unknown, keeps: number): string {
  if (typeof value === 'bigint') return keeps >= TYPED && BigInt.asIntN(64, value) === value ? '::bigint' : '';
  return typeof value === 'number' && keeps !== BARE && keeps !== WIDE && !Number.isFinite(value) ? '::float8' : '';
}

/** Writes `value` as a SQL literal. */
export function writeLiteral(w: Writer, value: unknown): void {
  switch (typeof value) {
    case 'string':
      return quoteText(w, value);
    case 'number':
      return numberLiteral(w, value);
    case 'boolean':
      return w.ascii(value ? 'true' : 'false');
    case 'bigint':
      if (value < 0n) {
        w.u8(0x28);
        w.ascii(value.toString());
        w.u8(0x29);
      } else w.ascii(value.toString());
      return;
    case 'undefined':
      return w.ascii('NULL');
    case 'object': {
      if (value === null) return w.ascii('NULL');
      if (value instanceof Date) return quoteText(w, timestampText(value));
      if (value instanceof Uint8Array) {
        w.ascii("'\\x");
        w.ascii(hex(value));
        w.u8(0x27);
        return;
      }
      if (Array.isArray(value)) return quoteText(w, arrayText(value));
      if (value instanceof IntervalValue) return quoteText(w, intervalText(value));
      if (value instanceof ArrayBuffer) return writeLiteral(w, new Uint8Array(value));
      if (ArrayBuffer.isView(value)) return writeLiteral(w, new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
      // Anything else is a JSON document.
      return quoteText(w, JSON.stringify(value));
    }
    default:
      throw usage(`a ${typeof value} has no SQL literal`);
  }
}

/** A JS array as an array literal's text, `{1,2,"a \"b\""}`. */
export function arrayText(values: readonly unknown[]): string {
  let s = '{';
  for (let i = 0; i < values.length; i++) {
    if (i > 0) s += ',';
    s += elementText(values[i]);
  }
  return s + '}';
}

function elementText(v: unknown): string {
  if (v === null || v === undefined) return 'NULL';
  switch (typeof v) {
    case 'number':
      return Number.isNaN(v) ? 'NaN' : Number.isFinite(v) ? String(v) : v < 0 ? '-Infinity' : 'Infinity';
    case 'bigint':
      return v.toString();
    case 'boolean':
      return v ? 't' : 'f';
  }
  if (Array.isArray(v)) return arrayText(v);
  let text: string;
  if (typeof v === 'string') {
    if (v.indexOf('\0') >= 0) throw usage('a text value cannot contain a NUL character');
    text = v;
  } else if (v instanceof Date) text = timestampText(v);
  else if (v instanceof Uint8Array) text = '\\x' + hex(v);
  else if (v instanceof IntervalValue) text = intervalText(v);
  else text = JSON.stringify(v);
  return '"' + text.replace(/["\\]/g, '\\$&') + '"';
}

/** A literal as a string, for the text form of a statement. */
export function literalString(value: unknown): string {
  const w = new Writer(64);
  writeLiteral(w, value);
  return new TextDecoder().decode(w.buf.subarray(0, w.length));
}

/** A double-quoted identifier. Always quoted: the name is matched exactly. */
export function quoteIdent(name: string): string {
  if (!name || name.indexOf('\0') >= 0) throw usage(`"${name}" is not a usable identifier`);
  return '"' + name.replaceAll('"', '""') + '"';
}

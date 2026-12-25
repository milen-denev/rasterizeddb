/**
 * Cells to JavaScript values.
 *
 * A native row is `[u32 payload length]`, then per column
 * `[u64 size][u64 schema id][data][u8 type tag]`, little endian unless said.
 * The simple-query form instead carries PostgreSQL text, read by type OID.
 */
import { hex, utf8 } from './bytes.js';
import { RasterizedDbError } from './errors.js';

export const Tag = {
  I8: 1, I16: 2, I32: 3, I64: 4, I128: 5,
  U8: 6, U16: 7, U32: 8, U64: 9, U128: 10,
  F32: 11, F64: 12, Char: 13, String: 14,
  TimestampTz: 15, Bool: 16, Uuid: 17, Inet: 18, Numeric: 19, Bytea: 20,
  Array: 21, JsonbDocument: 22, Jsonb: 23, Interval: 24,
  Date: 29, Time: 30, Timestamp: 46, Json: 47, Vector: 48, Cidr: 52,
  Null: 253,
} as const;

/** A PostgreSQL interval, kept exact: months and days do not have fixed lengths. */
export interface Interval {
  months: number;
  days: number;
  microseconds: number;
}

/** How 64-bit and wider integers are returned. */
export type BigIntMode = 'bigint' | 'number' | 'string';

export interface DecodeOptions {
  bigint: BigIntMode;
  /** `string` keeps NUMERIC exact (default); `number` converts. */
  numeric: 'string' | 'number';
  /**
   * `date` (default) reads timestamps and dates as `Date`, intervals as
   * objects. `text` gives PostgreSQL's text for them, as `pg` does with its
   * parsers off: microseconds are kept.
   */
  temporal?: 'date' | 'text';
}

export const DEFAULT_DECODE: DecodeOptions = { bigint: 'bigint', numeric: 'string' };

function dateText(days: number): string {
  const d = new Date(days * MS_PER_DAY);
  const y = d.getUTCFullYear();
  const body = `${String(Math.abs(y)).padStart(4, '0')}-${pad2(d.getUTCMonth() + 1)}-${pad2(d.getUTCDate())}`;
  return y <= 0 ? `${String(1 - y).padStart(4, '0')}${body.slice(4)} BC` : body;
}

/** Microseconds since the Unix epoch as `YYYY-MM-DD HH:MM:SS[.ffffff]`. */
function timestampText(us: number, zone: boolean): string {
  const days = Math.floor(us / 86_400_000_000);
  const text = dateText(days) + ' ' + clockText(us - days * 86_400_000_000);
  return zone ? (text.endsWith(' BC') ? text.slice(0, -3) + '+00 BC' : text + '+00') : text;
}

export function intervalPgText(i: Interval): string {
  const parts: string[] = [];
  const years = Math.trunc(i.months / 12), months = i.months % 12;
  if (years) parts.push(`${years} year${Math.abs(years) === 1 ? '' : 's'}`);
  if (months) parts.push(`${months} mon${Math.abs(months) === 1 ? '' : 's'}`);
  if (i.days) parts.push(`${i.days} day${Math.abs(i.days) === 1 ? '' : 's'}`);
  if (i.microseconds || !parts.length) parts.push((i.microseconds < 0 ? '-' : '') + clockText(Math.abs(i.microseconds)));
  return parts.join(' ');
}

const TWO32 = 4294967296;

/** A plain Uint8Array copy: a Node Buffer's slice() would be a view keeping the whole chunk alive. */
function copy(buf: Uint8Array, start: number, end: number): Uint8Array {
  return new Uint8Array(buf.subarray(start, end));
}
/** Days from 1970-01-01 to 2000-01-01. */
const PG_EPOCH_DAYS = 10957;
const MS_PER_DAY = 86_400_000;

function wide(v: bigint, mode: BigIntMode): bigint | number | string {
  return mode === 'bigint' ? v : mode === 'number' ? Number(v) : v.toString();
}

/** A little-endian signed 64-bit integer, as a number when it fits exactly. */
function i64(dv: DataView, at: number, mode: BigIntMode): bigint | number | string {
  if (mode === 'number') {
    const lo = dv.getUint32(at, true);
    const hi = dv.getInt32(at + 4, true);
    return hi * TWO32 + lo;
  }
  return wide(dv.getBigInt64(at, true), mode);
}

function i128(dv: DataView, at: number): bigint {
  return (dv.getBigInt64(at + 8, true) << 64n) | dv.getBigUint64(at, true);
}

function u128(dv: DataView, at: number): bigint {
  return (dv.getBigUint64(at + 8, true) << 64n) | dv.getBigUint64(at, true);
}

/** An unscaled integer and a scale as decimal text. */
export function decimalText(unscaled: bigint | number, scale: number): string {
  const negative = unscaled < 0;
  let digits = (negative ? -unscaled : unscaled).toString();
  if (scale === 0) return negative ? '-' + digits : digits;
  if (digits.length <= scale) digits = '0'.repeat(scale - digits.length + 1) + digits;
  const point = digits.length - scale;
  return (negative ? '-' : '') + digits.slice(0, point) + '.' + digits.slice(point);
}

/**
 * Thrown for a NUMERIC cell sent without its scale byte (a RETURNING of a
 * NUMERIC(p,s) column, on servers up to 1.2): the value is unscaled at the
 * column's declared scale, which the driver learns from DESCRIBE.
 */
export class MissingScale extends RasterizedDbError {
  constructor() {
    super('protocol', 'a NUMERIC(p,s) value arrived without its scale (a RETURNING on servers up to 1.2 sends one so): return it as text (RETURNING price::text) or read it back with SELECT');
  }
}

function numeric(buf: Uint8Array, dv: DataView, at: number, size: number, o: DecodeOptions, declared: number | undefined): string | number {
  let scale: number;
  if (size === 17) scale = buf[at + 16]!;
  else if (size === 16) {
    if (declared === undefined) throw new MissingScale();
    scale = declared;
  } else throw new RasterizedDbError('protocol', `a NUMERIC cell of ${size} bytes`);
  // Fast path: the value fits in 53 bits, so no BigInt is made.
  const lo = dv.getUint32(at, true);
  const hi = dv.getInt32(at + 4, true);
  const w2 = dv.getInt32(at + 8, true);
  const w3 = dv.getInt32(at + 12, true);
  let text: string;
  const small = hi >= 0 ? hi < 0x200000 && w2 === 0 && w3 === 0 : hi >= -0x200000 && w2 === -1 && w3 === -1;
  if (small) {
    text = decimalText(hi * TWO32 + lo, scale);
  } else {
    text = decimalText(i128(dv, at), scale);
  }
  return o.numeric === 'number' ? Number(text) : text;
}

const HEX = Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, '0'));

export function uuidText(buf: Uint8Array, at: number): string {
  let s = '';
  for (let i = 0; i < 16; i++) {
    if (i === 4 || i === 6 || i === 8 || i === 10) s += '-';
    s += HEX[buf[at + i]!];
  }
  return s;
}

/** An inet cell: a family byte, sixteen address bytes (an IPv4 address in the first four), the prefix length. */
function inetText(buf: Uint8Array, at: number, size: number): string {
  if (size !== 18) return hex(buf, at, at + size);
  const v4 = buf[at] === 4;
  const prefix = buf[at + 17]!;
  let address: string;
  if (v4) {
    address = `${buf[at + 1]}.${buf[at + 2]}.${buf[at + 3]}.${buf[at + 4]}`;
  } else {
    const groups: string[] = [];
    for (let i = 0; i < 16; i += 2) groups.push(((buf[at + 1 + i]! << 8) | buf[at + 2 + i]!).toString(16));
    // An IPv4-mapped address prints its IPv4 part as one.
    address = groups.slice(0, 5).every((g) => g === '0') && groups[5] === 'ffff'
      ? `::ffff:${buf[at + 13]}.${buf[at + 14]}.${buf[at + 15]}.${buf[at + 16]}`
      : compressV6(groups);
  }
  return prefix === (v4 ? 32 : 128) ? address : `${address}/${prefix}`;
}

/** A `cidr` as it prints: with its prefix length, which `inetText` leaves out for a whole address. */
export function cidrText(value: unknown): unknown {
  return typeof value === 'string' && !value.includes('/') ? `${value}/${value.includes(':') ? 128 : 32}` : value;
}

function compressV6(groups: string[]): string {
  let best = -1, bestLength = 0;
  for (let i = 0; i < 8; ) {
    if (groups[i] !== '0') { i++; continue; }
    let j = i;
    while (j < 8 && groups[j] === '0') j++;
    if (j - i > bestLength && j - i > 1) { best = i; bestLength = j - i; }
    i = j;
  }
  if (best < 0) return groups.join(':');
  return groups.slice(0, best).join(':') + '::' + groups.slice(best + bestLength).join(':');
}

function pad2(n: number): string {
  return n < 10 ? '0' + n : '' + n;
}

/** Microseconds of a day as `HH:MM:SS[.ffffff]`. */
export function clockText(micros: number): string {
  const total = Math.floor(micros / 1_000_000);
  const fraction = micros - total * 1_000_000;
  let s = `${pad2(Math.floor(total / 3600))}:${pad2(Math.floor(total / 60) % 60)}:${pad2(total % 60)}`;
  if (fraction !== 0) s += '.' + String(fraction).padStart(6, '0').replace(/0+$/, '');
  return s;
}

/** Microseconds since the Unix epoch, read as lo/hi words so no BigInt is made. */
function micros(dv: DataView, at: number): number {
  return dv.getInt32(at + 4, true) * TWO32 + dv.getUint32(at, true);
}

/** Decodes one native cell. */
export function decodeCell(tag: number, buf: Uint8Array, dv: DataView, at: number, size: number, o: DecodeOptions, scale?: number): unknown {
  switch (tag) {
    case Tag.I32: return dv.getInt32(at, true);
    case Tag.String: case Tag.Char: return utf8(buf, at, at + size);
    case Tag.I64: return i64(dv, at, o.bigint);
    case Tag.Null: return null;
    case Tag.Bool: return buf[at] !== 0;
    case Tag.F64: return dv.getFloat64(at, true);
    case Tag.I16: return dv.getInt16(at, true);
    case Tag.TimestampTz: case Tag.Timestamp:
      return o.temporal === 'text' ? timestampText(micros(dv, at), tag === Tag.TimestampTz) : new Date(Math.floor(micros(dv, at) / 1000));
    case Tag.Numeric: return numeric(buf, dv, at, size, o, scale);
    case Tag.Uuid: return uuidText(buf, at);
    case Tag.F32: return dv.getFloat32(at, true);
    case Tag.Json: case Tag.Jsonb: return size === 0 ? null : JSON.parse(utf8(buf, at, at + size));
    case Tag.Date:
      return o.temporal === 'text' ? dateText(dv.getInt32(at, false) + PG_EPOCH_DAYS) : new Date((dv.getInt32(at, false) + PG_EPOCH_DAYS) * MS_PER_DAY);
    case Tag.Time: return clockText(dv.getInt32(at, false) * TWO32 + dv.getUint32(at + 4, false));
    case Tag.Bytea: return copy(buf, at, at + size);
    case Tag.Array: return decodeArray(buf, dv, at, size, undefined);
    case Tag.Interval: {
      const i: Interval = {
        microseconds: dv.getInt32(at, false) * TWO32 + dv.getUint32(at + 4, false),
        days: dv.getInt32(at + 8, false),
        months: dv.getInt32(at + 12, false),
      };
      return o.temporal === 'text' ? intervalPgText(i) : i;
    }
    case Tag.I8: return dv.getInt8(at);
    case Tag.U8: return buf[at];
    case Tag.U16: return dv.getUint16(at, true);
    case Tag.U32: return dv.getUint32(at, true);
    case Tag.U64: return wide(dv.getBigUint64(at, true), o.bigint);
    case Tag.I128: return wide(i128(dv, at), o.bigint);
    case Tag.U128: return wide(u128(dv, at), o.bigint);
    case Tag.Inet: return inetText(buf, at, size);
    case Tag.Cidr: return cidrText(inetText(buf, at, size));
    case Tag.JsonbDocument:
      throw new RasterizedDbError('usage', 'this is a stored JSONB document, not JSON text: select the column as col::text');
    default:
      // A type this client has no reader for: its bytes.
      return copy(buf, at, at + size);
  }
}

// ---------------------------------------------------------------- arrays

/** Turns one array element's text into a value. */
export type ElementParser = (text: string) => unknown;

/**
 * An array cell: PostgreSQL's binary array framing around text elements.
 * `[i32 dims][i32 flags][i32 elemtype]`, per dimension `[i32 count][i32 lower]`,
 * then per element `[i32 length (-1 = NULL)][text]`, all big endian.
 */
export function decodeArray(buf: Uint8Array, dv: DataView, at: number, size: number, element: ElementParser | undefined): unknown[] | string {
  const end = at + size;
  // A text cell that happens to carry an array literal.
  if (size > 0 && (buf[at] === 0x7b /* { */ || buf[at] === 0x5b /* [ */)) {
    return parseArrayText(utf8(buf, at, end), element);
  }
  if (size < 12) throw new RasterizedDbError('protocol', 'an array cell is cut short');
  const dims = dv.getInt32(at, false);
  if (dims === 0) return [];
  if (dims < 0 || dims > 6) throw new RasterizedDbError('protocol', 'an array cell has a bad dimension count');
  const counts: number[] = [];
  let p = at + 12;
  for (let d = 0; d < dims; d++) {
    counts.push(dv.getInt32(p, false));
    p += 8;
  }
  const flat: unknown[] = [];
  let total = 1;
  for (const c of counts) total *= c;
  for (let i = 0; i < total; i++) {
    if (p + 4 > end) throw new RasterizedDbError('protocol', 'an array cell is cut short');
    const length = dv.getInt32(p, false);
    p += 4;
    if (length < 0) {
      flat.push(null);
      continue;
    }
    const text = utf8(buf, p, p + length);
    p += length;
    flat.push(element ? element(text) : text);
  }
  return dims === 1 ? flat : nest(flat, counts, 0, { at: 0 });
}

function nest(flat: unknown[], counts: number[], d: number, cursor: { at: number }): unknown[] {
  const out: unknown[] = [];
  for (let i = 0; i < counts[d]!; i++) {
    out.push(d === counts.length - 1 ? flat[cursor.at++] : nest(flat, counts, d + 1, cursor));
  }
  return out;
}

/** An array literal (`{1,2,"a b",NULL}`, possibly nested) to values. */
export function parseArrayText(text: string, element: ElementParser | undefined): unknown[] {
  let i = 0;
  const s = text.trim();
  // `[1:3]={…}`: explicit bounds; the elements are what matters.
  if (s[0] === '[') {
    const eq = s.indexOf('={');
    if (eq < 0) throw new RasterizedDbError('protocol', 'not an array literal');
    i = eq + 1;
  }
  const parse = (): unknown[] => {
    if (s[i] !== '{') throw new RasterizedDbError('protocol', 'not an array literal');
    i++;
    const out: unknown[] = [];
    if (s[i] === '}') {
      i++;
      return out;
    }
    for (;;) {
      while (s[i] === ' ') i++;
      if (s[i] === '{') {
        out.push(parse());
      } else if (s[i] === '"') {
        i++;
        let v = '';
        while (i < s.length && s[i] !== '"') {
          if (s[i] === '\\') i++;
          v += s[i++];
        }
        i++;
        out.push(element ? element(v) : v);
      } else {
        const start = i;
        while (i < s.length && s[i] !== ',' && s[i] !== '}') i++;
        const v = s.slice(start, i).trim();
        out.push(v === 'NULL' ? null : element ? element(v) : v);
      }
      while (s[i] === ' ') i++;
      if (s[i] === ',') {
        i++;
        continue;
      }
      if (s[i] === '}') {
        i++;
        return out;
      }
      throw new RasterizedDbError('protocol', 'an array literal is malformed');
    }
  };
  return parse();
}

// ------------------------------------------------------------ by type OID

/** PostgreSQL type OIDs this client reads specially. */
export const Oid = {
  bool: 16, bytea: 17, char: 18, name: 19, int8: 20, int2: 21, int4: 23, text: 25, oid: 26,
  json: 114, cidr: 650, float4: 700, float8: 701, bpchar: 1042, varchar: 1043, date: 1082, time: 1083,
  timestamp: 1114, timestamptz: 1184, interval: 1186, numeric: 1700, uuid: 2950, jsonb: 3802,
  boolArray: 1000, int2Array: 1005, int4Array: 1007, int8Array: 1016, textArray: 1009,
  float4Array: 1021, float8Array: 1022, numericArray: 1231, varcharArray: 1015, uuidArray: 2951,
  charArray: 1002, nameArray: 1003, bpcharArray: 1014, oidArray: 1028,
  jsonArray: 199, jsonbArray: 3807, timestampArray: 1115, timestamptzArray: 1185, dateArray: 1182,
} as const;

const ARRAY_ELEMENT: Record<number, number> = {
  [Oid.boolArray]: Oid.bool, [Oid.int2Array]: Oid.int2, [Oid.int4Array]: Oid.int4,
  [Oid.int8Array]: Oid.int8, [Oid.textArray]: Oid.text, [Oid.float4Array]: Oid.float4,
  [Oid.float8Array]: Oid.float8, [Oid.numericArray]: Oid.numeric, [Oid.varcharArray]: Oid.varchar,
  [Oid.charArray]: Oid.char, [Oid.nameArray]: Oid.name, [Oid.bpcharArray]: Oid.bpchar, [Oid.oidArray]: Oid.oid,
  [Oid.uuidArray]: Oid.uuid, [Oid.jsonArray]: Oid.json, [Oid.jsonbArray]: Oid.jsonb,
  [Oid.timestampArray]: Oid.timestamp, [Oid.timestamptzArray]: Oid.timestamptz, [Oid.dateArray]: Oid.date,
};

/** Whether an OID names an array type, and of what. */
export function arrayElementOid(oid: number): number | undefined {
  return ARRAY_ELEMENT[oid];
}

function parseTimestamp(text: string): Date {
  // `2024-01-02 03:04:05.123456+00` → ISO, which Date reads.
  let iso = text.replace(' ', 'T');
  if (/[+-]\d\d$/.test(iso)) iso += ':00';
  else if (!/(Z|[+-]\d\d:\d\d)$/.test(iso)) iso += 'Z';
  return new Date(iso);
}

/** A parser for PostgreSQL text of a type, or undefined to keep the text. */
export function textParser(oid: number, o: DecodeOptions): ElementParser | undefined {
  switch (oid) {
    case Oid.int2: case Oid.int4: case Oid.oid: case Oid.float4: case Oid.float8:
      return (t) => (t === 'NaN' ? NaN : t === 'Infinity' ? Infinity : t === '-Infinity' ? -Infinity : Number(t));
    case Oid.int8:
      return o.bigint === 'bigint' ? (t) => BigInt(t) : o.bigint === 'number' ? Number : undefined;
    case Oid.numeric:
      return o.numeric === 'number' ? Number : undefined;
    case Oid.bool:
      return (t) => t === 't' || t === 'true';
    case Oid.json: case Oid.jsonb:
      return (t) => JSON.parse(t);
    case Oid.timestamp: case Oid.timestamptz:
      return parseTimestamp;
    case Oid.date:
      return (t) => new Date(t + 'T00:00:00Z');
    case Oid.bytea:
      return (t) => {
        if (!t.startsWith('\\x')) return new TextEncoder().encode(t);
        const out = new Uint8Array((t.length - 2) / 2);
        for (let i = 0; i < out.length; i++) out[i] = parseInt(t.substr(2 + i * 2, 2), 16);
        return out;
      };
    default: {
      const element = ARRAY_ELEMENT[oid];
      if (element !== undefined) {
        const inner = textParser(element, o);
        return (t) => parseArrayText(t, inner);
      }
      return undefined;
    }
  }
}

/**
 * An interval as PostgreSQL writes it (`1 year 2 mons 3 days 04:05:06.5`,
 * `-00:00:01`, `@ 1 day ago` is not read).
 */
export function parseIntervalText(t: string): Interval {
  let months = 0, days = 0, micros = 0;
  const re = /(-?\d+)\s+(years?|mons?|days?)|([+-]?)(\d+):(\d\d):(\d\d)(?:\.(\d{1,6}))?/g;
  for (let m = re.exec(t); m; m = re.exec(t)) {
    if (m[1] !== undefined) {
      const n = Number(m[1]);
      if (m[2]!.startsWith('year')) months += n * 12;
      else if (m[2]!.startsWith('mon')) months += n;
      else days += n;
    } else {
      const sign = m[3] === '-' ? -1 : 1;
      const frac = m[7] ? Number(m[7].padEnd(6, '0')) : 0;
      micros += sign * ((Number(m[4]) * 3600 + Number(m[5]) * 60 + Number(m[6])) * 1_000_000 + frac);
    }
  }
  return { months, days, microseconds: micros };
}

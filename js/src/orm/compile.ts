/**
 * Query arguments to SQL. Values never enter the text: each becomes a `$n`
 * placeholder whose literal travels beside the statement, so a statement of
 * the same shape is the same text, and the server answers it from a parse it
 * has already made.
 */
import { RasterizedDbError } from '../core/errors.js';
import { IntervalValue, quoteIdent } from '../core/literals.js';
import { rowBuilder, type RowBuilder } from '../core/protocol.js';
import type { ElementParser } from '../core/values.js';
import type { AnySchema, ColumnKind, FieldInfo, Model, RelationConfig } from './schema.js';

const usage = (m: string) => new RasterizedDbError('usage', m);

export class Params {
  readonly values: unknown[] = [];
  add(v: unknown): string {
    this.values.push(v);
    return '$' + this.values.length;
  }
}

export interface Ctx {
  schema: AnySchema;
  params: Params;
  alias: number;
}

export function newCtx(schema: AnySchema): Ctx {
  return { schema, params: new Params(), alias: 0 };
}

export function nextAlias(ctx: Ctx): string {
  return 't' + ctx.alias++;
}

export const q = quoteIdent;

export function col(alias: string | undefined, f: FieldInfo): string {
  return alias ? `${q(alias)}.${q(f.dbName)}` : q(f.dbName);
}

/** A JS value as the parameter a column of this kind takes. */
export function toParam(f: FieldInfo, v: unknown): unknown {
  if (v === null || v === undefined) return null;
  switch (f.config.kind) {
    case 'json':
    case 'jsonb':
      // A JSON document is sent as its text; a JSON string value too, quoted.
      return f.config.array ? (v as unknown[]).map((e) => JSON.stringify(e)) : JSON.stringify(v);
    case 'interval':
      if (typeof v === 'object' && !(v instanceof IntervalValue)) {
        const i = v as { months?: number; days?: number; microseconds?: number };
        return new IntervalValue(i.months ?? 0, i.days ?? 0, i.microseconds ?? 0);
      }
      return v;
    case 'date':
      return v instanceof Date ? v.toISOString().slice(0, 10) : v;
    default:
      return v;
  }
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  if (v === null || typeof v !== 'object') return false;
  const p = Object.getPrototypeOf(v);
  return p === Object.prototype || p === null;
}

const FILTER_KEYS = new Set([
  'equals', 'not', 'in', 'notIn', 'lt', 'lte', 'gt', 'gte', 'contains', 'startsWith', 'endsWith', 'mode', 'has', 'hasEvery', 'hasSome', 'isEmpty',
]);

function isFilter(f: FieldInfo, v: unknown): v is Record<string, unknown> {
  if (!isPlainObject(v)) return false;
  const keys = Object.keys(v);
  // A JSON column's plain object is a value unless it reads as a filter.
  if (f.config.kind === 'json' || f.config.kind === 'jsonb') return keys.length > 0 && keys.every((k) => FILTER_KEYS.has(k));
  return true;
}

function escapeLike(s: string): string {
  return s.replace(/[\\%_]/g, '\\$&');
}

function fieldWhere(ctx: Ctx, alias: string, f: FieldInfo, v: unknown): string {
  const c = col(alias, f);
  const p = ctx.params;
  if (v === null) return `${c} IS NULL`;
  if (!isFilter(f, v)) return `${c} = ${p.add(toParam(f, v))}`;
  const parts: string[] = [];
  const insensitive = v.mode === 'insensitive';
  for (const [op, arg] of Object.entries(v)) {
    if (arg === undefined) continue;
    switch (op) {
      case 'mode':
        break;
      case 'equals':
        if (arg === null) parts.push(`${c} IS NULL`);
        else if (insensitive) parts.push(`LOWER(${c}) = LOWER(${p.add(arg)})`);
        else parts.push(`${c} = ${p.add(toParam(f, arg))}`);
        break;
      case 'not':
        if (arg === null) parts.push(`${c} IS NOT NULL`);
        else if (isFilter(f, arg)) parts.push(`NOT (${fieldWhere(ctx, alias, f, { ...arg, mode: v.mode })})`);
        else if (insensitive) parts.push(`LOWER(${c}) <> LOWER(${p.add(arg)})`);
        else parts.push(`${c} <> ${p.add(toParam(f, arg))}`);
        break;
      case 'in':
      case 'notIn': {
        const list = arg as unknown[];
        if (!Array.isArray(list)) throw usage(`${op} takes a list`);
        if (list.length === 0) parts.push(op === 'in' ? 'FALSE' : 'TRUE');
        else parts.push(`${c} ${op === 'in' ? 'IN' : 'NOT IN'} (${list.map((x) => p.add(toParam(f, x))).join(', ')})`);
        break;
      }
      case 'lt': parts.push(`${c} < ${p.add(toParam(f, arg))}`); break;
      case 'lte': parts.push(`${c} <= ${p.add(toParam(f, arg))}`); break;
      case 'gt': parts.push(`${c} > ${p.add(toParam(f, arg))}`); break;
      case 'gte': parts.push(`${c} >= ${p.add(toParam(f, arg))}`); break;
      case 'contains':
      case 'startsWith':
      case 'endsWith': {
        const s = escapeLike(String(arg));
        const pattern = op === 'contains' ? `%${s}%` : op === 'startsWith' ? `${s}%` : `%${s}`;
        parts.push(`${c} ${insensitive ? 'ILIKE' : 'LIKE'} ${p.add(pattern)}`);
        break;
      }
      case 'has':
        parts.push(arg === null ? `NULL = ANY(${c})` : `${p.add(arg)} = ANY(${c})`);
        break;
      case 'hasEvery':
        parts.push(`${c} @> ${p.add(arg)}`);
        break;
      case 'hasSome':
        parts.push(`${c} && ${p.add(arg)}`);
        break;
      case 'isEmpty':
        parts.push(arg ? `COALESCE(cardinality(${c}), 0) = 0` : `cardinality(${c}) > 0`);
        break;
      default:
        throw usage(`unknown filter "${op}" on ${f.name}`);
    }
  }
  return parts.length === 0 ? 'TRUE' : parts.length === 1 ? parts[0]! : `(${parts.join(' AND ')})`;
}

function joinOn(alias: string, m: Model, rel: RelationConfig, targetAlias: string, target: Model): string {
  return rel.fields.map((name, i) => `${col(targetAlias, target.field(rel.references[i]!))} = ${col(alias, m.field(name))}`).join(' AND ');
}

function relationWhere(ctx: Ctx, alias: string, m: Model, rel: RelationConfig, v: unknown): string {
  const target = ctx.schema[rel.target]!;
  const exists = (inner: unknown, negate: boolean, notInner = false) => {
    const a = nextAlias(ctx);
    let cond = joinOn(alias, m, rel, a, target);
    if (inner !== undefined && inner !== null) {
      const w = compileWhere(ctx, target, a, inner as Record<string, unknown>);
      if (w) cond += notInner ? ` AND NOT (${w})` : ` AND ${w}`;
    }
    return `${negate ? 'NOT ' : ''}EXISTS (SELECT 1 FROM ${q(target.table)} AS ${q(a)} WHERE ${cond})`;
  };
  if (rel.kind === 'many') {
    if (!isPlainObject(v)) throw usage('a filter on a list relation takes some, every or none');
    const parts: string[] = [];
    if (v.some !== undefined) parts.push(exists(v.some, false));
    if (v.none !== undefined) parts.push(exists(v.none, true));
    if (v.every !== undefined) parts.push(exists(v.every, true, true));
    return parts.join(' AND ') || 'TRUE';
  }
  if (v === null) return exists(undefined, true);
  if (isPlainObject(v) && ('is' in v || 'isNot' in v)) {
    const parts: string[] = [];
    if ('is' in v && v.is !== undefined) parts.push(v.is === null ? exists(undefined, true) : exists(v.is, false));
    if ('isNot' in v && v.isNot !== undefined) parts.push(v.isNot === null ? exists(undefined, false) : exists(v.isNot, true));
    return parts.join(' AND ') || 'TRUE';
  }
  return exists(v, false);
}

/** A WHERE condition, or '' when `where` says nothing. */
export function compileWhere(ctx: Ctx, m: Model, alias: string, where: Record<string, unknown> | undefined): string {
  if (!where) return '';
  const parts: string[] = [];
  for (const [key, v] of Object.entries(where)) {
    if (v === undefined) continue;
    if (key === 'AND') {
      for (const w of Array.isArray(v) ? v : [v]) {
        const c = compileWhere(ctx, m, alias, w);
        if (c) parts.push(c);
      }
    } else if (key === 'OR') {
      const list = (v as Record<string, unknown>[]).map((w) => compileWhere(ctx, m, alias, w) || 'TRUE');
      parts.push(list.length ? `(${list.join(' OR ')})` : 'FALSE');
    } else if (key === 'NOT') {
      for (const w of Array.isArray(v) ? v : [v]) {
        const c = compileWhere(ctx, m, alias, w);
        if (c) parts.push(`NOT (${c})`);
      }
    } else if (m.relations.has(key)) {
      parts.push(relationWhere(ctx, alias, m, m.relations.get(key)!, v));
    } else {
      parts.push(fieldWhere(ctx, alias, m.field(key), v));
    }
  }
  return parts.join(' AND ');
}

export type OrderSpec = { field: FieldInfo; desc: boolean; nulls?: 'first' | 'last' };

export function orderSpecs(m: Model, orderBy: unknown): OrderSpec[] {
  if (!orderBy) return [];
  const out: OrderSpec[] = [];
  for (const entry of Array.isArray(orderBy) ? orderBy : [orderBy]) {
    for (const [key, dir] of Object.entries(entry as Record<string, unknown>)) {
      if (dir === undefined) continue;
      if (typeof dir === 'string') out.push({ field: m.field(key), desc: dir === 'desc' });
      else {
        const d = dir as { sort: string; nulls?: 'first' | 'last' };
        out.push({ field: m.field(key), desc: d.sort === 'desc', nulls: d.nulls });
      }
    }
  }
  return out;
}

export function compileOrder(alias: string | undefined, specs: OrderSpec[], flip = false): string {
  if (!specs.length) return '';
  return (
    ' ORDER BY ' +
    specs
      .map((s) => {
        const desc = s.desc !== flip;
        let nulls = s.nulls;
        if (flip && nulls) nulls = nulls === 'first' ? 'last' : 'first';
        return `${col(alias, s.field)} ${desc ? 'DESC' : 'ASC'}${nulls ? ` NULLS ${nulls.toUpperCase()}` : ''}`;
      })
      .join(', ')
  );
}

// ------------------------------------------------------------- selection

export interface RelationPlan {
  name: string;
  rel: RelationConfig;
  args: Record<string, unknown>;
}

export interface Plan {
  model: Model;
  /** Columns read, in order. */
  columns: FieldInfo[];
  /** Columns read only to match relations, removed from the result. */
  hidden: string[];
  relations: RelationPlan[];
  /** Relations whose rows are counted into `_count`. */
  counts: string[];
  build: RowBuilder;
}

const ELEMENT: Partial<Record<ColumnKind, ElementParser>> = {
  int: Number, smallint: Number, real: Number, double: Number,
  bigint: (t) => BigInt(t),
  boolean: (t) => t === 't' || t === 'true',
  timestamptz: (t) => new Date(/[zZ]|[+-]\d\d(:?\d\d)?$/.test(t) ? t.replace(' ', 'T').replace(/([+-]\d\d)$/, '$1:00') : t.replace(' ', 'T') + 'Z'),
  timestamp: (t) => new Date(t.replace(' ', 'T') + 'Z'),
  date: (t) => new Date(t + 'T00:00:00Z'),
  json: (t) => JSON.parse(t),
  jsonb: (t) => JSON.parse(t),
};

const builderCache = new WeakMap<Model, Map<string, RowBuilder>>();

export function builderFor(m: Model, columns: FieldInfo[]): RowBuilder {
  let byModel = builderCache.get(m);
  if (!byModel) builderCache.set(m, (byModel = new Map()));
  const key = columns.map((c) => c.name).join(',');
  let b = byModel.get(key);
  if (!b) {
    const element = columns.map((c) => (c.config.array ? (ELEMENT[c.config.kind] ?? ((t: string) => t)) : undefined));
    const post = columns.map((c) => (textRead(c) && c.config.kind !== 'decimal' ? parseJson : undefined));
    b = rowBuilder(columns.map((c) => c.name), post, element);
    byModel.set(key, b);
  }
  return b;
}

/** Which columns and relations a read of `m` with these arguments needs. */
export function plan(schema: AnySchema, m: Model, args: { select?: unknown; include?: unknown } | undefined): Plan {
  const select = args?.select as Record<string, unknown> | undefined;
  const include = args?.include as Record<string, unknown> | undefined;
  if (select && include) throw usage('select and include cannot be used together; nest include inside select');
  const columns: FieldInfo[] = [];
  const relations: RelationPlan[] = [];
  let counts: string[] = [];
  const takeRelations = (from: Record<string, unknown>) => {
    for (const [key, v] of Object.entries(from)) {
      if (!v) continue;
      if (key === '_count') {
        counts = v === true ? [...m.relations].filter(([, r]) => r.kind === 'many').map(([n]) => n) : Object.keys((v as { select: Record<string, unknown> }).select).filter((k) => (v as { select: Record<string, unknown> }).select[k]);
        continue;
      }
      const rel = m.relations.get(key);
      if (rel) relations.push({ name: key, rel, args: v === true ? {} : (v as Record<string, unknown>) });
      else if (!select || !m.fields.has(key)) throw usage(`${m.table} has no relation "${key}"`);
    }
  };
  if (select) {
    for (const [key, v] of Object.entries(select)) if (v && m.fields.has(key)) columns.push(m.fields.get(key)!);
    takeRelations(select);
  } else {
    columns.push(...m.fields.values());
    if (include) takeRelations(include);
  }
  const hidden: string[] = [];
  const need = (name: string) => {
    if (!columns.some((c) => c.name === name)) {
      columns.push(m.field(name));
      hidden.push(name);
    }
  };
  for (const r of relations) r.rel.fields.forEach(need);
  for (const name of counts) m.relations.get(name)!.fields.forEach(need);
  if (columns.length === 0) {
    // Nothing selected but relations: read the key so there is a row.
    const key = m.primaryKey[0] ?? m.fields.keys().next().value!;
    need(key);
  }
  return { model: m, columns, hidden, relations, counts, build: builderFor(m, columns) };
}

/**
 * Columns read as their text: NUMERIC (exact, and the same on servers that
 * send a NUMERIC cell without its scale) and JSON (a RETURNING may otherwise
 * carry a JSONB column's stored form).
 */
function textRead(f: FieldInfo): boolean {
  const k = f.config.kind;
  return k === 'decimal' || ((k === 'json' || k === 'jsonb') && !f.config.array);
}

const parseJson = (v: unknown) => (typeof v === 'string' ? JSON.parse(v) : v);

/** A column as it is read. */
export function readExpr(alias: string | undefined, f: FieldInfo): string {
  return textRead(f) ? `${col(alias, f)}::text` : col(alias, f);
}

export function selectList(alias: string | undefined, p: Plan): string {
  return p.columns.map((c) => readExpr(alias, c)).join(', ');
}

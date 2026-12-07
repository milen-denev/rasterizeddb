/**
 * Query arguments to SQL. Values never enter the text: each becomes a `$n`
 * placeholder whose literal travels beside the statement, so a statement of
 * the same shape is the same text, and the server answers it from a parse it
 * has already made.
 */
import { fromHex } from '../core/bytes.js';
import { RasterizedDbError } from '../core/errors.js';
import { IntervalValue, quoteIdent } from '../core/literals.js';
import { rowBuilder, type RowBuilder } from '../core/protocol.js';
import { parseArrayText, parseIntervalText, type ElementParser } from '../core/values.js';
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

const JSON_FILTER_KEYS = new Set([
  'equals', 'not', 'path', 'mode', 'gt', 'gte', 'lt', 'lte',
  'string_contains', 'string_starts_with', 'string_ends_with', 'array_contains', 'array_starts_with', 'array_ends_with',
]);

const isJson = (f: FieldInfo) => (f.config.kind === 'json' || f.config.kind === 'jsonb') && !f.config.array;

function isFilter(f: FieldInfo, v: unknown): v is Record<string, unknown> {
  if (!isPlainObject(v)) return false;
  const keys = Object.keys(v);
  // A JSON column's plain object is a value unless it reads as a filter.
  if (isJson(f)) return keys.length > 0 && keys.every((k) => JSON_FILTER_KEYS.has(k));
  return true;
}

/**
 * Prisma's JSON filters: `{ meta: { path: ['a', 'b'], equals: 1 } }`,
 * `string_contains`, `array_contains`, `gt` …. A `path` names the value
 * inside the document the other parts test.
 */
function jsonWhere(ctx: Ctx, alias: string, f: FieldInfo, v: Record<string, unknown>): string {
  const p = ctx.params;
  const base = f.config.kind === 'json' ? `${col(alias, f)}::jsonb` : col(alias, f);
  const path = v.path === undefined ? undefined : Array.isArray(v.path) ? v.path.map(String) : String(v.path).split('.');
  const pathParam = path ? p.add(path) : undefined;
  const target = path ? `(${base} #> ${pathParam})` : base;
  const text = path ? `(${base} #>> ${pathParam})` : `(${base} #>> '{}')`;
  const insensitive = v.mode === 'insensitive';
  const doc = (x: unknown) => `${p.add(JSON.stringify(x))}::jsonb`;
  const parts: string[] = [];
  for (const [op, arg] of Object.entries(v)) {
    if (arg === undefined) continue;
    switch (op) {
      case 'path':
      case 'mode':
        break;
      case 'equals':
        parts.push(arg === null ? `${target} IS NULL` : `${target} = ${doc(arg)}`);
        break;
      case 'not':
        parts.push(arg === null ? `${target} IS NOT NULL` : `${target} <> ${doc(arg)}`);
        break;
      case 'string_contains':
      case 'string_starts_with':
      case 'string_ends_with': {
        const s = escapeLike(String(arg));
        const pattern = op === 'string_contains' ? `%${s}%` : op === 'string_starts_with' ? `${s}%` : `%${s}`;
        parts.push(`(jsonb_typeof(${target}) = 'string' AND ${text} ${insensitive ? 'ILIKE' : 'LIKE'} ${p.add(pattern)})`);
        break;
      }
      case 'array_contains':
        parts.push(`(jsonb_typeof(${target}) = 'array' AND ${target} @> ${doc(Array.isArray(arg) ? arg : [arg])})`);
        break;
      case 'array_starts_with':
        parts.push(`(jsonb_typeof(${target}) = 'array' AND ${target} -> 0 = ${doc(arg)})`);
        break;
      case 'array_ends_with':
        parts.push(`(jsonb_typeof(${target}) = 'array' AND ${target} -> -1 = ${doc(arg)})`);
        break;
      case 'gt':
      case 'gte':
      case 'lt':
      case 'lte': {
        const sym = { gt: '>', gte: '>=', lt: '<', lte: '<=' }[op];
        if (typeof arg === 'number' || typeof arg === 'bigint') {
          parts.push(`(CASE WHEN jsonb_typeof(${target}) = 'number' THEN (${text})::numeric END) ${sym} ${p.add(arg)}`);
        } else {
          parts.push(`(jsonb_typeof(${target}) = 'string' AND ${text} ${sym} ${p.add(String(arg))})`);
        }
        break;
      }
      default:
        throw usage(`unknown JSON filter "${op}" on ${f.name}`);
    }
  }
  return parts.length === 0 ? 'TRUE' : parts.length === 1 ? parts[0]! : `(${parts.join(' AND ')})`;
}

function escapeLike(s: string): string {
  return s.replace(/[\\%_]/g, '\\$&');
}

function fieldWhere(ctx: Ctx, alias: string, f: FieldInfo, v: unknown): string {
  const c = col(alias, f);
  const p = ctx.params;
  if (v === null) return `${c} IS NULL`;
  if (!isFilter(f, v)) return `${c} = ${p.add(toParam(f, v))}`;
  if (isJson(f)) return jsonWhere(ctx, alias, f, v);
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
      case 'search':
        // Full-text search, PostgreSQL's to_tsquery syntax: `cat & (dog | fox)`.
        parts.push(`to_tsvector(${c}) @@ to_tsquery(${p.add(String(arg))})`);
        break;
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

/** One ORDER BY term: a field, or (`_relevance`) a full-text rank. */
export type OrderSpec = {
  field: FieldInfo;
  desc: boolean;
  nulls?: 'first' | 'last';
  relevance?: { fields: FieldInfo[]; search: string };
};

export function orderSpecs(m: Model, orderBy: unknown): OrderSpec[] {
  if (!orderBy) return [];
  const out: OrderSpec[] = [];
  for (const entry of Array.isArray(orderBy) ? orderBy : [orderBy]) {
    for (const [key, dir] of Object.entries(entry as Record<string, unknown>)) {
      if (dir === undefined) continue;
      if (key === '_relevance') {
        const r = dir as { fields: string | string[]; search: string; sort: string };
        const fields = (Array.isArray(r.fields) ? r.fields : [r.fields]).map((n) => m.field(n));
        out.push({ field: fields[0]!, desc: r.sort === 'desc', relevance: { fields, search: r.search } });
      } else if (typeof dir === 'string') out.push({ field: m.field(key), desc: dir === 'desc' });
      else {
        const d = dir as { sort: string; nulls?: 'first' | 'last' };
        out.push({ field: m.field(key), desc: d.sort === 'desc', nulls: d.nulls });
      }
    }
  }
  return out;
}

/** The expression a spec sorts by. */
export function orderExpr(ctx: Ctx | undefined, alias: string | undefined, s: OrderSpec): string {
  if (!s.relevance) return col(alias, s.field);
  if (!ctx) throw usage('_relevance cannot be used here');
  const doc = s.relevance.fields.length === 1 ? col(alias, s.relevance.fields[0]!) : `concat_ws(' ', ${s.relevance.fields.map((f) => col(alias, f)).join(', ')})`;
  return `ts_rank(to_tsvector(${doc}), to_tsquery(${ctx.params.add(s.relevance.search)}))`;
}

export function orderTerm(expr: string, s: OrderSpec, flip: boolean): string {
  const desc = s.desc !== flip;
  let nulls = s.nulls;
  if (flip && nulls) nulls = nulls === 'first' ? 'last' : 'first';
  return `${expr} ${desc ? 'DESC' : 'ASC'}${nulls ? ` NULLS ${nulls.toUpperCase()}` : ''}`;
}

export function compileOrder(alias: string | undefined, specs: OrderSpec[], flip = false, ctx?: Ctx): string {
  if (!specs.length) return '';
  return ' ORDER BY ' + specs.map((s) => orderTerm(orderExpr(ctx, alias, s), s, flip)).join(', ');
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
export function plan(
  schema: AnySchema,
  m: Model,
  args: { select?: unknown; include?: unknown; omit?: unknown } | undefined,
  globalOmit?: Record<string, boolean | undefined>,
): Plan {
  const select = args?.select as Record<string, unknown> | undefined;
  const include = args?.include as Record<string, unknown> | undefined;
  if (select && include) throw usage('select and include cannot be used together; nest include inside select');
  if (select && args?.omit) throw usage('select and omit cannot be used together');
  const omit = select ? undefined : { ...globalOmit, ...(args?.omit as Record<string, boolean | undefined> | undefined) };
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
    for (const f of m.fields.values()) if (!omit?.[f.name]) columns.push(f);
    if (omit) for (const k of Object.keys(omit)) m.field(k);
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

// --------------------------------------------- one statement (relationLoadStrategy: 'join')

/** A relation read inside its parent's statement, and the relations read inside it. */
export interface JoinNode {
  plan: Plan;
  children: Map<string, JoinNode>;
}

/** The global omit of a model, by the model. */
export type OmitFor = (m: Model) => Record<string, boolean | undefined> | undefined;

const nameLiteral = (s: string) => `'${s.replaceAll("'", "''")}'`;

/** A field as a value inside json_build_object: a JSON column as itself, anything else as its text. */
function jsonField(alias: string, f: FieldInfo): string {
  return isJson(f) ? col(alias, f) : `(${col(alias, f)})::text`;
}

function buildObject(pairs: string[]): string {
  // json_build_object takes at most 100 arguments.
  if (pairs.length <= 100) return `json_build_object(${pairs.join(', ')})`;
  const chunks: string[] = [];
  for (let i = 0; i < pairs.length; i += 100) chunks.push(`jsonb_build_object(${pairs.slice(i, i + 100).join(', ')})`);
  return `(${chunks.join(' || ')})`;
}

/** Whether a plan's relations can all be read in one statement (distinct inside them cannot). */
export function joinable(schema: AnySchema, p: Plan): boolean {
  return p.relations.every((r) => {
    if (r.args.distinct) return false;
    const target = schema[r.rel.target]!;
    return joinable(schema, plan(schema, target, r.args));
  });
}

/**
 * One row of `m` as a JSON object, with its relations nested in it, and the
 * lateral joins that read those relations. (Each relation and count is a
 * lateral join rather than a subquery inside json_build_object: the server
 * cannot rewrite a correlated subquery that sits in a function's arguments.)
 */
function jsonObject(ctx: Ctx, m: Model, alias: string, node: JoinNode, omitFor: OmitFor): { obj: string; joins: string } {
  const pairs: string[] = [];
  const joins: string[] = [];
  for (const c of node.plan.columns) pairs.push(nameLiteral(c.name), jsonField(alias, c));
  for (const r of node.plan.relations) {
    const j = relationJoin(ctx, m, alias, r, node, omitFor);
    joins.push(j.join);
    pairs.push(nameLiteral(r.name), j.value);
  }
  if (node.plan.counts.length) {
    const counts: string[] = [];
    for (const n of node.plan.counts) {
      const j = countJoin(ctx, m, alias, n);
      joins.push(j.join);
      counts.push(nameLiteral(n), j.value);
    }
    pairs.push("'_count'", buildObject(counts));
  }
  return { obj: buildObject(pairs), joins: joins.map((j) => ' ' + j).join('') };
}

function countJoin(ctx: Ctx, m: Model, alias: string, name: string): { join: string; value: string } {
  const rel = m.relations.get(name)!;
  const target = ctx.schema[rel.target]!;
  const a = nextAlias(ctx);
  const j = nextAlias(ctx);
  return {
    join: `LEFT JOIN LATERAL (SELECT count(*) AS v FROM ${q(target.table)} AS ${q(a)} WHERE ${joinOn(alias, m, rel, a, target)}) AS ${q(j)} ON true`,
    value: `${q(j)}.v`,
  };
}

/**
 * A relation of the row `alias` as one JSON value (an object or null for a
 * one relation, an array for a many), read by a lateral join. Records the
 * relation's plan in `parent`.
 */
export function relationJoin(ctx: Ctx, m: Model, alias: string, r: RelationPlan, parent: JoinNode, omitFor: OmitFor): { join: string; value: string } {
  const target = ctx.schema[r.rel.target]!;
  const a = nextAlias(ctx);
  const node: JoinNode = { plan: plan(ctx.schema, target, r.args, omitFor(target)), children: new Map() };
  parent.children.set(r.name, node);
  let where = joinOn(alias, m, r.rel, a, target);
  const w = compileWhere(ctx, target, a, r.args.where as Record<string, unknown> | undefined);
  if (w) where += ` AND ${w}`;
  const { obj, joins } = jsonObject(ctx, target, a, node, omitFor);
  const from = `${q(target.table)} AS ${q(a)}${joins}`;
  let sub: string;
  if (r.rel.kind === 'one') sub = `SELECT ${obj} AS v FROM ${from} WHERE ${where} LIMIT 1`;
  else {
    let specs = orderSpecs(target, r.args.orderBy);
    let take = r.args.take as number | undefined;
    const skip = r.args.skip as number | undefined;
    if (take === undefined && !skip) {
      const order = specs.length ? ` ${compileOrder(a, specs, false, ctx).trim()}` : '';
      sub = `SELECT coalesce(json_agg(${obj}${order}), '[]'::json) AS v FROM ${from} WHERE ${where}`;
    } else {
      // A page of the children: numbered in order, then gathered in that order.
      if (!specs.length) specs = target.primaryKey.map((k) => ({ field: target.field(k), desc: false }));
      const backwards = take !== undefined && take < 0;
      if (backwards) take = -take!;
      const order = compileOrder(a, specs, backwards, ctx);
      let inner = `SELECT ${obj} AS j, row_number() OVER (${order.trim()}) AS rn FROM ${from} WHERE ${where}${order}`;
      if (take !== undefined) inner += ` LIMIT ${ctx.params.add(take)}`;
      if (skip) inner += ` OFFSET ${ctx.params.add(skip)}`;
      const s = nextAlias(ctx);
      sub = `SELECT coalesce(json_agg(${q(s)}.j ORDER BY ${q(s)}.rn${backwards ? ' DESC' : ''}), '[]'::json) AS v FROM (${inner}) AS ${q(s)}`;
    }
  }
  const j = nextAlias(ctx);
  return { join: `LEFT JOIN LATERAL (${sub}) AS ${q(j)} ON true`, value: `${q(j)}.v` };
}

const TEXT_VALUE: Partial<Record<ColumnKind, ElementParser>> = {
  ...ELEMENT,
  real: (t) => (t === 'NaN' ? NaN : t === 'Infinity' ? Infinity : t === '-Infinity' ? -Infinity : Number(t)),
  double: (t) => (t === 'NaN' ? NaN : t === 'Infinity' ? Infinity : t === '-Infinity' ? -Infinity : Number(t)),
  interval: (t) => parseIntervalText(t),
  bytes: (t) => (t.startsWith('\\x') ? fromHex(t.slice(2)) : new TextEncoder().encode(t)),
};

/** A field's value from the JSON a joined read made of it. */
function fromJson(f: FieldInfo, v: unknown): unknown {
  if (v === null || v === undefined) return null;
  if (isJson(f)) return v;
  const t = String(v);
  const parse = TEXT_VALUE[f.config.kind];
  if (f.config.array) return parseArrayText(t, parse);
  return parse ? parse(t) : t;
}

/** Turns the JSON of a joined relation into rows, as a read of their own would give them. */
export function fromJoined(node: JoinNode, value: unknown): unknown {
  if (typeof value === 'string') value = JSON.parse(value);
  if (value === null || value === undefined) return null;
  if (Array.isArray(value)) return value.map((v) => fromJoined(node, v));
  const obj = value as Record<string, unknown>;
  for (const c of node.plan.columns) obj[c.name] = fromJson(c, obj[c.name]);
  for (const [name, child] of node.children) obj[name] = fromJoined(child, obj[name]) ?? (node.plan.model.relations.get(name)!.kind === 'many' ? [] : null);
  if (node.plan.counts.length) {
    const counts = (obj._count ?? {}) as Record<string, unknown>;
    for (const n of node.plan.counts) counts[n] = Number(counts[n] ?? 0);
    obj._count = counts;
  }
  for (const h of node.plan.hidden) delete obj[h];
  return obj;
}

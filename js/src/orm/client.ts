/**
 * The Prisma-style client: `db.user.findMany(…)`, `db.$transaction(…)`.
 */
import { Client, Transaction, type Executor, type QueryResult, type TransactionOptions } from '../core/client.js';
import type { ClientConfig } from '../core/config.js';
import { NotFoundError, RasterizedDbError } from '../core/errors.js';
import { Sql } from '../core/sql.js';
import type { DecodeOptions } from '../core/values.js';
import type { Transport } from '../transport/types.js';
import {
  builderFor, col, compileOrder, compileWhere, newCtx, nextAlias, orderSpecs, plan, q, selectList, toParam,
  type Ctx, type Plan, type RelationPlan,
} from './compile.js';
import { pushStatements } from './ddl.js';
import { validateSchema, type AnySchema, type FieldInfo, type Model, type RelationConfig } from './schema.js';
import type {
  AggregateArgs, AggregatePayload, CountArgs, CountPayloadOf, CreateArgs, CreateManyAndReturnArgs, CreateManyArgs, DeleteArgs,
  DeleteManyArgs, FindFirstArgs, FindManyArgs, FindUniqueArgs, GroupByArgs, GroupByPayload, Payload, UpdateArgs, UpdateManyArgs, UpsertArgs,
} from './types.js';

/** The ORM always reads 64-bit integers as bigint and NUMERIC as text, as its types say. */
const ORM_DECODE: DecodeOptions = { bigint: 'bigint', numeric: 'string' };

type Rec = Record<string, unknown>;

/**
 * A query that runs when it is awaited, not when it is made, so a list of
 * them can be handed to `$transaction([...])` and run inside it.
 */
export class QueryPromise<T> implements PromiseLike<T> {
  private promise: Promise<T> | undefined;
  constructor(
    /** @internal */ readonly run: (exec: Executor) => Promise<T>,
    private readonly exec: Executor,
  ) {}

  then<A = T, B = never>(onfulfilled?: ((v: T) => A | PromiseLike<A>) | null, onrejected?: ((e: unknown) => B | PromiseLike<B>) | null): Promise<A | B> {
    return (this.promise ??= this.run(this.exec)).then(onfulfilled, onrejected);
  }
  catch<B = never>(onrejected?: ((e: unknown) => B | PromiseLike<B>) | null): Promise<T | B> {
    return this.then(undefined, onrejected);
  }
  finally(onfinally?: (() => void) | null): Promise<T> {
    return (this.promise ??= this.run(this.exec)).finally(onfinally);
  }
  get [Symbol.toStringTag](): string {
    return 'QueryPromise';
  }
}

interface Env {
  schema: AnySchema;
  client: Client;
  exec: Executor;
}

async function run(exec: Executor, ctx: Ctx, sql: string, build?: Plan['build']): Promise<QueryResult<Rec>> {
  return exec.query<Rec>({ sql, params: ctx.params.values }, { build, decode: ORM_DECODE });
}

/** Runs `fn` atomically: inside the transaction already open, or a new one. */
function atomically<T>(env: Env, exec: Executor, fn: (exec: Executor) => Promise<T>): Promise<T> {
  return exec instanceof Transaction ? fn(exec) : env.client.transaction((tx) => fn(tx));
}

function keyOf(row: Rec, names: string[]): string {
  if (names.length === 1) return keyPart(row[names[0]!]);
  return names.map((n) => keyPart(row[n])).join('\u0000');
}

function keyPart(v: unknown): string {
  return v instanceof Date ? 'd' + v.getTime() : typeof v + ':' + String(v);
}

// --------------------------------------------------------------- reading

async function findMany(env: Env, exec: Executor, m: Model, args: Rec | undefined): Promise<Rec[]> {
  const p = plan(env.schema, m, args);
  const ctx = newCtx(env.schema);
  const alias = nextAlias(ctx);
  let where = compileWhere(ctx, m, alias, args?.where as Rec | undefined);
  let specs = orderSpecs(m, args?.orderBy);
  let take = args?.take as number | undefined;
  const skip = args?.skip as number | undefined;
  const distinct = args?.distinct as string[] | undefined;
  const backwards = take !== undefined && take < 0;
  if (backwards) take = -take!;

  if (args?.cursor) {
    // The cursor row's sort values, then everything from it on in that order.
    if (!specs.length) specs = m.primaryKey.map((k) => ({ field: m.field(k), desc: false }));
    for (const k of m.primaryKey) if (!specs.some((s) => s.field.name === k)) specs.push({ field: m.field(k), desc: false });
    const at = await findMany(env, exec, m, { where: args.cursor, select: Object.fromEntries(specs.map((s) => [s.field.name, true])), take: 1 });
    if (!at.length) return [];
    const ors: string[] = [];
    for (let i = 0; i < specs.length; i++) {
      const terms: string[] = [];
      for (let j = 0; j < i; j++) terms.push(`${col(alias, specs[j]!.field)} = ${ctx.params.add(at[0]![specs[j]!.field.name])}`);
      const s = specs[i]!;
      const forward = s.desc === backwards;
      terms.push(`${col(alias, s.field)} ${forward ? '>' : '<'} ${ctx.params.add(at[0]![s.field.name])}`);
      ors.push(terms.join(' AND '));
    }
    ors.push(specs.map((s) => `${col(alias, s.field)} = ${ctx.params.add(at[0]![s.field.name])}`).join(' AND '));
    where = (where ? `(${where}) AND ` : '') + `(${ors.map((o) => `(${o})`).join(' OR ')})`;
  }
  if (backwards && !specs.length) specs = m.primaryKey.map((k) => ({ field: m.field(k), desc: false }));

  let sql = `SELECT ${selectList(alias, p)} FROM ${q(m.table)} AS ${q(alias)}`;
  if (where) sql += ` WHERE ${where}`;
  sql += compileOrder(alias, specs, backwards);
  // distinct is applied here, after the read, so the limit applies after it too.
  if (!distinct) {
    if (take !== undefined) sql += ` LIMIT ${ctx.params.add(take)}`;
    if (skip) sql += ` OFFSET ${ctx.params.add(skip)}`;
  }
  let rows = (await run(exec, ctx, sql, p.build)).rows;
  if (distinct) {
    const seen = new Set<string>();
    rows = rows.filter((r) => {
      const k = keyOf(r, distinct);
      if (seen.has(k)) return false;
      seen.add(k);
      return true;
    });
    rows = rows.slice(skip ?? 0, take === undefined ? undefined : (skip ?? 0) + take);
  }
  if (backwards) rows.reverse();
  await finish(env, exec, p, rows);
  return rows;
}

/** Loads relations and counts into rows of a plan, then drops the columns read only for that. */
async function finish(env: Env, exec: Executor, p: Plan, rows: Rec[]): Promise<void> {
  if (!rows.length) return;
  for (const r of p.relations) await loadRelation(env, exec, p.model, r, rows);
  for (const name of p.counts) await loadCount(env, exec, p.model, name, rows);
  if (p.counts.length) for (const row of rows) row._count ??= {};
  if (p.hidden.length) for (const row of rows) for (const h of p.hidden) delete row[h];
}

/** `fields IN (keys)` over the target's `references`, for a batch of parent rows. */
function keysWhere(target: Model, rel: RelationConfig, parents: Rec[]): Rec | undefined {
  const keys = new Map<string, unknown[]>();
  for (const row of parents) {
    const values = rel.fields.map((f) => row[f]);
    if (values.some((v) => v === null || v === undefined)) continue;
    keys.set(keyOf(row, rel.fields), values);
  }
  if (!keys.size) return undefined;
  if (rel.references.length === 1) return { [rel.references[0]!]: { in: [...keys.values()].map((v) => v[0]) } };
  return { OR: [...keys.values()].map((v) => Object.fromEntries(rel.references.map((r, i) => [r, v[i]]))) };
}

async function loadRelation(env: Env, exec: Executor, m: Model, r: RelationPlan, parents: Rec[]): Promise<void> {
  const target = env.schema[r.rel.target]!;
  const many = r.rel.kind === 'many';
  const empty = () => (many ? [] : null);
  const match = keysWhere(target, r.rel, parents);
  if (!match) {
    for (const row of parents) row[r.name] = empty();
    return;
  }
  // The target's references are needed to match children to parents.
  let select = r.args.select as Rec | undefined;
  let strip: string[] = [];
  if (select) {
    strip = r.rel.references.filter((ref) => !select![ref]);
    if (strip.length) select = { ...select, ...Object.fromEntries(strip.map((s) => [s, true])) };
  }
  const where = r.args.where ? { AND: [match, r.args.where] } : match;
  const children = await findMany(env, exec, target, { where, select, include: r.args.include, orderBy: r.args.orderBy, distinct: r.args.distinct });
  const groups = new Map<string, Rec[]>();
  for (const child of children) {
    const k = keyOf(child, r.rel.references);
    let g = groups.get(k);
    if (!g) groups.set(k, (g = []));
    g.push(child);
  }
  const skip = (r.args.skip as number | undefined) ?? 0;
  const take = r.args.take as number | undefined;
  for (const row of parents) {
    let g = groups.get(keyOf(row, r.rel.fields)) ?? [];
    if (many) {
      if (skip || take !== undefined) g = take !== undefined && take < 0 ? g.slice(Math.max(0, g.length - skip + take), g.length - skip) : g.slice(skip, take === undefined ? undefined : skip + take);
      row[r.name] = g;
    } else row[r.name] = g[0] ?? null;
  }
  if (strip.length) for (const child of children) for (const s of strip) delete child[s];
}

async function loadCount(env: Env, exec: Executor, m: Model, name: string, parents: Rec[]): Promise<void> {
  const rel = m.relations.get(name)!;
  const target = env.schema[rel.target]!;
  const match = keysWhere(target, rel, parents);
  const counts = new Map<string, number>();
  if (match) {
    const ctx = newCtx(env.schema);
    const alias = nextAlias(ctx);
    const refs = rel.references.map((r) => target.field(r));
    const where = compileWhere(ctx, target, alias, match);
    const sql = `SELECT ${refs.map((f) => col(alias, f)).join(', ')}, COUNT(*) FROM ${q(target.table)} AS ${q(alias)} WHERE ${where} GROUP BY ${refs.map((f) => col(alias, f)).join(', ')}`;
    const res = await exec.query<unknown[]>({ sql, params: ctx.params.values }, { rowMode: 'array', decode: ORM_DECODE });
    for (const row of res.rows) {
      const key = Object.fromEntries(rel.references.map((r, i) => [r, row[i]]));
      counts.set(keyOf(key, rel.references), Number(row[refs.length]));
    }
  }
  for (const row of parents) {
    const c = ((row._count ??= {}) as Rec);
    c[name] = counts.get(keyOf(Object.fromEntries(rel.fields.map((f, i) => [rel.references[i]!, row[f]])), rel.references)) ?? 0;
  }
}

// --------------------------------------------------------------- writing

/** The value a create writes for each field, defaults computed here included. */
function createValues(m: Model, data: Rec): [FieldInfo, unknown][] {
  const out: [FieldInfo, unknown][] = [];
  for (const f of m.fields.values()) {
    let v = data[f.name];
    if (v === undefined && f.config.defaultFn) v = f.config.defaultFn();
    if (v !== undefined) out.push([f, v]);
  }
  for (const key of Object.keys(data)) {
    if (!m.fields.has(key) && !m.relations.has(key)) throw new RasterizedDbError('usage', `${m.table} has no field "${key}"`);
  }
  return out;
}

function returning(alias: string | undefined, p: Plan): string {
  return ` RETURNING ${selectList(alias, p)}`;
}

/** SET assignments of an update; `self` is how the current row is named. */
function assignments(ctx: Ctx, m: Model, data: Rec, self: string): string[] {
  const sets: string[] = [];
  const touched = new Set<string>();
  for (const [key, v] of Object.entries(data)) {
    if (v === undefined) continue;
    const f = m.field(key);
    touched.add(key);
    const c = q(f.dbName);
    const current = `${self}.${c}`;
    const isOps = v !== null && typeof v === 'object' && !(v instanceof Date) && !(v instanceof Uint8Array) && !Array.isArray(v) &&
      Object.keys(v).length > 0 && Object.keys(v).every((k) => ['set', 'increment', 'decrement', 'multiply', 'divide', 'push'].includes(k)) &&
      !(f.config.kind === 'json' || f.config.kind === 'jsonb' ? !('set' in v) && Object.keys(v).length !== 1 : false);
    if (!isOps) {
      sets.push(`${c} = ${ctx.params.add(toParam(f, v))}`);
      continue;
    }
    const ops = v as Rec;
    if ('set' in ops) sets.push(`${c} = ${ctx.params.add(toParam(f, ops.set))}`);
    else if ('increment' in ops) sets.push(`${c} = ${current} + ${ctx.params.add(ops.increment)}`);
    else if ('decrement' in ops) sets.push(`${c} = ${current} - ${ctx.params.add(ops.decrement)}`);
    else if ('multiply' in ops) sets.push(`${c} = ${current} * ${ctx.params.add(ops.multiply)}`);
    else if ('divide' in ops) sets.push(`${c} = ${current} / ${ctx.params.add(ops.divide)}`);
    else if ('push' in ops) {
      const items = Array.isArray(ops.push) ? ops.push : [ops.push];
      sets.push(`${c} = COALESCE(${current}, ${ctx.params.add([])}) || ${ctx.params.add(toParam(f, items))}`);
    }
  }
  for (const f of m.fields.values()) {
    if (f.config.updatedAt && !touched.has(f.name)) sets.push(`${q(f.dbName)} = ${ctx.params.add(new Date())}`);
  }
  return sets;
}

/** Whether this model holds the foreign key of a one relation (else the target does). */
function holdsKey(env: Env, m: Model, rel: RelationConfig): boolean {
  if (rel.kind === 'many') return false;
  const target = env.schema[rel.target]!;
  const same = (a: string[], b: string[]) => a.length === b.length && a.every((x) => b.includes(x));
  const referencesUnique = target.uniques.some((u) => same(u, rel.references));
  const fieldsArePk = same(m.primaryKey, rel.fields);
  const referencesArePk = same(target.primaryKey, rel.references);
  return referencesUnique && !(fieldsArePk && !referencesArePk);
}

async function insertRow(env: Env, exec: Executor, m: Model, data: Rec, p: Plan): Promise<Rec> {
  const ctx = newCtx(env.schema);
  const values = createValues(m, data);
  let sql = `INSERT INTO ${q(m.table)}`;
  sql += values.length
    ? ` (${values.map(([f]) => q(f.dbName)).join(', ')}) VALUES (${values.map(([f, v]) => ctx.params.add(toParam(f, v))).join(', ')})`
    : ' DEFAULT VALUES';
  sql += returning(undefined, p);
  const res = await run(exec, ctx, sql, p.build);
  return res.rows[0]!;
}

async function findKeyFor(env: Env, exec: Executor, target: Model, where: Rec, fields: string[], what: string): Promise<Rec> {
  if (fields.every((f) => where[f] !== undefined && (where[f] === null || typeof where[f] !== 'object' || where[f] instanceof Date))) {
    return Object.fromEntries(fields.map((f) => [f, where[f]]));
  }
  const rows = await findMany(env, exec, target, { where, select: Object.fromEntries(fields.map((f) => [f, true])), take: 1 });
  if (!rows.length) throw new NotFoundError(`no ${target.table} row matches the ${what}`);
  return rows[0]!;
}

async function create(env: Env, exec: Executor, m: Model, data: Rec, args: Rec): Promise<Rec> {
  const nested = Object.keys(data).filter((k) => m.relations.has(k) && data[k] !== undefined);
  if (!nested.length) {
    const p = plan(env.schema, m, args);
    const row = await insertRow(env, exec, m, data, p);
    await finish(env, exec, p, [row]);
    return row;
  }
  return atomically(env, exec, async (tx) => {
    const scalars: Rec = Object.fromEntries(Object.entries(data).filter(([k]) => !m.relations.has(k)));
    const after: [RelationConfig, Rec][] = [];
    for (const name of nested) {
      const rel = m.relations.get(name)!;
      const op = data[name] as Rec;
      const target = env.schema[rel.target]!;
      if (holdsKey(env, m, rel)) {
        let key: Rec;
        if (op.connect) key = await findKeyFor(env, tx, target, op.connect as Rec, rel.references, `connect of ${name}`);
        else if (op.create) key = await create(env, tx, target, op.create as Rec, { select: Object.fromEntries(rel.references.map((r) => [r, true])) });
        else continue;
        rel.fields.forEach((f, i) => (scalars[f] = key[rel.references[i]!]));
      } else after.push([rel, op]);
    }
    const all = plan(env.schema, m, undefined);
    const parent = await insertRow(env, tx, m, scalars, all);
    for (const [rel, op] of after) {
      const target = env.schema[rel.target]!;
      const link = Object.fromEntries(rel.references.map((r, i) => [r, parent[rel.fields[i]!]]));
      if (op.create) for (const child of Array.isArray(op.create) ? op.create : [op.create]) await create(env, tx, target, { ...(child as Rec), ...link }, {});
      if (op.connect) {
        for (const w of Array.isArray(op.connect) ? op.connect : [op.connect]) {
          const n = await updateMany(env, tx, target, w as Rec, link);
          if (n === 0) throw new NotFoundError(`no ${target.table} row matches the connect`);
        }
      }
    }
    return reread(env, tx, m, parent, args);
  });
}

/** The row again, by primary key, with the caller's select or include. */
async function reread(env: Env, exec: Executor, m: Model, row: Rec, args: Rec): Promise<Rec> {
  const key = m.primaryKey.length ? m.primaryKey : [...m.fields.keys()];
  const rows = await findMany(env, exec, m, { where: Object.fromEntries(key.map((k) => [k, row[k]])), select: args.select, include: args.include, take: 1 });
  return rows[0]!;
}

async function createMany(env: Env, exec: Executor, m: Model, args: Rec, p: Plan | undefined): Promise<{ count: number; rows: Rec[] }> {
  const list = (Array.isArray(args.data) ? args.data : [args.data]) as Rec[];
  if (!list.length) return { count: 0, rows: [] };
  const filled = list.map((d) => new Map(createValues(m, d).map(([f, v]) => [f.name, v])));
  const fields = [...m.fields.values()].filter((f) => filled.some((r) => r.has(f.name)));
  let count = 0;
  const rows: Rec[] = [];
  // Batches stay well under the 65 535 values one request carries.
  const per = Math.max(1, Math.floor(30_000 / Math.max(1, fields.length)));
  for (let at = 0; at < filled.length; at += per) {
    const ctx = newCtx(env.schema);
    const batch = filled.slice(at, at + per);
    let sql: string;
    if (fields.length === 0) sql = `INSERT INTO ${q(m.table)} DEFAULT VALUES`;
    else {
      const tuples = batch.map((r) => '(' + fields.map((f) => (r.has(f.name) ? ctx.params.add(toParam(f, r.get(f.name))) : 'DEFAULT')).join(', ') + ')');
      sql = `INSERT INTO ${q(m.table)} (${fields.map((f) => q(f.dbName)).join(', ')}) VALUES ${tuples.join(', ')}`;
    }
    if (args.skipDuplicates) sql += ' ON CONFLICT DO NOTHING';
    if (p) sql += returning(undefined, p);
    const res = await run(exec, ctx, sql, p?.build);
    count += res.affected;
    if (p) rows.push(...res.rows);
  }
  return { count, rows };
}

async function updateRows(env: Env, exec: Executor, m: Model, where: Rec | undefined, data: Rec, p: Plan | undefined): Promise<QueryResult<Rec>> {
  const ctx = newCtx(env.schema);
  const alias = nextAlias(ctx);
  const sets = assignments(ctx, m, data, q(alias));
  if (!sets.length) {
    // Nothing to change: the rows as they are.
    if (!p) return { rows: [], affected: (await count(env, exec, m, { where })) as number };
    const rows = await findMany(env, exec, m, { where, select: Object.fromEntries(p.columns.map((c) => [c.name, true])) });
    return { rows, affected: rows.length };
  }
  const w = compileWhere(ctx, m, alias, where);
  let sql = `UPDATE ${q(m.table)} AS ${q(alias)} SET ${sets.join(', ')}`;
  if (w) sql += ` WHERE ${w}`;
  if (p) sql += returning(alias, p);
  return run(exec, ctx, sql, p?.build);
}

async function updateMany(env: Env, exec: Executor, m: Model, where: Rec | undefined, data: Rec): Promise<number> {
  return (await updateRows(env, exec, m, where, data, undefined)).affected;
}

async function deleteRows(env: Env, exec: Executor, m: Model, where: Rec | undefined, p: Plan | undefined): Promise<QueryResult<Rec>> {
  const ctx = newCtx(env.schema);
  const alias = nextAlias(ctx);
  const w = compileWhere(ctx, m, alias, where);
  let sql = `DELETE FROM ${q(m.table)} AS ${q(alias)}`;
  if (w) sql += ` WHERE ${w}`;
  if (p) sql += returning(alias, p);
  return run(exec, ctx, sql, p?.build);
}

async function upsert(env: Env, exec: Executor, m: Model, args: Rec): Promise<Rec> {
  const p = plan(env.schema, m, args);
  const where = args.where as Rec;
  const conflict = Object.keys(where).filter((k) => where[k] !== undefined);
  if (!conflict.length || conflict.some((k) => !m.fields.has(k) || (where[k] !== null && typeof where[k] === 'object' && !(where[k] instanceof Date)))) {
    throw new RasterizedDbError('usage', 'upsert takes a where of plain values on the fields of a unique key');
  }
  const ctx = newCtx(env.schema);
  const values = createValues(m, args.create as Rec);
  let sql = `INSERT INTO ${q(m.table)} AS ${q('t0')} (${values.map(([f]) => q(f.dbName)).join(', ')}) VALUES (${values.map(([f, v]) => ctx.params.add(toParam(f, v))).join(', ')})`;
  sql += ` ON CONFLICT (${conflict.map((k) => q(m.field(k).dbName)).join(', ')}) DO UPDATE SET `;
  const sets = assignments(ctx, m, args.update as Rec, q('t0'));
  // An empty update still claims the row, so RETURNING gives it back.
  sql += sets.length ? sets.join(', ') : `${q(m.field(conflict[0]!).dbName)} = EXCLUDED.${q(m.field(conflict[0]!).dbName)}`;
  sql += returning(undefined, p);
  const row = (await run(exec, ctx, sql, p.build)).rows[0]!;
  await finish(env, exec, p, [row]);
  return row;
}

async function count(env: Env, exec: Executor, m: Model, args: Rec | undefined): Promise<number | Rec> {
  const ctx = newCtx(env.schema);
  const alias = nextAlias(ctx);
  const select = args?.select as Rec | undefined;
  const keys = select ? Object.keys(select).filter((k) => select[k]) : ['_all'];
  const exprs = keys.map((k) => (k === '_all' ? 'COUNT(*)' : `COUNT(${col(alias, m.field(k))})`));
  const w = compileWhere(ctx, m, alias, args?.where as Rec | undefined);
  const sql = `SELECT ${exprs.join(', ')} FROM ${q(m.table)} AS ${q(alias)}${w ? ` WHERE ${w}` : ''}`;
  const row = (await exec.query<unknown[]>({ sql, params: ctx.params.values }, { rowMode: 'array', decode: ORM_DECODE })).rows[0]!;
  if (!select) return Number(row[0]);
  return Object.fromEntries(keys.map((k, i) => [k, Number(row[i])]));
}

type AggItem = { group: string; field: string; expr: string; f: FieldInfo | undefined };

function aggregateItems(alias: string, m: Model, args: Rec): AggItem[] {
  const items: AggItem[] = [];
  const add = (group: string, fn: string) => {
    const spec = args[group];
    if (!spec) return;
    if (spec === true) {
      items.push({ group, field: '', expr: 'COUNT(*)', f: undefined });
      return;
    }
    for (const [field, on] of Object.entries(spec as Rec)) {
      if (!on) continue;
      if (field === '_all') items.push({ group, field, expr: 'COUNT(*)', f: undefined });
      else {
        const f = m.field(field);
        items.push({ group, field, expr: `${fn}(${col(alias, f)})`, f });
      }
    }
  };
  add('_count', 'COUNT');
  add('_sum', 'SUM');
  add('_avg', 'AVG');
  add('_min', 'MIN');
  add('_max', 'MAX');
  return items;
}

function aggregateValue(item: AggItem, v: unknown): unknown {
  if (item.group === '_count') return Number(v ?? 0);
  if (v === null || v === undefined) return null;
  if (item.group === '_avg') return Number(v);
  const kind = item.f?.config.kind;
  if (kind === 'bigint') return typeof v === 'bigint' ? v : BigInt(v as string | number);
  if (kind === 'decimal') return typeof v === 'string' ? v : String(v);
  if (kind === 'int' || kind === 'smallint' || kind === 'real' || kind === 'double') return Number(v);
  return v;
}

function aggregateObject(items: AggItem[], row: unknown[], offset: number, out: Rec): Rec {
  items.forEach((item, i) => {
    const v = aggregateValue(item, row[offset + i]);
    if (item.field === '') out[item.group] = v;
    else ((out[item.group] ??= {}) as Rec)[item.field] = v;
  });
  return out;
}

async function aggregate(env: Env, exec: Executor, m: Model, args: Rec): Promise<Rec> {
  const ctx = newCtx(env.schema);
  const alias = nextAlias(ctx);
  const items = aggregateItems(alias, m, args);
  if (!items.length) return {};
  const w = compileWhere(ctx, m, alias, args.where as Rec | undefined);
  const sql = `SELECT ${items.map((i) => i.expr).join(', ')} FROM ${q(m.table)} AS ${q(alias)}${w ? ` WHERE ${w}` : ''}`;
  const row = (await exec.query<unknown[]>({ sql, params: ctx.params.values }, { rowMode: 'array', decode: ORM_DECODE })).rows[0] ?? [];
  return aggregateObject(items, row, 0, {});
}

async function groupBy(env: Env, exec: Executor, m: Model, args: Rec): Promise<Rec[]> {
  const ctx = newCtx(env.schema);
  const alias = nextAlias(ctx);
  const by = (Array.isArray(args.by) ? args.by : [args.by]) as string[];
  const keys = by.map((k) => m.field(k));
  const items = aggregateItems(alias, m, args);
  const w = compileWhere(ctx, m, alias, args.where as Rec | undefined);
  let sql = `SELECT ${[...keys.map((f) => col(alias, f)), ...items.map((i) => i.expr)].join(', ')} FROM ${q(m.table)} AS ${q(alias)}`;
  if (w) sql += ` WHERE ${w}`;
  sql += ` GROUP BY ${keys.map((f) => col(alias, f)).join(', ')}`;
  sql += compileOrder(alias, orderSpecs(m, args.orderBy));
  if (args.take !== undefined) sql += ` LIMIT ${ctx.params.add(args.take)}`;
  if (args.skip) sql += ` OFFSET ${ctx.params.add(args.skip)}`;
  const res = await exec.query<unknown[]>({ sql, params: ctx.params.values }, { rowMode: 'array', decode: ORM_DECODE });
  return res.rows.map((row) => {
    const out: Rec = {};
    keys.forEach((f, i) => (out[f.name] = row[i]));
    return aggregateObject(items, row, keys.length, out);
  });
}

// ------------------------------------------------------------- delegates

export interface Delegate<S extends AnySchema, M> {
  findMany<const A extends FindManyArgs<S, M>>(args?: A): QueryPromise<Payload<S, M, A>[]>;
  findFirst<const A extends FindFirstArgs<S, M>>(args?: A): QueryPromise<Payload<S, M, A> | null>;
  findFirstOrThrow<const A extends FindFirstArgs<S, M>>(args?: A): QueryPromise<Payload<S, M, A>>;
  findUnique<const A extends FindUniqueArgs<S, M>>(args: A): QueryPromise<Payload<S, M, A> | null>;
  findUniqueOrThrow<const A extends FindUniqueArgs<S, M>>(args: A): QueryPromise<Payload<S, M, A>>;
  create<const A extends CreateArgs<S, M>>(args: A): QueryPromise<Payload<S, M, A>>;
  createMany(args: CreateManyArgs<M>): QueryPromise<{ count: number }>;
  createManyAndReturn<const A extends CreateManyAndReturnArgs<S, M>>(args: A): QueryPromise<Payload<S, M, A>[]>;
  update<const A extends UpdateArgs<S, M>>(args: A): QueryPromise<Payload<S, M, A>>;
  updateMany(args: UpdateManyArgs<S, M>): QueryPromise<{ count: number }>;
  upsert<const A extends UpsertArgs<S, M>>(args: A): QueryPromise<Payload<S, M, A>>;
  delete<const A extends DeleteArgs<S, M>>(args: A): QueryPromise<Payload<S, M, A>>;
  deleteMany(args?: DeleteManyArgs<S, M>): QueryPromise<{ count: number }>;
  count<const A extends CountArgs<S, M>>(args?: A): QueryPromise<CountPayloadOf<M, A>>;
  aggregate<const A extends AggregateArgs<S, M>>(args: A): QueryPromise<AggregatePayload<M, A>>;
  groupBy<const A extends GroupByArgs<S, M>>(args: A): QueryPromise<GroupByPayload<M, A>[]>;
}

function delegate(env: Env, m: Model): Delegate<AnySchema, unknown> {
  const lazy = <T>(fn: (exec: Executor) => Promise<T>) => new QueryPromise<T>(fn, env.exec);
  const one = async (exec: Executor, args: Rec | undefined, orThrow: boolean, what: string) => {
    const rows = await findMany(env, exec, m, { ...args, take: 1 });
    if (!rows.length && orThrow) throw new NotFoundError(`no ${m.table} row matches the ${what}`);
    return rows[0] ?? null;
  };
  const d = {
    findMany: (args?: Rec) => lazy((x) => findMany(env, x, m, args)),
    findFirst: (args?: Rec) => lazy((x) => one(x, args, false, 'findFirst')),
    findFirstOrThrow: (args?: Rec) => lazy((x) => one(x, args, true, 'findFirstOrThrow')),
    findUnique: (args: Rec) => lazy((x) => one(x, { where: args.where, select: args.select, include: args.include }, false, 'findUnique')),
    findUniqueOrThrow: (args: Rec) => lazy((x) => one(x, { where: args.where, select: args.select, include: args.include }, true, 'findUniqueOrThrow')),
    create: (args: Rec) => lazy((x) => create(env, x, m, args.data as Rec, args)),
    createMany: (args: Rec) => lazy(async (x) => ({ count: (await createMany(env, x, m, args, undefined)).count })),
    createManyAndReturn: (args: Rec) =>
      lazy(async (x) => {
        const p = plan(env.schema, m, { select: args.select });
        const { rows } = await createMany(env, x, m, args, p);
        await finish(env, x, p, rows);
        return rows;
      }),
    update: (args: Rec) =>
      lazy(async (x) => {
        const p = plan(env.schema, m, args);
        const res = await updateRows(env, x, m, args.where as Rec, args.data as Rec, p);
        if (!res.rows.length) throw new NotFoundError(`no ${m.table} row matches the update's where`);
        const row = res.rows[0]!;
        await finish(env, x, p, [row]);
        return row;
      }),
    updateMany: (args: Rec) => lazy(async (x) => ({ count: await updateMany(env, x, m, args.where as Rec | undefined, args.data as Rec) })),
    upsert: (args: Rec) => lazy((x) => upsert(env, x, m, args)),
    delete: (args: Rec) =>
      lazy(async (x) => {
        const p = plan(env.schema, m, args);
        // Relations are read before the row goes.
        if (p.relations.length || p.counts.length) {
          return atomically(env, x, async (tx) => {
            const before = await findMany(env, tx, m, { where: args.where, select: args.select, include: args.include, take: 1 });
            if (!before.length) throw new NotFoundError(`no ${m.table} row matches the delete's where`);
            const res = await deleteRows(env, tx, m, args.where as Rec, undefined);
            if (!res.affected) throw new NotFoundError(`no ${m.table} row matches the delete's where`);
            return before[0]!;
          });
        }
        const res = await deleteRows(env, x, m, args.where as Rec, p);
        if (!res.rows.length) throw new NotFoundError(`no ${m.table} row matches the delete's where`);
        return res.rows[0]!;
      }),
    deleteMany: (args?: Rec) => lazy(async (x) => ({ count: (await deleteRows(env, x, m, args?.where as Rec | undefined, undefined)).affected })),
    count: (args?: Rec) => lazy((x) => count(env, x, m, args)),
    aggregate: (args: Rec) => lazy((x) => aggregate(env, x, m, args)),
    groupBy: (args: Rec) => lazy((x) => groupBy(env, x, m, args)),
  };
  return d as unknown as Delegate<AnySchema, unknown>;
}

// ---------------------------------------------------------------- client

type Results<T extends readonly unknown[]> = { -readonly [K in keyof T]: Awaited<T[K]> };

export interface OrmMethods<S extends AnySchema> {
  /**
   * Runs `fn` in a transaction, with a client whose statements all run in
   * it; commits when it returns, rolls back when it throws. Or runs a list
   * of queries in one transaction and returns their results.
   */
  $transaction<T>(fn: (tx: OrmClient<S>) => Promise<T>, options?: TransactionOptions): Promise<T>;
  $transaction<const P extends readonly QueryPromise<unknown>[]>(queries: P, options?: TransactionOptions): Promise<Results<P>>;
  /** Rows of a raw query: `` db.$queryRaw`SELECT * FROM t WHERE id = ${id}` ``. */
  $queryRaw<T = Record<string, unknown>>(query: TemplateStringsArray | Sql, ...values: unknown[]): QueryPromise<T[]>;
  /** Rows affected by a raw statement. */
  $executeRaw(query: TemplateStringsArray | Sql, ...values: unknown[]): QueryPromise<number>;
  /** A raw query from text with `$1 … $n` placeholders. */
  $queryRawUnsafe<T = Record<string, unknown>>(sql: string, ...values: unknown[]): QueryPromise<T[]>;
  $executeRawUnsafe(sql: string, ...values: unknown[]): QueryPromise<number>;
  /** Text of any number of statements, run as one implicit transaction. */
  $executeScript(text: string): Promise<void>;
  /** Creates the tables, keys and indexes of the schema that do not exist yet (like `prisma db push` for a new database). */
  $push(): Promise<void>;
  /** The SQL $push runs. */
  $pushSql(): string[];
  $connect(): Promise<void>;
  $disconnect(): Promise<void>;
  /** The driver underneath. */
  readonly $client: Client;
}

export type OrmClient<S extends AnySchema> = { [K in keyof S]: Delegate<S, S[K]> } & OrmMethods<S>;

function template(query: TemplateStringsArray | Sql, values: unknown[]): Sql {
  return query instanceof Sql ? query : new Sql(query, values);
}

function build<S extends AnySchema>(schema: S, client: Client, exec: Executor): OrmClient<S> {
  const env: Env = { schema, client, exec };
  const out: Rec = {};
  for (const [key, m] of Object.entries(schema)) out[key] = delegate(env, m);
  const methods: OrmMethods<S> = {
    $transaction: ((arg: unknown, options?: TransactionOptions) => {
      if (Array.isArray(arg)) {
        const queries = arg as QueryPromise<unknown>[];
        if (exec instanceof Transaction) return Promise.all(queries.map((qp) => qp.run(exec)));
        return client.transaction(async (tx) => {
          const results: unknown[] = [];
          for (const qp of queries) results.push(await qp.run(tx));
          return results;
        }, options);
      }
      const fn = arg as (tx: OrmClient<S>) => Promise<unknown>;
      if (exec instanceof Transaction) return fn(build(schema, client, exec));
      return client.transaction((tx) => fn(build(schema, client, tx)), options);
    }) as OrmMethods<S>['$transaction'],
    $queryRaw: (query, ...values) => new QueryPromise(async (x) => (await x.query(template(query, values))).rows as never, exec),
    $executeRaw: (query, ...values) => new QueryPromise(async (x) => (await x.query(template(query, values))).affected, exec),
    $queryRawUnsafe: (sql, ...values) => new QueryPromise(async (x) => (await x.query({ sql, params: values })).rows as never, exec),
    $executeRawUnsafe: (sql, ...values) => new QueryPromise(async (x) => (await x.query({ sql, params: values })).affected, exec),
    $executeScript: async (text) => {
      if (exec instanceof Transaction) throw new RasterizedDbError('usage', '$executeScript runs outside a transaction');
      await client.script(text);
    },
    $pushSql: () => pushStatements(schema),
    $push: async () => {
      for (const statement of pushStatements(schema)) await exec.query({ sql: statement });
    },
    $connect: () => client.connect(),
    $disconnect: () => client.close(),
    $client: client,
  };
  return Object.assign(out, methods) as OrmClient<S>;
}

/** Creates the ORM client for a schema. */
export function createOrm<const S extends AnySchema>(config: (ClientConfig & { schema: S }) , transport: Transport): OrmClient<S> {
  validateSchema(config.schema);
  for (const name of Object.keys(config.schema)) {
    if (name.startsWith('$')) throw new RasterizedDbError('usage', `a model cannot be named "${name}"`);
  }
  const client = new Client(config, transport);
  return build(config.schema, client, client);
}

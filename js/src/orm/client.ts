/**
 * The Prisma-style client: `db.user.findMany(…)`, `db.$transaction(…)`.
 */
import { Client, Transaction, type Executor, type QueryResult, type TransactionOptions } from '../core/client.js';
import type { ClientConfig } from '../core/config.js';
import { NotFoundError, RasterizedDbError } from '../core/errors.js';
import { Sql } from '../core/sql.js';
import type { DecodeOptions } from '../core/values.js';
import type { Transport } from '../transport/types.js';
import { rowBuilder } from '../core/protocol.js';
import {
  builderFor, col, compileOrder, compileWhere, fromJoined, joinable, newCtx, nextAlias, orderExpr, orderSpecs, orderTerm, plan, q, readExpr,
  relationJoin, selectList, toParam,
  type Ctx, type JoinNode, type OmitFor, type Plan, type RelationPlan,
} from './compile.js';
import { pushStatements } from './ddl.js';
import { applyMigrations, diffSchema, introspect, type DiffOptions, type Migration, type SchemaDiff } from './migrate.js';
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

/** A query extension or middleware: sees an operation and its arguments, runs it with `query`. */
export type QueryHook = (ctx: { model: string; operation: string; args: Rec; query: (args: Rec) => Promise<unknown> }) => Promise<unknown>;

/** A field computed from others on every row a read returns (`$extends({ result })`). */
export interface ComputedField {
  needs: Record<string, boolean>;
  compute: (row: any) => unknown;
}

export interface OrmOptions {
  /**
   * How relations are read: `query` (default), a statement per relation, or
   * `join`, everything in one statement with the relations nested as JSON.
   */
  relationLoadStrategy?: 'query' | 'join';
  /** Fields left out of every read unless asked for: `{ user: { password: true } }`. */
  omit?: Record<string, Record<string, boolean>>;
}

interface Env {
  schema: AnySchema;
  client: Client;
  exec: Executor;
  /** Model keys by model. */
  keys: Map<Model, string>;
  omit: OmitFor;
  strategy: 'query' | 'join';
  /** Reads outside a transaction go to a read replica, when there are any. */
  replicaReads: boolean;
  hooks: QueryHook[];
  /** `$use` middleware, in the order added; shared by every client derived from one. */
  middleware: QueryHook[];
  /** Computed fields by model key. */
  computed: Map<string, Map<string, ComputedField>>;
  options: OrmOptions;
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
  const p = plan(env.schema, m, args, env.omit(m));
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
    if (specs.some((s) => s.relevance)) throw new RasterizedDbError('usage', 'a cursor cannot page an order by _relevance');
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
  if ((backwards || distinct) && !specs.length) specs = m.primaryKey.map((k) => ({ field: m.field(k), desc: false }));

  const strategy = (args?.relationLoadStrategy as 'query' | 'join' | undefined) ?? env.strategy;
  const join = strategy === 'join' && p.relations.length > 0 && !distinct && joinable(env.schema, p);
  let sql: string;
  let build = p.build;
  if (distinct) {
    // The first row of each distinct key in the order asked for, then that order over them.
    const keys = distinct.map((n) => col(alias, m.field(n))).join(', ');
    const cols = p.columns.map((c, i) => `${readExpr(alias, c)} AS ${q('_c' + i)}`);
    const ords = specs.map((s, i) => `${orderExpr(ctx, alias, s)} AS ${q('_o' + i)}`);
    let inner = `SELECT ${[...cols, ...ords].join(', ')}, row_number() OVER (PARTITION BY ${keys}${compileOrder(alias, specs, false, ctx)}) AS "_rn" FROM ${q(m.table)} AS ${q(alias)}`;
    if (where) inner += ` WHERE ${where}`;
    sql = `SELECT ${p.columns.map((_, i) => q('_c' + i)).join(', ')} FROM (${inner}) AS "_d" WHERE "_rn" = 1`;
    if (specs.length) sql += ' ORDER BY ' + specs.map((s, i) => orderTerm(q('_o' + i), s, backwards)).join(', ');
  } else {
    let list = selectList(alias, p);
    let joins = '';
    if (join) {
      const root: JoinNode = { plan: p, children: new Map() };
      const values = p.relations.map((r) => {
        const j = relationJoin(ctx, m, alias, r, root, env.omit);
        joins += ' ' + j.join;
        return `${j.value} AS ${q(r.name)}`;
      });
      list += ', ' + values.join(', ');
      const base = builderFor(m, p.columns);
      const names = p.relations.map((r) => r.name);
      const nodes = names.map((n) => root.children.get(n)!);
      const many = p.relations.map((r) => r.rel.kind === 'many');
      const rel = rowBuilder(names, nodes.map((node, i) => (v: unknown) => fromJoined(node, v) ?? (many[i] ? [] : null)));
      // The plan's columns first, then one JSON value per relation.
      build = (c) => Object.assign(base(c) as Rec, rel(c) as Rec);
    }
    sql = `SELECT ${list} FROM ${q(m.table)} AS ${q(alias)}${joins}`;
    if (where) sql += ` WHERE ${where}`;
    sql += compileOrder(alias, specs, backwards, ctx);
  }
  if (take !== undefined) sql += ` LIMIT ${ctx.params.add(take)}`;
  if (skip) sql += ` OFFSET ${ctx.params.add(skip)}`;
  const rows = (await run(exec, ctx, sql, build)).rows;
  if (backwards) rows.reverse();
  await finish(env, exec, p, rows, join);
  return rows;
}

/** Loads relations and counts into rows of a plan, then drops the columns read only for that. */
async function finish(env: Env, exec: Executor, p: Plan, rows: Rec[], joined = false): Promise<void> {
  if (!rows.length) return;
  if (!joined) for (const r of p.relations) await loadRelation(env, exec, p.model, r, rows);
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
  const children = await findMany(env, exec, target, { where, select, include: r.args.include, omit: r.args.omit, orderBy: r.args.orderBy, distinct: r.args.distinct });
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
  const found = await findKey(env, exec, target, where, fields);
  if (!found) throw new NotFoundError(`no ${target.table} row matches the ${what}`);
  return found;
}

/** The `fields` of the row `where` names, or null; read only when `where` does not hold them already. */
async function findKey(env: Env, exec: Executor, target: Model, where: Rec, fields: string[]): Promise<Rec | null> {
  if (fields.every((f) => where[f] !== undefined && (where[f] === null || typeof where[f] !== 'object' || where[f] instanceof Date))) {
    const rows = await findMany(env, exec, target, { where, select: Object.fromEntries(fields.map((f) => [f, true])), take: 1 });
    return rows[0] ? Object.fromEntries(fields.map((f) => [f, where[f]])) : null;
  }
  const rows = await findMany(env, exec, target, { where, select: Object.fromEntries(fields.map((f) => [f, true])), take: 1 });
  return rows[0] ?? null;
}

const list = (v: unknown): Rec[] => (v === undefined ? [] : (Array.isArray(v) ? v : [v]) as Rec[]);

function relationKeys(m: Model, data: Rec): string[] {
  return Object.keys(data).filter((k) => m.relations.has(k) && data[k] !== undefined);
}

function scalarsOf(m: Model, data: Rec): Rec {
  return Object.fromEntries(Object.entries(data).filter(([k]) => !m.relations.has(k)));
}

/** Where the target's rows linked to `row` are: their references hold its fields. */
function linkOf(rel: RelationConfig, row: Rec): Rec {
  return Object.fromEntries(rel.references.map((r, i) => [r, row[rel.fields[i]!]]));
}

function nullsOf(names: string[]): Rec {
  return Object.fromEntries(names.map((n) => [n, null]));
}

/** `update: { name }` or `update: { where, data }`: the data, and a where when one was given. */
function updatePart(op: unknown): { where: Rec | undefined; data: Rec } {
  const o = op as Rec;
  const keys = Object.keys(o);
  if (keys.includes('data') && keys.every((k) => k === 'data' || k === 'where')) return { where: o.where as Rec | undefined, data: o.data as Rec };
  return { where: undefined, data: o };
}

/**
 * A nested write on a relation whose foreign key this model holds: what it
 * sets this row's key fields to, and what must run once this row no longer
 * points at a row about to go.
 */
async function writeOwnSide(env: Env, tx: Executor, rel: RelationConfig, name: string, op: Rec, row: Rec | undefined): Promise<{ patch: Rec; after: (() => Promise<void>)[] }> {
  const target = env.schema[rel.target]!;
  const patch: Rec = {};
  const after: (() => Promise<void>)[] = [];
  const point = (key: Rec) => rel.fields.forEach((f, i) => (patch[f] = key[rel.references[i]!]));
  // The row this one points at now, by the target's referenced fields.
  const currentWhere = row && rel.fields.every((f) => row[f] !== null && row[f] !== undefined) ? linkOf(rel, row) : undefined;
  const select = Object.fromEntries(rel.references.map((r) => [r, true]));
  for (const [kind, arg] of Object.entries(op)) {
    if (arg === undefined) continue;
    switch (kind) {
      case 'create':
        point(await create(env, tx, target, arg as Rec, { select }));
        break;
      case 'connect':
        point(await findKeyFor(env, tx, target, arg as Rec, rel.references, `connect of ${name}`));
        break;
      case 'connectOrCreate': {
        const c = arg as Rec;
        point((await findKey(env, tx, target, c.where as Rec, rel.references)) ?? (await create(env, tx, target, c.create as Rec, { select })));
        break;
      }
      case 'disconnect':
        if (arg) Object.assign(patch, nullsOf(rel.fields));
        break;
      case 'delete':
        if (!arg) break;
        if (!currentWhere) throw new NotFoundError(`${name} points at no row to delete`);
        Object.assign(patch, nullsOf(rel.fields));
        after.push(async () => {
          if (!(await deleteRows(env, tx, target, currentWhere, undefined)).affected) throw new NotFoundError(`no ${target.table} row to delete for ${name}`);
        });
        break;
      case 'update': {
        if (!currentWhere) throw new NotFoundError(`${name} points at no row to update`);
        const u = updatePart(arg);
        await updateOne(env, tx, target, { where: u.where ? { AND: [currentWhere, u.where] } : currentWhere, data: u.data, select });
        break;
      }
      case 'upsert': {
        const u = arg as Rec;
        if (currentWhere && (await findMany(env, tx, target, { where: currentWhere, select, take: 1 })).length) {
          await updateOne(env, tx, target, { where: currentWhere, data: updatePart(u.update).data, select });
        } else point(await create(env, tx, target, u.create as Rec, { select }));
        break;
      }
      default:
        throw new RasterizedDbError('usage', `unknown nested write "${kind}" on ${name}`);
    }
  }
  return { patch, after };
}

/** The order nested writes on the other side run in, whatever order they were written in. */
const OTHER_SIDE_ORDER = ['set', 'disconnect', 'delete', 'deleteMany', 'update', 'updateMany', 'upsert', 'create', 'createMany', 'connectOrCreate', 'connect'];

/** A nested write on a relation whose foreign key the target holds, for the row `row` (already written). */
async function writeOtherSide(env: Env, tx: Executor, rel: RelationConfig, name: string, op: Rec, row: Rec): Promise<void> {
  const target = env.schema[rel.target]!;
  const link = linkOf(rel, row);
  const unlink = nullsOf(rel.references);
  const many = rel.kind === 'many';
  const within = (w: Rec | undefined) => (w ? { AND: [link, w] } : link);
  for (const kind of Object.keys(op)) if (!OTHER_SIDE_ORDER.includes(kind)) throw new RasterizedDbError('usage', `unknown nested write "${kind}" on ${name}`);
  for (const kind of OTHER_SIDE_ORDER) {
    const arg = op[kind];
    if (arg === undefined) continue;
    switch (kind) {
      case 'set':
        if (!many) throw new RasterizedDbError('usage', `set is for list relations; ${name} is not one`);
        await updateRows(env, tx, target, list(arg).length ? { AND: [link, { NOT: { OR: list(arg) } }] } : link, unlink, undefined);
        for (const w of list(arg)) await connectOne(env, tx, target, w, link, name);
        break;
      case 'disconnect':
        if (many) for (const w of list(arg)) await updateRows(env, tx, target, within(w), unlink, undefined);
        else if (arg) await updateRows(env, tx, target, link, unlink, undefined);
        break;
      case 'delete':
        if (many) {
          for (const w of list(arg)) {
            if (!(await deleteRows(env, tx, target, within(w), undefined)).affected) throw new NotFoundError(`no ${target.table} row of ${name} matches the delete`);
          }
        } else if (arg && !(await deleteRows(env, tx, target, link, undefined)).affected) throw new NotFoundError(`${name} has no row to delete`);
        break;
      case 'deleteMany':
        for (const w of list(arg)) await deleteRows(env, tx, target, within(w), undefined);
        break;
      case 'update':
        for (const u of many ? list(arg) : [arg as Rec]) {
          const part = updatePart(u);
          await updateOne(env, tx, target, { where: within(part.where), data: part.data });
        }
        break;
      case 'updateMany':
        for (const u of list(arg)) await updateRows(env, tx, target, within(u.where as Rec | undefined), u.data as Rec, undefined);
        break;
      case 'upsert':
        for (const u of many ? list(arg) : [arg as Rec]) {
          const w = within(u.where as Rec | undefined);
          if ((await findMany(env, tx, target, { where: w, select: Object.fromEntries(target.primaryKey.map((k) => [k, true])), take: 1 })).length) {
            await updateOne(env, tx, target, { where: w, data: updatePart(u.update).data });
          } else await create(env, tx, target, { ...(u.create as Rec), ...link }, {});
        }
        break;
      case 'create':
        for (const child of list(arg)) await create(env, tx, target, { ...child, ...link }, {});
        break;
      case 'createMany': {
        const c = arg as Rec;
        await createMany(env, tx, target, { data: list(c.data).map((d) => ({ ...d, ...link })), skipDuplicates: c.skipDuplicates }, undefined);
        break;
      }
      case 'connectOrCreate':
        for (const c of list(arg)) {
          const n = (await updateRows(env, tx, target, c.where as Rec, link, undefined)).affected;
          if (n === 0) await create(env, tx, target, { ...(c.create as Rec), ...link }, {});
        }
        break;
      case 'connect':
        if (!many) await updateRows(env, tx, target, link, unlink, undefined);
        for (const w of list(arg)) await connectOne(env, tx, target, w, link, name);
        break;
    }
  }
}

async function connectOne(env: Env, tx: Executor, target: Model, where: Rec, link: Rec, name: string): Promise<void> {
  const n = await updateMany(env, tx, target, where, link);
  if (n === 0) throw new NotFoundError(`no ${target.table} row matches the connect of ${name}`);
}

async function create(env: Env, exec: Executor, m: Model, data: Rec, args: Rec): Promise<Rec> {
  const nested = relationKeys(m, data);
  if (!nested.length) {
    const p = plan(env.schema, m, args, env.omit(m));
    const row = await insertRow(env, exec, m, data, p);
    await finish(env, exec, p, [row]);
    return row;
  }
  return atomically(env, exec, async (tx) => {
    const scalars = scalarsOf(m, data);
    const others: [RelationConfig, string, Rec][] = [];
    for (const name of nested) {
      const rel = m.relations.get(name)!;
      const op = data[name] as Rec;
      if (holdsKey(env, m, rel)) Object.assign(scalars, (await writeOwnSide(env, tx, rel, name, op, undefined)).patch);
      else others.push([rel, name, op]);
    }
    const parent = await insertRow(env, tx, m, scalars, plan(env.schema, m, undefined));
    for (const [rel, name, op] of others) await writeOtherSide(env, tx, rel, name, op, parent);
    return reread(env, tx, m, parent, args);
  });
}

/** The row again, by primary key, with the caller's select or include. */
async function reread(env: Env, exec: Executor, m: Model, row: Rec, args: Rec): Promise<Rec> {
  const key = m.primaryKey.length ? m.primaryKey : [...m.fields.keys()];
  const rows = await findMany(env, exec, m, { where: Object.fromEntries(key.map((k) => [k, row[k]])), select: args.select, include: args.include, omit: args.omit, take: 1 });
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

/** `update`: one row, its relations written as `data` says, read back as `select`/`include` say. */
async function updateOne(env: Env, exec: Executor, m: Model, args: Rec): Promise<Rec> {
  const data = (args.data ?? {}) as Rec;
  const nested = relationKeys(m, data);
  if (!nested.length) {
    const p = plan(env.schema, m, args, env.omit(m));
    const res = await updateRows(env, exec, m, args.where as Rec, data, p);
    if (!res.rows.length) throw new NotFoundError(`no ${m.table} row matches the update's where`);
    const row = res.rows[0]!;
    await finish(env, exec, p, [row]);
    return row;
  }
  return atomically(env, exec, async (tx) => {
    // The row's key and every field a relation goes by.
    const need = new Set([...(m.primaryKey.length ? m.primaryKey : [...m.fields.keys()]), ...[...m.relations.values()].flatMap((r) => r.fields)]);
    const found = await findMany(env, tx, m, { where: args.where, select: Object.fromEntries([...need].map((k) => [k, true])), take: 1 });
    if (!found.length) throw new NotFoundError(`no ${m.table} row matches the update's where`);
    let row = found[0]!;
    const scalars = scalarsOf(m, data);
    const others: [RelationConfig, string, Rec][] = [];
    const after: (() => Promise<void>)[] = [];
    for (const name of nested) {
      const rel = m.relations.get(name)!;
      const op = data[name] as Rec;
      if (holdsKey(env, m, rel)) {
        const w = await writeOwnSide(env, tx, rel, name, op, row);
        Object.assign(scalars, w.patch);
        after.push(...w.after);
      } else others.push([rel, name, op]);
    }
    const key = Object.fromEntries((m.primaryKey.length ? m.primaryKey : [...m.fields.keys()]).map((k) => [k, row[k]]));
    const res = await updateRows(env, tx, m, key, scalars, plan(env.schema, m, undefined));
    row = res.rows[0] ?? row;
    for (const fn of after) await fn();
    for (const [rel, name, op] of others) await writeOtherSide(env, tx, rel, name, op, row);
    return reread(env, tx, m, row, args);
  });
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
  const where = args.where as Rec;
  if (relationKeys(m, args.create as Rec).length || relationKeys(m, args.update as Rec).length) {
    // Nested writes: the row is looked for, then updated or created, in one transaction.
    return atomically(env, exec, async (tx) => {
      const found = await findMany(env, tx, m, { where, select: Object.fromEntries((m.primaryKey.length ? m.primaryKey : [...m.fields.keys()]).map((k) => [k, true])), take: 1 });
      if (found.length) return updateOne(env, tx, m, { ...args, where, data: args.update });
      return create(env, tx, m, args.create as Rec, args);
    });
  }
  const p = plan(env.schema, m, args, env.omit(m));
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

/** Rows a read returns, with the fields extensions compute on them. */
type WithComputed<P, A, C> = [keyof C] extends [never]
  ? P
  : P & (A extends { select: infer Sel } ? { [F in keyof C & keyof Sel as Sel[F] extends true ? F : never]: C[F] } : C);
type Rows<P, A, C> = P extends readonly (infer E)[] ? WithComputed<E, A, C>[] : P extends null ? null : WithComputed<P, A, C>;
type ComputedSelect<C> = [keyof C] extends [never] ? {} : { select?: { [F in keyof C]?: boolean } };

export interface Delegate<S extends AnySchema, M, C = {}> {
  findMany<const A extends FindManyArgs<S, M> & ComputedSelect<C>>(args?: A): QueryPromise<WithComputed<Payload<S, M, A>, A, C>[]>;
  findFirst<const A extends FindFirstArgs<S, M> & ComputedSelect<C>>(args?: A): QueryPromise<WithComputed<Payload<S, M, A>, A, C> | null>;
  findFirstOrThrow<const A extends FindFirstArgs<S, M> & ComputedSelect<C>>(args?: A): QueryPromise<WithComputed<Payload<S, M, A>, A, C>>;
  findUnique<const A extends FindUniqueArgs<S, M> & ComputedSelect<C>>(args: A): QueryPromise<WithComputed<Payload<S, M, A>, A, C> | null>;
  findUniqueOrThrow<const A extends FindUniqueArgs<S, M> & ComputedSelect<C>>(args: A): QueryPromise<WithComputed<Payload<S, M, A>, A, C>>;
  create<const A extends CreateArgs<S, M> & ComputedSelect<C>>(args: A): QueryPromise<WithComputed<Payload<S, M, A>, A, C>>;
  createMany(args: CreateManyArgs<M>): QueryPromise<{ count: number }>;
  createManyAndReturn<const A extends CreateManyAndReturnArgs<S, M> & ComputedSelect<C>>(args: A): QueryPromise<WithComputed<Payload<S, M, A>, A, C>[]>;
  update<const A extends UpdateArgs<S, M> & ComputedSelect<C>>(args: A): QueryPromise<WithComputed<Payload<S, M, A>, A, C>>;
  updateMany(args: UpdateManyArgs<S, M>): QueryPromise<{ count: number }>;
  upsert<const A extends UpsertArgs<S, M> & ComputedSelect<C>>(args: A): QueryPromise<WithComputed<Payload<S, M, A>, A, C>>;
  delete<const A extends DeleteArgs<S, M> & ComputedSelect<C>>(args: A): QueryPromise<WithComputed<Payload<S, M, A>, A, C>>;
  deleteMany(args?: DeleteManyArgs<S, M>): QueryPromise<{ count: number }>;
  count<const A extends CountArgs<S, M>>(args?: A): QueryPromise<CountPayloadOf<M, A>>;
  aggregate<const A extends AggregateArgs<S, M>>(args: A): QueryPromise<AggregatePayload<M, A>>;
  groupBy<const A extends GroupByArgs<S, M>>(args: A): QueryPromise<GroupByPayload<M, A>[]>;
}

/** Operations whose result is rows of the model, which computed fields apply to. */
const ROW_OPERATIONS = new Set(['findMany', 'findFirst', 'findFirstOrThrow', 'findUnique', 'findUniqueOrThrow', 'create', 'createManyAndReturn', 'update', 'upsert', 'delete']);
const READ_OPERATIONS = new Set(['findMany', 'findFirst', 'findFirstOrThrow', 'findUnique', 'findUniqueOrThrow', 'count', 'aggregate', 'groupBy']);

/** Where a read runs: a replica, when reads go there and this is not a transaction. */
function readOn(env: Env, x: Executor): Executor {
  return env.replicaReads && x === env.client && env.client.replicas.length ? env.client.replica() : x;
}

/**
 * Computed fields of a read: the fields they need are read too (and taken
 * out again when the caller did not select them), and each is set on the
 * rows the read returns, nested relations included.
 */
function prepareComputed(env: Env, key: string, args: Rec | undefined): { args: Rec | undefined; apply: (rows: Rec[]) => void } {
  const m = env.schema[key]!;
  const computed = env.computed.get(key);
  const out: Rec = { ...args };
  const steps: ((row: Rec) => void)[] = [];
  let wanted = computed ? [...computed.keys()] : [];
  const strip: string[] = [];
  if (args?.select) {
    const select = { ...(args.select as Rec) };
    wanted = wanted.filter((n) => select[n]);
    for (const n of computed?.keys() ?? []) delete select[n];
    for (const n of wanted) {
      for (const need of Object.keys(computed!.get(n)!.needs)) {
        if (!select[need]) {
          select[need] = true;
          if (!strip.includes(need)) strip.push(need);
        }
      }
    }
    out.select = select;
  }
  if (wanted.length) {
    steps.push((row) => {
      for (const n of wanted) {
        const c = computed!.get(n)!;
        if (Object.keys(c.needs).every((need) => need in row)) row[n] = c.compute(row);
      }
      for (const n of strip) delete row[n];
    });
  }
  // Relations read with this one: their own computed fields.
  for (const part of ['select', 'include'] as const) {
    const spec = out[part] as Rec | undefined;
    if (!spec) continue;
    for (const [name, v] of Object.entries(spec)) {
      const rel = m.relations.get(name);
      if (!rel || !v) continue;
      const targetKey = env.keys.get(env.schema[rel.target]!)!;
      const inner = prepareComputed(env, targetKey, v === true ? undefined : (v as Rec));
      if (inner.apply === noApply) continue;
      spec[name] = inner.args ?? true;
      steps.push((row) => {
        const r = row[name];
        if (Array.isArray(r)) inner.apply(r as Rec[]);
        else if (r) inner.apply([r as Rec]);
      });
    }
    out[part] = spec;
  }
  if (!steps.length) return { args, apply: noApply };
  return { args: out, apply: (rows) => rows.forEach((row) => steps.forEach((s) => s(row))) };
}
const noApply = () => {};

function delegate(env: Env, key: string): Delegate<AnySchema, unknown> {
  const m = env.schema[key]!;
  const one = async (exec: Executor, args: Rec | undefined, orThrow: boolean, what: string) => {
    const rows = await findMany(env, exec, m, { ...args, take: 1 });
    if (!rows.length && orThrow) throw new NotFoundError(`no ${m.table} row matches the ${what}`);
    return rows[0] ?? null;
  };
  const impl: Record<string, (x: Executor, a: Rec) => Promise<unknown>> = {
    findMany: (x, a) => findMany(env, x, m, a),
    findFirst: (x, a) => one(x, a, false, 'findFirst'),
    findFirstOrThrow: (x, a) => one(x, a, true, 'findFirstOrThrow'),
    findUnique: (x, a) => one(x, { where: a.where, select: a.select, include: a.include, omit: a.omit, relationLoadStrategy: a.relationLoadStrategy }, false, 'findUnique'),
    findUniqueOrThrow: (x, a) => one(x, { where: a.where, select: a.select, include: a.include, omit: a.omit, relationLoadStrategy: a.relationLoadStrategy }, true, 'findUniqueOrThrow'),
    create: (x, a) => create(env, x, m, a.data as Rec, a),
    createMany: async (x, a) => ({ count: (await createMany(env, x, m, a, undefined)).count }),
    createManyAndReturn: async (x, a) => {
      const p = plan(env.schema, m, { select: a.select, omit: a.omit }, env.omit(m));
      const { rows } = await createMany(env, x, m, a, p);
      await finish(env, x, p, rows);
      return rows;
    },
    update: (x, a) => updateOne(env, x, m, a),
    updateMany: async (x, a) => ({ count: await updateMany(env, x, m, a.where as Rec | undefined, a.data as Rec) }),
    upsert: (x, a) => upsert(env, x, m, a),
    delete: async (x, a) => {
      const p = plan(env.schema, m, a, env.omit(m));
      // Relations are read before the row goes.
      if (p.relations.length || p.counts.length) {
        return atomically(env, x, async (tx) => {
          const before = await findMany(env, tx, m, { where: a.where, select: a.select, include: a.include, omit: a.omit, take: 1 });
          if (!before.length) throw new NotFoundError(`no ${m.table} row matches the delete's where`);
          const res = await deleteRows(env, tx, m, a.where as Rec, undefined);
          if (!res.affected) throw new NotFoundError(`no ${m.table} row matches the delete's where`);
          return before[0]!;
        });
      }
      const res = await deleteRows(env, x, m, a.where as Rec, p);
      if (!res.rows.length) throw new NotFoundError(`no ${m.table} row matches the delete's where`);
      return res.rows[0]!;
    },
    deleteMany: async (x, a) => ({ count: (await deleteRows(env, x, m, a.where as Rec | undefined, undefined)).affected }),
    count: (x, a) => count(env, x, m, a),
    aggregate: (x, a) => aggregate(env, x, m, a),
    groupBy: (x, a) => groupBy(env, x, m, a),
  };
  const d: Rec = {};
  for (const [operation, fn] of Object.entries(impl)) {
    d[operation] = (args?: Rec) =>
      new QueryPromise(async (x) => {
        const exec = READ_OPERATIONS.has(operation) ? readOn(env, x) : x;
        const base = async (a: Rec) => {
          if (!ROW_OPERATIONS.has(operation)) return fn(exec, a);
          const prepared = prepareComputed(env, key, a);
          const result = await fn(exec, prepared.args ?? {});
          if (result && prepared.apply !== noApply) prepared.apply((Array.isArray(result) ? result : [result]) as Rec[]);
          return result;
        };
        let call = base;
        // Extensions wrap in the order made (the last outermost); middleware wraps them all, the first added outermost.
        for (const hook of [...env.hooks, ...[...env.middleware].reverse()]) {
          const inner = call;
          call = (a) => hook({ model: key, operation, args: a, query: inner });
        }
        return call(args ?? {});
      }, env.exec);
  }
  return d as unknown as Delegate<AnySchema, unknown>;
}

// ---------------------------------------------------------------- client

type Results<T extends readonly unknown[]> = { -readonly [K in keyof T]: Awaited<T[K]> };

/** What `$extends` takes: Prisma's client extensions. */
export interface Extension<S extends AnySchema = AnySchema> {
  name?: string;
  /** Methods on models: `{ user: { signUp(email) { … } }, $allModels: { … } }`; `this` is the model. */
  model?: { [K in keyof S | '$allModels']?: Record<string, (...args: any[]) => unknown> };
  /** Methods on the client: `{ $log(text) { … } }`. */
  client?: Record<string, (...args: any[]) => unknown>;
  /**
   * Hooks around operations: `{ user: { findMany({ args, query }) { … } } }`,
   * `$allModels`, `$allOperations`.
   */
  query?: { [K in keyof S | '$allModels']?: Record<string, (ctx: { model: string; operation: string; args: any; query: (args: any) => Promise<any> }) => Promise<unknown>> };
  /** Fields computed on rows: `{ user: { fullName: { needs: { first: true }, compute(u) { … } } } }`. */
  result?: { [K in keyof S]?: Record<string, { needs: Record<string, boolean>; compute: (row: any) => unknown }> };
}

type Computed<E> = E extends { result: infer R } ? { [K in keyof R]: { [F in keyof R[K]]: R[K][F] extends { compute: (...a: any[]) => infer T } ? T : never } } : {};
type ModelMethods<S, E> = E extends { model: infer Mo }
  ? { [K in keyof S]: (K extends keyof Mo ? Mo[K] : {}) & (Mo extends { $allModels: infer A } ? A : {}) }
  : {};
type ClientMethods<E> = E extends { client: infer C } ? C : {};

/** A middleware (Prisma's `$use`): `(params, next) => next(params)`. */
export type Middleware = (params: { model: string; action: string; args: any }, next: (params: { model: string; action: string; args: any }) => Promise<unknown>) => Promise<unknown>;

export interface OrmMethods<S extends AnySchema, X = {}, MX = {}, CX = {}> {
  /**
   * Runs `fn` in a transaction, with a client whose statements all run in
   * it; commits when it returns, rolls back when it throws. Or runs a list
   * of queries in one transaction and returns their results. Inside a
   * transaction, `$transaction(fn)` runs `fn` under a savepoint.
   */
  $transaction<T>(fn: (tx: OrmClient<S, X, MX, CX>) => Promise<T>, options?: TransactionOptions): Promise<T>;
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
  /**
   * Brings the database to the schema (Prisma's `db push`): creates what is
   * missing and alters what differs. Refuses changes that lose data (a
   * dropped column, a narrowed type) unless `acceptDataLoss` is set.
   */
  $push(options?: DiffOptions): Promise<SchemaDiff>;
  /** What `$push` would run, without running it. */
  $diff(options?: DiffOptions): Promise<SchemaDiff>;
  /** The CREATE statements for an empty database. */
  $pushSql(): string[];
  /**
   * Applies migrations in order, each once, each in a transaction, and
   * records them in `_rdb_migrations` (Prisma's `migrate deploy`). A
   * recorded migration whose SQL has changed is refused.
   */
  $migrateDeploy(migrations: readonly Migration[]): Promise<{ applied: string[] }>;
  /** A client of the same schema whose operations run as `ext` says. */
  $extends<const E extends Extension<S>>(ext: E): OrmClient<S, X & Computed<E>, MX & ModelMethods<S, E>, CX & ClientMethods<E>>;
  /** Adds a middleware to this client (Prisma's `$use`); the first added runs outermost. */
  $use(middleware: Middleware): void;
  /** A client whose reads go to the primary, never a replica. */
  $primary(): OrmClient<S, X, MX, CX>;
  /** A client whose operations all run on a read replica. */
  $replica(): OrmClient<S, X, MX, CX>;
  $connect(): Promise<void>;
  $disconnect(): Promise<void>;
  /** The driver underneath. */
  readonly $client: Client;
}

type Pick2<T, K> = K extends keyof T ? T[K] : {};

export type OrmClient<S extends AnySchema, X = {}, MX = {}, CX = {}> = {
  [K in keyof S]: Delegate<S, S[K], Pick2<X, K>> & Pick2<MX, K>;
} & OrmMethods<S, X, MX, CX> & CX;

function template(query: TemplateStringsArray | Sql, values: unknown[]): Sql {
  return query instanceof Sql ? query : new Sql(query, values);
}

function build<S extends AnySchema>(env: Env): OrmClient<S> {
  const { schema, client, exec } = env;
  const out: Rec = {};
  for (const key of Object.keys(schema)) out[key] = delegate(env, key);
  const self = out as unknown as OrmClient<S>;
  const derive = (patch: Partial<Env>) => build<S>({ ...env, ...patch });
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
      if (exec instanceof Transaction) return exec.savepoint(() => fn(self));
      return client.transaction((tx) => fn(derive({ exec: tx })), options);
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
    $diff: async (options) => diffSchema(schema, await introspect(exec), options),
    $push: async (options) => {
      const d = diffSchema(schema, await introspect(exec), options);
      if (d.dataLoss.length && !options?.acceptDataLoss) {
        throw new RasterizedDbError('usage', `the push would lose data, so nothing was changed (pass acceptDataLoss to go ahead):\n  ${d.dataLoss.join('\n  ')}`);
      }
      if (!d.statements.length) return d;
      if (exec instanceof Transaction) for (const st of d.statements) await exec.query({ sql: st });
      else await client.script(d.statements.join(';\n'));
      return d;
    },
    $migrateDeploy: (migrations) => {
      if (exec instanceof Transaction) throw new RasterizedDbError('usage', '$migrateDeploy runs outside a transaction');
      return applyMigrations(client, migrations);
    },
    $extends: ((ext: Extension<S>) => {
      const hooks = [...env.hooks];
      for (const [model, ops] of Object.entries(ext.query ?? {})) {
        for (const [operation, fn] of Object.entries(ops ?? {})) {
          hooks.push((ctx) => ((model === '$allModels' || model === ctx.model) && (operation === '$allOperations' || operation === ctx.operation) ? fn(ctx) : ctx.query(ctx.args)));
        }
      }
      const computed = new Map(env.computed);
      for (const [model, fields] of Object.entries(ext.result ?? {})) {
        const merged = new Map(computed.get(model) ?? []);
        for (const [name, c] of Object.entries(fields ?? {})) merged.set(name, c as ComputedField);
        computed.set(model, merged);
      }
      const next = derive({ hooks, computed }) as unknown as Rec;
      for (const [model, fns] of Object.entries(ext.model ?? {})) {
        const targets = model === '$allModels' ? Object.keys(schema) : [model];
        for (const t of targets) for (const [name, fn] of Object.entries(fns ?? {})) (next[t] as Rec)[name] = fn.bind(next[t]);
      }
      for (const [name, fn] of Object.entries(ext.client ?? {})) next[name] = fn.bind(next);
      return next;
    }) as OrmMethods<S>['$extends'],
    $use: (middleware) => {
      // Outermost of the hooks so far; the first added stays outermost.
      env.middleware.push((ctx) => middleware({ model: ctx.model, action: ctx.operation, args: ctx.args }, (p) => ctx.query(p.args)) as Promise<unknown>);
    },
    $primary: () => derive({ replicaReads: false }),
    $replica: () => derive({ exec: client.replica(), replicaReads: false }),
    $connect: () => client.connect(),
    $disconnect: () => client.close(),
    $client: client,
  };
  return Object.assign(out, methods) as OrmClient<S>;
}

/** Creates the ORM client for a schema. */
export function createOrm<const S extends AnySchema>(config: ClientConfig & OrmOptions & { schema: S }, transport: Transport): OrmClient<S> {
  validateSchema(config.schema);
  for (const name of Object.keys(config.schema)) {
    if (name.startsWith('$')) throw new RasterizedDbError('usage', `a model cannot be named "${name}"`);
  }
  const client = new Client(config, transport);
  const keys = new Map(Object.entries(config.schema).map(([k, m]) => [m as Model, k]));
  const omit = config.omit ?? {};
  for (const [k, fields] of Object.entries(omit)) {
    const m = config.schema[k];
    if (!m) throw new RasterizedDbError('usage', `omit names "${k}", which is not a model of the schema`);
    for (const f of Object.keys(fields)) m.field(f);
  }
  return build<S>({
    schema: config.schema, client, exec: client, keys,
    omit: (m) => omit[keys.get(m)!],
    strategy: config.relationLoadStrategy ?? 'query',
    replicaReads: true,
    hooks: [],
    middleware: [],
    computed: new Map(),
    options: { relationLoadStrategy: config.relationLoadStrategy, omit: config.omit },
  });
}

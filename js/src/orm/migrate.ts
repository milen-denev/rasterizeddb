/**
 * Schema changes: what the database has (read from its catalogue), what the
 * schema says, and the statements between them, as `prisma db push` works
 * them out; and migrations applied once each, as `prisma migrate deploy`.
 */
import type { Client, Executor } from '../core/client.js';
import { encodeUtf8, hex } from '../core/bytes.js';
import { RasterizedDbError } from '../core/errors.js';
import { literalString, quoteIdent as q } from '../core/literals.js';
import { createTableStatement, holdsForeignKey, indexStatements, tableOrder } from './ddl.js';
import { enumsOf, type AnySchema, type FieldInfo, type Model } from './schema.js';

export interface DiffOptions {
  /** Run changes that lose data: dropped columns and tables, narrowed types. Default false. */
  acceptDataLoss?: boolean;
  /** Drop tables the schema does not name (never `_rdb_*` or `__rdb*` ones). Default false. */
  dropTables?: boolean;
  /**
   * Columns renamed since the database was made, by table: `{ users: {
   * full_name: 'name' } }` (database names). Without it a rename reads as a
   * dropped column and a new one.
   */
  renameColumns?: Record<string, Record<string, string>>;
  /** Tables renamed: `{ old_name: 'new_name' }`. */
  renameTables?: Record<string, string>;
}

export interface SchemaDiff {
  /** The statements, in the order they run. */
  statements: string[];
  /** Changes that lose data, each said in words. */
  dataLoss: string[];
  /** Changes that may fail on the data there is (a required column added to a table with rows …). */
  warnings: string[];
}

export interface Migration {
  /** Unique, and in the order migrations run: `20261207_init`. */
  name: string;
  /** Statements, `;`-separated. */
  sql: string;
}

// ------------------------------------------------------------ the database

interface LiveColumn {
  name: string;
  type: string;
  udt: string;
  length: number | null;
  precision: number | null;
  scale: number | null;
  nullable: boolean;
  default: string | null;
}

interface LiveConstraint {
  name: string;
  kind: 'p' | 'u' | 'f' | 'c';
  columns: string[];
  definition: string;
}

interface LiveIndex {
  name: string;
  columns: string[];
  unique: boolean;
}

export interface LiveSchema {
  tables: Map<string, { columns: Map<string, LiveColumn>; constraints: LiveConstraint[]; indexes: LiveIndex[] }>;
  enums: Map<string, string[]>;
}

const num = (v: unknown) => (v === null || v === undefined ? null : Number(v));

/** Columns inside the parentheses of `UNIQUE (a, b)` or an index definition. */
function columnList(text: string): string[] {
  const m = /\(([^()]*)\)/.exec(text);
  if (!m) return [];
  return m[1]!.split(',').map((c) => c.trim().replace(/^"(.*)"$/, '$1').replace(/""/g, '"'));
}

export async function introspect(exec: Executor): Promise<LiveSchema> {
  const tables: LiveSchema['tables'] = new Map();
  const cols = await exec.query<Record<string, unknown>>({
    sql: `SELECT table_name, column_name, data_type, udt_name, character_maximum_length, numeric_precision, numeric_scale, is_nullable, column_default
          FROM information_schema.columns WHERE table_schema = 'public' ORDER BY table_name, ordinal_position`,
  });
  const table = (name: string) => {
    let t = tables.get(name);
    if (!t) tables.set(name, (t = { columns: new Map(), constraints: [], indexes: [] }));
    return t;
  };
  const listed = await exec.query<{ table_name: string }>({ sql: `SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'` });
  for (const r of listed.rows) table(r.table_name);
  for (const r of cols.rows) {
    table(String(r.table_name)).columns.set(String(r.column_name), {
      name: String(r.column_name),
      type: String(r.data_type),
      udt: String(r.udt_name),
      length: num(r.character_maximum_length),
      precision: num(r.numeric_precision),
      scale: num(r.numeric_scale),
      nullable: r.is_nullable === 'YES',
      default: r.column_default === null || r.column_default === undefined ? null : String(r.column_default),
    });
  }
  const cons = await exec.query<{ conname: string; contype: string; relname: string; def: string }>({
    sql: `SELECT c.conname, c.contype, t.relname, pg_get_constraintdef(c.oid) AS def FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid`,
  });
  for (const r of cons.rows) {
    const t = tables.get(r.relname);
    if (!t || !'pufc'.includes(r.contype)) continue;
    t.constraints.push({ name: r.conname, kind: r.contype as LiveConstraint['kind'], columns: columnList(r.def), definition: r.def });
  }
  const ixs = await exec.query<{ tablename: string; indexname: string; indexdef: string }>({
    sql: `SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname = 'public'`,
  });
  for (const r of ixs.rows) {
    const t = tables.get(r.tablename);
    if (!t) continue;
    t.indexes.push({ name: r.indexname, columns: columnList(r.indexdef.slice(r.indexdef.indexOf(' ON '))), unique: /^CREATE UNIQUE/i.test(r.indexdef) });
  }
  const enums = new Map<string, string[]>();
  const ens = await exec.query<{ typname: string; enumlabel: string }>({
    sql: `SELECT t.typname, e.enumlabel FROM pg_type t JOIN pg_enum e ON e.enumtypid = t.oid ORDER BY t.typname, e.enumsortorder`,
  });
  for (const r of ens.rows) {
    let v = enums.get(r.typname);
    if (!v) enums.set(r.typname, (v = []));
    v.push(r.enumlabel);
  }
  return { tables, enums };
}

// ------------------------------------------------------------ comparing

/** A column's type as information_schema names it, with what must match. */
function expectedType(f: FieldInfo): { type: string; length?: number; precision?: number; scale?: number } {
  const c = f.config;
  if (c.array) return { type: 'ARRAY' };
  const args = /\(([^)]*)\)/.exec(c.sqlType)?.[1]?.split(',').map((x) => Number(x.trim()));
  switch (c.kind) {
    case 'int': return { type: 'integer' };
    case 'smallint': return { type: 'smallint' };
    case 'bigint': return { type: 'bigint' };
    case 'real': return { type: 'real' };
    case 'double': return { type: 'double precision' };
    case 'decimal': return args ? { type: 'numeric', precision: args[0], scale: args[1] ?? 0 } : { type: 'numeric' };
    case 'text': return { type: 'text' };
    case 'varchar': return args ? { type: 'character varying', length: args[0] } : { type: 'character varying' };
    case 'boolean': return { type: 'boolean' };
    case 'uuid': return { type: 'uuid' };
    case 'timestamptz': return { type: 'timestamp with time zone' };
    case 'timestamp': return { type: 'timestamp without time zone' };
    case 'date': return { type: 'date' };
    case 'time': return { type: 'time without time zone' };
    case 'interval': return { type: 'interval' };
    case 'json': return { type: 'json' };
    case 'jsonb': return { type: 'jsonb' };
    case 'bytes': return { type: 'bytea' };
    case 'enum': return { type: 'USER-DEFINED' };
  }
}

function sameType(f: FieldInfo, live: LiveColumn): boolean {
  const e = expectedType(f);
  // The catalogue names an enum column's type `text` (RasterizedDB ≤ 1.2).
  if (e.type === 'USER-DEFINED') return live.type === 'USER-DEFINED' || live.type === 'text';
  if (e.type !== live.type) return false;
  if (e.length !== undefined && e.length !== live.length) return false;
  if (e.precision !== undefined && (e.precision !== live.precision || (e.scale ?? 0) !== (live.scale ?? 0))) return false;
  return true;
}

/** Type changes that keep every value. */
function widens(f: FieldInfo, live: LiveColumn): boolean {
  const e = expectedType(f);
  const order = ['smallint', 'integer', 'bigint'];
  if (order.includes(e.type) && order.includes(live.type)) return order.indexOf(e.type) >= order.indexOf(live.type);
  if (e.type === 'double precision' && ['real', 'smallint', 'integer'].includes(live.type)) return true;
  if (e.type === 'text' && ['character varying', 'text'].includes(live.type)) return true;
  if (e.type === 'character varying' && live.type === 'character varying') return e.length === undefined || (live.length !== null && e.length >= live.length);
  if (e.type === 'numeric' && live.type === 'numeric') return e.precision === undefined || (live.precision !== null && e.precision - (e.scale ?? 0) >= live.precision - (live.scale ?? 0) && (e.scale ?? 0) >= (live.scale ?? 0));
  if (e.type === 'jsonb' && live.type === 'json') return true;
  return false;
}

/** A cast at the end of a default: `::text`, `::numeric(10,2)`, `::"Role"`, `::app.role2[]`. */
const TRAILING_CAST = /::(?:(?:"(?:[^"]|"")+"|[a-z_][\w$]*)\.)?(?:"(?:[^"]|"")+"|[a-z_][\w$ ]*)(?:\[\])*(?:\(\d+(?:,\s*\d+)?\))?(?:\[\])*$/i;

/** A default as text that two spellings of it share. */
export function normalDefault(d: string | null | undefined): string | null {
  if (d === null || d === undefined) return null;
  let t = d.trim();
  for (;;) {
    const before = t;
    t = t.replace(TRAILING_CAST, '').trim();
    if (/^\(.*\)$/.test(t) && balanced(t.slice(1, -1))) t = t.slice(1, -1).trim();
    if (t === before) break;
  }
  if (/^'.*'$/s.test(t)) return t;
  return t.toLowerCase().replace(/\s+/g, '');
}

function balanced(t: string): boolean {
  let depth = 0;
  for (const ch of t) {
    if (ch === '(') depth++;
    else if (ch === ')' && --depth < 0) return false;
  }
  return depth === 0;
}

const sameColumns = (a: readonly string[], b: readonly string[]) => a.length === b.length && a.every((x, i) => x === b[i]);
const sameSet = (a: readonly string[], b: readonly string[]) => a.length === b.length && a.every((x) => b.includes(x));

function columnType(f: FieldInfo): string {
  const c = f.config;
  if (c.autoincrement) return c.kind === 'bigint' ? 'BIGINT' : c.kind === 'smallint' ? 'SMALLINT' : 'INTEGER';
  return c.sqlType;
}

/** The statements that bring `live` to `schema`. */
export function diffSchema(schema: AnySchema, live: LiveSchema, options: DiffOptions = {}): SchemaDiff {
  const statements: string[] = [];
  const dataLoss: string[] = [];
  const warnings: string[] = [];
  const later: string[] = [];

  // Enum types first: tables use them.
  for (const [name, e] of enumsOf(schema)) {
    const have = live.enums.get(name);
    if (!have) statements.push(`CREATE TYPE ${q(name)} AS ENUM (${e.values.map((v) => literalString(v)).join(', ')})`);
    else {
      for (const v of e.values) if (!have.includes(v)) statements.push(`ALTER TYPE ${q(name)} ADD VALUE IF NOT EXISTS ${literalString(v)}`);
      const gone = have.filter((v) => !e.values.includes(v));
      if (gone.length) warnings.push(`enum ${name} keeps ${gone.join(', ')}: an enum value cannot be removed`);
    }
  }

  // Renames before anything compares names.
  const tables = new Map(live.tables);
  for (const [from, to] of Object.entries(options.renameTables ?? {})) {
    const t = tables.get(from);
    if (!t || tables.has(to)) continue;
    statements.push(`ALTER TABLE ${q(from)} RENAME TO ${q(to)}`);
    tables.delete(from);
    tables.set(to, t);
  }
  for (const [tableName, renames] of Object.entries(options.renameColumns ?? {})) {
    const t = tables.get(tableName);
    if (!t) continue;
    for (const [from, to] of Object.entries(renames)) {
      const c = t.columns.get(from);
      if (!c || t.columns.has(to)) continue;
      statements.push(`ALTER TABLE ${q(tableName)} RENAME COLUMN ${q(from)} TO ${q(to)}`);
      t.columns.delete(from);
      t.columns.set(to, { ...c, name: to });
    }
  }

  const models = tableOrder(schema).map((k) => schema[k]!);
  const byTable = new Map(models.map((m) => [m.table, m]));
  for (const m of models) {
    const t = tables.get(m.table);
    if (!t) {
      statements.push(createTableStatement(schema, m, false));
      later.push(...indexStatements(m, false));
      continue;
    }
    alterTable(schema, m, t, statements, later, dataLoss, warnings);
  }
  if (options.dropTables) {
    for (const name of tables.keys()) {
      if (byTable.has(name) || name.startsWith('_rdb_') || name.startsWith('__rdb')) continue;
      statements.push(`DROP TABLE ${q(name)}`);
      dataLoss.push(`table ${name} is dropped`);
    }
  }
  statements.push(...later);
  return { statements, dataLoss, warnings };
}

function alterTable(
  schema: AnySchema,
  m: Model,
  t: { columns: Map<string, LiveColumn>; constraints: LiveConstraint[]; indexes: LiveIndex[] },
  statements: string[],
  later: string[],
  dataLoss: string[],
  warnings: string[],
): void {
  const table = q(m.table);
  const alter = (what: string) => statements.push(`ALTER TABLE ${table} ${what}`);
  const fields = [...m.fields.values()];

  // Constraints that go come off first: a column they hold may be dropped or changed.
  const wantedUniques = [
    ...fields.filter((f) => f.config.unique).map((f) => [f.dbName]),
    ...(m.options.unique ?? []).map((u) => u.map((n) => m.field(n).dbName)),
  ];
  const wantedPk = m.primaryKey.map((n) => m.field(n).dbName);
  const wantedFks = [...m.relations.values()].filter((r) => holdsForeignKey(schema, m, r)).map((r) => {
    const target = schema[r.target]!;
    return {
      columns: r.fields.map((n) => m.field(n).dbName),
      table: target.table,
      references: r.references.map((n) => target.field(n).dbName),
      onDelete: r.onDelete ? r.onDelete.replace(/([a-z])([A-Z])/g, '$1 $2').toUpperCase() : undefined,
    };
  });
  const fkMatches = (c: LiveConstraint, fk: (typeof wantedFks)[number]) => {
    const refs = /REFERENCES\s+(?:public\.)?"?([^"(\s]+)"?\s*\(([^)]*)\)/i.exec(c.definition);
    if (!refs || !sameColumns(c.columns, fk.columns) || refs[1] !== fk.table) return false;
    if (!sameColumns(refs[2]!.split(',').map((x) => x.trim().replace(/^"(.*)"$/, '$1')), fk.references)) return false;
    const onDelete = /ON DELETE ([A-Z ]+?)(?:\s+ON UPDATE|\s*$)/i.exec(c.definition)?.[1]?.trim().toUpperCase();
    return (onDelete ?? 'NO ACTION') === (fk.onDelete ?? 'NO ACTION');
  };
  const pk = t.constraints.find((c) => c.kind === 'p');
  if (pk && !sameColumns(pk.columns, wantedPk)) alter(`DROP CONSTRAINT ${q(pk.name)}`);
  for (const c of t.constraints) {
    if (c.kind === 'u' && !wantedUniques.some((u) => sameSet(u, c.columns))) alter(`DROP CONSTRAINT ${q(c.name)}`);
    if (c.kind === 'f' && !wantedFks.some((fk) => fkMatches(c, fk))) alter(`DROP CONSTRAINT ${q(c.name)}`);
  }

  // Columns.
  for (const f of fields) {
    const c = f.config;
    const have = t.columns.get(f.dbName);
    if (!have) {
      let line = `ADD COLUMN ${q(f.dbName)} ${c.autoincrement ? (c.kind === 'bigint' ? 'BIGSERIAL' : c.kind === 'smallint' ? 'SMALLSERIAL' : 'SERIAL') : c.sqlType}`;
      if (!c.nullable && !c.autoincrement) line += ' NOT NULL';
      if (c.defaultSql !== undefined && !c.autoincrement) line += ` DEFAULT ${c.defaultSql}`;
      else if (!c.nullable && !c.autoincrement) warnings.push(`${m.table}.${f.dbName} is added NOT NULL without a default: this fails if the table has rows`);
      alter(line);
      continue;
    }
    if (!sameType(f, have)) {
      alter(`ALTER COLUMN ${q(f.dbName)} TYPE ${columnType(f)}`);
      if (!widens(f, have)) dataLoss.push(`${m.table}.${f.dbName} changes type from ${have.type} to ${columnType(f)}, which may not hold every value`);
    }
    const wantNull = c.nullable;
    if (have.nullable && !wantNull) {
      alter(`ALTER COLUMN ${q(f.dbName)} SET NOT NULL`);
      warnings.push(`${m.table}.${f.dbName} becomes NOT NULL: this fails if a row holds NULL there`);
    } else if (!have.nullable && wantNull && !m.primaryKey.includes(f.name)) alter(`ALTER COLUMN ${q(f.dbName)} DROP NOT NULL`);
    if (c.autoincrement) {
      if (!have.default?.startsWith('nextval(')) warnings.push(`${m.table}.${f.dbName} is autoincrement in the schema but not in the database; that is not changed`);
    } else {
      const want = normalDefault(c.defaultSql);
      const got = normalDefault(have.default);
      if (want !== got) alter(want === null ? `ALTER COLUMN ${q(f.dbName)} DROP DEFAULT` : `ALTER COLUMN ${q(f.dbName)} SET DEFAULT ${c.defaultSql}`);
    }
  }
  for (const name of t.columns.keys()) {
    if (fields.some((f) => f.dbName === name)) continue;
    alter(`DROP COLUMN ${q(name)}`);
    dataLoss.push(`column ${m.table}.${name} is dropped`);
  }

  // Constraints that come.
  if (wantedPk.length && (!pk || !sameColumns(pk.columns, wantedPk))) alter(`ADD PRIMARY KEY (${wantedPk.map(q).join(', ')})`);
  for (const u of wantedUniques) {
    if (t.constraints.some((c) => c.kind === 'u' && sameSet(u, c.columns))) continue;
    if (sameSet(u, wantedPk)) continue;
    alter(`ADD CONSTRAINT ${q(`${m.table}_${u.join('_')}_key`)} UNIQUE (${u.map(q).join(', ')})`);
  }
  for (const fk of wantedFks) {
    if (t.constraints.some((c) => c.kind === 'f' && fkMatches(c, fk))) continue;
    // Added after every table exists: it may point at one made in this push.
    later.push(`ALTER TABLE ${table} ADD CONSTRAINT ${q(`${m.table}_${fk.columns.join('_')}_fkey`)} FOREIGN KEY (${fk.columns.map(q).join(', ')}) REFERENCES ${q(fk.table)} (${fk.references.map(q).join(', ')})${fk.onDelete ? ` ON DELETE ${fk.onDelete}` : ''}`);
  }

  // Indexes: those the schema names, and none of the ones it made and no longer names.
  const constraintNames = new Set(t.constraints.map((c) => c.name));
  const wantedIndexes = (m.options.indexes ?? []).map((ix) => ({ name: `${m.table}_${ix.join('_')}_idx`, columns: ix.map((n) => m.field(n).dbName) }));
  for (const ix of t.indexes) {
    if (ix.unique || constraintNames.has(ix.name)) continue;
    const ours = ix.name.startsWith(`${m.table}_`) && ix.name.endsWith('_idx');
    if (ours && !wantedIndexes.some((w) => sameColumns(w.columns, ix.columns))) statements.push(`DROP INDEX ${q(ix.name)}`);
  }
  for (const w of wantedIndexes) {
    if (t.indexes.some((ix) => !ix.unique && sameColumns(ix.columns, w.columns))) continue;
    later.push(`CREATE INDEX ${q(w.name)} ON ${table} (${w.columns.map(q).join(', ')})`);
  }
}

// ------------------------------------------------------------ migrations

const HISTORY = '_rdb_migrations';

async function checksum(text: string): Promise<string> {
  return hex(new Uint8Array(await crypto.subtle.digest('SHA-256', encodeUtf8(text) as Uint8Array<ArrayBuffer>)));
}

export async function applyMigrations(client: Client, migrations: readonly Migration[]): Promise<{ applied: string[] }> {
  const names = new Set<string>();
  for (const mg of migrations) {
    if (names.has(mg.name)) throw new RasterizedDbError('usage', `two migrations are named ${mg.name}`);
    names.add(mg.name);
  }
  await client.script(`CREATE TABLE IF NOT EXISTS ${q(HISTORY)} (name TEXT PRIMARY KEY, checksum TEXT NOT NULL, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`);
  const done = new Map(
    (await client.query<{ name: string; checksum: string }>({ sql: `SELECT name, checksum FROM ${q(HISTORY)}` })).rows.map((r) => [r.name, r.checksum]),
  );
  const applied: string[] = [];
  for (const mg of migrations) {
    const sum = await checksum(mg.sql);
    const had = done.get(mg.name);
    if (had !== undefined) {
      if (had !== sum) throw new RasterizedDbError('usage', `migration ${mg.name} was applied with other SQL than it has now; a migration that ran is not edited, a new one is added`);
      continue;
    }
    // One simple query: the migration and its record commit together, or neither does.
    const body = mg.sql.trim().replace(/;\s*$/, '');
    await client.script(`${body};\nINSERT INTO ${q(HISTORY)} (name, checksum) VALUES (${literalString(mg.name)}, ${literalString(sum)})`);
    applied.push(mg.name);
  }
  return { applied };
}

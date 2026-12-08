/**
 * Models declared in TypeScript, in place of a schema file and a generator.
 *
 * ```ts
 * const schema = {
 *   user: model('users', {
 *     id: int().id().autoincrement(),
 *     email: text().unique(),
 *     name: text().optional(),
 *     posts: many('post', { fields: ['id'], references: ['authorId'] }),
 *   }),
 *   post: model('posts', {
 *     id: int().id().autoincrement(),
 *     title: text(),
 *     authorId: int().map('author_id'),
 *     author: one('user', { fields: ['authorId'], references: ['id'] }),
 *   }),
 * };
 * ```
 */
import { RasterizedDbError } from '../core/errors.js';
import { quoteIdent } from '../core/literals.js';
import type { Interval } from '../core/values.js';

export type ColumnKind =
  | 'int' | 'smallint' | 'bigint' | 'real' | 'double' | 'decimal'
  | 'text' | 'varchar' | 'boolean' | 'uuid'
  | 'timestamptz' | 'timestamp' | 'date' | 'time' | 'interval'
  | 'json' | 'jsonb' | 'bytes' | 'enum';

export type JsonValue = string | number | boolean | null | JsonValue[] | { [key: string]: JsonValue };

export interface ColumnConfig {
  kind: ColumnKind;
  /** The SQL type, as written in CREATE TABLE. */
  sqlType: string;
  /** The column's name in the database, when it differs from the field's. */
  dbName?: string;
  nullable: boolean;
  primaryKey: boolean;
  unique: boolean;
  autoincrement: boolean;
  /** Set to now on every update (Prisma's `@updatedAt`). */
  updatedAt: boolean;
  array: boolean;
  /** A default the database applies. */
  defaultSql?: string;
  /** A default this client computes when a create leaves the field out. */
  defaultFn?: () => unknown;
  /** The enum type of an `enum` column. */
  enumType?: EnumType<string>;
}

declare const brand: unique symbol;

/** A scalar field. `T` is its value; `N` whether it may be null; `D` whether a create may leave it out. */
export class Column<T = unknown, N extends boolean = boolean, D extends boolean = boolean> {
  declare readonly [brand]: { type: T; nullable: N; hasDefault: D };
  constructor(readonly config: ColumnConfig) {}

  private with(patch: Partial<ColumnConfig>): any {
    return new Column({ ...this.config, ...patch });
  }

  /** May be NULL (Prisma's `?`). */
  optional(): Column<T, true, D> {
    return this.with({ nullable: true });
  }
  /** The same as optional(). */
  nullable(): Column<T, true, D> {
    return this.optional();
  }
  /** The primary key (Prisma's `@id`). */
  id(): Column<T, N, D> {
    return this.with({ primaryKey: true });
  }
  primaryKey(): Column<T, N, D> {
    return this.id();
  }
  unique(): Column<T, N, D> {
    return this.with({ unique: true });
  }
  /** The column's name in the database (Prisma's `@map`). */
  map(dbName: string): Column<T, N, D> {
    return this.with({ dbName });
  }
  /** A default: a value, or a function this client calls for each created row. */
  default(value: T | (() => T)): Column<T, N, true> {
    if (typeof value === 'function') return this.with({ defaultFn: value as () => unknown });
    return this.with({ defaultSql: sqlDefault(value, this.config.kind) });
  }
  /** A default written as SQL, applied by the database: `defaultSql("now()")`. */
  defaultSql(expression: string): Column<T, N, true> {
    return this.with({ defaultSql: expression });
  }
  /** Defaults to the time of the insert. */
  defaultNow(): Column<T, N, true> {
    return this.with({ defaultSql: 'now()' });
  }
  /** A random UUID made by this client for each created row (Prisma's `@default(uuid())`). */
  defaultRandom(): Column<T, N, true> {
    return this.with({ defaultFn: () => crypto.randomUUID() });
  }
  /** Numbered by the database (Prisma's `@default(autoincrement())`). */
  autoincrement(): Column<T, N, true> {
    return this.with({ autoincrement: true });
  }
  /** Set to now by this client on create and on every update (Prisma's `@updatedAt`). */
  updatedAt(): Column<T, N, true> {
    return this.with({ updatedAt: true, defaultFn: () => new Date() });
  }
  /** Narrows the TypeScript type, for a JSON column's shape or a string union. */
  $type<U extends T>(): Column<U, N, D> {
    return this as unknown as Column<U, N, D>;
  }
  /** An array of this type (`text[]`). */
  array(): Column<T[], N, D> {
    return this.with({ array: true, sqlType: this.config.sqlType + '[]' });
  }
}

function sqlDefault(value: unknown, kind: ColumnKind): string {
  if (value === null) return 'NULL';
  if (typeof value === 'number' || typeof value === 'bigint') return value < 0 ? `(${value})` : String(value);
  if (typeof value === 'boolean') return value ? 'true' : 'false';
  if (value instanceof Date) return `'${value.toISOString()}'`;
  const text = typeof value === 'string' ? value : JSON.stringify(value);
  return `'${text.replaceAll("'", "''")}'` + (kind === 'json' || kind === 'jsonb' ? `::${kind}` : '');
}

function column<T>(kind: ColumnKind, sqlType: string): Column<T, false, false> {
  return new Column({ kind, sqlType, nullable: false, primaryKey: false, unique: false, autoincrement: false, updatedAt: false, array: false });
}

export const int = () => column<number>('int', 'INTEGER');
export const smallint = () => column<number>('smallint', 'SMALLINT');
/** 64-bit integers, as JavaScript `bigint`. */
export const bigint = () => column<bigint>('bigint', 'BIGINT');
export const real = () => column<number>('real', 'REAL');
export const float = () => column<number>('double', 'DOUBLE PRECISION');
export const double = float;
/** Exact decimals, as strings, so no digit is lost. */
export const decimal = (precision?: number, scale?: number) =>
  column<string>('decimal', precision === undefined ? 'NUMERIC' : `NUMERIC(${precision}${scale === undefined ? '' : `, ${scale}`})`);
export const text = () => column<string>('text', 'TEXT');
export const varchar = (length?: number) => column<string>('varchar', length === undefined ? 'VARCHAR' : `VARCHAR(${length})`);
export const boolean = () => column<boolean>('boolean', 'BOOLEAN');
export const uuid = () => column<string>('uuid', 'UUID');
/** `timestamptz`, as a `Date`. */
export const timestamp = () => column<Date>('timestamptz', 'TIMESTAMPTZ');
/** `timestamp` without a zone, as a `Date` read as UTC. */
export const timestampNoTz = () => column<Date>('timestamp', 'TIMESTAMP');
/** `date`, as a `Date` at UTC midnight. */
export const date = () => column<Date>('date', 'DATE');
/** `time`, as `HH:MM:SS[.ffffff]` text. */
export const time = () => column<string>('time', 'TIME');
export const interval = () => column<Interval>('interval', 'INTERVAL');
export const json = <T = JsonValue>() => column<T>('json', 'JSON');
export const jsonb = <T = JsonValue>() => column<T>('jsonb', 'JSONB');
export const bytes = () => column<Uint8Array>('bytes', 'BYTEA');

/**
 * A database enum type (`CREATE TYPE … AS ENUM`), Prisma's `enum`:
 *
 * ```ts
 * const Role = enumType('role', ['USER', 'ADMIN']);
 * const user = model('users', { role: Role.column().default('USER') });
 * Role.USER; // 'USER'
 * ```
 */
export class EnumType<V extends string = string> {
  constructor(
    readonly name: string,
    readonly values: readonly V[],
  ) {
    if (!values.length) throw new RasterizedDbError('usage', `enum ${name} has no values`);
    for (const v of values) (this as unknown as Record<string, string>)[v] ??= v;
  }
  /** A column of this type. */
  column(): Column<V, false, false> {
    return new Column({
      kind: 'enum', sqlType: this.name.split('.').map(quoteIdent).join('.'), nullable: false, primaryKey: false, unique: false,
      autoincrement: false, updatedAt: false, array: false, enumType: this as EnumType<string>,
    });
  }
}

export function enumType<const V extends string>(name: string, values: readonly V[]): EnumType<V> & { readonly [K in V]: K } {
  return new EnumType(name, values) as EnumType<V> & { readonly [K in V]: K };
}

/** A column of an enum type: `enumColumn(Role)`, the same as `Role.column()`. */
export const enumColumn = <V extends string>(e: EnumType<V>) => e.column();

// ------------------------------------------------------------ relations

export interface RelationConfig {
  kind: 'one' | 'many';
  target: string;
  /** Fields of this model. */
  fields: string[];
  /** Fields of the target model, in the same order. */
  references: string[];
  optional: boolean;
  onDelete?: 'Cascade' | 'Restrict' | 'NoAction' | 'SetNull' | 'SetDefault';
}

/** A relation to another model of the schema, named by its key in the schema. */
export class Relation<
  K extends 'one' | 'many' = 'one' | 'many',
  Target extends string = string,
  Opt extends boolean = boolean,
  Refs extends string = string,
> {
  declare readonly [brand]: { kind: K; target: Target; optional: Opt; references: Refs };
  constructor(readonly config: RelationConfig) {}

  /** The related row may be missing: the field reads `null` then. */
  optional(): Relation<K, Target, true, Refs> {
    return new Relation({ ...this.config, optional: true });
  }
}

type Keys = string | readonly string[];
type KeyNames<R> = R extends readonly (infer E extends string)[] ? E : R extends string ? R : never;
const list = (k: Keys): string[] => (typeof k === 'string' ? [k] : [...k]);

/**
 * This model points at one row of `target`: `fields` of this model hold
 * `references` of the target (a foreign key here), or the reverse side of a
 * one-to-one.
 */
export function one<const Target extends string, const R extends Keys>(
  target: Target,
  on: { fields: Keys; references: R; onDelete?: RelationConfig['onDelete'] },
): Relation<'one', Target, false, KeyNames<R>> {
  return new Relation({ kind: 'one', target, fields: list(on.fields), references: list(on.references), optional: false, onDelete: on.onDelete });
}

/** Rows of `target` whose `references` hold this model's `fields`. */
export function many<const Target extends string, const R extends Keys>(
  target: Target,
  on: { fields: Keys; references: R },
): Relation<'many', Target, false, KeyNames<R>> {
  return new Relation({ kind: 'many', target, fields: list(on.fields), references: list(on.references), optional: false });
}

// ---------------------------------------------------------------- models

export type AnyColumn = Column<any, boolean, boolean>;
export type AnyRelation = Relation<'one' | 'many', string, boolean>;
export type ModelDefinition = Record<string, AnyColumn | AnyRelation>;

export interface ModelOptions {
  /** Unique keys over several fields (Prisma's `@@unique`). */
  unique?: readonly (readonly string[])[];
  /** Indexes (Prisma's `@@index`). */
  indexes?: readonly (readonly string[])[];
  /** A primary key over several fields (Prisma's `@@id`). */
  id?: readonly string[];
}

export interface FieldInfo {
  name: string;
  dbName: string;
  config: ColumnConfig;
}

export class Model<D extends ModelDefinition = ModelDefinition> {
  readonly fields = new Map<string, FieldInfo>();
  readonly relations = new Map<string, RelationConfig>();
  readonly primaryKey: string[];
  readonly uniques: string[][];

  constructor(
    readonly table: string,
    readonly definition: D,
    readonly options: ModelOptions = {},
  ) {
    for (const [name, def] of Object.entries(definition)) {
      if (def instanceof Column) this.fields.set(name, { name, dbName: def.config.dbName ?? name, config: def.config });
      else if (def instanceof Relation) this.relations.set(name, def.config);
      else throw new RasterizedDbError('usage', `${table}.${name} is neither a column nor a relation`);
    }
    const pk = options.id ? [...options.id] : [...this.fields.values()].filter((f) => f.config.primaryKey).map((f) => f.name);
    this.primaryKey = pk;
    this.uniques = [
      ...(pk.length ? [pk] : []),
      ...[...this.fields.values()].filter((f) => f.config.unique).map((f) => [f.name]),
      ...(options.unique ?? []).map((u) => [...u]),
    ];
  }

  field(name: string): FieldInfo {
    const f = this.fields.get(name);
    if (!f) throw new RasterizedDbError('usage', `${this.table} has no field "${name}"`);
    return f;
  }
}

/** Declares a model over a table. Columns and relations go in one object, as in a Prisma schema. */
export function model<const D extends ModelDefinition>(table: string, definition: D, options?: ModelOptions): Model<D> {
  return new Model(table, definition, options);
}

export type AnySchema = Record<string, Model<any>>;

/** The enum types a schema's columns use, by name. */
export function enumsOf(schema: AnySchema): Map<string, EnumType<string>> {
  const out = new Map<string, EnumType<string>>();
  for (const m of Object.values(schema)) {
    for (const f of m.fields.values()) {
      const e = f.config.enumType;
      if (!e) continue;
      const seen = out.get(e.name);
      if (seen && seen.values.join('\0') !== e.values.join('\0')) throw new RasterizedDbError('usage', `two enums are named ${e.name}, with different values`);
      out.set(e.name, e);
    }
  }
  return out;
}

/** Checks that every relation names a model and fields that exist. */
export function validateSchema(schema: AnySchema): void {
  for (const [key, m] of Object.entries(schema)) {
    for (const [name, r] of m.relations) {
      const target = schema[r.target];
      if (!target) throw new RasterizedDbError('usage', `${key}.${name} points at "${r.target}", which is not in the schema`);
      if (r.fields.length !== r.references.length || r.fields.length === 0) {
        throw new RasterizedDbError('usage', `${key}.${name}: fields and references must be lists of the same, non-zero length`);
      }
      r.fields.forEach((f) => m.field(f));
      r.references.forEach((f) => target.field(f));
    }
  }
}

/**
 * Drizzle ORM over this driver, as a PostgreSQL session: Drizzle's query
 * builder, relational queries and transactions, with statements on the
 * native protocol.
 *
 * ```ts
 * import { connect } from 'rasterizeddb';
 * import { drizzle } from 'rasterizeddb/drizzle';
 * import * as schema from './schema';
 *
 * const db = drizzle(connect(url), { schema });
 * ```
 */
import { entityKind } from 'drizzle-orm/entity';
import { DefaultLogger, NoopLogger, type Logger } from 'drizzle-orm/logger';
import { PgDatabase, PgDialect, PgPreparedQuery, PgSession, PgTransaction } from 'drizzle-orm/pg-core';
import type { PgQueryResultHKT, PgTransactionConfig, PreparedQueryConfig, SelectedFieldsOrdered } from 'drizzle-orm/pg-core';
import {
  createTableRelationsHelpers, extractTablesRelationalConfig,
  type ExtractTablesWithRelations, type RelationalSchemaConfig, type TablesRelationalConfig,
} from 'drizzle-orm/relations';
import { fillPlaceholders, sql, type Query, type SQL } from 'drizzle-orm/sql';
import * as drizzleUtils from 'drizzle-orm/utils';
import type { Client, Executor, Transaction } from './core/client.js';
import type { DecodeOptions } from './core/values.js';

// Drizzle's own row mapper: exported at run time, left out of its typings.
const mapResultRow = (drizzleUtils as unknown as {
  mapResultRow: (fields: SelectedFieldsOrdered, row: unknown[], joins: Record<string, boolean> | undefined) => unknown;
}).mapResultRow;

/** Cells as `pg` gives them to Drizzle: int8 as text, timestamps as PostgreSQL text that Drizzle parses itself. */
const DRIZZLE_DECODE: DecodeOptions = { bigint: 'string', numeric: 'string', temporal: 'text' };

export interface RdbQueryResult<T = Record<string, unknown>> {
  rows: T[];
  rowCount: number;
}

export interface RdbQueryResultHKT extends PgQueryResultHKT {
  type: RdbQueryResult<this['row']>;
}

class RdbPreparedQuery<T extends PreparedQueryConfig> extends PgPreparedQuery<T> {
  static override readonly [entityKind]: string = 'RasterizedDbPreparedQuery';

  constructor(
    private readonly exec: Executor,
    private readonly queryString: string,
    private readonly params: unknown[],
    private readonly logger: Logger,
    private readonly fields: SelectedFieldsOrdered | undefined,
    private readonly _isResponseInArrayMode: boolean,
    private readonly customResultMapper?: (rows: unknown[][]) => T['execute'],
  ) {
    super({ sql: queryString, params }, undefined, undefined);
  }

  async execute(placeholderValues: Record<string, unknown> | undefined = {}): Promise<T['execute']> {
    const params = fillPlaceholders(this.params, placeholderValues);
    this.logger.logQuery(this.queryString, params);
    if (!this.fields && !this.customResultMapper) {
      const res = await this.exec.query({ sql: this.queryString, params }, { decode: DRIZZLE_DECODE });
      return { rows: res.rows, rowCount: res.affected } as T['execute'];
    }
    const res = await this.exec.query<unknown[]>({ sql: this.queryString, params }, { rowMode: 'array', decode: DRIZZLE_DECODE });
    if (this.customResultMapper) return this.customResultMapper(res.rows);
    return res.rows.map((row) => mapResultRow(this.fields!, row, (this as unknown as { joinsNotNullableMap?: Record<string, boolean> }).joinsNotNullableMap));
  }

  async all(placeholderValues: Record<string, unknown> | undefined = {}): Promise<T['all']> {
    const params = fillPlaceholders(this.params, placeholderValues);
    this.logger.logQuery(this.queryString, params);
    return (await this.exec.query({ sql: this.queryString, params }, { decode: DRIZZLE_DECODE })).rows as T['all'];
  }

  /** @internal */
  isResponseInArrayMode(): boolean {
    return this._isResponseInArrayMode;
  }
}

interface SessionOptions {
  logger?: Logger;
}

class RdbSession<TFullSchema extends Record<string, unknown>, TSchema extends TablesRelationalConfig> extends PgSession<RdbQueryResultHKT, TFullSchema, TSchema> {
  static override readonly [entityKind]: string = 'RasterizedDbSession';
  private readonly logger: Logger;

  constructor(
    readonly client: Client,
    readonly exec: Executor,
    dialect: PgDialect,
    private readonly schema: RelationalSchemaConfig<TSchema> | undefined,
    private readonly options: SessionOptions = {},
  ) {
    super(dialect);
    this.logger = options.logger ?? new NoopLogger();
  }

  prepareQuery<T extends PreparedQueryConfig = PreparedQueryConfig>(
    query: Query,
    fields: SelectedFieldsOrdered | undefined,
    _name: string | undefined,
    isResponseInArrayMode: boolean,
    customResultMapper?: (rows: unknown[][]) => T['execute'],
  ): PgPreparedQuery<T> {
    return new RdbPreparedQuery<T>(this.exec, query.sql, query.params, this.logger, fields, isResponseInArrayMode, customResultMapper);
  }

  override async transaction<T>(transaction: (tx: RdbTransaction<TFullSchema, TSchema>) => Promise<T>, config?: PgTransactionConfig): Promise<T> {
    const level = config?.isolationLevel?.toUpperCase() as 'SERIALIZABLE' | undefined;
    const handle: Transaction = await this.client.begin(level ? { isolationLevel: level } : undefined);
    const session = new RdbSession<TFullSchema, TSchema>(this.client, handle, this.dialect, this.schema, this.options);
    const tx = new RdbTransaction<TFullSchema, TSchema>(this.dialect, session, this.schema);
    try {
      const result = await transaction(tx);
      await handle.commit();
      return result;
    } catch (e) {
      await handle.rollback();
      throw e;
    }
  }

  override async count(query: SQL): Promise<number> {
    const res = (await this.execute(query)) as RdbQueryResult;
    return Number(res.rows[0]!['count']);
  }
}

class RdbTransaction<TFullSchema extends Record<string, unknown>, TSchema extends TablesRelationalConfig> extends PgTransaction<RdbQueryResultHKT, TFullSchema, TSchema> {
  static override readonly [entityKind]: string = 'RasterizedDbTransaction';

  override async transaction<T>(transaction: (tx: RdbTransaction<TFullSchema, TSchema>) => Promise<T>): Promise<T> {
    const name = `sp${this.nestedIndex + 1}`;
    const self = this as unknown as { dialect: PgDialect; session: PgSession<any, any, any> };
    const tx = new RdbTransaction<TFullSchema, TSchema>(self.dialect, self.session, this.schema, this.nestedIndex + 1);
    await tx.execute(sql.raw(`savepoint ${name}`));
    try {
      const result = await transaction(tx);
      await tx.execute(sql.raw(`release savepoint ${name}`));
      return result;
    } catch (e) {
      await tx.execute(sql.raw(`rollback to savepoint ${name}`));
      throw e;
    }
  }
}

export type RasterizedDbDatabase<TSchema extends Record<string, unknown> = Record<string, never>> = PgDatabase<RdbQueryResultHKT, TSchema> & { $client: Client };

export interface DrizzleConfig<TSchema extends Record<string, unknown>> {
  schema?: TSchema;
  logger?: boolean | Logger;
  casing?: 'snake_case' | 'camelCase';
}

/** A Drizzle database over a driver client from `connect(…)`. */
export function drizzle<TSchema extends Record<string, unknown> = Record<string, never>>(client: Client, config: DrizzleConfig<TSchema> = {}): RasterizedDbDatabase<TSchema> {
  const dialect = new PgDialect({ casing: config.casing });
  const logger = config.logger === true ? new DefaultLogger() : config.logger === false ? undefined : config.logger;
  let schema: RelationalSchemaConfig<ExtractTablesWithRelations<TSchema>> | undefined;
  if (config.schema) {
    const tables = extractTablesRelationalConfig(config.schema, createTableRelationsHelpers);
    schema = { fullSchema: config.schema, schema: tables.tables as ExtractTablesWithRelations<TSchema>, tableNamesMap: tables.tableNamesMap };
  }
  const session = new RdbSession(client, client, dialect, schema, { logger });
  const db = new PgDatabase(dialect, session, schema as never) as RasterizedDbDatabase<TSchema>;
  (db as { $client: Client }).$client = client;
  return db;
}

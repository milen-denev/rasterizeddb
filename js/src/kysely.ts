/**
 * A Kysely dialect over this driver. Kysely's PostgreSQL compiler writes
 * `$1 … $n` placeholders, which travel as the native protocol's EXEC form.
 *
 * ```ts
 * import { Kysely } from 'kysely';
 * import { connect } from 'rasterizeddb';
 * import { RasterizedDbDialect } from 'rasterizeddb/kysely';
 *
 * const db = new Kysely<Database>({ dialect: new RasterizedDbDialect({ client: connect(url) }) });
 * ```
 */
import {
  CompiledQuery, PostgresAdapter, PostgresQueryCompiler, sql,
  type DatabaseConnection, type DatabaseIntrospector, type DatabaseMetadataOptions, type Dialect, type DialectAdapter, type Driver,
  type Kysely, type MigrationLockOptions, type QueryCompiler, type QueryResult, type SchemaMetadata, type TableMetadata, type TransactionSettings,
} from 'kysely';
import type { Client, Transaction } from './core/client.js';

export interface RasterizedDbDialectConfig {
  /** The driver client, from `connect(…)`. */
  client: Client;
}

class RdbConnection implements DatabaseConnection {
  /** Set while a transaction is open on this connection. */
  tx: Transaction | undefined;
  constructor(private readonly client: Client) {}

  private get exec(): Client | Transaction {
    return this.tx ?? this.client;
  }

  async executeQuery<R>(compiled: CompiledQuery): Promise<QueryResult<R>> {
    const res = await this.exec.query<R>({ sql: compiled.sql, params: compiled.parameters });
    const isWrite = /^\s*(insert|update|delete|merge)\b/i.test(compiled.sql);
    return {
      rows: res.rows,
      ...(isWrite ? { numAffectedRows: BigInt(res.affected) } : {}),
    };
  }

  async *streamQuery<R>(compiled: CompiledQuery, chunkSize?: number): AsyncIterableIterator<QueryResult<R>> {
    // Paged by LIMIT/OFFSET in one snapshot when the query is ordered (see
    // Client.stream); otherwise answered whole, as the native protocol does.
    if (!/\border\s+by\b/i.test(compiled.sql) || /\b(limit|offset)\b/i.test(compiled.sql)) {
      yield await this.executeQuery<R>(compiled);
      return;
    }
    const size = Math.max(1, chunkSize ?? 1000);
    let rows: R[] = [];
    for await (const row of this.exec.stream<R>({ sql: compiled.sql, params: compiled.parameters }, { pageSize: size })) {
      rows.push(row);
      if (rows.length === size) {
        yield { rows };
        rows = [];
      }
    }
    if (rows.length) yield { rows };
  }
}

class RdbDriver implements Driver {
  constructor(private readonly client: Client) {}

  async init(): Promise<void> {}

  async acquireConnection(): Promise<DatabaseConnection> {
    // Cheap: statements share multiplexed connections until a transaction pins one.
    return new RdbConnection(this.client);
  }

  async beginTransaction(connection: DatabaseConnection, settings: TransactionSettings): Promise<void> {
    const level = settings.isolationLevel?.toUpperCase() as 'SERIALIZABLE' | undefined;
    (connection as RdbConnection).tx = await this.client.begin(level ? { isolationLevel: level } : undefined);
  }

  async commitTransaction(connection: DatabaseConnection): Promise<void> {
    const c = connection as RdbConnection;
    const tx = c.tx!;
    c.tx = undefined;
    await tx.commit();
  }

  async rollbackTransaction(connection: DatabaseConnection): Promise<void> {
    const c = connection as RdbConnection;
    const tx = c.tx;
    c.tx = undefined;
    await tx?.rollback();
  }

  async releaseConnection(connection: DatabaseConnection): Promise<void> {
    // A transaction left open is rolled back rather than kept.
    const c = connection as RdbConnection;
    if (c.tx) await this.rollbackTransaction(c);
  }

  async destroy(): Promise<void> {
    await this.client.close();
  }
}

export class RasterizedDbDialect implements Dialect {
  constructor(private readonly config: RasterizedDbDialectConfig) {}
  createDriver(): Driver {
    return new RdbDriver(this.config.client);
  }
  createQueryCompiler(): QueryCompiler {
    return new PostgresQueryCompiler();
  }
  createAdapter(): DialectAdapter {
    return new RdbAdapter(this.config.client);
  }
  createIntrospector(db: Kysely<any>): DatabaseIntrospector {
    return new RdbIntrospector(db);
  }
}

/**
 * Tables and columns from information_schema. (Kysely's PostgreSQL
 * introspector reads pg_catalog through functions the server lacks.)
 */
class RdbIntrospector implements DatabaseIntrospector {
  constructor(private readonly db: Kysely<any>) {}

  async getSchemas(): Promise<SchemaMetadata[]> {
    const r = await sql<{ name: string }>`SELECT schema_name AS name FROM information_schema.schemata`.execute(this.db);
    return r.rows.map((x) => ({ name: x.name }));
  }

  async getTables(options: DatabaseMetadataOptions = { withInternalKyselyTables: false }): Promise<TableMetadata[]> {
    const r = await sql<{ table_schema: string; table_name: string; table_type: string; column_name: string | null; data_type: string | null; is_nullable: string | null; column_default: string | null }>`
      SELECT t.table_schema, t.table_name, t.table_type, c.column_name, c.data_type, c.is_nullable, c.column_default
      FROM information_schema.tables t LEFT JOIN information_schema.columns c ON c.table_name = t.table_name AND c.table_schema = t.table_schema
      WHERE t.table_schema NOT IN ('pg_catalog', 'information_schema')
      ORDER BY t.table_schema, t.table_name, c.ordinal_position`.execute(this.db);
    const tables = new Map<string, TableMetadata & { columns: TableMetadata['columns'][number][] }>();
    for (const row of r.rows) {
      if (!options.withInternalKyselyTables && (row.table_name === 'kysely_migration' || row.table_name === 'kysely_migration_lock')) continue;
      if (row.table_name.startsWith('__rdb')) continue;
      const key = `${row.table_schema}.${row.table_name}`;
      let t = tables.get(key);
      if (!t) tables.set(key, (t = { name: row.table_name, schema: row.table_schema, isView: row.table_type === 'VIEW', isForeign: false, columns: [] }));
      if (row.column_name === null) continue;
      t.columns.push({
        name: row.column_name,
        dataType: row.data_type ?? 'unknown',
        isNullable: row.is_nullable === 'YES',
        hasDefaultValue: row.column_default !== null,
        isAutoIncrementing: row.column_default?.startsWith('nextval(') ?? false,
      });
    }
    return [...tables.values()];
  }

  async getMetadata(options?: DatabaseMetadataOptions): Promise<{ tables: TableMetadata[] }> {
    return { tables: await this.getTables(options) };
  }
}

/**
 * PostgreSQL's adapter, with the migration lock taken as a row lock on
 * Kysely's lock table, in a transaction of its own that lasts until the
 * migrator lets the lock go. (Kysely takes the lock outside a transaction,
 * as a session lock; here statements outside transactions share multiplexed
 * connections, and the native protocol has no advisory lock functions.)
 */
class RdbAdapter extends PostgresAdapter {
  private held: Transaction | undefined;
  constructor(private readonly client: Client) {
    super();
  }
  override async acquireMigrationLock(_db: Kysely<any>, options: MigrationLockOptions): Promise<void> {
    const table = [options.lockTableSchema, options.lockTable].filter(Boolean).map((n) => `"${n!.replaceAll('"', '""')}"`).join('.');
    const tx = await this.client.begin();
    try {
      await tx.query({ sql: `SELECT id FROM ${table} WHERE id = $1 FOR UPDATE`, params: [options.lockRowId] });
    } catch (e) {
      await tx.rollback();
      throw e;
    }
    this.held = tx;
  }
  override async releaseMigrationLock(): Promise<void> {
    const tx = this.held;
    this.held = undefined;
    await tx?.commit();
  }
}

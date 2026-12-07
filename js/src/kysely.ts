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
  CompiledQuery, PostgresAdapter, PostgresIntrospector, PostgresQueryCompiler,
  type DatabaseConnection, type DatabaseIntrospector, type Dialect, type DialectAdapter, type Driver,
  type Kysely, type QueryCompiler, type QueryResult, type TransactionSettings,
} from 'kysely';
import type { Client, Executor, Transaction } from './core/client.js';

export interface RasterizedDbDialectConfig {
  /** The driver client, from `connect(…)`. */
  client: Client;
}

class RdbConnection implements DatabaseConnection {
  /** Set while a transaction is open on this connection. */
  tx: Transaction | undefined;
  constructor(private readonly client: Client) {}

  private get exec(): Executor {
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

  async *streamQuery<R>(compiled: CompiledQuery): AsyncIterableIterator<QueryResult<R>> {
    // The native protocol answers a statement whole.
    yield await this.executeQuery<R>(compiled);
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
    return new PostgresAdapter();
  }
  createIntrospector(db: Kysely<any>): DatabaseIntrospector {
    return new PostgresIntrospector(db);
  }
}

/**
 * The default entry point: Node.js, Bun and Deno, over `node:net`/`node:tls`.
 */
import { Client } from './core/client.js';
import type { ClientConfig } from './core/config.js';
import { createOrm, type OrmClient, type OrmOptions } from './orm/client.js';
import type { AnySchema } from './orm/schema.js';
import { nodeTransport } from './transport/node.js';

export * from './core.js';
export { nodeTransport };
export { exportCrdb, importCrdb, crdbInfo, crdbVerify, type CrdbExport, type CrdbImport, type CrdbExported, type CrdbImported, type CrdbInfo } from './crdb.js';

/**
 * The ORM client: `db.user.findMany(…)`, `db.$queryRaw\`…\``, `db.$transaction(…)`.
 *
 * ```ts
 * const db = createClient({ url: process.env.DATABASE_URL, schema });
 * ```
 */
export function createClient<const S extends AnySchema = {}>(config: ClientConfig & OrmOptions & { schema?: S }): OrmClient<S> {
  return createOrm({ ...config, schema: (config.schema ?? {}) as S }, nodeTransport);
}

/** The driver alone: `await db.query(sql\`SELECT …\`)`. */
export function connect(config: ClientConfig | string): Client {
  return new Client(config, nodeTransport);
}

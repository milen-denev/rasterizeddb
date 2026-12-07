/**
 * The entry point for Cloudflare Workers (`import … from 'rasterizeddb'`
 * picks it under the `workerd` condition). See transport/cloudflare.ts for
 * what a Workers socket can and cannot do.
 */
import { Client } from './core/client.js';
import type { ClientConfig } from './core/config.js';
import { createOrm, type OrmClient, type OrmOptions } from './orm/client.js';
import type { AnySchema } from './orm/schema.js';
import { cloudflareTransport } from './transport/cloudflare.js';

export * from './core.js';
export { cloudflareTransport };

export function createClient<const S extends AnySchema = {}>(config: ClientConfig & OrmOptions & { schema?: S }): OrmClient<S> {
  return createOrm({ ...config, schema: (config.schema ?? {}) as S }, cloudflareTransport);
}

export function connect(config: ClientConfig | string): Client {
  return new Client(config, cloudflareTransport);
}

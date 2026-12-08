/**
 * The entry point for browsers and other runtimes without TCP: the client
 * runs over a WebSocket bridge to the server's unix socket (see
 * transport/websocket.ts). Pass `transport: websocketTransport(url)`.
 */
import { Client } from './core/client.js';
import type { ClientConfig } from './core/config.js';
import { RasterizedDbError } from './core/errors.js';
import { createOrm, type OrmClient, type OrmOptions } from './orm/client.js';
import type { AnySchema } from './orm/schema.js';
import type { Transport } from './transport/types.js';
import { websocketTransport } from './transport/websocket.js';

export * from './core.js';
export { websocketTransport };

function transportOf(config: ClientConfig): Transport {
  if (!config.transport) throw new RasterizedDbError('usage', 'in a browser, pass transport: websocketTransport("wss://…")');
  return config.transport;
}

export function createClient<const S extends AnySchema = {}>(config: ClientConfig & OrmOptions & { schema?: S }): OrmClient<S> {
  return createOrm({ ...config, schema: (config.schema ?? {}) as S }, transportOf(config));
}

export function connect(config: ClientConfig): Client {
  return new Client(config, transportOf(config));
}

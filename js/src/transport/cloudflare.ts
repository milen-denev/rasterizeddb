/**
 * Cloudflare Workers, over `connect()` from `cloudflare:sockets`.
 *
 * Workers sockets cannot name a protocol in ALPN, so the server speaks
 * `rastcp/1` (no multiplexing), and they do not give out the TLS exporter,
 * so a password login cannot sign over the connection: use a server that
 * lets this client in by trust (`--rdb-auth trust`), behind Cloudflare
 * Tunnel or a private network. The server's certificate is checked against
 * public roots.
 */
// @ts-ignore: provided by the Workers runtime.
import { connect } from 'cloudflare:sockets';
import { RasterizedDbError } from '../core/errors.js';
import { streamChannel } from './streams.js';
import type { Channel, ConnectTarget, Transport } from './types.js';

interface WorkersSocket {
  readable: ReadableStream<Uint8Array>;
  writable: WritableStream<Uint8Array>;
  opened: Promise<unknown>;
  close(): Promise<void>;
}

export const cloudflareTransport: Transport = {
  name: 'cloudflare',
  multiplex: false,
  async connect(target: ConnectTarget): Promise<Channel> {
    if (target.socket) throw new RasterizedDbError('usage', 'Cloudflare Workers cannot open a unix socket');
    const socket = (connect as (a: unknown, o: unknown) => WorkersSocket)(
      { hostname: target.host ?? '127.0.0.1', port: target.port ?? 61170 },
      { secureTransport: 'on', allowHalfOpen: false },
    );
    try {
      await socket.opened;
    } catch (e) {
      throw new RasterizedDbError('transport', `could not connect to ${target.host}:${target.port}: ${(e as Error).message}`, undefined, { cause: e });
    }
    return streamChannel(socket.readable, socket.writable, undefined, () => void socket.close().catch(() => {}));
  },
};

/**
 * A byte tunnel over a WebSocket, for browsers and edge runtimes without TCP.
 *
 * It needs a bridge on the database host that copies the WebSocket's binary
 * messages to and from the server's unix socket (websockify does:
 * `websockify --unix-target=/run/rdb.sock 8080`). Through it the client
 * speaks the unix-socket form, so a password login signs over the
 * unix-socket binding; put the bridge behind TLS (wss://). Experimental.
 */
import { RasterizedDbError } from '../core/errors.js';
import { UNIX_BINDING, type Channel, type ConnectTarget, type Transport } from './types.js';

export function websocketTransport(url: string, protocols?: string | string[]): Transport {
  return {
    name: 'websocket',
    multiplex: true,
    connect(target: ConnectTarget): Promise<Channel> {
      return new Promise((resolve, reject) => {
        const ws = new WebSocket(url, protocols);
        ws.binaryType = 'arraybuffer';
        let open = false;
        const channel: Channel = {
          binding: UNIX_BINDING,
          onData: () => {},
          onClose: () => {},
          write(data) {
            ws.send(data);
          },
          close() {
            ws.close();
          },
        };
        ws.onopen = () => {
          open = true;
          ws.send(new TextEncoder().encode(target.protocol));
          resolve(channel);
        };
        ws.onmessage = (e) => channel.onData(new Uint8Array(e.data as ArrayBuffer));
        ws.onerror = () => {
          if (!open) reject(new RasterizedDbError('transport', `could not open ${url}`));
        };
        ws.onclose = (e) => {
          if (!open) reject(new RasterizedDbError('transport', `${url} closed: ${e.code} ${e.reason}`));
          else channel.onClose(e.code === 1000 ? undefined : new Error(`closed: ${e.code} ${e.reason}`));
        };
        target.signal?.addEventListener('abort', () => ws.close(), { once: true });
      });
    },
  };
}

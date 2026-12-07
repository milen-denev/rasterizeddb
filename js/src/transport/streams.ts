/**
 * A channel over a pair of Web Streams, for runtimes whose sockets are
 * streams (Cloudflare Workers, Deno.connect, a WebSocketStream).
 */
import type { Channel } from './types.js';

export function streamChannel(readable: ReadableStream<Uint8Array>, writable: WritableStream<Uint8Array>, binding: Uint8Array | undefined, onClosed?: () => void): Channel {
  const writer = writable.getWriter();
  const reader = readable.getReader();
  let closed = false;
  // Writes are chained, so they leave in order without being awaited by callers.
  let chain: Promise<void> = Promise.resolve();
  const channel: Channel = {
    binding,
    onData: () => {},
    onClose: () => {},
    write(data) {
      chain = chain.then(() => writer.write(data)).catch((e) => finish(e as Error));
    },
    close() {
      finish();
    },
  };
  const finish = (error?: Error) => {
    if (closed) return;
    closed = true;
    reader.cancel().catch(() => {});
    writer.close().catch(() => {});
    onClosed?.();
    channel.onClose(error);
  };
  (async () => {
    try {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        if (value?.length) channel.onData(value);
      }
      finish();
    } catch (e) {
      finish(e as Error);
    }
  })();
  return channel;
}

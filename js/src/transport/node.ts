/**
 * The transport for Node.js, Bun and Deno: `node:net` and `node:tls`, which
 * all three provide. TLS 1.3 with the protocol named in ALPN; unix sockets
 * name it in an eight-byte preamble instead.
 */
import * as net from 'node:net';
import * as tls from 'node:tls';
import { createHash, timingSafeEqual } from 'node:crypto';
import { RasterizedDbError } from '../core/errors.js';
import { UNIX_BINDING, type Channel, type ConnectTarget, type Transport } from './types.js';

class NodeChannel implements Channel {
  onData: (chunk: Uint8Array) => void = () => {};
  onClose: (error?: Error) => void = () => {};
  private closed = false;

  constructor(
    private readonly socket: net.Socket,
    readonly binding: Uint8Array | undefined,
  ) {
    socket.on('data', (chunk: Buffer) => this.onData(chunk));
    socket.on('error', (e) => this.finish(e));
    socket.on('close', () => this.finish());
  }

  private finish(error?: Error): void {
    if (this.closed) return;
    this.closed = true;
    this.socket.destroy();
    this.onClose(error);
  }

  write(data: Uint8Array): void {
    this.socket.write(data);
  }

  close(): void {
    this.socket.end();
    this.socket.destroy();
  }
}

function parseFingerprint(text: string): Buffer {
  let hex = text.replace(/[\s:]/g, '');
  if (/^sha256/i.test(hex)) hex = hex.slice(6).replace(/^=+/, '');
  if (!/^[0-9a-fA-F]{64}$/.test(hex)) {
    throw new RasterizedDbError('usage', 'a SHA-256 fingerprint is 64 hexadecimal characters');
  }
  return Buffer.from(hex, 'hex');
}

function abortError(signal: AbortSignal): Error {
  return signal.reason instanceof Error ? signal.reason : new RasterizedDbError('aborted', 'connecting was aborted');
}

export const nodeTransport: Transport = {
  name: 'node',
  multiplex: true,
  connect(target: ConnectTarget): Promise<Channel> {
    return new Promise<Channel>((resolve, reject) => {
      const { signal } = target;
      if (signal?.aborted) return reject(abortError(signal));
      let socket: net.Socket;
      let onError: (e: Error) => void = () => {};
      const onAbort = () => {
        socket?.destroy();
        reject(abortError(signal!));
      };
      signal?.addEventListener('abort', onAbort, { once: true });
      const done = (error: Error | undefined, channel?: Channel) => {
        signal?.removeEventListener('abort', onAbort);
        socket.removeListener('error', onError);
        if (error) {
          socket.destroy();
          reject(error);
        } else resolve(channel!);
      };

      if (target.socket) {
        socket = net.connect({ path: target.socket });
        onError = (e) => done(new RasterizedDbError('transport', `could not connect to ${target.socket}: ${e.message}`, undefined, { cause: e }));
        socket.once('error', onError);
        socket.once('connect', () => {
          // The protocol's name, which a TLS handshake would have carried in ALPN.
          socket.write(target.protocol);
          done(undefined, new NodeChannel(socket, UNIX_BINDING));
        });
        return;
      }

      const o = target.tls;
      const trust = o.trust ?? 'any';
      const pins = trust === 'pinned' ? (o.fingerprints ?? []).map(parseFingerprint) : [];
      if (trust === 'pinned' && pins.length === 0) {
        return done(new RasterizedDbError('usage', "trust: 'pinned' needs at least one fingerprint"));
      }
      const host = target.host ?? '127.0.0.1';
      const options: tls.ConnectionOptions = {
        host,
        port: target.port ?? 61170,
        ALPNProtocols: [target.protocol],
        minVersion: 'TLSv1.3',
        rejectUnauthorized: trust === 'system' || trust === 'ca',
        ca: trust === 'ca' ? o.ca : undefined,
        cert: o.cert,
        key: o.key,
      };
      const servername = o.servername ?? (net.isIP(host) ? undefined : host);
      if (servername) options.servername = servername;
      socket = tls.connect(options);
      const tlsSocket = socket as tls.TLSSocket;
      onError = (e) => done(new RasterizedDbError('transport', `could not connect to ${host}:${options.port}: ${e.message}`, undefined, { cause: e }));
      socket.once('error', onError);
      tlsSocket.once('secureConnect', () => {
        if (trust === 'pinned') {
          const raw = tlsSocket.getPeerCertificate(false)?.raw;
          const presented = raw ? createHash('sha256').update(raw).digest() : Buffer.alloc(32);
          let matched = false;
          // Every pin is compared, so timing says nothing about which matched.
          for (const pin of pins) matched = timingSafeEqual(presented, pin) || matched;
          if (!matched) return done(new RasterizedDbError('transport', "the server's certificate is not among the pinned ones"));
        }
        if (tlsSocket.alpnProtocol !== target.protocol) {
          return done(new RasterizedDbError('protocol', `the server did not agree to speak ${target.protocol}: it is not a RasterizedDB native listener`));
        }
        let binding: Uint8Array | undefined;
        try {
          binding = target.needBinding ? new Uint8Array(tlsSocket.exportKeyingMaterial(32, 'EXPORTER-Channel-Binding', Buffer.alloc(0))) : undefined;
        } catch {
          binding = undefined;
        }
        socket.setNoDelay(true);
        socket.setKeepAlive(true, 15_000);
        done(undefined, new NodeChannel(socket, binding));
      });
    });
  },
};

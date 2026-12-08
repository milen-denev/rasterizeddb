/**
 * The one piece that differs between JavaScript runtimes: opening a byte
 * stream to the server. Everything else in this package is runtime-neutral.
 *
 * A transport is callback based rather than a Web Stream: a protocol client
 * that reads millions of small frames pays for every promise a stream reader
 * creates.
 */

export interface TlsOptions {
  /**
   * How the server's certificate is checked:
   * - `any` (default): encrypt, accept any certificate. The server makes a
   *   self-signed one at every start unless given `--rdb-cert`.
   * - `system`: the runtime's trusted roots, and the host name.
   * - `ca`: only the PEM certificates in `ca`.
   * - `pinned`: the SHA-256 of the certificate must be one of `fingerprints`.
   */
  trust?: 'any' | 'system' | 'ca' | 'pinned';
  /** PEM text of the root certificates, for `trust: 'ca'`. */
  ca?: string | string[];
  /** SHA-256 fingerprints (hex, colons allowed), for `trust: 'pinned'`. */
  fingerprints?: string[];
  /** A client certificate and key, PEM. */
  cert?: string;
  key?: string;
  /** The name sent in SNI and checked under `system`/`ca` trust. Default: the host. */
  servername?: string;
}

export interface ConnectTarget {
  host?: string;
  port?: number;
  /** A unix socket path. When set, host and port are not used. */
  socket?: string;
  /** `rastcp/1` (one caller, transactions) or `rastcp/2` (multiplexed). */
  protocol: 'rastcp/1' | 'rastcp/2';
  tls: TlsOptions;
  /** Whether the login will need the TLS exporter for channel binding. */
  needBinding: boolean;
  signal?: AbortSignal;
}

/** An open, encrypted (or local) byte stream. */
export interface Channel {
  /** Sends bytes. The channel may keep the array; the caller must not reuse it. */
  write(data: Uint8Array): void;
  /** Called with each chunk that arrives. The chunk may be kept by the receiver. */
  onData: (chunk: Uint8Array) => void;
  /** Called once when the stream ends or fails. */
  onClose: (error?: Error) => void;
  close(): void;
  /**
   * The 32-byte channel binding a SCRAM login signs over: the TLS exporter
   * (RFC 9266) or the unix-socket constant. `undefined` when the runtime's
   * TLS cannot give it out, which rules out a password login.
   */
  readonly binding: Uint8Array | undefined;
}

export interface Transport {
  readonly name: string;
  /**
   * Whether the transport can ask for `rastcp/2` (multiplexing). A TLS stack
   * that cannot set ALPN always gets `rastcp/1`.
   */
  readonly multiplex: boolean;
  connect(target: ConnectTarget): Promise<Channel>;
}

/** What an exchange on a unix socket binds itself to, in place of the exporter a socket lacks. */
export const UNIX_BINDING = new TextEncoder().encode('rastcp unix socket: no exporter.');

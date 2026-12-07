/**
 * The client side of SCRAM-SHA-256 (RFC 5802, RFC 7677) bound to the
 * connection with `p=tls-exporter` (RFC 9266), as rastcp's server expects.
 * Web Crypto only, so it runs in every runtime that has `crypto.subtle`.
 */
import { base64, encodeUtf8, fromBase64 } from './bytes.js';
import { RasterizedDbError } from './errors.js';

const GS2 = 'p=tls-exporter,,';
const MIN_ITERATIONS = 4096;
const MAX_ITERATIONS = 1_000_000;

const fail = (m: string) => new RasterizedDbError('auth', m);

function subtle(): SubtleCrypto {
  const s = globalThis.crypto?.subtle;
  if (!s) throw fail('this runtime has no Web Crypto (crypto.subtle), which a password login needs');
  return s;
}

async function hmac(key: Uint8Array, data: Uint8Array): Promise<Uint8Array> {
  const k = await subtle().importKey('raw', key as BufferSource, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
  return new Uint8Array(await subtle().sign('HMAC', k, data as BufferSource));
}

function field(message: string, key: string): string | undefined {
  for (const part of message.split(',')) {
    if (part.length >= 2 && part[0] === key && part[1] === '=') return part.slice(2);
  }
  return undefined;
}

function nonce(): string {
  const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';
  const bytes = new Uint8Array(18);
  let out = '';
  while (out.length < 18) {
    crypto.getRandomValues(bytes);
    for (const b of bytes) {
      // 248 = 4 × 62: rejection keeps the choice unbiased.
      if (b < 248 && out.length < 18) out += alphabet[b % 62];
    }
  }
  return out;
}

export class ScramClient {
  readonly clientFirst: string;
  private readonly bare: string;
  private readonly clientNonce: string;
  private serverSignature: Uint8Array | undefined;

  constructor(user: string, private readonly password: string, private readonly binding: Uint8Array) {
    this.clientNonce = nonce();
    this.bare = `n=${user.replaceAll('=', '=3D').replaceAll(',', '=2C')},r=${this.clientNonce}`;
    this.clientFirst = GS2 + this.bare;
  }

  async respond(serverFirst: string): Promise<string> {
    const serverNonce = field(serverFirst, 'r');
    if (!serverNonce) throw fail('SCRAM server-first has no nonce');
    if (!serverNonce.startsWith(this.clientNonce) || serverNonce.length === this.clientNonce.length) {
      throw fail('SCRAM server-first does not extend the client nonce');
    }
    const saltText = field(serverFirst, 's');
    if (!saltText) throw fail('SCRAM server-first has no salt');
    let salt: Uint8Array;
    try {
      salt = fromBase64(saltText);
    } catch {
      throw fail('SCRAM salt is not valid base64');
    }
    const iterations = Number(field(serverFirst, 'i'));
    if (!Number.isInteger(iterations)) throw fail('SCRAM iteration count is not a number');
    if (iterations < MIN_ITERATIONS) throw fail(`SCRAM iteration count ${iterations} is below the ${MIN_ITERATIONS} this client accepts`);
    if (iterations > MAX_ITERATIONS) throw fail(`SCRAM iteration count ${iterations} is above the ${MAX_ITERATIONS} this client accepts`);

    const s = subtle();
    const passwordKey = await s.importKey('raw', encodeUtf8(this.password) as BufferSource, 'PBKDF2', false, ['deriveBits']);
    const salted = new Uint8Array(
      await s.deriveBits({ name: 'PBKDF2', hash: 'SHA-256', salt: salt as BufferSource, iterations }, passwordKey, 256),
    );
    const clientKey = await hmac(salted, encodeUtf8('Client Key'));
    const storedKey = new Uint8Array(await s.digest('SHA-256', clientKey as BufferSource));
    const serverKey = await hmac(salted, encodeUtf8('Server Key'));

    const gs2 = encodeUtf8(GS2);
    const channel = new Uint8Array(gs2.length + this.binding.length);
    channel.set(gs2);
    channel.set(this.binding, gs2.length);
    const withoutProof = `c=${base64(channel)},r=${serverNonce}`;
    const authMessage = encodeUtf8(`${this.bare},${serverFirst},${withoutProof}`);

    const proof = await hmac(storedKey, authMessage);
    for (let i = 0; i < proof.length; i++) proof[i]! ^= clientKey[i]!;
    this.serverSignature = await hmac(serverKey, authMessage);
    salted.fill(0);
    clientKey.fill(0);
    return `${withoutProof},p=${base64(proof)}`;
  }

  /** Not optional: without it this side has proved itself to whoever answered. */
  verify(serverFinal: string): void {
    const expected = this.serverSignature;
    if (!expected) throw fail('the exchange has not reached the server-final message');
    const text = field(serverFinal, 'v');
    if (!text) throw fail('SCRAM server-final has no signature');
    let got: Uint8Array;
    try {
      got = fromBase64(text);
    } catch {
      throw fail('SCRAM server signature is not valid base64');
    }
    let diff = got.length ^ expected.length;
    for (let i = 0; i < expected.length; i++) diff |= (got[i] ?? 0) ^ expected[i]!;
    if (diff !== 0) throw fail('the server did not prove it knows this password');
  }
}

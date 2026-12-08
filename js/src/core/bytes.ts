/**
 * Byte plumbing shared by every runtime: a growable little-endian writer and
 * UTF-8 helpers with fast paths for the short ASCII strings a database
 * protocol is mostly made of. Only web-standard APIs are used here.
 */

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8');

/** A growable buffer that frames are built in. */
export class Writer {
  buf: Uint8Array;
  view: DataView;
  length = 0;

  constructor(capacity = 1024) {
    this.buf = new Uint8Array(capacity);
    this.view = new DataView(this.buf.buffer);
  }

  /** Makes room for `n` more bytes. */
  ensure(n: number): void {
    const need = this.length + n;
    if (need <= this.buf.length) return;
    let size = this.buf.length * 2;
    while (size < need) size *= 2;
    const next = new Uint8Array(size);
    next.set(this.buf.subarray(0, this.length));
    this.buf = next;
    this.view = new DataView(next.buffer);
  }

  reset(): void {
    this.length = 0;
  }

  u8(v: number): void {
    this.ensure(1);
    this.buf[this.length++] = v;
  }

  u16(v: number): void {
    this.ensure(2);
    this.view.setUint16(this.length, v, true);
    this.length += 2;
  }

  u32(v: number): void {
    this.ensure(4);
    this.view.setUint32(this.length, v, true);
    this.length += 4;
  }

  patchU32(at: number, v: number): void {
    this.view.setUint32(at, v, true);
  }

  skip(n: number): number {
    this.ensure(n);
    const at = this.length;
    this.length += n;
    return at;
  }

  bytes(b: Uint8Array): void {
    this.ensure(b.length);
    this.buf.set(b, this.length);
    this.length += b.length;
  }

  /** Writes a string's UTF-8 bytes and returns how many were written. */
  utf8(s: string): number {
    const n = s.length;
    // Short strings: a plain loop beats encodeInto's call overhead, and most
    // SQL text and identifiers are ASCII.
    if (n < 48) {
      this.ensure(n * 3);
      const buf = this.buf;
      let at = this.length;
      for (let i = 0; i < n; i++) {
        const c = s.charCodeAt(i);
        if (c >= 0x80) {
          this.length = at;
          return this.utf8Slow(s, i) + i;
        }
        buf[at++] = c;
      }
      this.length = at;
      return n;
    }
    return this.utf8Slow(s, 0);
  }

  private utf8Slow(s: string, from: number): number {
    const rest = from === 0 ? s : s.slice(from);
    this.ensure(rest.length * 3);
    const { written } = encoder.encodeInto(rest, this.buf.subarray(this.length));
    this.length += written;
    return written;
  }

  /** ASCII only (numbers, keywords): no encoding step. */
  ascii(s: string): void {
    const n = s.length;
    this.ensure(n);
    const buf = this.buf;
    let at = this.length;
    for (let i = 0; i < n; i++) buf[at++] = s.charCodeAt(i);
    this.length = at;
  }

  /** A copy of what was written: the caller owns it, the writer is reused. */
  take(): Uint8Array {
    const out = this.buf.slice(0, this.length);
    this.length = 0;
    return out;
  }
}

/** UTF-8 bytes to a string; short ASCII runs skip the decoder. */
export function utf8(buf: Uint8Array, start: number, end: number): string {
  const n = end - start;
  if (n < 24) {
    let s = '';
    for (let i = start; i < end; i++) {
      const c = buf[i]!;
      if (c >= 0x80) return decoder.decode(buf.subarray(start, end));
      s += String.fromCharCode(c);
    }
    return s;
  }
  return decoder.decode(buf.subarray(start, end));
}

export function encodeUtf8(s: string): Uint8Array {
  return encoder.encode(s);
}

export function concat(parts: readonly Uint8Array[], total?: number): Uint8Array {
  if (parts.length === 1) return parts[0]!;
  let size = total ?? 0;
  if (total === undefined) for (const p of parts) size += p.length;
  const out = new Uint8Array(size);
  let at = 0;
  for (const p of parts) {
    out.set(p, at);
    at += p.length;
  }
  return out;
}

const HEX = Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, '0'));

export function hex(buf: Uint8Array, start = 0, end = buf.length): string {
  let s = '';
  for (let i = start; i < end; i++) s += HEX[buf[i]!];
  return s;
}

export function fromHex(text: string): Uint8Array {
  if (text.length % 2 !== 0) throw new TypeError('hex text has an odd length');
  const out = new Uint8Array(text.length / 2);
  for (let i = 0; i < out.length; i++) {
    const v = parseInt(text.substr(i * 2, 2), 16);
    if (Number.isNaN(v)) throw new TypeError('not hexadecimal');
    out[i] = v;
  }
  return out;
}

export function base64(bytes: Uint8Array): string {
  let s = '';
  for (let i = 0; i < bytes.length; i++) s += String.fromCharCode(bytes[i]!);
  return btoa(s);
}

export function fromBase64(text: string): Uint8Array {
  const s = atob(text);
  const out = new Uint8Array(s.length);
  for (let i = 0; i < s.length; i++) out[i] = s.charCodeAt(i);
  return out;
}

/**
 * Finds `$n` placeholders in SQL text, skipping string literals, quoted
 * identifiers, comments and dollar-quoted bodies. Positions are UTF-8 byte
 * offsets, which is what the `\x01EXEC;` form's spans count.
 */
import { encodeUtf8 } from './bytes.js';
import { BARE, markPlaces } from './places.js';

export interface Span {
  start: number;
  end: number;
  /** Zero-based parameter index. */
  param: number;
  /** Whether a value here keeps its type (`places.ts`). */
  keeps: number;
}

export interface ScannedSql {
  utf8: Uint8Array;
  spans: Span[];
  /** Highest placeholder number seen. */
  paramCount: number;
  /** Byte offset of a second statement after a `;`, or -1. */
  secondStatementAt: number;
}

const cache = new Map<string, ScannedSql>();
const CACHE_LIMIT = 2048;

export function scanSql(sql: string): ScannedSql {
  let hit = cache.get(sql);
  if (hit) return hit;
  hit = scan(sql);
  if (cache.size >= CACHE_LIMIT) cache.delete(cache.keys().next().value!);
  cache.set(sql, hit);
  return hit;
}

function scan(sql: string): ScannedSql {
  const b = encodeUtf8(sql);
  const spans: Span[] = [];
  let paramCount = 0;
  let second = -1;
  let sawSemicolon = -1;
  // Strings, quoted names and comments, and the byte each is blanked with.
  const skipped: [from: number, to: number, fill: number][] = [];
  const n = b.length;
  let i = 0;
  while (i < n) {
    const c = b[i]!;
    const from = i;
    if (sawSemicolon >= 0 && second < 0 && c !== 0x20 && c !== 0x0a && c !== 0x0d && c !== 0x09 && c !== 0x3b) {
      // A comment after the last statement is not a second statement.
      if (!(c === 0x2d && b[i + 1] === 0x2d) && !(c === 0x2f && b[i + 1] === 0x2a)) second = i;
    }
    switch (c) {
      case 0x27: // '
      {
        // E'…' strings take backslash escapes.
        const escaped = i > 0 && (b[i - 1] === 0x45 || b[i - 1] === 0x65) && (i < 2 || !isIdent(b[i - 2]!));
        i++;
        while (i < n) {
          if (escaped && b[i] === 0x5c) i += 2;
          else if (b[i] === 0x27) {
            if (b[i + 1] === 0x27) i += 2;
            else break;
          } else i++;
        }
        i++;
        break;
      }
      case 0x22: // "
        i++;
        while (i < n) {
          if (b[i] === 0x22) {
            if (b[i + 1] === 0x22) i += 2;
            else break;
          } else i++;
        }
        i++;
        break;
      case 0x2d: // --
        if (b[i + 1] === 0x2d) {
          while (i < n && b[i] !== 0x0a && b[i] !== 0x0d) i++;
        } else i++;
        break;
      case 0x2f: // /* */, nested as PostgreSQL nests them
        if (b[i + 1] === 0x2a) {
          let depth = 1;
          i += 2;
          while (i < n && depth > 0) {
            if (b[i] === 0x2f && b[i + 1] === 0x2a) {
              depth++;
              i += 2;
            } else if (b[i] === 0x2a && b[i + 1] === 0x2f) {
              depth--;
              i += 2;
            } else i++;
          }
        } else i++;
        break;
      case 0x3b: // ;
        if (sawSemicolon < 0) sawSemicolon = i;
        i++;
        break;
      case 0x24: { // $
        if (i > 0 && isIdent(b[i - 1]!)) {
          i++;
          break;
        }
        let j = i + 1;
        if (b[j]! >= 0x30 && b[j]! <= 0x39) {
          let v = 0;
          while (j < n && b[j]! >= 0x30 && b[j]! <= 0x39) v = v * 10 + (b[j++]! - 0x30);
          if (v >= 1) {
            spans.push({ start: i, end: j, param: v - 1, keeps: BARE });
            if (v > paramCount) paramCount = v;
          }
          i = j;
          break;
        }
        // $tag$ … $tag$
        while (j < n && isIdent(b[j]!)) j++;
        if (b[j] === 0x24) {
          const tag = b.subarray(i, j + 1);
          let k = j + 1;
          search: while (k < n) {
            if (b[k] === 0x24) {
              for (let t = 0; t < tag.length; t++) if (b[k + t] !== tag[t]) {
                k++;
                continue search;
              }
              k += tag.length;
              break;
            }
            k++;
          }
          i = k;
          skipped.push([from, i, 0x27]);
        } else i++;
        break;
      }
      default:
        i++;
    }
    if (c !== 0x24 && i > from + 1) skipped.push([from, i, c === 0x27 || c === 0x22 ? c : 0x20]);
  }
  if (spans.length > 0) {
    const masked = b.slice();
    for (const [from, to, fill] of skipped) masked.fill(fill, from, to);
    markPlaces(byteText(b), byteText(masked), spans);
  }
  return { utf8: b, spans, paramCount, secondStatementAt: second };
}

/** A character per byte, so that an index is a byte offset. */
function byteText(b: Uint8Array): string {
  let s = '';
  for (let i = 0; i < b.length; i += 4096) s += String.fromCharCode(...b.subarray(i, i + 4096));
  return s;
}

function isIdent(c: number): boolean {
  return (c >= 0x30 && c <= 0x39) || (c >= 0x41 && c <= 0x5a) || (c >= 0x61 && c <= 0x7a) || c === 0x5f || c >= 0x80;
}

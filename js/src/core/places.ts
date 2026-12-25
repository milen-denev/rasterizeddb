/**
 * Which placeholders keep a value's type. A value is written as a literal,
 * and `5::bigint * 100000` is not `5 * 100000`: beside a column the bare
 * literal is what a key lookup and a learned plan know, and in arithmetic
 * nothing else says the type. The Rust client's rule (`places` in
 * rasterizeddb_client/src/params.rs).
 */
import type { Span } from './sqlscan.js';

/** A column, an `IN` list or an `INSERT`'s row reads the value and says its type. */
export const BARE = 0;
/** Alone in a call or a `CASE` branch. */
export const IN_CALL = 1;
/** In arithmetic, or alone as a select item. */
export const TYPED = 2;

/** What an open parenthesis, bracket or `CASE` makes of the values in it. */
interface Around {
  /** What a value alone in it keeps. */
  alone: number;
  /** What a value alone in a call or a `CASE` in it keeps. */
  inCall: number;
  /** In a `LIMIT` or an `OFFSET`, which take plain constants. */
  count: boolean;
  isCase: boolean;
  /** How many placeholders came before it. */
  first: number;
}

/** What the text just read is to what follows it; `lead` is `SELECT`, `THEN` and the like, `name` a `.` or a `::`. */
type Before = 'start' | 'open' | 'comma' | 'lead' | 'arithmetic' | 'operator' | 'name' | 'word' | 'value';

const TOKEN = /[A-Za-z_\x80-\xff][\w$\x80-\xff]*|\$\d+|\d[\w.$]*|'+|"+|::|[=<>!~+\-*/%^|&#@?]+|\S/g;
/** An arithmetic operator, and a sign written against it. */
const ARITHMETIC = /^[+\-*/%^][+-]*$/;
const OPERATOR = /^[=<>!~+\-*/%^|&#@?]/;
/** A word that reads the value before it as its own type. */
const READS = /^(?:is|in|between|not|like|ilike|and|or|preceding|following)$/i;
/** A parenthesis after one of these is no call's. */
const NO_CALL = new Set(
  'IN ANY SOME AS OVER FILTER FROM JOIN LATERAL EXISTS USING INTO BETWEEN LIKE ILIKE AND OR NOT IS WHERE BY HAVING SET ON WHEN CASE LIMIT OFFSET CAST'.split(' '),
);
/** These take a plain constant. */
const COUNTS = new Set(['LAG', 'LEAD', 'NTILE', 'NTH_VALUE', 'PERCENTILE_CONT', 'PERCENTILE_DISC']);
/**
 * `SET n = n + `: what is added to the column an assignment writes is of the
 * column's type whatever the number's, and the write path knows the bare form.
 */
const TO_ITS_COLUMN = /(?:\bset|,)\s*"?([^\s"=,]+)"?\s*=\s*"?\1"?\s*[-+*]\s*$/i;

/**
 * Sets `keeps` on each span. `text` is the statement with a character per
 * byte, and `masked` the same with its strings, quoted names and comments
 * blanked (`'`, `"` and spaces).
 */
export function markPlaces(text: string, masked: string, spans: Span[]): void {
  const tokens = [...masked.matchAll(TOKEN)];
  const token = (k: number) => tokens[k]?.[0] ?? '';
  const outside = (first: number): Around => ({ alone: BARE, inCall: IN_CALL, count: false, isCase: false, first });
  let around = [outside(0)];
  let before: Before = 'start';
  // The last word, upper case, and whether it is an operand of arithmetic (`9 * abs($1)`).
  let word = '';
  let operand = false;
  let n = 0;
  // `coalesce($1, 0) * 9`: what stands alone in the call is in arithmetic.
  const closed = (first: number, k: number) => {
    if (!ARITHMETIC.test(token(k + 1))) return;
    for (const s of spans.slice(first, n)) if (s.keeps === IN_CALL) s.keeps = TYPED;
  };

  for (let k = 0; k < tokens.length; k++) {
    const t = token(k);
    const top = around[around.length - 1]!;
    const clause = (alone: number, inCall: number, count = false) => Object.assign(top, { alone, inCall, count });
    const span = spans[n];
    if (span && tokens[k]!.index === span.start) {
      n++;
      const next = token(k + 1);
      let past = k + 1;
      // `($1) / 2`
      if (before === 'open') while (token(past) === ')') past++;
      if (top.count || next === '::') span.keeps = BARE;
      else if (before === 'arithmetic' || ARITHMETIC.test(token(past))) {
        const last = /^(?:|,|;|where|from|returning)$/i.test(next);
        span.keeps = last && TO_ITS_COLUMN.test(text.slice(Math.max(0, span.start - 300), span.start)) ? BARE : TYPED;
      } else if (before === 'open' || before === 'comma' || before === 'lead') {
        span.keeps = OPERATOR.test(next) || next === '[' || READS.test(next) ? BARE : top.alone;
      }
      before = 'value';
    } else if (t === '(' || t === '[') {
      let alone = top.alone;
      let inCall = top.inCall;
      if (before === 'arithmetic') alone = inCall = TYPED;
      else if (before === 'operator') alone = BARE;
      else if (t === '[' && before === 'word' && word === 'ARRAY') alone = Math.min(alone, IN_CALL);
      else if (t === '[' && (before === 'word' || before === 'value')) alone = inCall = BARE; // a subscript
      else if (before === 'word') {
        if (COUNTS.has(word)) alone = inCall = BARE;
        else if (NO_CALL.has(word)) alone = BARE;
        else alone = inCall = operand ? TYPED : inCall;
      }
      around.push({ alone, inCall, count: top.count, isCase: false, first: n });
      before = 'open';
    } else if (t === ')' || t === ']') {
      while (around.length > 1) {
        const ended = around.pop()!;
        if (ended.isCase) continue;
        closed(ended.first, k);
        break;
      }
      before = 'value';
    } else if (t === ',') before = 'comma';
    else if (t === ';') {
      around = [outside(n)];
      before = 'start';
    } else if (t === '.' || t === '::') before = 'name';
    else if (t[0] === "'" || t[0] === '$' || /^\d/.test(t)) before = 'value';
    else if (t[0] === '"' || (before === 'name' && /^[\w\x80-\xff]/.test(t))) {
      word = '';
      if (before !== 'name') operand = before === 'arithmetic';
      before = 'word';
    } else if (OPERATOR.test(t)) {
      // A sign leaves the value where it was: `= -$1`, `(-$1`.
      const sign = (t === '-' || t === '+') && before !== 'word' && before !== 'value' && before !== 'name';
      if (!sign) before = ARITHMETIC.test(t) ? 'arithmetic' : 'operator';
    } else if (/^[A-Za-z_\x80-\xff]/.test(t)) {
      const came = before;
      const previous = word;
      word = t.toUpperCase();
      operand = came === 'arithmetic';
      before = 'word';
      switch (word) {
        case 'CASE':
          around.push({ alone: BARE, inCall: operand ? TYPED : top.inCall, count: top.count, isCase: true, first: n });
          break;
        case 'END':
          if (!top.isCase) break;
          around.pop();
          closed(top.first, k);
          before = 'value';
          break;
        case 'THEN':
        case 'ELSE':
          if (!top.isCase) break;
          top.alone = top.inCall;
          before = 'lead';
          break;
        case 'WHEN':
          if (top.isCase) top.alone = BARE;
          else clause(BARE, IN_CALL);
          break;
        case 'SELECT':
        case 'RETURNING':
          clause(TYPED, IN_CALL);
          before = 'lead';
          break;
        case 'DISTINCT':
        case 'ALL':
          before = 'lead';
          break;
        case 'WHERE':
        case 'HAVING':
        case 'BY':
        case 'ON':
        case 'SET':
          clause(BARE, IN_CALL);
          break;
        case 'VALUES': {
          if (token(k + 1) !== '(') break;
          // The rows of a query (`FROM (VALUES ($1))`), or an `INSERT`'s.
          const query = came === 'open' || came === 'lead' || (came === 'word' && /^(?:UNION|EXCEPT|INTERSECT)$/.test(previous));
          clause(query ? TYPED : BARE, IN_CALL);
          before = 'lead';
          break;
        }
        case 'FROM':
          if (came === 'lead') break; // IS DISTINCT FROM
          clause(BARE, BARE);
          break;
        case 'JOIN':
        case 'INTO':
        case 'UPDATE':
          clause(BARE, BARE);
          break;
        case 'CALL':
        case 'EXECUTE':
          if (came === 'start') clause(BARE, BARE);
          break;
        case 'LIMIT':
        case 'OFFSET':
          clause(BARE, BARE, true);
          break;
      }
    }
  }
}

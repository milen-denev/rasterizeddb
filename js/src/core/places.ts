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
/** In an `ARRAY[…]` or a `SUM`: a decimal alone keeps its type. */
export const DECIMAL = 1;
/** Alone in a condition's or an assignment's call or `CASE`: as `DECIMAL`, and `TYPED` once arithmetic takes the call. */
export const IN_CALL = 2;
/** In arithmetic, or in a select list. */
export const TYPED = 3;
/** Beside a bit operator, which takes no decimal: a bigint alone keeps its type. */
export const WIDE = 4;

/** What an open parenthesis, bracket or `CASE` makes of the values in it. */
interface Around {
  /** What a value alone in it keeps. */
  alone: number;
  /** What a value alone in a call or a `CASE` in it keeps. */
  inCall: number;
  /** In a `LIMIT` or an `OFFSET`, which take plain constants. */
  count: boolean;
  isCase: boolean;
  /**
   * In a `SUM`: over a bigint it is a `numeric`, which a program that reads
   * the sum of an `integer` column as a bigint does not expect.
   */
  sum: boolean;
  /** In a `ROUND` or a `TRUNC`, whose places are a plain constant. */
  rounds: boolean;
  /** In a condition, where `<<` is a shift only beside a number. */
  condition: boolean;
  /** How many placeholders came before it. */
  first: number;
}

/** What the text just read is to what follows it; `lead` is `SELECT`, `THEN` and the like, `name` a `.` or a `::`. */
type Before = 'start' | 'open' | 'comma' | 'lead' | 'arithmetic' | 'bits' | 'operator' | 'name' | 'word' | 'value';

const TOKEN = /[A-Za-z_\x80-\xff][\w$\x80-\xff]*|\$\d+|\d[\w.$]*|'+|"+|::|[=<>!~+\-*/%^|&#@?]+|\S/g;
/** An arithmetic operator, and a sign written against it. */
const ARITHMETIC = /^[+\-*/%^][+-]*$/;
const SHIFT = /^(?:<<|>>)[+-]*$/;
/** Of these the operands' width is the result's. (`#-` is a JSON operator.) */
const BITS = /^(?:[&|][+-]*|#)$/;
const NOT = /^~[+-]*$/;
const OPERATOR = /^[=<>!~+\-*/%^|&#@?]/;
/** A word that reads the value before it as its own type. */
const READS = /^(?:is|in|between|not|like|ilike|and|or|preceding|following)$/i;
/** After `AS` a word is a name (`n AS offset`), but for these of a query. */
const STARTS = /^(?:select|values)$/i;
/** A parenthesis after one of these is no call's. */
const NO_CALL = new Set(
  'IN ANY SOME AS OVER FILTER FROM JOIN LATERAL EXISTS USING INTO BETWEEN LIKE ILIKE AND OR NOT IS WHERE BY HAVING SET ON WHEN CASE LIMIT OFFSET CAST'.split(' '),
);
/** These take a plain constant. */
const COUNTS = new Set(['LAG', 'LEAD', 'NTILE', 'NTH_VALUE', 'PERCENTILE_CONT', 'PERCENTILE_DISC']);
/**
 * A date or an interval written out beside the value: `'…'::date + `,
 * `interval '1 day' * `. The server computes such a bound once from bare
 * numbers alone, and a date takes no decimal.
 */
const AFTER_A_DATE = /(?:(?:^|[^\w.:$])(?:date|time|timestamp|timestamptz|interval)\s*'+|'\s*::\s*(?:date|time|timestamp|timestamptz|interval))\s*[-+*/][-+*/\s]*$/i;
const BEFORE_A_DATE = /^\s*[*+]\s*(?:(?:date|time|timestamp|timestamptz|interval)\s*'|'+\s*::\s*(?:date|time|timestamp|timestamptz|interval)\b)/i;
/**
 * `SET n = n + `: what is added to the column an assignment writes is of the
 * column's type whatever the number's, and the write path knows the bare form.
 */
const TO_ITS_COLUMN = /(?:\bset|,)\s*"?([^\s"=,]+)"?\s*=\s*"?\1"?\s*[-+*]\s*$/i;

/** Behind these a sign is an operator, not a part of the value. */
const AFTER_A_VALUE: ReadonlySet<Before> = new Set<Before>(['word', 'value', 'name']);

/**
 * Sets `keeps` on each span. `text` is the statement with a character per
 * byte, and `masked` the same with its strings, quoted names and comments
 * blanked (`'`, `"` and spaces).
 */
export function markPlaces(text: string, masked: string, spans: Span[]): void {
  const tokens = [...masked.matchAll(TOKEN)];
  const token = (k: number) => tokens[k]?.[0] ?? '';
  const outside = (first: number): Around => ({ alone: BARE, inCall: IN_CALL, count: false, isCase: false, sum: false, rounds: false, condition: false, first });
  let around = [outside(0)];
  let before: Before = 'start';
  // The last word, upper case, and whether it is an operand of arithmetic (`9 * abs($1)`).
  let word = '';
  let operand = false;
  let n = 0;
  // `coalesce($1, 0) * 9`: what stands alone in the call is in arithmetic.
  const closed = (first: number, k: number) => {
    const next = token(k + 1);
    if (!ARITHMETIC.test(next) && !SHIFT.test(next) && !BITS.test(next)) return;
    for (const s of spans.slice(first, n)) if (s.keeps === IN_CALL) s.keeps = TYPED;
  };

  for (let k = 0; k < tokens.length; k++) {
    const t = token(k);
    const top = around[around.length - 1]!;
    const clause = (alone: number, inCall: number, count = false) =>
      Object.assign(top, { alone, inCall, count, sum: false, rounds: false, condition: false });
    const span = spans[n];
    if (span && tokens[k]!.index === span.start) {
      n++;
      const next = token(k + 1);
      let past = k + 1;
      // `($1) / 2`
      if (before === 'open') while (token(past) === ')') past++;
      const after = token(past);
      const arithmetic = ARITHMETIC.test(after);
      const shifted = SHIFT.test(after) && (!top.condition || /^[\d$]/.test(token(past + 1)));
      const dated =
        before === 'arithmetic'
          ? !arithmetic && AFTER_A_DATE.test(masked.slice(Math.max(0, span.start - 300), span.start))
          : BEFORE_A_DATE.test(masked.slice(span.end, span.end + 300));
      if (top.count || next === '::' || dated) span.keeps = BARE;
      else if (before === 'arithmetic' || arithmetic) {
        const last = /^(?:|,|;|where|from|returning)$/i.test(next);
        span.keeps = last && TO_ITS_COLUMN.test(text.slice(Math.max(0, span.start - 300), span.start)) ? BARE : TYPED;
      } else if (shifted) span.keeps = WIDE;
      else if (before === 'bits' || BITS.test(after)) span.keeps = top.sum ? BARE : WIDE;
      else if (before === 'open' || before === 'comma' || before === 'lead') {
        span.keeps = OPERATOR.test(next) || next === '[' || READS.test(next) ? BARE : top.alone;
      }
      if (top.sum && !shifted && (span.keeps === IN_CALL || span.keeps === TYPED)) span.keeps = DECIMAL;
      before = 'value';
    } else if (t === '(' || t === '[') {
      let alone = top.alone;
      let inCall = top.inCall;
      const called = before === 'word' && t === '(' ? word : '';
      if (before === 'arithmetic') alone = inCall = TYPED;
      else if (before === 'bits') alone = top.sum ? BARE : WIDE;
      else if (before === 'operator') alone = BARE;
      else if (t === '[' && before === 'word' && word === 'ARRAY') alone = Math.min(alone, DECIMAL);
      else if (t === '[' && (before === 'word' || before === 'value')) alone = inCall = BARE; // a subscript
      else if (before === 'word') {
        if (COUNTS.has(word)) alone = inCall = BARE;
        else if (NO_CALL.has(word)) alone = BARE;
        else alone = inCall = operand ? TYPED : inCall;
      }
      around.push({
        alone,
        inCall,
        count: top.count,
        isCase: false,
        sum: top.sum || called === 'SUM',
        rounds: called === 'ROUND' || called === 'TRUNC',
        condition: false,
        first: n,
      });
      before = 'open';
    } else if (t === ')' || t === ']') {
      while (around.length > 1) {
        const ended = around.pop()!;
        if (ended.isCase) continue;
        closed(ended.first, k);
        break;
      }
      before = 'value';
    } else if (t === ',') {
      if (top.rounds) top.count = true;
      before = 'comma';
    } else if (t === ';') {
      around = [outside(n)];
      before = 'start';
    } else if (t === '.' || t === '::') before = 'name';
    else if (t[0] === "'" || t[0] === '$' || /^\d/.test(t)) before = 'value';
    else if (t[0] === '"' || ((before === 'name' || (before === 'word' && word === 'AS' && !STARTS.test(t))) && /^[\w\x80-\xff]/.test(t))) {
      word = '';
      if (before !== 'name') operand = before === 'arithmetic';
      before = 'word';
    } else if (OPERATOR.test(t)) {
      // A sign leaves the value where it was: `= -$1`, `(-$1`.
      const prefix: boolean = !AFTER_A_VALUE.has(before);
      const sign = prefix && (t === '-' || t === '+');
      if (!sign) before = ARITHMETIC.test(t) ? 'arithmetic' : BITS.test(t) || (prefix && NOT.test(t)) ? 'bits' : 'operator';
    } else if (/^[A-Za-z_\x80-\xff]/.test(t)) {
      const came = before;
      const previous = word;
      word = t.toUpperCase();
      operand = came === 'arithmetic';
      before = 'word';
      switch (word) {
        case 'CASE':
          around.push({ alone: BARE, inCall: operand ? TYPED : top.inCall, count: top.count, isCase: true, sum: top.sum, rounds: false, condition: false, first: n });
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
          else clause(BARE, IN_CALL).condition = true;
          break;
        case 'SELECT':
        case 'RETURNING':
          clause(TYPED, TYPED);
          before = 'lead';
          break;
        case 'DISTINCT':
        case 'ALL':
          before = 'lead';
          break;
        // Matched with the select list by their text: a call has one there.
        case 'HAVING':
        case 'BY':
          clause(BARE, TYPED);
          break;
        case 'WHERE':
        case 'ON':
          clause(BARE, IN_CALL).condition = true;
          break;
        case 'SET':
          clause(BARE, IN_CALL);
          break;
        case 'VALUES': {
          if (token(k + 1) !== '(') break;
          // The rows of a query (`FROM (VALUES ($1))`), or an `INSERT`'s.
          const query = came === 'open' || came === 'lead' || (came === 'word' && /^(?:UNION|EXCEPT|INTERSECT)$/.test(previous));
          clause(query ? TYPED : BARE, query ? TYPED : IN_CALL);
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

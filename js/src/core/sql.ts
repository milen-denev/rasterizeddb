/**
 * Composable SQL fragments for tagged templates: values become placeholders,
 * never text. Mirrors `Prisma.sql`, `Prisma.join`, `Prisma.raw`, `Prisma.empty`.
 */
import type { Statement } from './protocol.js';

export class Sql {
  readonly strings: readonly string[];
  readonly values: readonly unknown[];

  constructor(strings: readonly string[], values: readonly unknown[]) {
    if (strings.length !== values.length + 1) throw new TypeError('a SQL fragment has one more string than values');
    // Nested fragments are flattened in, so a fragment is always strings and plain values.
    const s: string[] = [strings[0]!];
    const v: unknown[] = [];
    for (let i = 0; i < values.length; i++) {
      const value = values[i];
      if (value instanceof Sql) {
        s[s.length - 1] += value.strings[0]!;
        for (let j = 0; j < value.values.length; j++) {
          v.push(value.values[j]);
          s.push(value.strings[j + 1]!);
        }
        s[s.length - 1] += strings[i + 1]!;
      } else {
        v.push(value);
        s.push(strings[i + 1]!);
      }
    }
    this.strings = s;
    this.values = v;
  }

  /** The statement with `$1 … $n` placeholders. */
  toStatement(): Statement {
    let text = this.strings[0]!;
    for (let i = 1; i < this.strings.length; i++) text += '$' + i + this.strings[i]!;
    return { sql: text, params: this.values };
  }

  get sql(): string {
    return this.toStatement().sql;
  }
}

/** A SQL fragment from a template: `sql\`SELECT * FROM t WHERE id = ${id}\``. */
export function sql(strings: TemplateStringsArray | readonly string[], ...values: unknown[]): Sql {
  return new Sql(strings, values);
}

/** Text put into SQL as is. Never pass user input. */
export function raw(text: string): Sql {
  return new Sql([text], []);
}

/** Values (or fragments) separated by `separator`: `IN (${join(ids)})`. */
export function join(values: readonly unknown[], separator = ', ', prefix = '', suffix = ''): Sql {
  if (values.length === 0) throw new TypeError('join() needs at least one value');
  return new Sql([prefix, ...Array(values.length - 1).fill(separator), suffix], values);
}

export const empty = raw('');

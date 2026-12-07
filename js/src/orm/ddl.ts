/**
 * The CREATE statements for a schema: tables (in dependency order), their
 * keys, foreign keys and indexes, each made only if it is missing.
 */
import { quoteIdent as q } from '../core/literals.js';
import type { AnySchema, Model } from './schema.js';

function order(schema: AnySchema): string[] {
  // A table is created after the tables its foreign keys point at.
  const deps = new Map<string, Set<string>>();
  for (const [key, m] of Object.entries(schema)) {
    const d = new Set<string>();
    for (const rel of m.relations.values()) if (holdsForeignKey(schema, m, rel) && rel.target !== key) d.add(rel.target);
    deps.set(key, d);
  }
  const out: string[] = [];
  const state = new Map<string, number>();
  const visit = (k: string) => {
    if (state.get(k) === 2) return;
    if (state.get(k) === 1) return; // a cycle: its foreign key is left to the database to check later
    state.set(k, 1);
    for (const d of deps.get(k) ?? []) visit(d);
    state.set(k, 2);
    out.push(k);
  };
  for (const k of deps.keys()) visit(k);
  return out;
}

function holdsForeignKey(schema: AnySchema, m: Model, rel: { kind: string; target: string; fields: string[]; references: string[] }): boolean {
  if (rel.kind !== 'one') return false;
  const target = schema[rel.target];
  if (!target) return false;
  const same = (a: string[], b: string[]) => a.length === b.length && a.every((x) => b.includes(x));
  const referencesUnique = target.uniques.some((u) => same(u, rel.references));
  return referencesUnique && !(same(m.primaryKey, rel.fields) && !same(target.primaryKey, rel.references));
}

export function pushStatements(schema: AnySchema): string[] {
  const statements: string[] = [];
  const indexes: string[] = [];
  for (const key of order(schema)) {
    const m = schema[key]!;
    const lines: string[] = [];
    for (const f of m.fields.values()) {
      const c = f.config;
      let type = c.sqlType;
      if (c.autoincrement) type = c.kind === 'bigint' ? 'BIGSERIAL' : c.kind === 'smallint' ? 'SMALLSERIAL' : 'SERIAL';
      let line = `${q(f.dbName)} ${type}`;
      if (!c.nullable && !c.autoincrement) line += ' NOT NULL';
      if (c.defaultSql !== undefined && !c.autoincrement) line += ` DEFAULT ${c.defaultSql}`;
      lines.push(line);
    }
    const db = (names: readonly string[], model = m) => names.map((n) => q(model.field(n).dbName)).join(', ');
    if (m.primaryKey.length) lines.push(`PRIMARY KEY (${db(m.primaryKey)})`);
    for (const f of m.fields.values()) if (f.config.unique) lines.push(`UNIQUE (${q(f.dbName)})`);
    for (const u of m.options.unique ?? []) lines.push(`UNIQUE (${db(u)})`);
    for (const rel of m.relations.values()) {
      if (!holdsForeignKey(schema, m, rel)) continue;
      const target = schema[rel.target]!;
      let fk = `FOREIGN KEY (${db(rel.fields)}) REFERENCES ${q(target.table)} (${db(rel.references, target)})`;
      if (rel.onDelete) fk += ` ON DELETE ${rel.onDelete.replace(/([a-z])([A-Z])/g, '$1 $2').toUpperCase()}`;
      lines.push(fk);
    }
    statements.push(`CREATE TABLE IF NOT EXISTS ${q(m.table)} (\n  ${lines.join(',\n  ')}\n)`);
    for (const ix of m.options.indexes ?? []) {
      const name = `${m.table}_${ix.join('_')}_idx`;
      indexes.push(`CREATE INDEX IF NOT EXISTS ${q(name)} ON ${q(m.table)} (${db(ix)})`);
    }
  }
  return [...statements, ...indexes];
}

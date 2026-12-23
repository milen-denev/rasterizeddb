//! What a joined write (`UPDATE … FROM`, `DELETE … USING`) reads beside its
//! target, and whose column a name without a table is.
//!
//! The write is made of a join and of statements on the target alone
//! (`executor::update_from_join`). A bare name read by the second kind is
//! the target's, whatever the statement meant: `UPDATE t SET v = w FROM s
//! WHERE t.id = tid` had no `tid` to recheck, and `SET v = v + 1` beside a
//! source with a `v` of its own, which PostgreSQL calls ambiguous, was the
//! target's. So each bare name of a source's column is written with the
//! source's name before either is made ([`Names`]).

use crate::core::database::Database;
use crate::core::rql::lock_set::{column_key, is_kw, past_parens, relation_span_at, skip_alias, tokens_spanned, Tok};

/// One relation of a `FROM` or `USING` list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SourceRelation {
    /// The table it reads, without quotes or schema; `None` for a query in
    /// brackets or a function.
    pub table: Option<String>,
    /// The name its columns are qualified by, without quotes.
    pub label: String,
    /// `label` as the statement writes it.
    pub written: String,
    /// Every qualifier that names it (`sql_scan::relation_qualifiers`).
    pub qualifiers: Vec<String>,
    /// Its alias names its columns too (`t AS x (a, b)`): they are not known
    /// by the table's names.
    pub renamed: bool,
}

/// Each relation of the list `clause`, those of its `JOIN`s among them, in
/// the order written.
pub(crate) fn source_relations(clause: &str) -> Vec<SourceRelation> {
    let (toks, spans) = tokens_spanned(clause);
    let mut out = Vec::new();
    // Whether a relation is what comes next: at the start, and after a comma
    // or a JOIN. Not inside a join's `ON (…)` or `USING (…)`.
    let mut expected = true;
    let mut i = 0;
    while i < toks.len() {
        if !expected {
            match &toks[i] {
                Tok::Punct('(') => {
                    i = past_parens(&toks, i).max(i + 1);
                    continue;
                }
                Tok::Punct(',') => expected = true,
                t if is_kw(t, "JOIN") => expected = true,
                _ => {}
            }
            i += 1;
            continue;
        }
        // Its table, its name's tokens, and the token after it.
        let (table, name, next) = if toks[i] == Tok::Punct('(') {
            if !["SELECT", "WITH", "VALUES"].iter().any(|k| toks.get(i + 1).is_some_and(|t| is_kw(t, k))) {
                // A join in brackets: its relations follow.
                i += 1;
                continue;
            }
            (None, None, past_parens(&toks, i))
        } else if let Some((name, start, next)) = relation_span_at(&toks, i) {
            if toks.get(next) == Some(&Tok::Punct('(')) {
                (None, Some(start..next), past_parens(&toks, next))
            } else {
                (Some(name), Some(start..next), next)
            }
        } else {
            i += 1;
            continue;
        };
        let after = skip_alias(&toks, next);
        let alias_at = if toks.get(next).is_some_and(|t| is_kw(t, "AS")) { next + 1 } else { next };
        let alias = (after > alias_at).then_some(alias_at);
        // The word its columns are qualified by.
        let label_at = alias.or_else(|| name.as_ref().map(|n| n.end - 1));
        let (label, written) = match label_at.map(|at| (&toks[at], &clause[spans[at].clone()])) {
            Some((Tok::Word { text, quoted }, written)) => (column_key(text, *quoted), written.to_string()),
            _ => (String::new(), String::new()),
        };
        let qualifiers = match (&name, alias) {
            (Some(name), None) => {
                let whole = &clause[spans[name.start].start..spans[name.end - 1].end];
                crate::core::sql_scan::relation_qualifiers(whole, None)
            }
            // An alias alone; its quotes hold a qualifier to its spelling.
            _ => vec![written.clone()],
        };
        out.push(SourceRelation { table, label, written, qualifiers, renamed: after > alias_at + 1 });
        i = after.max(i + 1);
        expected = false;
    }
    out
}

/// The columns of `table` a statement can name, in their order.
pub(crate) fn columns_of(table: &str, database: &Database) -> Option<Vec<String>> {
    let view = database.schema_view(table)?;
    let mut fields: Vec<(u64, String)> = view
        .schema()
        .fields
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .map(|f| (f.write_order, f.name.clone()))
        .collect();
    fields.sort();
    Some(fields.into_iter().map(|(_, name)| name).collect())
}

/// Every bare name that means something of `query`'s own when it is read in
/// it: the columns of the relations it reads, at any depth, and those
/// relations' names and aliases. `None` when it reads something whose columns
/// are not known here: a query in brackets, a function, a CTE.
pub(crate) fn own_names(query: &str, database: &Database) -> Option<Vec<String>> {
    let toks = tokens_spanned(query).0;
    let opens_query = |i: usize| {
        toks.get(i) == Some(&Tok::Punct('('))
            && ["SELECT", "WITH", "VALUES"].iter().any(|k| toks.get(i + 1).is_some_and(|t| is_kw(t, k)))
    };
    let derived = (0..toks.len()).any(|i| {
        is_kw(&toks[i], "WITH")
            || ((is_kw(&toks[i], "FROM") || is_kw(&toks[i], "JOIN") || is_kw(&toks[i], "LATERAL") || toks[i] == Tok::Punct(','))
                && opens_query(i + 1))
    });
    if derived || !crate::core::rql::lock_set::function_references(query).is_empty() {
        return None;
    }
    let mut out = Vec::new();
    for relation in crate::core::rql::lock_set::relation_references(query) {
        out.extend(columns_of(&relation.name, database)?);
        out.push(relation.name.clone());
        if relation.aliased {
            let after = tokens_spanned(&query[relation.span.end..]).0;
            let at = usize::from(after.first().is_some_and(|t| is_kw(t, "AS")));
            if let Some(Tok::Word { text, quoted }) = after.get(at) {
                out.push(column_key(text, *quoted));
            }
        }
    }
    Some(out)
}

/// Words that are no column's name unless quoted.
const NO_NAME: &[&str] = &[
    "NULL", "TRUE", "FALSE", "DEFAULT", "CASE", "WHEN", "THEN", "ELSE", "END", "AND", "OR", "NOT", "IN", "IS",
    "LIKE", "ILIKE", "SIMILAR", "BETWEEN", "DISTINCT", "FROM", "ALL", "ANY", "SOME", "AS", "ARRAY", "ROW", "CAST",
    "COLLATE", "EXISTS", "SELECT", "USER", "CURRENT_USER", "SESSION_USER", "CURRENT_DATE", "CURRENT_TIME",
    "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP",
];

/// Words a value may follow. After any other word a name is an alias, a
/// type's or a keyword's second half.
const BEFORE_A_VALUE: &[&str] = &[
    "AND", "OR", "NOT", "WHEN", "THEN", "ELSE", "CASE", "BETWEEN", "SYMMETRIC", "ASYMMETRIC", "IN", "LIKE", "ILIKE",
    "ESCAPE", "TO", "ZONE", "FROM", "FOR", "BY", "DISTINCT", "ALL", "ANY", "SOME", "BOTH", "LEADING", "TRAILING",
    "VARIADIC", "RETURNING", "PLACING", "ISNULL", "NOTNULL",
];

/// Whether the word at `toks[i]` stands where a column's name does.
fn is_a_column(toks: &[Tok<'_>], spans: &[std::ops::Range<usize>], i: usize) -> bool {
    let Tok::Word { text, quoted } = &toks[i] else { return false };
    if !quoted && NO_NAME.iter().any(|w| text.eq_ignore_ascii_case(w)) {
        return false;
    }
    let before = i.checked_sub(1).map(|p| &toks[p]);
    let follows_a_value = match before {
        None => false,
        // `s.w`, `x::date`, `f(x) alias`, `a[1] alias`, `'1' day`.
        Some(Tok::Punct(c)) => matches!(c, '.' | ':' | ')' | ']'),
        Some(Tok::Other) => true,
        Some(Tok::Word { quoted: true, .. }) => true,
        Some(word) => !BEFORE_A_VALUE.iter().any(|w| is_kw(word, w)),
    };
    if follows_a_value {
        return false;
    }
    match toks.get(i + 1) {
        // A qualifier; a function.
        Some(Tok::Punct('.' | '(')) => false,
        // `date '2026-01-01'`.
        Some(Tok::Other) => *quoted,
        // `f(name => 1)`.
        Some(Tok::Punct('=')) => {
            !(toks.get(i + 2) == Some(&Tok::Punct('>')) && spans[i + 2].start == spans[i + 1].start + 1)
        }
        // `extract(year FROM ts)`, `ARRAY[…]` (above).
        Some(next) if is_kw(next, "FROM") => {
            *quoted || !(i >= 2 && toks[i - 1] == Tok::Punct('(') && is_kw(&toks[i - 2], "EXTRACT"))
        }
        _ => true,
    }
}

/// The names a joined write knows its columns by.
pub(crate) struct Names {
    target: Vec<String>,
    target_qualifiers: Vec<String>,
    /// Each source with its columns, `None` where they are not known here.
    sources: Vec<(SourceRelation, Option<Vec<String>>)>,
    /// The sources are joined by `USING` or `NATURAL`: a column of both is
    /// one of the join's.
    merged: bool,
}

impl Names {
    pub(crate) fn of(table: &str, target_alias: &str, source_clause: &str, database: &Database) -> Self {
        let sources: Vec<(SourceRelation, Option<Vec<String>>)> = source_relations(source_clause)
            .into_iter()
            .map(|s| {
                let columns = s.table.as_deref().filter(|_| !s.renamed).and_then(|t| columns_of(t, database));
                (s, columns)
            })
            .collect();
        let merged = tokens_spanned(source_clause).0.iter().any(|t| is_kw(t, "USING") || is_kw(t, "NATURAL"));
        Names {
            target: columns_of(table, database).unwrap_or_default(),
            target_qualifiers: crate::core::sql_scan::relation_qualifiers(
                table,
                (target_alias != table).then_some(target_alias),
            ),
            sources,
            merged,
        }
    }

    /// Whether the source is one the engine made for a correlated subquery
    /// (`rql::correlated`): no name in the statement means it.
    fn made_here(&self) -> bool {
        self.sources.iter().any(|(s, _)| s.label == "__cu" || s.label == "__cw")
    }

    /// `text`, a condition or a value of the write, with each bare name that
    /// is a source's column qualified. A name both the target and a source
    /// have, or two sources, is ambiguous, as in PostgreSQL (42702). What a
    /// subquery in it says is left alone, and so is all of it when some
    /// source's columns are not known.
    pub(crate) fn qualified(&self, text: &str) -> Result<String, String> {
        if self.made_here() || self.merged || self.sources.iter().any(|(_, columns)| columns.is_none()) {
            return Ok(text.to_string());
        }
        let (toks, spans) = tokens_spanned(text);
        let mut out = String::with_capacity(text.len() + 16);
        let mut from = 0usize;
        let mut i = 0usize;
        while i < toks.len() {
            if toks[i] == Tok::Punct('(')
                && ["SELECT", "WITH", "VALUES"].iter().any(|k| toks.get(i + 1).is_some_and(|t| is_kw(t, k)))
            {
                i = past_parens(&toks, i).max(i + 1);
                continue;
            }
            if let Tok::Word { text: word, quoted } = &toks[i]
                && is_a_column(&toks, &spans, i)
            {
                let name = column_key(word, *quoted);
                let mut holders =
                    self.sources.iter().filter(|(_, columns)| columns.as_ref().is_some_and(|c| c.contains(&name)));
                if let Some((holder, _)) = holders.next() {
                    if holders.next().is_some() || self.target.contains(&name) {
                        return Err(format!("column reference \"{name}\" is ambiguous"));
                    }
                    out.push_str(&text[from..spans[i].start]);
                    out.push_str(&holder.written);
                    out.push('.');
                    from = spans[i].start;
                }
            }
            i += 1;
        }
        out.push_str(&text[from..]);
        Ok(out)
    }

    /// A `RETURNING` list with its bare names qualified and its stars written
    /// out: `*` is the target's columns and then each source's, `s.*` that
    /// relation's. Of a source whose columns are not known, `s.*` stays, and
    /// is refused where the list is read: `RETURNING *` gave the target's
    /// columns alone, with no word that some were missing.
    pub(crate) fn returning(&self, list: &str) -> Result<String, String> {
        if self.made_here() {
            return Ok(list.to_string());
        }
        let target = || self.target.iter().map(|c| ident(c)).collect::<Vec<_>>();
        let source = |(relation, columns): &(SourceRelation, Option<Vec<String>>)| -> Vec<String> {
            match columns {
                Some(columns) => columns.iter().map(|c| format!("{}.{}", relation.written, ident(c))).collect(),
                None => vec![format!("{}.*", relation.written)],
            }
        };
        let named = |item: &str, qualifiers: &[String]| {
            let qualifiers: Vec<&str> = qualifiers.iter().map(String::as_str).collect();
            crate::core::sql_scan::is_qualified_star(item, &qualifiers)
        };
        let mut items: Vec<String> = Vec::new();
        for item in crate::core::sql_scan::split_top_level(list, b',') {
            let item = item.trim();
            if item == "*" {
                items.extend(target());
                if self.merged {
                    // The columns joined on come once, and first.
                    items.extend(self.sources.iter().map(|(s, _)| format!("{}.*", s.written)));
                } else {
                    items.extend(self.sources.iter().flat_map(source));
                }
            } else if named(item, &self.target_qualifiers) {
                items.extend(target());
            } else if let Some(one) = self.sources.iter().find(|(s, _)| named(item, &s.qualifiers)) {
                items.extend(source(one));
            } else {
                items.push(self.qualified(item)?);
            }
        }
        Ok(items.join(", "))
    }
}

/// `name` as a statement writes it: quoted where it has to be.
fn ident(name: &str) -> String {
    let plain = name.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if plain { name.to_string() } else { crate::core::rql::views::quote_ident(name) }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(clause: &str) -> Vec<(Option<String>, String)> {
        source_relations(clause).into_iter().map(|s| (s.table, s.label)).collect()
    }

    fn table(name: &str, label: &str) -> (Option<String>, String) {
        (Some(name.to_string()), label.to_string())
    }

    #[test]
    fn every_relation_of_a_joined_source_is_found() {
        assert_eq!(labels("s"), [table("s", "s")]);
        assert_eq!(labels("public.s AS x, \"T\" y"), [table("s", "x"), table("T", "y")]);
        assert_eq!(labels("s LEFT JOIN nk ON nk.id = s.id"), [table("s", "s"), table("nk", "nk")]);
        assert_eq!(
            labels("s a LEFT OUTER JOIN nk AS b ON (b.id = a.id AND b.k IN (1, 2)) CROSS JOIN z"),
            [table("s", "a"), table("nk", "b"), table("z", "z")]
        );
        assert_eq!(
            labels("(SELECT a, b FROM q, r) x, generate_series(1, 2) g, (s JOIN u USING (id, k)), w"),
            [
                (None, "x".to_string()),
                (None, "g".to_string()),
                table("s", "s"),
                table("u", "u"),
                table("w", "w")
            ]
        );
        let renamed: Vec<bool> = source_relations("s x (a, b), t, u AS y").iter().map(|s| s.renamed).collect();
        assert_eq!(renamed, [true, false, false]);
    }

    fn names() -> Names {
        let source = |clause: &str, columns: &[&str]| {
            (source_relations(clause).remove(0), Some(columns.iter().map(|c| c.to_string()).collect::<Vec<_>>()))
        };
        Names {
            target: ["id", "v", "n"].map(String::from).to_vec(),
            target_qualifiers: vec!["t".to_string()],
            sources: vec![source("s", &["sid", "tid", "w", "day", "Big"]), source("amb z", &["k", "v"])],
            merged: false,
        }
    }

    #[test]
    fn a_bare_source_column_is_written_with_its_table() {
        let names = names();
        for (text, expected) in [
            ("t.id = tid AND w > 10", "t.id = s.tid AND s.w > 10"),
            ("n + w * (k - 1)", "n + s.w * (z.k - 1)"),
            ("\"Big\" = 'w' || n", "s.\"Big\" = 'w' || n"),
            // Not a column where it stands.
            ("n::day", "n::day"),
            ("CAST(n AS day)", "CAST(n AS day)"),
            ("now() - interval '1' day", "now() - interval '1' day"),
            ("extract(day FROM n)", "extract(day FROM n)"),
            ("w(n) + s.w", "w(n) + s.w"),
            ("f(w => 1)", "f(w => 1)"),
            ("f(w >= 1)", "f(s.w >= 1)"),
            // A subquery's names are its own.
            ("id IN (SELECT w FROM q) AND w = 1", "id IN (SELECT w FROM q) AND s.w = 1"),
            ("n IS DISTINCT FROM w", "n IS DISTINCT FROM s.w"),
            ("CASE WHEN w = 1 THEN w ELSE k END", "CASE WHEN s.w = 1 THEN s.w ELSE z.k END"),
        ] {
            assert_eq!(names.qualified(text).as_deref(), Ok(expected), "{text}");
        }
    }

    #[test]
    fn a_name_two_relations_have_is_ambiguous() {
        let refused = Err("column reference \"v\" is ambiguous".to_string());
        assert_eq!(names().qualified("v + 1"), refused);
        assert_eq!(names().qualified("t.v + z.v"), Ok("t.v + z.v".to_string()));
        assert_eq!(names().returning("v"), refused);
    }

    #[test]
    fn a_returned_star_is_every_relations_columns() {
        let mut names = names();
        let all = "id, v, n, s.sid, s.tid, s.w, s.day, s.\"Big\", z.k, z.v";
        assert_eq!(names.returning("*").as_deref(), Ok(all));
        assert_eq!(names.returning("t.*, z.*, w AS id").as_deref(), Ok("id, v, n, z.k, z.v, s.w AS id"));
        names.sources[0].1 = None;
        assert_eq!(names.returning("*").as_deref(), Ok("id, v, n, s.*, z.k, z.v"));
        // The engine's own source is nobody's to return.
        names.sources[1].0.label = "__cu".to_string();
        assert_eq!(names.returning("*").as_deref(), Ok("*"));
    }
}

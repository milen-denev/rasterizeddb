//! The rows of a write that a policy or a view with `security_barrier` holds,
//! as a relation of their own.
//!
//! A correlated subquery is worked out as a join beside the table
//! (`rql::correlated`), before the `WHERE` it stands in is asked. PostgreSQL
//! asks what the client wrote of the rows it may see and of no others, so
//! where such a join would come first, the rows a write works on are read out
//! of `(SELECT * FROM t WHERE <held>) AS t`, as the rows of a query are.

use crate::core::database::Database;
use crate::core::rql::lock_set::{Tok, column_key, is_kw, past_parens, tokens_spanned};
use crate::core::rql::views::quote_ident;

/// A check that asks nothing of a row.
pub(crate) const UNHELD: &str = "TRUE";

/// What a row must meet before anything the client wrote is asked of it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HeldRows {
    /// The conditions, the first asked first, each with the name the row goes
    /// by in it.
    pub conditions: Vec<(String, String)>,
    /// The first of them as the statement's `WHERE` begins with it, which the
    /// relation need not be asked again.
    pub written: Option<String>,
}

impl HeldRows {
    /// The rows of `table` as a `FROM` item by the name `qualifier` (as it is
    /// written), and `where_clause` (`WHERE …`, or nothing) as what is left
    /// to ask of them. `plain` says of a column whether comparing it with a
    /// value of the kind given, a string or a number, cannot fail.
    pub fn relation(&self, table: &str, qualifier: &str, where_clause: &str, plain: &dyn Fn(&str, Literal) -> bool) -> (String, String) {
        let rest = self.rest_of(where_clause);
        let mut narrow = Vec::new();
        plain_terms(rest.get("WHERE".len()..).unwrap_or(""), qualifier, plain, &mut narrow);
        let mut item = quote_ident(table);
        for (n, (label, condition)) in self.conditions.iter().enumerate() {
            let label = quote_ident(label);
            // The table's own name needs none beside it.
            let named = if n == 0 && label == item { String::new() } else { format!(" AS {label}") };
            let terms = if n == 0 { narrow.iter().map(|t| format!("{t} AND ")).collect() } else { String::new() };
            item = format!("(SELECT * FROM {item}{named} WHERE {terms}({condition}))");
        }
        (format!("{item} AS {qualifier}"), rest)
    }

    /// `where_clause` without the condition it begins with, where that is the
    /// one these rows are read by. Whole when it is not found: it is then
    /// asked twice.
    fn rest_of(&self, where_clause: &str) -> String {
        let whole = where_clause.trim();
        let stripped = || -> Option<String> {
            let written = self.written.as_deref()?.trim();
            let rest = whole.get("WHERE".len()..)?.trim_start().strip_prefix(written)?.trim();
            if rest.is_empty() {
                return Some(String::new());
            }
            let rest = rest.strip_prefix("AND")?.trim_start();
            // The rest is one group (`policies::rewrite`).
            let toks = tokens_spanned(rest).0;
            (toks.first() == Some(&Tok::Punct('(')) && past_parens(&toks, 0) == toks.len()).then(|| format!("WHERE {rest}"))
        };
        stripped().unwrap_or_else(|| whole.to_string())
    }
}

/// What a column is compared with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Literal {
    Text,
    /// Digits alone.
    Whole,
}

/// The terms of `condition` that compare a column of `qualifier` with a value
/// and cannot fail for any row, by the column's bare name: asked with the
/// rest, they keep the search by a key a search by a key.
fn plain_terms(condition: &str, qualifier: &str, plain: &dyn Fn(&str, Literal) -> bool, out: &mut Vec<String>) {
    let (toks, spans) = tokens_spanned(condition);
    if toks.first() == Some(&Tok::Punct('(')) && past_parens(&toks, 0) == toks.len() && toks.last() == Some(&Tok::Punct(')')) {
        return plain_terms(&condition[spans[0].end..spans[toks.len() - 1].start], qualifier, plain, out);
    }
    let terms = crate::core::rql::lateral::conjuncts(condition);
    if terms.len() > 1 {
        terms.iter().for_each(|term| plain_terms(term, qualifier, plain, out));
        return;
    }
    let word = |i: usize| match toks.get(i) {
        Some(Tok::Word { text, quoted }) => Some(column_key(text, *quoted)),
        _ => None,
    };
    let column_at = match (toks.get(1), word(0)) {
        (Some(Tok::Punct('.')), Some(label)) if qualifier_key(qualifier) == label => 2,
        (Some(Tok::Punct('=' | '<' | '>')), Some(_)) => 0,
        _ => return,
    };
    let Some(column) = word(column_at) else { return };
    let operator = &toks[column_at + 1..toks.len().saturating_sub(1).max(column_at + 1)];
    let compares = matches!(
        operator,
        [Tok::Punct('=' | '<' | '>')] | [Tok::Punct('<' | '>'), Tok::Punct('=')] | [Tok::Punct('<'), Tok::Punct('>')]
    );
    let (Some(Tok::Other), Some(value)) = (toks.last(), spans.last()) else { return };
    let value = condition[value.clone()].trim();
    let kind = match value.as_bytes() {
        [b'\'', ..] => Literal::Text,
        digits if !digits.is_empty() && digits.len() < 19 && digits.iter().all(u8::is_ascii_digit) => Literal::Whole,
        _ => return,
    };
    if compares && plain(&column, kind) {
        let between = condition[spans[column_at].end..spans[toks.len() - 1].start].trim();
        out.push(format!("{} {between} {value}", quote_ident(&column)));
    }
}

fn qualifier_key(qualifier: &str) -> String {
    match tokens_spanned(qualifier).0.as_slice() {
        [Tok::Word { text, quoted }] => column_key(text, *quoted),
        _ => qualifier.to_string(),
    }
}

/// Whether a part of what a write asks or computes is worked out as a join
/// beside its table, ahead of its `WHERE`: `from` is what it reads, `values`
/// what it sets and `condition` its whole `WHERE`.
pub(crate) fn worked_out_ahead(database: &Database, from: &str, set: &str, condition: &str) -> bool {
    let holds = |text: &str| crate::core::sql_scan::contains_ignore_ascii_case(text, b"SELECT");
    if !holds(set) && !holds(condition) {
        return false;
    }
    let values: Vec<String> = crate::core::sql_scan::split_top_level(set, b',')
        .into_iter()
        .filter_map(|assignment| assignment.split_once('='))
        .map(|(_, value)| value.trim().to_string())
        .filter(|value| holds(value))
        .collect();
    let list = if values.is_empty() { "1".to_string() } else { values.join(", ") };
    let asked = if condition.trim().is_empty() { String::new() } else { format!(" WHERE {condition}") };
    joined_beside(database, &format!("SELECT {list} FROM {from}{asked}"))
}

/// Whether the query `sql` is run as a join with a subquery of its own that
/// reads its rows.
pub(crate) fn joined_beside(database: &Database, sql: &str) -> bool {
    let qualified = crate::core::rql::outer_columns::qualify_in(database, sql);
    match crate::core::rql::correlated::rewrite_select(qualified.as_deref().unwrap_or(sql)) {
        Some(Ok(text)) => tokens_spanned(&text).0.iter().any(|t| {
            is_kw(t, "LATERAL")
                || matches!(t, Tok::Word { text, .. } if text.starts_with(crate::core::rql::correlated::ALIAS_PREFIX))
        }),
        // What cannot be told is held apart.
        Some(Err(_)) => true,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held() -> HeldRows {
        HeldRows { conditions: vec![("t".into(), "team = 'a'".into())], written: Some("team = 'a'".into()) }
    }

    fn whole(column: &str, kind: Literal) -> bool {
        column == "id" && kind == Literal::Whole
    }

    #[test]
    fn the_rows_are_read_first_and_the_rest_is_asked_of_them() {
        let (item, rest) = held().relation("t", "t", "WHERE  team = 'a' AND ((SELECT w / t.v FROM u WHERE k = t.id) > 0)", &whole);
        assert_eq!(item, "(SELECT * FROM \"t\" WHERE (team = 'a')) AS t");
        assert_eq!(rest, "WHERE ((SELECT w / t.v FROM u WHERE k = t.id) > 0)");
        // Nothing else was asked.
        assert_eq!(held().relation("t", "x", "WHERE team = 'a'", &whole), ("(SELECT * FROM \"t\" WHERE (team = 'a')) AS x".into(), "".into()));
    }

    #[test]
    fn a_condition_that_is_not_the_one_written_stays_whole() {
        for clause in ["WHERE x.team = 'a' AND (id > (SELECT 1))", "WHERE team = 'a' OR (id > 1)", "WHERE team = 'a' AND (id > 1) OR (true)", ""] {
            assert_eq!(held().relation("t", "t", clause, &|_, _| false).1, clause, "{clause}");
        }
    }

    #[test]
    fn a_comparison_that_cannot_fail_narrows_the_rows_read() {
        let of = |rest: &str, qualifier: &str| held().relation("t", qualifier, &format!("WHERE team = 'a' AND ({rest})"), &whole).0;
        assert_eq!(of("id = 3 AND 10 / v > 0", "t"), "(SELECT * FROM \"t\" WHERE \"id\" = 3 AND (team = 'a')) AS t");
        assert_eq!(of("(x.id >= 3) AND v = 1 AND (id <> 5 AND f(id) = 2)", "x"), "(SELECT * FROM \"t\" WHERE \"id\" >= 3 AND \"id\" <> 5 AND (team = 'a')) AS x");
        for other in ["id = 3 OR v = 1", "y.id = 3", "NOT id = 3", "id = '3'", "id = 3 + v", "id = v", "id::text = 3", "id = 3.5"] {
            assert_eq!(of(other, "t"), "(SELECT * FROM \"t\" WHERE (team = 'a')) AS t", "{other}");
        }
    }

    #[test]
    fn a_views_condition_is_asked_after_the_policies() {
        let mut both = held();
        both.conditions.push(("v".into(), "v.n > 0".into()));
        let (item, _) = both.relation("t", "t", "", &whole);
        assert_eq!(item, "(SELECT * FROM (SELECT * FROM \"t\" WHERE (team = 'a')) AS \"v\" WHERE (v.n > 0)) AS t");
    }
}

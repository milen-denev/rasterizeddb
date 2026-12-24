//! What a statement does not ask of a `WITH` item or a derived table it reads.
//!
//! Such a relation is built whole before the statement reads it
//! (`cte::materialize`, `cte::materialize_derived`). PostgreSQL makes one
//! query of the two and works out a column only where it is read, and a row
//! only when it is asked for:
//!
//! ```sql
//! WITH l AS (SELECT id, 10 / v AS q FROM t) SELECT id FROM l
//! WITH l AS (SELECT id, 10 / v AS q FROM t ORDER BY id) SELECT q FROM l LIMIT 1
//! ```
//!
//! give rows there where some row's `10 / v` fails, and failed here. So a
//! column that may fail and that nothing reads is a NULL in the relation
//! ([`pruned`]), and a statement that asks for its first rows alone has no more
//! of them built ([`limited`]).
//!
//! Both go by the texts, and leave alone what these do not plainly tell.

use super::join::find_keyword;
use super::lock_set::{Tok, is_kw, relation_references, tokens_spanned};
use crate::core::database::Database;
use crate::core::sql_scan::{split_top_level, starts_with_keyword};

/// A `WITH` item written after the one that is built: its name, its query, and
/// whether its columns are given other names.
pub(crate) type Later<'a> = (&'a str, &'a str, bool);

const COMBINES: [&str; 6] = ["DISTINCT", "GROUP", "HAVING", "UNION", "INTERSECT", "EXCEPT"];

fn has(sql: &str, words: &[&str]) -> bool {
    words.iter().any(|w| find_keyword(sql, w, 0).is_some())
}

fn is_word(token: Option<&Tok<'_>>, word: &str) -> bool {
    matches!(token, Some(Tok::Word { text, .. }) if text.eq_ignore_ascii_case(word))
}

/// Whether all `text` calls gives one value for one row and changes nothing:
/// no aggregate, window, set of rows or function of a user's.
fn is_a_value(text: &str) -> bool {
    const CALLS: [&str; 24] = [
        "sqrt", "cbrt", "ln", "log", "exp", "power", "pow", "factorial", "gcd", "lcm", "div", "width_bucket", "to_date", "to_number",
        "to_timestamp", "to_char", "date_part", "date_trunc", "extract", "make_date", "get_byte", "decode", "encode", "numeric",
    ];
    const NO_CALLS: [&str; 12] = ["IN", "AND", "OR", "NOT", "CAST", "CASE", "WHEN", "THEN", "ELSE", "ANY", "ALL", "SOME"];
    let tokens = tokens_spanned(text).0;
    let calls = |name: &str| {
        CALLS.iter().chain(&NO_CALLS).any(|n| n.eq_ignore_ascii_case(name)) || super::lateral::is_immutable_function(name)
    };
    tokens.iter().enumerate().all(|(at, token)| match token {
        Tok::Word { text, quoted: false } if ["SELECT", "OVER", "WITH"].iter().any(|w| text.eq_ignore_ascii_case(w)) => false,
        Tok::Word { text, quoted } if tokens.get(at + 1) == Some(&Tok::Punct('(')) => !quoted && calls(*text),
        _ => true,
    })
}

/// Whether `text` calls an aggregate of the query it is part of, which makes
/// one row of all: not a window's, nor a subquery's.
fn folds(text: &str) -> bool {
    use crate::core::sql_scan::matching_close;
    if !super::distinct_on::may_call_an_aggregate(text) {
        return false;
    }
    let (tokens, spans) = tokens_spanned(text);
    let mut at = 0usize;
    while at < tokens.len() {
        let opens = tokens.get(at + 1) == Some(&Tok::Punct('('));
        // Past the parenthesis at `open`.
        let past = |open: usize| {
            let close = spans.get(open).and_then(|s| matching_close(text, s.start)).unwrap_or(text.len());
            spans.partition_point(|s| s.start <= close)
        };
        match &tokens[at] {
            Tok::Punct('(') if is_word(tokens.get(at + 1), "SELECT") || is_word(tokens.get(at + 1), "WITH") => {
                at = past(at);
                continue;
            }
            Tok::Word { text: name, quoted: false } if opens && super::distinct_on::may_call_an_aggregate(&format!("{name}(")) => {
                let mut after = past(at + 1);
                for word in ["WITHIN", "FILTER"] {
                    if is_word(tokens.get(after), word) {
                        let open = (after..tokens.len()).find(|k| tokens[*k] == Tok::Punct('('));
                        after = open.map_or(tokens.len(), past);
                    }
                }
                if !is_word(tokens.get(after), "OVER") {
                    return true;
                }
            }
            _ => {}
        }
        at += 1;
    }
    false
}

/// Whether each name `expr` reads is a column of one of `relations`: one that
/// names nothing is an error, read or not.
fn names_columns(expr: &str, relations: &[(String, Vec<crate::core::row::schema::SchemaField>)]) -> bool {
    const WORDS: [&str; 21] = [
        "AND", "OR", "NOT", "NULL", "TRUE", "FALSE", "CASE", "WHEN", "THEN", "ELSE", "END", "IS", "IN", "BETWEEN", "LIKE", "ILIKE", "AS",
        "DISTINCT", "FROM", "ANY", "ALL",
    ];
    let tokens = tokens_spanned(expr).0;
    tokens.iter().enumerate().all(|(at, token)| {
        let Tok::Word { text, quoted } = token else { return true };
        let before = at.checked_sub(1).and_then(|b| tokens.get(b));
        let after = tokens.get(at + 1);
        // A call, a qualifier (of the name after it), and a type.
        if matches!(after, Some(Tok::Punct('(' | '.'))) || before == Some(&Tok::Punct(':')) || is_word(before, "AS") {
            return true;
        }
        if !quoted && WORDS.iter().any(|w| text.eq_ignore_ascii_case(w)) {
            return true;
        }
        let qualifier = match (before, at.checked_sub(2).and_then(|q| tokens.get(q))) {
            (Some(Tok::Punct('.')), Some(Tok::Word { text, .. })) => Some(*text),
            _ => None,
        };
        relations.iter().any(|(alias, fields)| {
            qualifier.is_none_or(|q| q.eq_ignore_ascii_case(alias))
                && fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(text))
        })
    })
}

/// Whether `sql` reads whole rows by a `*`: not `count(*)`, nor a product.
fn has_a_star(sql: &str) -> bool {
    let tokens = tokens_spanned(sql).0;
    tokens.iter().enumerate().filter(|(_, t)| **t == Tok::Punct('*')).any(|(at, _)| {
        let before = at.checked_sub(1).and_then(|b| tokens.get(b));
        let after = tokens.get(at + 1);
        let counts = before == Some(&Tok::Punct('(')) && after == Some(&Tok::Punct(')'));
        let begins = matches!(before, None | Some(Tok::Punct(',' | '.')))
            || ["SELECT", "DISTINCT", "ALL", "RETURNING"].iter().any(|w| is_word(before, w));
        let ends = matches!(after, None | Some(Tok::Punct(',' | ')' | ';'))) || is_word(after, "FROM");
        !counts && (begins || ends)
    })
}

/// How `sql` reads the relation `item`.
#[derive(PartialEq, Debug)]
enum Reads {
    /// Not at all.
    Nothing,
    /// By the names of its columns, `label` not among them.
    Others,
    /// Those too, and all of them by a `*`.
    Star,
    /// `label`, its rows as values, or in a way these texts do not tell.
    It,
}

fn reads(sql: &str, item: &str, label: &str) -> Reads {
    let references: Vec<_> = relation_references(sql).into_iter().filter(|r| r.name.eq_ignore_ascii_case(item)).collect();
    let (tokens, spans) = tokens_spanned(sql);
    if references.is_empty() {
        return match tokens.iter().any(|t| is_word(Some(t), item)) {
            true => Reads::It,
            false => Reads::Nothing,
        };
    }
    if tokens.iter().any(|t| is_word(Some(t), label) || is_kw(t, "NATURAL") || is_kw(t, "TABLE")) {
        return Reads::It;
    }
    // Each name it goes by, and where those are given.
    let mut names: Vec<(&str, usize)> = vec![(item, references.len())];
    for reference in references.iter().filter(|r| r.aliased) {
        let mut at = spans.partition_point(|s| s.start < reference.span.end);
        at += usize::from(tokens.get(at).is_some_and(|t| is_kw(t, "AS")));
        let Some(Tok::Word { text, .. }) = tokens.get(at) else { return Reads::It };
        match names.iter_mut().find(|(name, _)| name.eq_ignore_ascii_case(text)) {
            Some((_, given)) => *given += 1,
            None => names.push((*text, 1)),
        }
        // (`l AS a (x, y)`: by names of the reader's own.)
        if tokens.get(at + 1) == Some(&Tok::Punct('(')) {
            return Reads::It;
        }
    }
    let used = |name: &str| {
        let is_it = |at: &usize| {
            is_word(tokens.get(*at), name)
                && tokens.get(*at + 1) != Some(&Tok::Punct('.'))
                && at.checked_sub(1).and_then(|b| tokens.get(b)) != Some(&Tok::Punct('.'))
        };
        (0..tokens.len()).filter(is_it).count()
    };
    if names.iter().any(|(name, given)| used(name) != *given) {
        return Reads::It;
    }
    if has_a_star(sql) { Reads::Star } else { Reads::Others }
}

/// Whether nothing reads the column `label` of `item`: not `later`, the `WITH`
/// items after it, nor `last`, the statement.
fn is_unread(item: &str, label: &str, later: &[Later<'_>], last: &str) -> bool {
    let of_later = later.iter().enumerate().all(|(at, (name, body, renamed))| match reads(body, item, label) {
        Reads::Nothing | Reads::Others => true,
        Reads::It => false,
        // It is a column of that one's too.
        Reads::Star => !renamed && !has(body, &COMBINES) && !name.eq_ignore_ascii_case(item) && is_unread(name, label, &later[at + 1..], last),
    });
    of_later && matches!(reads(last, item, label), Reads::Nothing | Reads::Others)
}

/// `body`, what the relation `item` is built of, with a NULL for each column
/// that may fail and that nothing reads. `names`: those the columns are given.
/// `None` where there is none.
pub(crate) fn pruned(
    body: &str,
    item: &str,
    names: Option<&[String]>,
    later: &[Later<'_>],
    last: &str,
    database: &Database,
) -> Option<String> {
    if !starts_with_keyword(body.trim_start(), "SELECT") || has(body, &COMBINES) {
        return None;
    }
    let list = super::cte::select_list_of(body)?;
    if !super::executor::may_fail(list) {
        return None;
    }
    let from = list.as_ptr() as usize - body.as_ptr() as usize;
    let rest = &body[from + list.len()..];
    let items = split_top_level(list, b',');
    // One row of all of them (`SELECT count(*), 10 / v FROM t`): a column no
    // aggregate has round it is an error there, read or not, and the NULL in
    // its place would hide it.
    if folds(list) || folds(rest) {
        return None;
    }
    let is_star = |text: &str| text.trim() == "*" || text.trim_end().ends_with(".*");
    if names.is_some() && items.iter().any(|i| is_star(i)) {
        return None;
    }
    let order: Option<&str> = find_keyword(rest, "ORDER", 0).map(|at| &rest[at..]);
    let mut relations: Option<Vec<(String, Vec<crate::core::row::schema::SchemaField>)>> = None;
    let mut edits = Vec::new();
    for (at, text) in items.iter().enumerate() {
        let (expr, alias) = super::join::split_expr_alias(text.trim());
        if is_star(text) || !super::executor::may_fail(expr) || !is_a_value(expr) {
            continue;
        }
        let is_named = alias.is_some();
        let own = alias.map(|a| a.trim_matches('"').to_string()).unwrap_or_else(|| super::join::pg_column_name(expr));
        let label = names.and_then(|names| names.get(at)).map_or(own.as_str(), String::as_str);
        // (Sorted by it, by its name or its place.)
        let sorts = order.is_some_and(|order| {
            let place = (at + 1).to_string();
            tokens_spanned(order).0.iter().any(|t| is_word(Some(t), &own)) || order.split(|c: char| !c.is_ascii_alphanumeric()).any(|w| w == place)
        });
        if sorts || !is_unread(item, label, later, last) {
            continue;
        }
        let relations = relations.get_or_insert_with(|| super::collation_given::fields_read(body, database));
        if !names_columns(expr, relations) {
            continue;
        }
        let start = text.as_ptr() as usize - body.as_ptr() as usize;
        // (Two items that name nothing, `10 / v, 20 / v`, are no name given twice.)
        let shown = if is_named { own } else { format!("__unread_{at}") };
        edits.push((start..start + text.len(), format!(" NULL AS {} ", super::views::quote_ident(&shown))));
    }
    (!edits.is_empty()).then(|| crate::core::sql_scan::put_in(body, edits))
}

/// `body`, what the relation `item` is built of, for the first rows alone when
/// `sql`, which alone reads it, asks for no more: `SELECT … FROM item LIMIT 5`.
pub(crate) fn limited(body: &str, item: &str, sql: &str) -> Option<String> {
    let limit = find_keyword(sql, "LIMIT", 0)?;
    let body = body.trim().trim_end_matches(';').trim_end();
    if !starts_with_keyword(body, "SELECT") || has(body, &["LIMIT", "OFFSET", "FETCH", "FOR"]) || !starts_with_keyword(sql.trim_start(), "SELECT") {
        return None;
    }
    let list = super::cte::select_list_of(sql)?;
    let (tokens, spans) = tokens_spanned(sql);
    let from = find_keyword(sql, "FROM", 0).filter(|at| *at < limit)?;
    if starts_with_keyword(list.trim_start(), "DISTINCT") || !is_a_value(list) {
        return None;
    }
    // `FROM item [AS alias]`, and then the counts alone.
    let mut at = spans.partition_point(|s| s.start < from) + 1;
    if !is_word(tokens.get(at), item) {
        return None;
    }
    at += 1;
    let (mut most, mut skipped) = (None, 0u64);
    if !["LIMIT", "OFFSET"].iter().any(|w| is_word(tokens.get(at), w)) {
        at += usize::from(tokens.get(at).is_some_and(|t| is_kw(t, "AS")));
        if !matches!(tokens.get(at), Some(Tok::Word { .. })) {
            return None;
        }
        at += 1;
    }
    while at < tokens.len() && tokens[at] != Tok::Punct(';') {
        let count = spans.get(at + 1).and_then(|s| sql[s.clone()].parse::<u64>().ok())?;
        match &tokens[at] {
            t if is_kw(t, "LIMIT") => most = Some(count),
            t if is_kw(t, "OFFSET") => skipped = count,
            _ => return None,
        }
        at += 2;
    }
    let rows = most?.checked_add(skipped).filter(|rows| i64::try_from(*rows).is_ok())?;
    Some(format!("{body}\nLIMIT {rows}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_column_is_read_by_its_name_a_star_or_a_whole_row() {
        for (sql, expected) in [
            ("SELECT id FROM l", Reads::Others),
            ("SELECT count(*), 2 * id FROM l a WHERE a.id > 1", Reads::Others),
            ("SELECT id FROM z", Reads::Nothing),
            ("SELECT q FROM l", Reads::It),
            ("SELECT a.\"q\" FROM l a", Reads::It),
            ("SELECT * FROM l", Reads::Star),
            ("SELECT a.id, z.* FROM l a, z", Reads::Star),
            ("SELECT l FROM l", Reads::It),
            ("SELECT to_json(a) FROM l AS a", Reads::It),
            ("SELECT y FROM l AS a (x, y)", Reads::It),
            ("SELECT id FROM l NATURAL JOIN z", Reads::It),
            ("SELECT (SELECT max(id) FROM l) FROM l b", Reads::Others),
            ("SELECT 'q' FROM l", Reads::Others),
        ] {
            assert_eq!(reads(sql, "l", "q"), expected, "{sql}");
        }
        let later = |body: &'static str| [("m", body, false)];
        assert!(is_unread("l", "q", &later("SELECT * FROM l"), "SELECT id FROM m"));
        assert!(!is_unread("l", "q", &later("SELECT * FROM l"), "SELECT q FROM m"));
        assert!(!is_unread("l", "q", &later("SELECT * FROM l"), "SELECT * FROM m"));
        assert!(!is_unread("l", "q", &later("SELECT DISTINCT * FROM l"), "SELECT id FROM m"));
    }

    #[test]
    fn an_aggregate_makes_one_row_of_all() {
        for text in ["count(*) AS c, 10 / v", "1 + sum(v)", "count(*) FILTER (WHERE v > 0), v", "percentile_disc(0.5) WITHIN GROUP (ORDER BY v)", "sum(sum(v)) OVER ()"] {
            assert!(folds(text), "{text}");
        }
        for text in ["sum(v) OVER (), 10 / v", "count(*) FILTER (WHERE v > 0) OVER w", "(SELECT count(*) FROM z), v", "'count(' , v", "count, v"] {
            assert!(!folds(text), "{text}");
        }
    }

    #[test]
    fn only_a_plain_value_is_left_out() {
        for text in ["10 / v", "CAST(b AS int)", "b::int", "sqrt(v)", "CASE WHEN v > 0 THEN 1 / v END"] {
            assert!(is_a_value(text), "{text}");
        }
        for text in ["sum(v) / 2", "nextval('s') + 1", "rank() OVER ()", "generate_series(1, v)", "(SELECT 1) / 2", "f(1) / 2"] {
            assert!(!is_a_value(text), "{text}");
        }
    }

    #[test]
    fn the_first_rows_alone_are_built() {
        let body = "SELECT id, 10 / v AS q FROM t ORDER BY id";
        for (sql, rows) in [
            ("SELECT id, q FROM l LIMIT 1", Some(1)),
            ("SELECT a.q + 1 FROM l AS a LIMIT 2 OFFSET 3", Some(5)),
            ("SELECT q FROM l OFFSET 1 LIMIT 2;", Some(3)),
            ("SELECT q FROM l", None),
            ("SELECT q FROM l WHERE id > 1 LIMIT 1", None),
            ("SELECT q FROM l ORDER BY q LIMIT 1", None),
            ("SELECT DISTINCT q FROM l LIMIT 1", None),
            ("SELECT count(*) FROM l LIMIT 1", None),
            ("SELECT q FROM l, z LIMIT 1", None),
            ("SELECT q FROM l JOIN z ON true LIMIT 1", None),
            ("SELECT q FROM l LIMIT 1 + 1", None),
            ("SELECT q FROM l LIMIT $1", None),
        ] {
            assert_eq!(limited(body, "l", sql), rows.map(|n| format!("{body}\nLIMIT {n}")), "{sql}");
        }
        assert_eq!(limited("SELECT v FROM t LIMIT 5", "l", "SELECT v FROM l LIMIT 1"), None);
    }
}

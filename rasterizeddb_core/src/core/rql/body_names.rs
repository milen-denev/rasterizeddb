//! The columns of a function's query under the names the function gives them.
//!
//! A call in a `FROM` list stands for its query, whose own names are nobody's
//! outside it: `SELECT v FROM f(1)` read the `v` of a function that returns
//! plain text, and `SELECT x FROM t, f(t.id)` did not find the `x` it
//! declares.

use crate::core::rql::expr::matching_paren;
use crate::core::rql::join::{find_keyword, pg_column_name};
use crate::core::rql::views::quote_ident;
use crate::core::sql_scan::{is_identifier_byte, split_top_level, starts_with_keyword};

/// What a column is called whose item gives it no name.
pub(super) const UNNAMED: &str = "?column?";

/// Whether `text` has the word `name`, in any case.
pub(super) fn has_word(text: &str, name: &str) -> bool {
    if name.is_empty() {
        return false;
    }
    let bytes = text.as_bytes();
    let own = |at: usize| bytes.get(at).is_some_and(|b| is_identifier_byte(*b));
    (0..=bytes.len().saturating_sub(name.len())).any(|at| {
        bytes.get(at..at + name.len()).is_some_and(|word| word.eq_ignore_ascii_case(name.as_bytes()))
            && !(at > 0 && own(at - 1))
            && !own(at + name.len())
    })
}

/// What an item without an alias is called, `own` being what
/// [`super::outer_columns::select_items`] calls it: that takes `f(a) + 1` for
/// an `f`.
pub(super) fn without_alias(own: &str, expression: &str) -> String {
    let named = pg_column_name(expression);
    if expression.contains('(') || named == UNNAMED { named } else { own.to_string() }
}

/// An item of a select list as its own name and its expression.
fn item(text: &str) -> Option<(String, String)> {
    if text == "*" || text.ends_with(".*") {
        return None;
    }
    match super::outer_columns::select_items(text) {
        Some(mut items) if items.len() == 1 => {
            items.pop().map(|(own, expression)| if expression == text { (without_alias(&own, text), expression) } else { (own, expression) })
        }
        Some(_) => None,
        // A cast with no alias.
        None => Some((pg_column_name(text), text.to_string())),
    }
}

/// `body`, a plain `SELECT` or a `WITH` of one, with the items of its list called `names`;
/// `None` where they are not as many, one is a `*`, or what follows the list
/// reads a name that would then mean something else.
pub(super) fn in_place(body: &str, names: &[String]) -> Option<String> {
    written_in_place(body, names, None)
}

/// [`in_place`], each item being what `cast` makes of it. `None` too where the
/// query sorts, groups or compares its rows: that would then be by the value
/// cast.
pub(super) fn cast_in_place(body: &str, names: &[String], cast: &dyn Fn(usize, &str) -> String) -> Option<String> {
    written_in_place(body, names, Some(cast))
}

fn written_in_place(body: &str, names: &[String], cast: Option<&dyn Fn(usize, &str) -> String>) -> Option<String> {
    // Of a `WITH` in its last query, where a row beside the call is read too.
    if starts_with_keyword(body, "WITH") && find_keyword(body, "INSERT", 0).is_none() {
        let at = find_keyword(body, "SELECT", 0)?;
        // (`WITH q AS (…) (SELECT …) UNION SELECT …`: the first names them.)
        if ["UNION", "INTERSECT", "EXCEPT"].iter().any(|word| find_keyword(&body[..at], word, 0).is_some()) {
            return None;
        }
        return written_in_place(&body[at..], names, cast).map(|named| format!("{}{named}", &body[..at]));
    }
    if !starts_with_keyword(body, "SELECT") {
        return None;
    }
    let first = |words: &[&str]| words.iter().filter_map(|word| find_keyword(body, word, 0)).min().unwrap_or(body.len());
    let sets = first(&["UNION", "INTERSECT", "EXCEPT"]);
    // What may read the list's names.
    let sorts = first(&["GROUP", "HAVING", "WINDOW", "ORDER"]).min(sets);
    let end = first(&["FROM", "WHERE", "LIMIT", "OFFSET", "FETCH", "FOR"]).min(sorts);
    let whole = &body["SELECT".len()..end];
    // (An alias written after a note is a part of it.)
    if whole.contains("--") || whole.contains("/*") {
        return None;
    }
    let list = crate::core::rql::cte::without_set_quantifier(whole);
    let quantifier = whole[..whole.len() - list.len()].trim_end();
    if quantifier.contains('(') || cast.is_some() && (sorts < body.len() || !quantifier.trim().is_empty()) {
        return None;
    }
    let items = split_top_level(list, b',');
    if items.len() != names.len() {
        return None;
    }
    let after = &body[sorts..];
    let mut written = Vec::with_capacity(items.len());
    for (n, (text, name)) in items.iter().zip(names).enumerate() {
        let (own, expression) = item(text.trim())?;
        // `ORDER BY v` over `SELECT v` is the column whatever the list calls
        // it; over `v::int`, or after a `UNION`, it is the list's.
        let column = expression.rsplit('.').next().is_some_and(|last| last.trim().trim_matches('"') == own);
        if own != *name && (has_word(after, name) || (!column || sets < body.len()) && has_word(after, &own)) {
            return None;
        }
        let expression = cast.map_or_else(|| expression.clone(), |cast| cast(n, &expression));
        written.push(format!("{expression} AS {}", quote_ident(name)));
    }
    Some(format!("SELECT{quantifier} {} {}", written.join(", "), &body[end..]).trim_end().to_string())
}

/// `body`, a query of one column, with that called `name`; `own` its columns
/// where they are known by more than its text. `None` where they are not.
pub(super) fn one_value(body: &str, name: &str, own: Option<&[String]>) -> Option<String> {
    if let Some(named) = in_place(body, std::slice::from_ref(&name.to_string())) {
        return Some(named);
    }
    let own = match own {
        Some([own]) => own.clone(),
        Some(_) => return None,
        None if starts_with_keyword(body, "SELECT") => {
            let end = ["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT"]
                .iter()
                .filter_map(|word| find_keyword(body, word, 0))
                .min()
                .unwrap_or(body.len());
            let list = crate::core::rql::cte::without_set_quantifier(&body["SELECT".len()..end]);
            if split_top_level(list, b',').len() != 1 {
                return None;
            }
            item(list.trim())?.0
        }
        None if starts_with_keyword(body, "WITH") || body.starts_with('(') => return unnamed(body, name),
        None => return None,
    };
    if own == name {
        return None;
    }
    if own == UNNAMED {
        return unnamed(body, name);
    }
    Some(format!("SELECT {} AS {} FROM ({body}) AS __rows", quote_ident(&own), quote_ident(name)))
}

/// `body`, a query of one column that has no name to ask for it by, with that
/// called `name`. A `SELECT` may sort by another column of that name, so its
/// own gets one of the engine's first. (No `__rdb_…`: a statement that says
/// one is refused.)
pub(super) fn unnamed(body: &str, name: &str) -> Option<String> {
    if starts_with_keyword(body, "WITH")
        && let Some(named) = in_place(body, std::slice::from_ref(&name.to_string()))
    {
        return Some(named);
    }
    let name = quote_ident(name);
    if !starts_with_keyword(body, "SELECT") {
        let mut body = body.trim();
        while body.starts_with('(') && matching_paren(body, 0) == Some(body.len() - 1) {
            body = body[1..body.len() - 1].trim();
        }
        return Some(format!("SELECT {name} FROM ({body}) AS __rows({name})"));
    }
    let value = "__value".to_string();
    let named = in_place(body, std::slice::from_ref(&value))?;
    Some(format!("SELECT {} AS {name} FROM ({named}) AS __rows", quote_ident(&value)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn placed(body: &str, names: &[&str]) -> Option<String> {
        in_place(body, &names.iter().map(|n| n.to_string()).collect::<Vec<_>>())
    }

    #[test]
    fn the_items_take_the_names() {
        assert_eq!(
            placed("SELECT v, id + 1 AS n FROM t WHERE id = 1 ORDER BY id", &["x", "y"]).unwrap(),
            "SELECT v AS \"x\", id + 1 AS \"y\" FROM t WHERE id = 1 ORDER BY id"
        );
        assert_eq!(placed("SELECT DISTINCT v::text FROM t", &["x"]).unwrap(), "SELECT DISTINCT v::text AS \"x\" FROM t");
        assert_eq!(placed("SELECT 1", &["x"]).unwrap(), "SELECT 1 AS \"x\"");
        // The sort would be by something else.
        assert_eq!(placed("SELECT v::int FROM t ORDER BY v", &["x"]), None);
        assert_eq!(placed("SELECT v FROM t ORDER BY x", &["x"]), None);
        assert_eq!(placed("SELECT v FROM t UNION SELECT w FROM t ORDER BY v", &["x"]), None);
        assert_eq!(placed("SELECT * FROM t", &["x"]), None);
        assert_eq!(placed("SELECT a, b FROM t", &["x"]), None);
        let with = "WITH q AS (SELECT 1 UNION SELECT 2)";
        assert_eq!(placed(&format!("{with} SELECT v FROM q"), &["x"]).unwrap(), format!("{with} SELECT v AS \"x\" FROM q"));
        // The first query names the columns.
        assert_eq!(placed(&format!("{with} (SELECT v FROM q) UNION SELECT w FROM q"), &["x"]), None);
    }

    #[test]
    fn the_items_are_cast() {
        let names = ["x".to_string(), "y".to_string()];
        let cast = |body: &str| cast_in_place(body, &names, &|n, item| format!("CAST(({item}) AS t{n})"));
        assert_eq!(cast("SELECT v, 1 AS n FROM t").unwrap(), "SELECT CAST((v) AS t0) AS \"x\", CAST((1) AS t1) AS \"y\" FROM t");
        assert_eq!(cast("SELECT v, w FROM t ORDER BY v"), None);
        assert_eq!(cast("SELECT DISTINCT v, w FROM t"), None);
        assert_eq!(cast("SELECT 1, 2 UNION SELECT 3, 4"), None);
    }

    #[test]
    fn a_value_takes_the_name_of_its_call() {
        assert_eq!(
            one_value("SELECT v::int FROM t ORDER BY v", "f", None).unwrap(),
            "SELECT \"v\" AS \"f\" FROM (SELECT v::int FROM t ORDER BY v) AS __rows"
        );
        let own = ["column1".to_string()];
        assert_eq!(one_value("VALUES (1), (2)", "f", Some(&own)).unwrap(), "SELECT \"column1\" AS \"f\" FROM (VALUES (1), (2)) AS __rows");
        assert_eq!(one_value("VALUES (1), (2)", "f", None), None);
        // One without a name is not asked for by one.
        assert_eq!(
            one_value("SELECT f(a) + 1 FROM t ORDER BY f", "f", None).unwrap(),
            "SELECT \"__value\" AS \"f\" FROM (SELECT f(a) + 1 AS \"__value\" FROM t ORDER BY f) AS __rows"
        );
        assert_eq!(one_value("(SELECT 1) UNION ALL (SELECT 2)", "f", None).unwrap(), "SELECT \"f\" FROM ((SELECT 1) UNION ALL (SELECT 2)) AS __rows(\"f\")");
        assert_eq!(one_value("(VALUES (1), (2))", "f", None).unwrap(), "SELECT \"f\" FROM (VALUES (1), (2)) AS __rows(\"f\")");
        assert_eq!(one_value("WITH w AS (SELECT 3 AS n) SELECT n + 1 FROM w", "f", None).unwrap(), "WITH w AS (SELECT 3 AS n) SELECT n + 1 AS \"f\" FROM w");
        assert_eq!(one_value("SELECT a, b FROM t", "f", None), None);
    }
}

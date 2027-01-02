//! `ORDER BY` a value of `regtype` or its kin in a query whose keys have to
//! be in its result: a grouped one, a `DISTINCT` one, a set operation.
//!
//! PostgreSQL sorts such a value by its oid and shows its name. The result
//! here carries the name, and sorted by it the order is another. So the query
//! is written as a derived table that carries the oids, and a query over it
//! that shows the names and sorts:
//!
//! `SELECT DISTINCT t::regtype AS n FROM c ORDER BY n LIMIT 3` as `SELECT
//! __s.__k1::regtype AS "n" FROM (SELECT DISTINCT t::regtype::oid AS __k1 FROM
//! c) AS __s ORDER BY __s.__k1 LIMIT 3`.
//!
//! What `reg_casts` then finds is a plain query. A `DISTINCT ON`, a list with
//! a `*` and a key that is no item of the result stay as written, and are
//! refused there.

use super::join::find_keyword;
use super::reg_casts::{OrderByClause, cast_column_name, operand_start, order_by_clauses, order_keys, paren_pairs, reg_type};
use super::views::quote_ident;
use crate::core::sql_scan::{is_identifier_byte, matching_close, quoted_end, skip_comment, skip_quoted, split_top_level, starts_with_keyword};

type Refusal = (&'static str, String);

const SET_WORDS: [&str; 3] = ["UNION", "INTERSECT", "EXCEPT"];

/// `sql` with each such query written so, its subqueries included; `None`
/// where it has none. `catalogue`: a statement on the catalogue, whose
/// `regclass` casts `catalog_views` reads.
pub(super) fn rewrite(sql: &str, catalogue: bool) -> Result<Option<String>, Refusal> {
    let has = |word: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(sql, word);
    if !has(b"order") || !has(b"::") {
        return Ok(None);
    }
    in_query(sql, catalogue, true)
}

fn in_query(sql: &str, catalogue: bool, whole: bool) -> Result<Option<String>, Refusal> {
    crate::core::stack_limit::must();
    let mut own = wrapped(sql, catalogue);
    if own.is_none() && !whole {
        // A subquery's plain keys; the statement's own are read with its casts.
        for cast in super::reg_casts::REG_TYPES {
            let text = own.as_deref().unwrap_or(sql);
            if (!catalogue || !left_to_the_catalogue(cast))
                && let Some(keyed) = order_keys(text, cast)?
            {
                own = Some(keyed);
            }
        }
    }
    let text = own.as_deref().unwrap_or(sql);
    let bytes = text.as_bytes();
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        if bytes[i] == b'('
            && ["SELECT", "WITH"].iter().any(|word| starts_with_keyword(text[i + 1..].trim_start(), word))
            && let Some(close) = matching_close(text, i)
        {
            if let Some(new) = in_query(&text[i + 1..close], catalogue, false)? {
                edits.push((i + 1..close, new));
            }
            i = close;
        }
        i += 1;
    }
    if edits.is_empty() {
        return Ok(own);
    }
    Ok(Some(crate::core::sql_scan::put_in(text, edits)))
}

fn left_to_the_catalogue(cast: &str) -> bool {
    matches!(cast, "regclass" | "regnamespace" | "regrole")
}

/// `x::regtype`, the whole of `expr`: the type.
fn cast_of(expr: &str) -> Option<&'static str> {
    let at = expr.rfind("::")?;
    let rest = expr[at + 2..].trim();
    let ty = reg_type(rest).filter(|ty| ty.len() == rest.len())?;
    let operand = expr[..at].trim_end();
    let literal = operand.starts_with('\'') && quoted_end(operand.as_bytes(), 0, b'\'') == operand.len();
    let number = !operand.is_empty() && operand.bytes().all(|b| b.is_ascii_digit());
    (literal || number || operand_start(expr, at, &paren_pairs(expr)) == Some(0)).then_some(ty)
}

/// An item of a select list.
struct Item<'a> {
    expr: &'a str,
    name: String,
    aliased: bool,
    cast: Option<&'static str>,
}

fn item<'a>(text: &'a str, catalogue: bool) -> Item<'a> {
    let text = text.trim();
    let (expr, alias) = super::lexer_query::split_alias(text);
    let expr = expr.trim();
    // (`catalog_views` reads a column's, and no constant's.)
    let constant = expr.starts_with('\'') || expr.starts_with(|c: char| c.is_ascii_digit());
    let cast = cast_of(expr).filter(|cast| !catalogue || constant || !left_to_the_catalogue(cast));
    let aliased = alias.is_some();
    let name = match (alias, cast) {
        // (An alias in quotes is as written.)
        (Some(alias), _) if text.ends_with('"') => alias,
        (Some(alias), _) => alias.to_ascii_lowercase(),
        (None, Some(cast)) => match cast_column_name(expr[..expr.rfind("::").unwrap_or(0)].trim_end()) {
            name if name == "regtype" => cast.to_string(),
            name => plain_name(&name).unwrap_or(name),
        },
        (None, None) => super::join::pg_column_name(expr),
    };
    Item { expr, name, aliased, cast }
}

/// The name `text` is, folded; `None` where it is more than one.
fn plain_name(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    if bytes.first() == Some(&b'"') {
        return (quoted_end(bytes, 0, b'"') == text.len() && text.len() > 2).then(|| text[1..text.len() - 1].replace("\"\"", "\""));
    }
    let name = bytes.first().is_some_and(|b| !b.is_ascii_digit()) && bytes.iter().all(|b| is_identifier_byte(*b));
    name.then(|| text.to_ascii_lowercase())
}

/// Whether two expressions are written alike but for blanks and case.
fn alike(a: &str, b: &str) -> bool {
    let folded = |text: &str| -> String {
        text.chars().filter(|c| !c.is_whitespace()).map(|c| if text.contains(['\'', '"']) { c } else { c.to_ascii_lowercase() }).collect()
    };
    folded(a) == folded(b)
}

/// A key apart from its direction.
fn key_and_direction(key: &str) -> (&str, &str) {
    let key = key.trim();
    let mut core = key;
    while let Some(at) = core.rfind(|c: char| c.is_ascii_whitespace()) {
        if !["ASC", "DESC", "NULLS", "FIRST", "LAST"].iter().any(|word| core[at + 1..].eq_ignore_ascii_case(word)) {
            break;
        }
        core = core[..at].trim_end();
    }
    (core, &key[core.len()..])
}

/// The one query `sql` in the two, where its order asks for it.
fn wrapped(sql: &str, catalogue: bool) -> Option<String> {
    let select = find_keyword(sql, "SELECT", 0)?;
    let order: OrderByClause = order_by_clauses(sql).into_iter().filter(|c| c.top && c.keys.start > select).last()?;
    if !order.grouped {
        return None;
    }
    let order_at = sql[..order.keys.start - "BY".len()].trim_end().len().checked_sub("ORDER".len())?;
    let body = sql.get(select..order_at)?;

    // Its branches, each a plain `SELECT`.
    let mut branches: Vec<(usize, usize)> = Vec::new();
    let mut from = 0usize;
    loop {
        let next = SET_WORDS.iter().filter_map(|word| Some((find_keyword(body, word, from)?, word.len()))).min();
        branches.push((from, next.map_or(body.len(), |(at, _)| at)));
        let Some((at, length)) = next else { break };
        from = at + length;
        for word in ["ALL", "DISTINCT"] {
            let rest = body[from..].trim_start();
            if starts_with_keyword(rest, word) {
                from = body.len() - rest.len() + word.len();
            }
        }
    }
    let mut distinct = false;
    // Where each list is, and its items.
    let mut lists: Vec<(std::ops::Range<usize>, Vec<Item<'_>>)> = Vec::new();
    for (start, end) in &branches {
        let branch = &body[*start..*end];
        let head = branch.trim_start();
        if !starts_with_keyword(head, "SELECT") {
            return None;
        }
        let mut list = head["SELECT".len()..].trim_start();
        for word in ["DISTINCT", "ALL"] {
            if starts_with_keyword(list, word) {
                list = list[word.len()..].trim_start();
                distinct |= word == "DISTINCT";
            }
        }
        if starts_with_keyword(list, "ON") {
            return None;
        }
        let at = *start + (branch.len() - list.len());
        let to = ["FROM", "WHERE", "GROUP", "HAVING", "WINDOW"]
            .iter()
            .filter_map(|word| find_keyword(&body[..*end], word, at))
            .min()
            .unwrap_or(*end);
        let items: Vec<Item<'_>> = split_top_level(&body[at..to], b',').into_iter().map(|text| item(text, catalogue)).collect();
        if items.is_empty() || items.iter().any(|item| item.expr.is_empty() || item.expr.ends_with('*')) {
            return None;
        }
        lists.push((at..to, items));
    }
    let (_, first) = lists.first()?;
    for (_, items) in &lists[1..] {
        // A column of a set operation is one type in all of its branches.
        let alike = |(a, b): (&Item<'_>, &Item<'_>)| a.cast.is_none() || b.cast == a.cast || b.expr.eq_ignore_ascii_case("NULL");
        if items.len() != first.len() || !first.iter().zip(items).all(alike) {
            return None;
        }
    }

    let grouped_only = !distinct && lists.len() == 1;
    let mut hidden: Vec<String> = Vec::new();
    let mut keys: Vec<String> = Vec::new();
    let mut by_name = false;
    for key in split_top_level(&sql[order.keys.clone()], b',') {
        let (core, direction) = key_and_direction(key);
        let place = match core.parse::<usize>() {
            Ok(position) => Some(position.checked_sub(1).filter(|at| *at < first.len())?),
            Err(_) => plain_name(core)
                .and_then(|name| first.iter().position(|item| item.name == name))
                .or_else(|| first.iter().position(|item| alike(item.expr, core))),
        };
        let at = match place {
            Some(at) => {
                by_name |= first[at].cast.is_some();
                at
            }
            // Any expression of the groups sorts a grouped query.
            None if grouped_only => {
                let cast = cast_of(core).is_some_and(|cast| !catalogue || !left_to_the_catalogue(cast));
                by_name |= cast;
                hidden.push(if cast { format!("{core}::oid") } else { core.to_string() });
                first.len() + hidden.len() - 1
            }
            None => return None,
        };
        keys.push(format!("__s.__k{}{direction}", at + 1));
    }
    if !by_name {
        return None;
    }

    let mut inner = String::with_capacity(body.len() + 64);
    let mut copied = 0usize;
    for (n, (list, items)) in lists.iter().enumerate() {
        inner.push_str(&body[copied..list.start]);
        let mut written: Vec<String> = items
            .iter()
            .enumerate()
            .map(|(k, item)| {
                let oid = if item.cast.is_some() && first[k].cast.is_some() { "::oid" } else { "" };
                format!("{}{oid} AS __k{}", item.expr, k + 1)
            })
            .collect();
        if n == 0 {
            written.extend(hidden.iter().enumerate().map(|(k, expr)| format!("{expr} AS __k{}", first.len() + k + 1)));
        }
        inner.push_str(&written.join(", "));
        inner.push(' ');
        copied = list.end;
    }
    let rest = &body[copied..];
    inner.push_str(grouped_only.then(|| with_group_keys(rest, first)).flatten().as_deref().unwrap_or(rest));

    let shown: Vec<String> = first
        .iter()
        .enumerate()
        .map(|(k, item)| {
            let column = format!("__s.__k{}", k + 1);
            let shown = match item.cast {
                Some(cast) if catalogue && left_to_the_catalogue(cast) => format!("__{cast}_name({column})"),
                Some(cast) => format!("{column}::{cast}"),
                None => column,
            };
            format!("{shown} AS {}", quote_ident(&item.name))
        })
        .collect();
    Some(format!(
        "{}SELECT {} FROM ({}) AS __s ORDER BY {} {}",
        &sql[..select],
        shown.join(", "),
        inner.trim_end(),
        keys.join(", "),
        &sql[order.keys.end..]
    ))
}

/// `rest`, a query from its `FROM` on, with the keys of its `GROUP BY` that
/// name an item by its alias as the item's place, whose name is another now,
/// and those cast as an item is as the oid. `None` where there is none.
fn with_group_keys(rest: &str, items: &[Item<'_>]) -> Option<String> {
    let group = find_keyword(rest, "GROUP", 0)?;
    let by = rest[group + "GROUP".len()..].trim_start();
    if !starts_with_keyword(by, "BY") {
        return None;
    }
    let start = rest.len() - by.len() + "BY".len();
    let end = ["HAVING", "WINDOW"].iter().filter_map(|word| find_keyword(rest, word, start)).min().unwrap_or(rest.len());
    let keys: Vec<String> = split_top_level(&rest[start..end], b',')
        .into_iter()
        .map(|key| {
            let key = key.trim();
            let named = plain_name(key).and_then(|name| items.iter().position(|item| item.aliased && item.name == name));
            match named {
                Some(at) if !items[at].expr.eq_ignore_ascii_case(key) && !of_the_column(items[at].expr, key) => (at + 1).to_string(),
                _ if cast_of(key).is_some() => format!("{key}::oid"),
                _ => key.to_string(),
            }
        })
        .collect();
    Some(format!("{} {} {}", &rest[..start], keys.join(", "), &rest[end..]))
}

/// Whether `expr` is a cast of the column `key` itself, `n::regtype AS n`: a
/// `GROUP BY n` is of the column.
fn of_the_column(expr: &str, key: &str) -> bool {
    let Some((operand, _)) = expr.split_once("::") else { return false };
    operand.rsplit('.').next().is_some_and(|name| name.trim().eq_ignore_ascii_case(key))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_the_result_shows_by_name_is_carried_as_its_oid() {
        let r = |sql: &str| rewrite(sql, false).unwrap();
        for (sql, wanted) in [
            (
                "SELECT DISTINCT y::regtype AS n FROM regs ORDER BY N DESC LIMIT 3",
                "SELECT __s.__k1::regtype AS n FROM (SELECT DISTINCT y::regtype::oid AS __k1 FROM regs) AS __s ORDER BY __s.__k1 DESC  LIMIT 3",
            ),
            (
                "SELECT y::regtype, count(*) FROM regs GROUP BY y::regtype HAVING true ORDER BY 1, count(*) DESC, max(z)",
                "SELECT __s.__k1::regtype AS y, __s.__k2 AS count FROM (SELECT y::regtype::oid AS __k1, count(*) AS __k2, max(z) AS __k3 \
                 FROM regs GROUP BY y::regtype::oid HAVING true) AS __s ORDER BY __s.__k1, __s.__k2 DESC, __s.__k3 ",
            ),
            (
                "WITH w AS (SELECT 1) SELECT y::regtype AS n FROM regs GROUP BY n ORDER BY n",
                "WITH w AS (SELECT 1) SELECT __s.__k1::regtype AS n FROM (SELECT y::regtype::oid AS __k1 FROM regs GROUP BY 1) AS __s ORDER BY __s.__k1 ",
            ),
            (
                "SELECT y::regtype FROM regs UNION ALL SELECT x::regtype FROM regs ORDER BY 1",
                "SELECT __s.__k1::regtype AS y FROM (SELECT y::regtype::oid AS __k1 FROM regs UNION ALL SELECT x::regtype::oid AS __k1 FROM regs) \
                 AS __s ORDER BY __s.__k1 ",
            ),
            (
                "SELECT n FROM (SELECT y::regtype AS n FROM regs ORDER BY n LIMIT 1) q",
                "SELECT n FROM (SELECT y::regtype AS n FROM regs ORDER BY y + 0 LIMIT 1) q",
            ),
        ] {
            let squeezed = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ").replace(" )", ")").replace("\"n\"", "n").replace("\"y\"", "y").replace("\"count\"", "count");
            assert_eq!(r(sql).as_deref().map(squeezed), Some(squeezed(wanted)), "{sql}");
        }
        for sql in [
            // The statement's own plain keys are `reg_casts`'s.
            "SELECT y::regtype FROM regs ORDER BY 1",
            "SELECT y::regtype, count(*) FROM regs GROUP BY y ORDER BY 2",
            "SELECT DISTINCT y::regtype::text FROM regs ORDER BY 1",
            // Not read: left to be refused.
            "SELECT DISTINCT ON (y) y::regtype FROM regs ORDER BY y::regtype",
            "SELECT DISTINCT y::regtype FROM regs ORDER BY y + 1",
            "SELECT y::regtype FROM regs UNION SELECT 23 ORDER BY 1",
        ] {
            assert_eq!(r(sql), None, "{sql}");
        }
        assert_eq!(rewrite("SELECT DISTINCT o::regclass FROM regs ORDER BY 1", true), Ok(None));
    }
}

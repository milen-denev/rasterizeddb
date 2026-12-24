//! A test of a correlated subquery that groups, limits its rows or is a set
//! operation: `x IN (SELECT max(u.v) FROM u WHERE u.k = t.k)`, `x > ALL
//! (SELECT … GROUP BY u.w)`, `EXISTS (SELECT … HAVING count(*) > 1)`.
//!
//! The passes that run `IN` and `EXISTS` as joins read a plain `SELECT …
//! FROM … WHERE`, and nothing else. Any other is written as the scalar
//! subquery that has the same answer, which is run for each row of the outer
//! query (`rql::correlated`):
//!
//! ```sql
//! (SELECT CASE WHEN bool_or(x > q.v) THEN true
//!              WHEN bool_or((x > q.v) IS NULL) THEN NULL
//!              ELSE false END FROM (…) AS q(v))
//! ```
//!
//! A subquery that reads nothing of the outer query is left: it is run once.

use super::whole_rows::{Column, Kind, Reader, Text, is_temporary, with_edits};
use crate::core::database::Database;
use crate::core::sql_scan::{contains_aggregate_call, contains_ignore_ascii_case, matching_close, operand_start, split_top_level};

/// The most rounds, a test within a tested subquery being one of the next.
const ROUNDS: usize = 32;

/// `sql` with such tests written as scalar subqueries; `None` when it has
/// none.
pub(crate) fn rewrite_in(database: &Database, sql: &str) -> Option<String> {
    // The one SELECT of an UPDATE or a DELETE is a subquery already.
    let write = matches!(sql.trim_start().get(..6), Some(word) if word.eq_ignore_ascii_case("UPDATE") || word.eq_ignore_ascii_case("DELETE"));
    let nests = if write { sql.contains('(') && contains_ignore_ascii_case(sql, b"select") } else { crate::core::rql::subquery::may_nest_select(sql) };
    if !nests || !may_have_one(sql) {
        return None;
    }
    // The outer columns a subquery names bare, by their relation.
    let qualified = crate::core::rql::outer_columns::qualify_columns_in(database, sql);
    let columns_of = |name: &str| -> Option<Vec<Column>> {
        if is_temporary(name) {
            return None;
        }
        let view = database.schema_view(name)?;
        let fields = &view.schema().fields;
        Some(crate::core::rql::nullable::visible_fields(fields).iter().map(|f| Column::new(&f.name, false)).collect())
    };
    let out = rewrite(qualified.as_deref().unwrap_or(sql), &columns_of, &|name| database.is_partitioned(name))?;
    crate::core::rql::prepared::note_rewritten();
    Some(out)
}

/// Whether a test may be of more than a plain subquery.
fn may_have_one(sql: &str) -> bool {
    let has = |word: &[u8]| contains_ignore_ascii_case(sql, word);
    (has(b"exists") || has(b" in") || has(b"any") || has(b"all") || has(b"some"))
        && ([&b"group"[..], b"having", b"limit", b"offset", b"fetch", b"union", b"intersect", b"except", b"distinct on", b"over", b"all", b"any", b"some"]
            .iter()
            .any(|w| has(w))
            || contains_aggregate_call(sql))
}

fn rewrite(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<Column>>, partitioned: &dyn Fn(&str) -> bool) -> Option<String> {
    let mut out: Option<String> = None;
    let mut made = 0usize;
    for _ in 0..ROUNDS {
        let next = {
            let sql = out.as_deref().unwrap_or(sql);
            let reader = Reader::new(Text::new(sql)?, columns_of);
            if out.is_none() && reader.is_any(0, &["CREATE", "ALTER", "DROP", "GRANT"]) && !reader.is(1, "TABLE") {
                return None;
            }
            let split = (0..reader.t.len()).any(|i| matches!(reader.kind(i), Some(Kind::Word | Kind::Quoted)) && reader.name(i).is_some_and(|n| partitioned(&n)));
            let mut edits: Vec<(usize, usize, String)> = Vec::new();
            let mut i = 0;
            while i < reader.t.len() {
                match test_at(&reader, sql, i, split, made + 1) {
                    Some((from, end, text)) if edits.last().is_none_or(|e| e.1 <= from) => {
                        made += 1;
                        i = end;
                        edits.push((from, reader.t[end - 1].end, text));
                    }
                    _ => i += 1,
                }
            }
            if edits.is_empty() {
                break;
            }
            with_edits(sql, edits)
        };
        out = Some(next);
    }
    out
}

/// The test whose keyword is token `i`: the byte it starts at, the token
/// after it, and the scalar subquery with its answer. `n` numbers it.
fn test_at(r: &Reader<'_>, sql: &str, i: usize, split: bool, n: usize) -> Option<(usize, usize, String)> {
    if !r.is_any(i, &["EXISTS", "IN", "ANY", "SOME", "ALL"]) || !r.paren(i + 1) || !r.is(i + 2, "SELECT") {
        return None;
    }
    let (lo, hi) = (i + 2, r.t[i + 1].mate);
    let word = r.t[i];
    let query = r.span(lo, hi);
    let clause = |words: &[&str]| r.find(lo, hi, words);
    if r.is(i, "EXISTS") {
        let having = clause(&["HAVING"]);
        let pages = clause(&["OFFSET", "LIMIT", "FETCH"]);
        let group = clause(&["GROUP"]);
        if (having.is_none() && group.is_none() && clause(&["OFFSET"]).is_none()) || clause(&["FOR"]).is_some() || !is_correlated(r, lo, hi) {
            return None;
        }
        let set = clause(&["UNION", "INTERSECT", "EXCEPT"]);
        if let (Some(having), None, None, None) = (having, group, pages, set) {
            // One group, there or not.
            let from = clause(&["FROM"])?;
            let end = r.find(having + 1, hi, &["ORDER", "WINDOW"]).unwrap_or(hi);
            let text = format!("(SELECT coalesce(({}), false) AS \"exists\" {})", r.span(having + 1, end), r.span(from, having));
            return Some((word.start, hi + 1, text));
        }
        // Names for the columns it gives two of one name.
        let first = super::whole_rows::after_quantifier(r, lo + 1);
        let end = clause(&["FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT"]).unwrap_or(hi);
        let items = r.split(first, end);
        let star = items.iter().any(|&(_, b)| b > 0 && r.kind(b - 1) == Some(Kind::Star));
        let names = if star || items.len() < 2 {
            String::new()
        } else {
            format!("({})", (1..=items.len()).map(|c| format!("__c{c}")).collect::<Vec<_>>().join(", "))
        };
        return Some((word.start, hi + 1, format!("(SELECT count(*) > 0 AS \"exists\" FROM ({query}) AS __q{n}{names})")));
    }
    // The operator, and where it starts.
    let is_in = r.is(i, "IN");
    let negated = is_in && i > 0 && r.is(i - 1, "NOT");
    let before = sql[..if negated { r.t[i - 1].start } else { word.start }].trim_end();
    let (op, op_at) = if is_in {
        ("=", before.len())
    } else {
        let op = ["<>", "!=", "<=", ">=", "=", "<", ">"].into_iter().find(|op| before.ends_with(op))?;
        let at = before.len() - op.len();
        // (`@>=`, `~=`: another operator.)
        if before[..at].ends_with(['<', '>', '=', '!', '~', '@', '#', '&', '|', '?', '-', '+', '*', '/', '%', '^']) {
            return None;
        }
        (op, at)
    };
    let all = r.is(i, "ALL");
    let list_end = clause(&["FROM"]).unwrap_or(hi);
    let list = r.span(lo + 1, list_end);
    let hard = clause(&["GROUP", "HAVING", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT"]).is_some()
        || (r.is(lo + 1, "DISTINCT") && r.is(lo + 2, "ON"))
        || contains_aggregate_call(list)
        || (lo..list_end).any(|k| r.is(k, "OVER") && r.paren(k + 1))
        // The branch per partition does not read a quantifier's subquery.
        || (split && !is_in);
    if !hard || clause(&["FOR"]).is_some() {
        return None;
    }
    // `position('a' IN (SELECT …))` is a call's own.
    if is_in && r.t[i].up != usize::MAX && r.t[i].up > 0 && r.is(r.t[i].up - 1, "POSITION") {
        return None;
    }
    if !is_correlated(r, lo, hi) {
        return None;
    }
    let start = operand_start(sql, op_at)?;
    let operand = sql[start..op_at].trim();
    // An aggregate of the outer query is no value inside of the subquery.
    if operand.is_empty() || contains_ignore_ascii_case(operand, b"select") || contains_aggregate_call(operand) {
        return None;
    }
    let operand = with_relations(r, start, op_at)?;
    let operand = operand.trim();
    let row = match operand.get(..3) {
        Some(word) if word.eq_ignore_ascii_case("ROW") && operand[3..].trim_start().starts_with('(') => operand[3..].trim_start(),
        _ => operand,
    };
    let fields = if row.starts_with('(') && matching_close(row, 0) == Some(row.len() - 1) {
        split_top_level(&row[1..row.len() - 1], b',')
    } else {
        Vec::new()
    };
    let (condition, names) = if fields.len() > 1 {
        let joined = match op {
            "=" => " AND ",
            "<>" | "!=" => " OR ",
            _ => return None,
        };
        let each: Vec<String> = fields.iter().enumerate().map(|(c, f)| format!("{} {op} __q{n}.__v{c}", f.trim())).collect();
        (format!("({})", each.join(joined)), (0..fields.len()).map(|c| format!("__v{c}")).collect::<Vec<_>>().join(", "))
    } else {
        (format!("({operand} {op} __q{n}.__v)"), "__v".to_string())
    };
    // ALL is false by one that is not so, `NOT IN` by one that is.
    let (found, answer, other) = if all {
        (format!("NOT {condition}"), "false", "true")
    } else if negated {
        (condition.clone(), "false", "true")
    } else {
        (condition.clone(), "true", "false")
    };
    let text = format!(
        "(SELECT CASE WHEN bool_or({found}) THEN {answer} WHEN bool_or({condition} IS NULL) THEN NULL ELSE {other} END AS \"?column?\" \
         FROM ({query}) AS __q{n}({names}))"
    );
    Some((start, hi + 1, text))
}

/// Whether the query in `lo..hi` names a relation of a query around it.
fn is_correlated(r: &Reader<'_>, lo: usize, hi: usize) -> bool {
    (lo..hi).any(|i| {
        let named = matches!(r.kind(i), Some(Kind::Word | Kind::Quoted))
            && r.kind(i + 1) == Some(Kind::Dot)
            && !(i > 0 && r.kind(i - 1) == Some(Kind::Dot));
        let Some(name) = r.name(i).filter(|_| named) else { return false };
        for (l, h, here) in r.levels(i) {
            if r.relations(l, h, here).is_some_and(|all| all.iter().any(|m| m.alias == name)) {
                return l < lo;
            }
        }
        false
    })
}

/// The operand written at `from..to`, with its bare columns' relations: it
/// is read a query further in. `None` when one cannot be told.
fn with_relations(r: &Reader<'_>, from: usize, to: usize) -> Option<String> {
    let mut out = String::new();
    let mut at = from;
    for i in 0..r.t.len() {
        let token = r.t[i];
        if token.start < from || token.end > to || !matches!(token.kind, Kind::Word | Kind::Quoted) {
            continue;
        }
        let beside = |k: Option<usize>| k.and_then(|k| r.kind(k)) == Some(Kind::Dot);
        let cast = i > 1 && r.text(i - 1) == ":" && r.text(i - 2) == ":";
        let quoted_next = r.text(i + 1).starts_with('\'') && r.t.get(i + 1).is_some_and(|t| t.end <= to);
        if beside(i.checked_sub(1)) || beside(Some(i + 1)) || cast || quoted_next || r.paren(i + 1) {
            continue;
        }
        if token.kind == Kind::Word && super::outer_columns::KEYWORDS.iter().any(|w| r.text(i).eq_ignore_ascii_case(w)) {
            continue;
        }
        let name = r.name(i)?;
        let mut owner: Option<String> = None;
        for (l, h, here) in r.levels(i) {
            let Some(relations) = r.relations(l, h, here) else { continue };
            let has = |m: &&super::whole_rows::Relation| m.columns.as_ref().is_some_and(|c| c.iter().any(|c| c.name.eq_ignore_ascii_case(&name)));
            let mut of = relations.iter().filter(has);
            match (of.next(), of.next()) {
                (Some(one), None) => owner = Some(one.alias.clone()),
                (Some(_), Some(_)) => return None,
                // Of the one relation whose columns are not known.
                (None, _) => match &relations[..] {
                    [one] if one.columns.is_none() => owner = Some(one.alias.clone()),
                    all if all.iter().any(|m| m.columns.is_none()) => return None,
                    _ => continue,
                },
            }
            break;
        }
        if let Some(owner) = owner {
            out.push_str(&r.sql[at..token.start]);
            out.push_str(&super::whole_rows::identifier(&owner));
            out.push('.');
            at = token.start;
        }
    }
    out.push_str(&r.sql[at..to]);
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::Column;

    fn columns(name: &str) -> Option<Vec<Column>> {
        let names: &[&str] = match name {
            "t" => &["id", "a"],
            "u" => &["id", "tid", "v"],
            _ => return None,
        };
        Some(names.iter().map(|n| Column::new(n, false)).collect())
    }

    #[track_caller]
    fn check(sql: &str, expected: &str) {
        assert_eq!(super::rewrite(sql, &columns, &|n| n == "parts").as_deref().unwrap_or("(as written)"), expected, "{sql}");
    }

    #[test]
    fn a_test_is_the_scalar_subquery_with_its_answer() {
        check(
            "SELECT id FROM t WHERE id IN (SELECT max(u.id) FROM u WHERE u.tid = t.id) AND a > 1",
            "SELECT id FROM t WHERE (SELECT CASE WHEN bool_or((t.id = __q1.__v)) THEN true WHEN bool_or((t.id = __q1.__v) IS NULL) THEN NULL \
             ELSE false END AS \"?column?\" FROM (SELECT max(u.id) FROM u WHERE u.tid = t.id) AS __q1(__v)) AND a > 1",
        );
        check(
            "SELECT id FROM t WHERE a + 1 > ALL (SELECT u.v FROM u WHERE u.tid = t.id LIMIT 2)",
            "SELECT id FROM t WHERE (SELECT CASE WHEN bool_or(NOT (t.a + 1 > __q1.__v)) THEN false WHEN bool_or((t.a + 1 > __q1.__v) IS NULL) \
             THEN NULL ELSE true END AS \"?column?\" FROM (SELECT u.v FROM u WHERE u.tid = t.id LIMIT 2) AS __q1(__v))",
        );
        check(
            "SELECT id FROM t WHERE (id, a) NOT IN (SELECT u.tid, max(u.v) FROM u WHERE u.tid = t.id GROUP BY u.tid)",
            "SELECT id FROM t WHERE (SELECT CASE WHEN bool_or((t.id = __q1.__v0 AND t.a = __q1.__v1)) THEN false \
             WHEN bool_or((t.id = __q1.__v0 AND t.a = __q1.__v1) IS NULL) THEN NULL ELSE true END AS \"?column?\" \
             FROM (SELECT u.tid, max(u.v) FROM u WHERE u.tid = t.id GROUP BY u.tid) AS __q1(__v0, __v1))",
        );
        check(
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id HAVING count(*) > 1)",
            "SELECT id FROM t WHERE (SELECT coalesce((count(*) > 1), false) AS \"exists\" FROM u WHERE u.tid = t.id)",
        );
        check(
            "SELECT id FROM t WHERE NOT EXISTS (SELECT 1, 1 FROM u WHERE u.tid = t.id GROUP BY u.v)",
            "SELECT id FROM t WHERE NOT (SELECT count(*) > 0 AS \"exists\" FROM (SELECT 1, 1 FROM u WHERE u.tid = t.id GROUP BY u.v) AS __q1(__c1, __c2))",
        );
    }

    #[test]
    fn a_plain_or_an_uncorrelated_one_is_left() {
        for sql in [
            "SELECT id FROM t WHERE id IN (SELECT u.tid FROM u WHERE u.v = t.a)",
            "SELECT id FROM t WHERE id IN (SELECT max(u.tid) FROM u)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id LIMIT 1)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u t WHERE t.tid = 1 GROUP BY t.v)",
            "SELECT id FROM t WHERE a > ALL (SELECT u.v FROM u WHERE u.tid = t.id)",
            "SELECT max(a) FROM t GROUP BY id HAVING max(a) IN (SELECT max(u.v) FROM u WHERE u.tid = t.id)",
        ] {
            check(sql, "(as written)");
        }
    }
}

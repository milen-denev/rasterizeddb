//! `UPDATE` and `DELETE … WHERE CURRENT OF cursor`, as text: which tables a
//! cursor's rows are rows of, and where a statement names the row a cursor is
//! on. `cursors` keeps the rows, with what names each in its table, and writes
//! that in the condition's place.

use std::ops::Range;

use crate::core::rql::lock_set::{
    Tok, column_key, find_at_depth, is_kw, label_of, locked_relations, query_around, relation_span_at, skip_alias, tokens_spanned,
};

/// A table a cursor's query reads, and the name its columns go by there.
#[derive(Debug, PartialEq)]
pub(super) struct Source {
    pub(super) table: String,
    pub(super) label: String,
}

/// What the rows of a cursor's query are.
#[derive(Debug, PartialEq)]
pub(super) enum Shape {
    /// None is one row of a table: a group, a `DISTINCT` row, a pair of rows.
    Made,
    /// Not told from its text here.
    Unread,
    Rows {
        sources: Vec<Source>,
        /// Where the select list ends.
        list_end: usize,
        /// The list is `*`, of one table.
        star: bool,
        /// The rows are locked (`FOR UPDATE`, `FOR SHARE`).
        locked: bool,
    },
}

/// Calls that make one row of many, and the word that makes a call one over
/// a window.
const OF_MANY: &[&str] = &[
    "over", "count", "sum", "avg", "min", "max", "array_agg", "string_agg", "bool_and", "bool_or", "every", "json_agg",
    "jsonb_agg", "json_object_agg", "jsonb_object_agg", "stddev", "stddev_pop", "stddev_samp", "variance", "var_pop",
    "var_samp", "bit_and", "bit_or", "bit_xor", "any_value", "xmlagg",
];

/// Calls, types and words before a parenthesis that make a value of one row.
/// Any other call may be an aggregate, a database's own among them.
const OF_ONE: &[&str] = &[
    "lower", "upper", "coalesce", "cast", "concat", "concat_ws", "round", "abs", "ceil", "floor", "trunc", "mod", "length",
    "char_length", "octet_length", "trim", "btrim", "ltrim", "rtrim", "substring", "substr", "replace", "left", "right",
    "position", "strpos", "split_part", "lpad", "rpad", "to_char", "to_date", "to_timestamp", "to_number", "extract",
    "date_part", "date_trunc", "age", "now", "nullif", "greatest", "least", "md5", "row_to_json", "to_json", "to_jsonb",
    "numeric", "decimal", "varchar", "char", "character", "varying", "bit", "timestamp", "timestamptz", "time", "interval",
    "in", "and", "or", "not", "case", "when", "then", "else", "any", "all", "some", "like", "ilike", "between", "is",
];

/// What the rows of `query` are.
pub(super) fn shape(query: &str) -> Shape {
    let (toks, spans) = tokens_spanned(query);
    let all = 0..toks.len();
    if !toks.first().is_some_and(|t| is_kw(t, "SELECT")) {
        return Shape::Unread;
    }
    let clause = |kw: &str| find_at_depth(&toks, all.clone(), |i| is_kw(&toks[i], kw));
    if toks.get(1).is_some_and(|t| is_kw(t, "DISTINCT")) || ["GROUP", "HAVING", "INTERSECT", "EXCEPT"].iter().any(|kw| clause(kw).is_some()) {
        return Shape::Made;
    }
    if clause("UNION").is_some() {
        return Shape::Unread;
    }
    let Some(from) = find_at_depth(&toks, all.clone(), |i| is_kw(&toks[i], "FROM") && i > 0 && !is_kw(&toks[i - 1], "DISTINCT")) else {
        return Shape::Made;
    };
    if from < 2 {
        return Shape::Unread;
    }
    let list = &toks[1..from];
    let mut unknown = false;
    for (i, t) in list.iter().enumerate() {
        let Tok::Word { text, quoted } = t else { continue };
        if list.get(i + 1) != Some(&Tok::Punct('(')) {
            continue;
        }
        let name = column_key(text, *quoted);
        if OF_MANY.contains(&name.as_str()) {
            return Shape::Made;
        }
        unknown |= !OF_ONE.contains(&name.as_str());
    }
    if unknown {
        return Shape::Unread;
    }
    let locked = locked_relations(query);
    let list_end = spans[from - 1].end;
    let alone = relation_span_at(&toks, from + 1).filter(|(_, _, next)| {
        let after = toks.get(skip_alias(&toks, *next));
        after.is_none_or(|t| {
            *t == Tok::Punct(';') || ["WHERE", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"].iter().any(|kw| is_kw(t, kw))
        })
    });
    let (sources, star) = match alone {
        Some((table, _, next)) => {
            let label = label_of(&toks, next, &table);
            (vec![Source { table, label }], matches!(list, [Tok::Punct('*')]))
        }
        // The tables of a join, where it locks them. A query inside it has
        // names of its own.
        None if !locked.is_empty() => {
            if toks.iter().filter(|t| is_kw(t, "SELECT")).count() != 1 {
                return Shape::Unread;
            }
            (locked.iter().map(|(table, label)| Source { table: table.clone(), label: label.clone() }).collect(), false)
        }
        None if relation_span_at(&toks, from + 1).is_none() => return Shape::Unread,
        None => return Shape::Made,
    };
    Shape::Rows { sources, list_end, star, locked: !locked.is_empty() }
}

/// A write whose row a cursor is on.
#[derive(Debug, PartialEq)]
pub(super) struct Place {
    /// `WHERE CURRENT OF c`.
    pub(super) span: Range<usize>,
    pub(super) cursor: String,
    /// The table written, and the name its columns go by.
    pub(super) table: String,
    pub(super) label: String,
    /// Another table is read beside it (`FROM`, `USING`).
    pub(super) joined: bool,
    /// The columns an `UPDATE` sets.
    pub(super) assigned: Vec<String>,
}

/// The first write of `stmt` with `WHERE CURRENT OF`. The error: what
/// PostgreSQL says of a condition with more to it.
pub(super) fn place(stmt: &str) -> Option<Result<Place, String>> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"CURRENT") {
        return None;
    }
    let (toks, spans) = tokens_spanned(stmt);
    let word = |i: usize, kw: &str| toks.get(i).is_some_and(|t| is_kw(t, kw));
    let at = (0..toks.len()).find(|&i| {
        word(i, "WHERE") && word(i + 1, "CURRENT") && word(i + 2, "OF") && matches!(toks.get(i + 3), Some(Tok::Word { .. }))
    })?;
    let Some(Tok::Word { text, quoted }) = toks.get(at + 3) else { return None };
    let cursor = column_key(text, *quoted);
    // The write it is the condition of.
    let around = query_around(&toks, at);
    let mut verb = None;
    let mut from = around.start;
    while let Some(i) = find_at_depth(&toks, from..at, |i| word(i, "UPDATE") || word(i, "DELETE")) {
        verb = Some(i);
        from = i + 1;
    }
    let verb = verb?;
    let updates = word(verb, "UPDATE");
    let (table, _, next) = relation_span_at(&toks, if updates { verb + 1 } else { verb + 2 })?;
    if let Some(more) = toks.get(at + 4)
        && !(matches!(more, Tok::Punct(')') | Tok::Punct(';')) || is_kw(more, "RETURNING"))
    {
        return Some(Err(format!("syntax error at or near \"{}\"", &stmt[spans[at + 4].clone()])));
    }
    let set = if updates { find_at_depth(&toks, next..at, |i| word(i, "SET")) } else { None };
    let assigned = set.map_or_else(Vec::new, |set| assigned(&toks[set + 1..at]));
    let joins = if updates { "FROM" } else { "USING" };
    let joined = find_at_depth(&toks, next..at, |i| word(i, joins) && !word(i.wrapping_sub(1), "DISTINCT")).is_some();
    let label = label_of(&toks, next, &table);
    Some(Ok(Place { span: spans[at].start..spans[at + 3].end, cursor, table, label, joined, assigned }))
}

/// The columns the `SET` list `toks` gives values.
fn assigned(toks: &[Tok<'_>]) -> Vec<String> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    // Before an assignment's `=`: its column, or its list of them.
    let mut naming = true;
    for (i, t) in toks.iter().enumerate() {
        match t {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    naming = false;
                }
            }
            Tok::Punct(',') if depth == 0 => naming = true,
            Tok::Word { text, quoted } if naming && depth <= 1 => {
                out.push(column_key(text, *quoted));
                if depth == 0 && toks.get(i + 1) != Some(&Tok::Punct('.')) {
                    naming = false;
                }
            }
            _ => {}
        }
    }
    out
}

/// `stmt` for one who asks what it answers with: the row is found when it
/// runs, and may be any until then. `None` for a statement without one.
pub(super) fn without_place(stmt: &str) -> Option<String> {
    let mut text: Option<String> = None;
    while let Some(Ok(place)) = self::place(text.as_deref().unwrap_or(stmt)) {
        let mut next = text.take().unwrap_or_else(|| stmt.to_string());
        next.replace_range(place.span, "WHERE TRUE");
        text = Some(next);
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_rows_of_a_query() {
        let rows = |sql: &str| match shape(sql) {
            Shape::Rows { sources, list_end, star, locked } => {
                let names: Vec<String> = sources.into_iter().map(|s| format!("{}={}", s.table, s.label)).collect();
                format!("{} [{}] {star} {locked}", names.join(","), &sql[..list_end])
            }
            other => format!("{other:?}"),
        };
        for (sql, want) in [
            ("SELECT v FROM t", "t=t [SELECT v] false false"),
            ("SELECT * FROM t AS a WHERE x IN (SELECT max(y) FROM u) ORDER BY v LIMIT 3", "t=a [SELECT *] true false"),
            ("SELECT lower(v), id -- the key\n FROM s.t FOR UPDATE", "t=t [SELECT lower(v), id] false true"),
            ("SELECT a.v FROM t a JOIN u b ON a.id = b.id FOR UPDATE OF b", "u=b [SELECT a.v] false true"),
            ("SELECT a.v FROM t a, t b", "Made"),
            ("SELECT count(*) FROM t", "Made"),
            ("SELECT v, sum(id) OVER () FROM t", "Made"),
            ("SELECT DISTINCT v FROM t", "Made"),
            ("SELECT v FROM t WHERE a IS DISTINCT FROM b", "t=t [SELECT v] false false"),
            ("SELECT v FROM t GROUP BY v", "Made"),
            ("SELECT mine(v) FROM t", "Unread"),
            ("SELECT v FROM t UNION ALL SELECT 'x'", "Unread"),
            ("SELECT v FROM (SELECT * FROM t) q", "Unread"),
            ("WITH q AS (SELECT 1) SELECT * FROM q", "Unread"),
            ("SELECT 1", "Made"),
        ] {
            assert_eq!(rows(sql), want, "{sql}");
        }
    }

    #[test]
    fn where_a_write_names_a_cursors_row() {
        let at = |sql: &str| {
            place(sql).map(|p| {
                p.map(|p| format!("{}|{}|{}={}|{}|{}", &sql[p.span], p.cursor, p.table, p.label, p.joined, p.assigned.join(",")))
            })
        };
        for (sql, want) in [
            ("UPDATE t SET v = 'x' WHERE CURRENT OF c", "WHERE CURRENT OF c|c|t=t|false|v"),
            (
                "update only t z set (a, b) = (1, z.c), d = f(e, g) from u where current of \"C\" returning id;",
                "where current of \"C\"|C|t=z|true|a,b,d",
            ),
            ("DELETE FROM t USING u WHERE CURRENT OF C", "WHERE CURRENT OF C|c|t=t|true|"),
            ("WITH q AS (DELETE FROM t WHERE CURRENT OF c RETURNING id) SELECT * FROM q", "WHERE CURRENT OF c|c|t=t|false|"),
        ] {
            assert_eq!(at(sql).unwrap().unwrap(), want, "{sql}");
        }
        assert_eq!(at("UPDATE t SET v = 1 WHERE CURRENT OF c AND id = 1").unwrap().unwrap_err(), "syntax error at or near \"AND\"");
        assert_eq!(at("SELECT * FROM t WHERE current = 1"), None);
        assert_eq!(at("UPDATE t SET v = 'WHERE CURRENT OF c' WHERE id = 1"), None);
        assert_eq!(without_place("UPDATE t SET v = 1 WHERE CURRENT OF c RETURNING v").unwrap(), "UPDATE t SET v = 1 WHERE TRUE RETURNING v");
    }
}

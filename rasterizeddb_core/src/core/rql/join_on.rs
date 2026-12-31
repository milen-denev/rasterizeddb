//! A join condition whose operand is an expression, answered by the
//! column-to-column hash join the planner already has.
//!
//! The planner joins on equalities between two columns. An operand that is an
//! expression over one relation (`b.id::text`, `a.n + 1`, `lower(b.v)`) is
//! computed by a derived table standing in for that relation, so
//!
//! ```sql
//! SELECT * FROM t a JOIN u b ON a.g = b.id::text
//! ```
//!
//! is answered as
//!
//! ```sql
//! SELECT a."id", a."g", b."id", b."v" FROM t a
//!   JOIN (SELECT "id", "v", b.id::text AS __j0 FROM u b) b ON a.g = b.__j0
//! ```
//!
//! The derived table has the relation's rows and columns plus the computed
//! one, under the relation's own label, so every other reference reads as it
//! did. A `*` or `b.*` is expanded so the computed column is not shown. It was
//! refused ("column 'id::text' not found in relation 'b'").
//!
//! Left alone, keeping what it did before: an `OR`, an operand reading two
//! relations, a relation whose columns are not known here (a CTE, a derived
//! table), a comma-separated `FROM`, and a statement other than `SELECT`.

use crate::core::rql::join::{JoinKind, RelationRef, find_keyword, parse_from_clause, split_conjuncts};
use crate::core::rql::window_join::{is_bare_reference, matching_paren, replace_references};

/// The columns of a table, by its name.
type ColumnsOf<'a> = &'a dyn Fn(&str) -> Option<Vec<String>>;

/// The nondeterministic collation of a table's column, when it has one.
type StrengthOf<'a> = &'a dyn Fn(&str, &str) -> Option<crate::core::rql::collation::Strength>;

const CLAUSE_ENDS: &[&str] = &[
    "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "WINDOW", "UNION", "INTERSECT", "EXCEPT",
];

const JOIN_WORDS: &[&str] = &["LEFT", "RIGHT", "FULL", "INNER", "CROSS", "OUTER", "NATURAL"];

/// The relation an `ON` condition names from another item of its comma-separated
/// `FROM` list: `FROM a, b JOIN c ON c.x = a.y`. A comma binds more loosely
/// than JOIN, so `a` is no relation of that join, and PostgreSQL refuses it
/// (42P01); joined left to right it was answered. In every query of `sql`.
pub(crate) fn names_another_item(sql: &str) -> Option<String> {
    crate::core::stack_limit::must();
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"join") || !sql.contains(',') {
        return None;
    }
    // Each query in parentheses, then those outside them.
    let bytes = sql.as_bytes();
    let mut outside = String::with_capacity(sql.len());
    let mut copied = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i).or_else(|| crate::core::sql_scan::skip_comment(bytes, i)) {
            let end = end.max(i + 1);
            // Neither a string (a function's body among them) nor a comment
            // names a relation, and the scans below do not step over both.
            if bytes[i] != b'"' {
                outside.push_str(&sql[copied..i]);
                outside.push_str(" '' ");
                copied = end;
            }
            i = end;
            continue;
        }
        let query = bytes[i] == b'('
            && ["SELECT", "WITH"].iter().any(|k| crate::core::sql_scan::starts_with_keyword(sql[i + 1..].trim_start(), k));
        if query && let Some(close) = crate::core::sql_scan::matching_close(sql, i) {
            if let Some(found) = names_another_item(&sql[i + 1..close]) {
                return Some(found);
            }
            // What the query holds is its own.
            outside.push_str(&sql[copied..i]);
            outside.push_str("(SELECT 1)");
            copied = close + 1;
            i = close + 1;
            continue;
        }
        i += 1;
    }
    outside.push_str(&sql[copied..]);
    let mut at = 0usize;
    while let Some(from) = find_keyword(&outside, "FROM", at) {
        let start = from + "FROM".len();
        let end = CLAUSE_ENDS.iter().filter_map(|k| find_keyword(&outside, k, start)).min().unwrap_or(outside.len());
        at = end;
        let items = crate::core::sql_scan::split_top_level(&outside[start..end], b',');
        if items.len() < 2 {
            continue;
        }
        let labels: Vec<Vec<String>> = items
            .iter()
            .map(|item| crate::core::rql::join_write::source_relations(item).into_iter().map(|r| r.label).collect())
            .collect();
        let has = |labels: &[String], name: &str| labels.iter().any(|l| l.eq_ignore_ascii_case(name));
        for (k, item) in items.iter().enumerate() {
            for on in crate::core::rql::join::on_segments(item) {
                for reference in crate::core::rql::executor::qualified_ref_spans(on) {
                    let name = reference.qualifier;
                    if !has(&labels[k], &name) && labels.iter().any(|other| has(other, &name)) {
                        return Some(name);
                    }
                }
            }
        }
    }
    None
}

/// [`rewrite_with`] where no column has a collation.
#[cfg(test)]
fn rewrite_statement(sql: &str, columns_of: &dyn Fn(&str) -> Option<Vec<String>>) -> Option<String> {
    rewrite_with(sql, columns_of, &|_, _| None)
}

/// The rewritten statement, or `None` when `sql` has no join operand to
/// compute or cannot be rewritten faithfully. A join on a column with a
/// nondeterministic collation and one compared otherwise is on the keys (or
/// the bytes) of both (`collation_given::joined_sides`). `strength_of` tells a
/// table's column.
pub(crate) fn rewrite_with(sql: &str, columns_of: ColumnsOf<'_>, strength_of: StrengthOf<'_>) -> Option<String> {
    rewrite(sql, columns_of, strength_of, false)
}

/// [`rewrite_with`] of a client's whole statement: a derived table has
/// the columns of its relation that the statement names, and all of them only
/// where it reads whole rows ([`named_of`]). What the statement reads is
/// asked of its role by this text: with every column listed, a role granted
/// some of them was refused for one it never named.
pub(crate) fn rewrite_client_statement(sql: &str, columns_of: ColumnsOf<'_>, strength_of: StrengthOf<'_>) -> Option<String> {
    rewrite(sql, columns_of, strength_of, true)
}

fn rewrite(sql: &str, columns_of: ColumnsOf<'_>, strength_of: StrengthOf<'_>, named_only: bool) -> Option<String> {
    if !sql.to_ascii_uppercase().contains("JOIN") {
        return None;
    }
    let trimmed = sql.trim().trim_end_matches(';').trim_end();
    if crate::core::rql::cte::has_with_clause(trimmed) {
        return None;
    }
    rewrite_select(trimmed, columns_of, strength_of, named_only)
}

/// The nondeterministic collation of the column `column` of `table`, if any.
pub(crate) fn strength_in(
    database: &crate::core::database::Database,
    table: &str,
    column: &str,
) -> Option<crate::core::rql::collation::Strength> {
    use crate::core::rql::collation;
    let view = database.schema_view(table.trim_matches('"'))?;
    Some(collation::of(column, &view.schema().fields)).filter(|strength| !strength.is_binary())
}

/// Those of `columns`, the relation's that `sql` calls `label`, that `sql`
/// may read: every one that a word of it spells, whatever that word stands
/// for. All of them where it has a `*` (`count(*)` aside) or may read a whole
/// row (`row_to_json(b)`): where the label stands without a `.` behind it
/// anywhere but where it is given.
fn named_of(sql: &str, label: &str, columns: &[String]) -> Vec<String> {
    use crate::core::rql::lock_set::{Tok, named_words, tokens_spanned, word_text};
    use crate::core::rql::nullable::TICK_DIGIT_PREFIX;
    let (toks, _) = tokens_spanned(sql);
    let labels = toks
        .iter()
        .enumerate()
        .filter(|(i, t)| {
            matches!(t, Tok::Word { text, quoted } if word_text(text, *quoted).eq_ignore_ascii_case(label))
                && toks.get(i + 1) != Some(&Tok::Punct('.'))
        })
        .count();
    if labels != 1 || crate::pgwire::privilege_statements::star_outside_count(sql) {
        return columns.to_vec();
    }
    let plain = |name: &str| name.replace(crate::core::sql_scan::SPACE_IN_NAME, " ");
    let words: Vec<String> = named_words(sql).into_iter().filter(|w| !w.alias).map(|w| plain(&w.name)).collect();
    let named = |column: &str| words.iter().any(|w| w.eq_ignore_ascii_case(&plain(column)));
    columns
        .iter()
        .filter(|c| {
            named(c)
                // A time column's 100 ns digit goes with it.
                || crate::core::rql::nullable::is_tick_digit(c) && named(&c[TICK_DIGIT_PREFIX.len()..])
                || c.as_str() == crate::core::rql::row_version::COLUMN && named("xmin")
        })
        .cloned()
        .collect()
}

fn starts_with_word(text: &str, word: &str) -> bool {
    let t = text.trim_start();
    t.get(..word.len()).is_some_and(|h| h.eq_ignore_ascii_case(word))
        && !t[word.len()..].starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
}

fn rewrite_select(sql: &str, columns_of: ColumnsOf<'_>, strength_of: StrengthOf<'_>, named_only: bool) -> Option<String> {
    crate::core::stack_limit::must();
    if !starts_with_word(sql, "SELECT") {
        return None;
    }
    let lead = sql.len() - sql.trim_start().len();
    let list_at = lead + "SELECT".len();
    let from_at = find_keyword(sql, "FROM", list_at)?;
    let source_at = from_at + "FROM".len();
    let source_end = CLAUSE_ENDS
        .iter()
        .filter_map(|w| find_keyword(sql, w, source_at))
        .min()
        .unwrap_or(sql.len());
    let source = &sql[source_at..source_end];

    // A `FROM` that is one derived table (a window over a join, rewritten
    // first): its own `SELECT` is where the join is.
    if find_keyword(source, "JOIN", 0).is_none() {
        let t = source.trim_start();
        if !t.starts_with('(') {
            return None;
        }
        let open = source.len() - t.len();
        let close = matching_paren(source, open)?;
        let inner = rewrite_select(&source[open + 1..close], columns_of, strength_of, named_only)?;
        return Some(format!(
            "{}{}{}{}",
            &sql[..source_at],
            &source[..open + 1],
            inner,
            &sql[source_at + close..]
        ));
    }
    // `FROM a, b, c LEFT JOIN x ON x.k = <expression over a>` (a correlated
    // subquery's `LATERAL` item over a comma join, TPC-H Q17 and Q21): the
    // commas as the cross joins they are, which the planner keys from the
    // WHERE as it keys a comma join. Left as it was, the operand was never
    // computed and the join tested every pair (past its memory budget).
    // Only when something is computed: otherwise the text stays as written.
    let pieces = crate::core::rql::lexer_ct::split_definitions(source);
    if pieces.len() > 1 {
        // `a, b RIGHT JOIN c` pads `c`'s unmatched rows once for every row
        // of `a`; `(a CROSS JOIN b) RIGHT JOIN c` once.
        if pieces.iter().any(|p| p.trim().is_empty())
            || ["RIGHT", "FULL"].iter().any(|w| find_keyword(source, w, 0).is_some())
        {
            return None;
        }
        let crossed = pieces.iter().map(|p| p.trim()).collect::<Vec<_>>().join(" CROSS JOIN ");
        let respelled = format!("{} {} {}", &sql[..source_at], crossed, &sql[source_end..]);
        return rewrite_select(&respelled, columns_of, strength_of, named_only);
    }

    // The relations, in order, and where each one's text and `ON` are.
    let relations = parse_from_clause(source.trim()).ok()?;
    let segments = segments(source)?;
    if segments.len() != relations.len() {
        return None;
    }
    let known: Vec<(String, Option<Vec<String>>)> =
        relations.iter().map(|r| (r.label.clone(), columns_of(&r.table))).collect();
    let all_known: Vec<(String, Vec<String>)> =
        known.iter().filter_map(|(l, c)| c.clone().map(|c| (l.clone(), c))).collect();

    // Each relation's computed operands, and each ON condition rewritten.
    let mut computed: Vec<Vec<String>> = vec![Vec::new(); relations.len()];
    let mut conditions: Vec<Option<String>> = vec![None; relations.len()];
    let mut next = 0usize;
    for (i, segment) in segments.iter().enumerate() {
        let Some((_, on)) = segment.on else { continue };
        let condition = &source[on.0..on.1];
        if find_keyword(condition, "OR", 0).is_some() {
            continue;
        }
        let mut terms = Vec::new();
        let mut changed = false;
        for term in split_conjuncts(condition).into_iter().flat_map(row_equality_as_pairs) {
            let term = term.trim();
            let Some(eq) = top_level_equals(term) else {
                terms.push(term.to_string());
                continue;
            };
            let sides = [term[..eq].trim(), term[eq + 1..].trim()];
            // `x = ANY (b.arr)` is a quantified comparison, not an equality
            // with an operand to compute: as `b.__j0 = ANY (b.arr)` its
            // derived table failed ("function 'ANY' is not supported yet"),
            // and so did a key of it (`__rdb_ci_key(any(b.arr))`).
            if sides.iter().any(|side| ["ANY", "SOME", "ALL"].iter().any(|q| starts_with_word(side, q))) {
                terms.push(term.to_string());
                continue;
            }
            let of_reference = |reference: &str| {
                let (label, column) = reference.rsplit_once('.')?;
                let label = label.trim_matches('"');
                let relation = relations.iter().find(|r| r.label.trim_matches('"').eq_ignore_ascii_case(label))?;
                strength_of(&relation.table, column.trim_matches('"'))
            };
            // Arrays made of texts with such a collation: a computed column
            // has their bytes, so their keys are, or the evaluator reads the
            // condition as it stands.
            let mut strengths = Vec::new();
            if sides.iter().any(|side| makes_an_array(side)) {
                let mut refs = Vec::new();
                for side in sides {
                    let _ = replace_references(side, &all_known, &mut refs);
                }
                strengths.extend(refs.iter().filter_map(|r| of_reference(r)).filter(|strength| !strength.orders_only()));
            }
            let alike = match strengths.first() {
                None => crate::core::rql::collation_given::joined_sides(sides, &|side| is_bare_reference(side).then(|| of_reference(side)).flatten()),
                Some(strength)
                    if strengths.iter().all(|other| other == strength)
                        && sides.iter().all(|side| is_bare_reference(side) || is_array_of_plain_items(side))
                        && matches!(sides.map(|side| owner(side, &all_known)), [Some(a), Some(b)] if a != b) =>
                {
                    Some(sides.map(|side| crate::core::rql::collation_given::keys_of_array(side, *strength)))
                }
                Some(_) => {
                    terms.push(term.to_string());
                    continue;
                }
            };
            let sides = match &alike {
                Some([left, right]) => [left.as_str(), right.as_str()],
                None => sides,
            };
            let owners = sides.map(|side| owner(side, &all_known).and_then(|at| relations.iter().position(|r| r.label == all_known[at].0)));
            let mut rewritten = [sides[0].to_string(), sides[1].to_string()];
            // Not a name a relation already has: one materialised from an
            // earlier rewrite carries its `__j0` (`lateral`, two items keyed
            // on one outer relation).
            let mut fresh = || loop {
                let candidate = format!("__j{next}");
                next += 1;
                if !all_known.iter().any(|(_, cols)| cols.iter().any(|c| c.eq_ignore_ascii_case(&candidate))) {
                    break candidate;
                }
            };
            // An operand with a value for a row its relation has none of:
            // `y.r` is NULL where an earlier `LEFT JOIN y` matched nothing,
            // and `coalesce(y.r, 3)` is 3 there, which no row of y's copy
            // can hold.
            let mut without_row: Option<(usize, String)> = None;
            let computes = |k: usize| match (owners[k], owners[1 - k]) {
                (Some(rel), Some(other)) => rel != other && !is_bare_reference(sides[k]) && known[rel].1.is_some(),
                _ => false,
            };
            // (Not the key of a `LATERAL` item, `rql::lateral`: that pass
            // answers for a row that matched nothing itself, and its join on
            // the key alone is a hash join; with the `OR` it tested every
            // pair, 2.4 s where it takes 20 ms.)
            let of_no_row = |k: usize| {
                if sides[1 - k].contains(".__lat_k") {
                    return None;
                }
                let rel = owners[k].filter(|&rel| computes(k) && may_be_padded(&relations, rel, i))?;
                may_have_a_value_for_null(sides[k]).then(|| (rel, sides[k]))
            };
            if let (Some(_), Some(_)) = (of_no_row(0), of_no_row(1)) {
                terms.push(term.to_string());
                continue;
            }
            for k in 0..2 {
                if !computes(k) {
                    continue;
                }
                let Some(rel) = owners[k] else { continue };
                if of_no_row(k).is_some() {
                    // The value for no row stands in the relation being
                    // joined, which has one wherever the condition is asked.
                    let (Some(_), Some(value)) = (known[i].1.as_ref(), over_nulls(sides[k], &all_known)) else {
                        return None;
                    };
                    let (present, constant) = (fresh(), fresh());
                    computed[rel].push(format!("1 AS {present}"));
                    computed[i].push(format!("{value} AS {constant}"));
                    without_row =
                        Some((k, format!("{}.{present} IS NULL AND {{}} = {}.{constant}", relations[rel].label, relations[i].label)));
                }
                let name = fresh();
                computed[rel].push(format!("{} AS {name}", sides[k]));
                rewritten[k] = format!("{}.{name}", relations[rel].label);
                changed = true;
            }
            let equal = format!("{} = {}", rewritten[0], rewritten[1]);
            terms.push(match without_row {
                Some((k, otherwise)) => format!("({equal} OR ({}))", otherwise.replacen("{}", &rewritten[1 - k], 1)),
                None => equal,
            });
        }
        if changed {
            conditions[i] = Some(terms.join(" AND "));
        }
    }
    if computed.iter().all(|c| c.is_empty()) {
        return None;
    }

    // The source, each relation with computed operands as a derived table.
    let mut out_source = String::with_capacity(source.len() + 64);
    let mut copied = 0usize;
    for (i, segment) in segments.iter().enumerate() {
        if !computed[i].is_empty() {
            let mut columns = known[i].1.clone()?;
            if named_only {
                columns = named_of(sql, &relations[i].label, &columns);
            }
            // A hidden column the copy carries (a time column's 100 ns
            // digit, `cte::carried_hidden_columns`) is not a select item by
            // its name: read as a value, and named as it was. (Not a row's
            // version: `cte::whole_rows_with_hidden`.)
            let mut items: Vec<String> = columns
                .iter()
                .filter(|c| *c != crate::core::rql::row_version::COLUMN)
                .map(|c| {
                    if crate::core::rql::nullable::is_hidden(c) {
                        format!("CAST({}.{} AS smallint) AS {}", relations[i].label, quote(c), quote(c))
                    } else {
                        quote(c)
                    }
                })
                .collect();
            items.extend(computed[i].iter().cloned());
            let span = &source[segment.relation.0..segment.relation.1];
            out_source.push_str(&source[copied..segment.relation.0]);
            out_source.push_str(&span[..span.len() - span.trim_start().len()]);
            out_source.push_str(&format!("(SELECT {} FROM {}) {}", items.join(", "), span.trim(), relations[i].label));
            out_source.push_str(&span[span.trim_end().len()..]);
            copied = segment.relation.1;
        }
        if let (Some(condition), Some((_, on))) = (&conditions[i], segment.on) {
            let span = &source[on.0..on.1];
            out_source.push_str(&source[copied..on.0]);
            out_source.push_str(&span[..span.len() - span.trim_start().len()]);
            out_source.push_str(condition);
            out_source.push_str(&span[span.trim_end().len()..]);
            copied = on.1;
        }
    }
    out_source.push_str(&source[copied..]);

    // `*` and `x.*` without the computed columns.
    let list = &sql[list_at..from_at];
    let items = crate::core::rql::lexer_ct::split_definitions(list);
    let mut out_items = Vec::with_capacity(items.len());
    for raw in &items {
        let raw = raw.trim();
        let qualifier = if raw == "*" {
            Some(None)
        } else {
            raw.strip_suffix(".*").map(|q| Some(q.trim().trim_matches('"')))
        };
        let Some(qualifier) = qualifier else {
            out_items.push(raw.to_string());
            continue;
        };
        let mut expanded = Vec::new();
        for (i, (label, columns)) in known.iter().enumerate() {
            if qualifier.is_some_and(|q| !q.eq_ignore_ascii_case(label)) {
                continue;
            }
            if computed[i].is_empty() && qualifier.is_some() {
                expanded.push(raw.to_string());
                continue;
            }
            // Not the hidden columns the copy carries beside them (a time
            // column's 100 ns digit): a star never shows those.
            for c in columns.as_ref()?.iter().filter(|c| !crate::core::rql::nullable::is_hidden(c)) {
                expanded.push(format!("{label}.{}", quote(c)));
            }
        }
        if expanded.is_empty() {
            return None;
        }
        out_items.push(expanded.join(", "));
    }
    Some(format!(
        "{} {} FROM {}{}{}",
        &sql[..list_at],
        out_items.join(", "),
        out_source.trim(),
        if source_end < sql.len() { " " } else { "" },
        sql[source_end..].trim_start()
    ))
}

/// `(a.x, a.y) = (b.x, b.y)` as an equality for each pair, as a row is no
/// operand to compute; any other condition as it is.
fn row_equality_as_pairs(term: String) -> Vec<String> {
    let Ok(expanded) = crate::core::tokenizer::predicate_rewrite::expand_row_value_comparisons(&term) else {
        return vec![term];
    };
    if expanded == term {
        return vec![term];
    }
    if expanded.starts_with('(') && matching_paren(&expanded, 0) == Some(expanded.len() - 1) {
        let pairs = split_conjuncts(&expanded[1..expanded.len() - 1]);
        if pairs.len() > 1 {
            return pairs;
        }
    }
    vec![expanded]
}

/// Whether the rows the `ON` of relation `at` is asked for may have none of
/// `rel`: the optional side of a join before it.
fn may_be_padded(relations: &[RelationRef], rel: usize, at: usize) -> bool {
    let kind = |r: usize| relations[r].join.as_ref().map(|j| j.kind);
    rel < at
        && (matches!(kind(rel), Some(JoinKind::Left | JoinKind::Full))
            || (rel + 1..at).any(|r| matches!(kind(r), Some(JoinKind::Right | JoinKind::Full))))
}

/// Whether `side` can be other than NULL while every column in it is: it has
/// one of the forms that read a NULL. (Arithmetic, casts and the other
/// functions give NULL for one.)
fn may_have_a_value_for_null(side: &str) -> bool {
    side.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).any(|word| {
        [
            "coalesce", "case", "is", "concat", "concat_ws", "format", "greatest", "least", "isnull", "notnull", "ifnull",
            "nvl", "num_nulls", "num_nonnulls", "or", "and", "array", "row",
        ]
        .iter()
        .any(|w| word.eq_ignore_ascii_case(w))
    })
}

/// Whether `side` makes an array of its texts, anywhere in it, and is no
/// number read from one: it compares under their collation. (An array column
/// has none.)
fn makes_an_array(side: &str) -> bool {
    const NUMBERS: [&str; 6] = ["array_length", "array_upper", "array_lower", "array_ndims", "array_position", "cardinality"];
    const ARRAYS: [&str; 7] =
        ["array", "string_to_array", "array_append", "array_prepend", "array_cat", "array_remove", "array_replace"];
    !NUMBERS.iter().any(|word| starts_with_word(side, word))
        && side
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .any(|word| ARRAYS.iter().any(|w| word.eq_ignore_ascii_case(w)))
}

/// Whether `side` is an `ARRAY[…]` of columns and constants.
fn is_array_of_plain_items(side: &str) -> bool {
    let list = side.get("ARRAY".len()..).filter(|_| starts_with_word(side, "ARRAY"));
    let Some(list) = list.and_then(|l| l.trim().strip_prefix('[')).and_then(|l| l.strip_suffix(']')) else { return false };
    crate::core::sql_scan::split_top_level(list, b',').into_iter().all(|item| {
        is_bare_reference(item) || item.starts_with('\'') && crate::core::sql_scan::skip_quoted(item.as_bytes(), 0) == Some(item.len())
    })
}

/// `side` with NULL for each of its columns.
fn over_nulls(side: &str, known: &[(String, Vec<String>)]) -> Option<String> {
    let mut refs = Vec::new();
    let mut text = replace_references(side, known, &mut refs)?;
    for at in (0..refs.len()).rev() {
        text = text.replace(&format!("__w{at}"), "NULL");
    }
    Some(text)
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The one relation `side` reads, by index into `known`'s labels; `None` for
/// none, two or more, or a reference it cannot place.
fn owner(side: &str, known: &[(String, Vec<String>)]) -> Option<usize> {
    let mut refs = Vec::new();
    replace_references(side, known, &mut refs)?;
    let mut owner: Option<usize> = None;
    for r in &refs {
        let label = r.rsplit_once('.').map(|(l, _)| l)?;
        let at = known.iter().position(|(l, _)| l.eq_ignore_ascii_case(label))?;
        if owner.is_some_and(|o| o != at) {
            return None;
        }
        owner = Some(at);
    }
    owner
}

/// The position of a top-level `=` that is the equality operator itself.
fn top_level_equals(term: &str) -> Option<usize> {
    let bytes = term.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut found = None;
    for (i, &c) in bytes.iter().enumerate() {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None => match c {
                b'\'' | b'"' => quote = Some(c),
                b'(' => depth += 1,
                b')' => depth = depth.saturating_sub(1),
                b'=' if depth == 0 => {
                    let before = i.checked_sub(1).map(|p| bytes[p]);
                    let after = bytes.get(i + 1).copied();
                    if matches!(before, Some(b'<' | b'>' | b'!' | b'=')) || matches!(after, Some(b'=' | b'>')) {
                        return None;
                    }
                    // One in a `CASE … END` compares nothing of the term's.
                    if found.is_some() || crate::core::rql::join::in_a_case(term, i) {
                        return None;
                    }
                    found = Some(i);
                }
                b'<' | b'>' if depth == 0 && bytes.get(i + 1) != Some(&b'=') => return None,
                _ => {}
            },
        }
    }
    found
}

/// Where one relation of a `FROM` is: its own text, and its `ON` condition
/// (the keyword's position and the condition's span).
struct Segment {
    relation: (usize, usize),
    on: Option<(usize, (usize, usize))>,
}

/// The relations of a join source, in order. `None` for a shape this does
/// not read (`USING`, `NATURAL`).
fn segments(source: &str) -> Option<Vec<Segment>> {
    // Each JOIN keyword and where its phrase (`LEFT OUTER JOIN`) begins.
    let mut joins: Vec<(usize, usize)> = Vec::new();
    let mut from = 0;
    while let Some(at) = find_keyword(source, "JOIN", from) {
        let mut start = at;
        loop {
            let head = source[..start].trim_end();
            let word_at = head
                .rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .map_or(0, |p| p + head[p..].chars().next().map_or(1, char::len_utf8));
            let word = &head[word_at..];
            if JOIN_WORDS.iter().any(|w| word.eq_ignore_ascii_case(w)) {
                if word.eq_ignore_ascii_case("NATURAL") {
                    return None;
                }
                start = word_at;
            } else {
                break;
            }
        }
        joins.push((start, at + "JOIN".len()));
        from = at + "JOIN".len();
    }
    let mut out = Vec::with_capacity(joins.len() + 1);
    out.push(Segment { relation: (0, joins.first()?.0), on: None });
    for (k, &(_, body_at)) in joins.iter().enumerate() {
        let end = joins.get(k + 1).map_or(source.len(), |j| j.0);
        let body = &source[body_at..end];
        if find_keyword(body, "USING", 0).is_some() {
            return None;
        }
        match find_keyword(body, "ON", 0) {
            Some(on) => out.push(Segment {
                relation: (body_at, body_at + on),
                on: Some((body_at + on, (body_at + on + "ON".len(), end))),
            }),
            None => out.push(Segment { relation: (body_at, end), on: None }),
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Breaks when a comma's items are read as one join.
    #[test]
    fn an_on_condition_names_its_own_item_only() {
        let named = |sql: &str| names_another_item(sql);
        for sql in [
            "SELECT * FROM a, b JOIN c ON c.x = a.y",
            "SELECT * FROM b LEFT JOIN c ON c.x = a.y, a WHERE b.z = 1",
            "SELECT 1 WHERE EXISTS (SELECT 1 FROM a, b JOIN c ON b.x = c.x AND a.y = 1)",
            "SELECT 1 FROM t UNION SELECT 1 FROM a, b JOIN c ON c.x = a.y",
        ] {
            assert_eq!(named(sql).as_deref(), Some("a"), "{sql}");
        }
        for sql in [
            "SELECT * FROM a, b JOIN c ON c.x = b.y WHERE a.y = c.y",
            "SELECT * FROM a CROSS JOIN b JOIN c ON c.x = a.y",
            "SELECT * FROM a, b JOIN c ON c.x = b.y AND c.s = 'a.y, x'",
            // The outer query's, and a query's own.
            "SELECT * FROM a WHERE EXISTS (SELECT 1 FROM b, c JOIN d ON d.x = a.y)",
            "SELECT * FROM a, b JOIN c ON c.x IN (SELECT a.y FROM d AS a)",
            "SELECT * FROM a, b JOIN LATERAL (SELECT a.y) l ON true",
            // Statements in a body are not one FROM list.
            "DO $$ BEGIN PERFORM 1 FROM b; UPDATE z SET p = 1, q = 2 FROM b JOIN c ON c.x = b.y; END $$",
        ] {
            assert_eq!(named(sql), None, "{sql}");
        }
    }


    fn columns(table: &str) -> Option<Vec<String>> {
        match table {
            "t" => Some(vec!["id".into(), "g".into(), "n".into()]),
            "u" => Some(vec!["id".into(), "v".into()]),
            "w" => Some(vec!["k".into()]),
            _ => None,
        }
    }

    #[test]
    fn an_expression_operand_is_a_derived_table_column() {
        // Two rows: each pair an equality, computed only where it needs it.
        assert_eq!(rewrite_statement("SELECT a.id FROM t a JOIN u b ON (a.id, a.g) = (b.id, b.v)", &columns), None);
        let rows = rewrite_statement("SELECT a.id FROM t a JOIN u b ON (a.id, a.g) = (b.id, lower(b.v))", &columns).unwrap();
        assert!(rows.contains("lower(b.v) AS __j0") && rows.contains("a.g = b.__j0") && rows.contains("a.id = b.id"), "{rows}");
        assert_eq!(
            rewrite_statement("SELECT a.id, b.id FROM t a JOIN u b ON a.g = b.id::text ORDER BY 1, 2", &columns).unwrap(),
            "SELECT a.id, b.id FROM t a JOIN (SELECT \"id\", \"v\", b.id::text AS __j0 FROM u b) b ON a.g = b.__j0 ORDER BY 1, 2"
        );
        // The left relation, an outer join, and a second key with a filter.
        assert_eq!(
            rewrite_statement(
                "SELECT * FROM t a LEFT JOIN u b ON a.n + 1 = b.id AND a.g = lower(b.v) AND b.v <> 'z' WHERE a.id > 1",
                &columns
            )
            .unwrap(),
            "SELECT a.\"id\", a.\"g\", a.\"n\", b.\"id\", b.\"v\" FROM (SELECT \"id\", \"g\", \"n\", a.n + 1 AS __j0 FROM t a) a \
             LEFT JOIN (SELECT \"id\", \"v\", lower(b.v) AS __j1 FROM u b) b ON a.__j0 = b.id AND a.g = b.__j1 AND b.v <> 'z' WHERE a.id > 1"
        );
        // `b.*` loses the computed column; `a.*` is left as written.
        assert_eq!(
            rewrite_statement("SELECT a.*, b.* FROM t a JOIN u b ON a.id = CAST(b.v AS int)", &columns).unwrap(),
            "SELECT a.*, b.\"id\", b.\"v\" FROM t a JOIN (SELECT \"id\", \"v\", CAST(b.v AS int) AS __j0 FROM u b) b ON a.id = b.__j0"
        );
        // A third relation after the rewritten one keeps its condition.
        assert_eq!(
            rewrite_statement("SELECT a.id FROM t a JOIN u b ON a.g = b.id::text JOIN w ON w.k = a.id", &columns).unwrap(),
            "SELECT a.id FROM t a JOIN (SELECT \"id\", \"v\", b.id::text AS __j0 FROM u b) b ON a.g = b.__j0 JOIN w ON w.k = a.id"
        );
    }

    /// A comma join before the computed operand: the commas as the cross
    /// joins they are (a correlated subquery's key over TPC-H Q21's
    /// `supplier, lineitem l1, …`). Not before a RIGHT or FULL join, and not
    /// with nothing to compute.
    #[test]
    fn a_comma_join_is_read_as_cross_joins() {
        assert_eq!(
            rewrite_statement("SELECT a.id FROM w, t a, u b LEFT JOIN t c ON c.g = coalesce(a.id::text, 'n') WHERE w.k = a.id", &columns)
                .unwrap(),
            "SELECT a.id FROM (SELECT \"id\", \"g\", \"n\", coalesce(a.id::text, 'n') AS __j0 FROM t a) a CROSS JOIN u b \
             LEFT JOIN t c ON c.g = a.__j0 WHERE w.k = a.id"
                .replace("FROM (SELECT", "FROM w CROSS JOIN (SELECT")
        );
        for sql in [
            "SELECT a.id FROM w, t a, u b WHERE w.k = a.id",
            "SELECT a.id FROM w, t a RIGHT JOIN u b ON b.v = a.id::text",
        ] {
            assert_eq!(rewrite_statement(sql, &columns), None, "{sql}");
        }
    }

    /// `coalesce(b.v, 'n')` is `'n'` where no `b` matched, which b's copy has
    /// no row for; `lower(b.v)` is NULL there, and matches nothing.
    #[test]
    fn an_operand_over_the_optional_side_keeps_its_value_for_no_row() {
        let sql = |kind: &str, side: &str| {
            format!("SELECT a.id FROM t a {kind} JOIN u b ON a.id = b.id LEFT JOIN w ON w.k = {side}")
        };
        assert_eq!(
            rewrite_statement(&sql("LEFT", "coalesce(b.v, 'n')"), &columns).unwrap(),
            "SELECT a.id FROM t a LEFT JOIN (SELECT \"id\", \"v\", 1 AS __j0, coalesce(b.v, 'n') AS __j2 FROM u b) b ON a.id = b.id \
             LEFT JOIN (SELECT \"k\", coalesce(NULL, 'n') AS __j1 FROM w) w \
             ON (w.k = b.__j2 OR (b.__j0 IS NULL AND w.k = w.__j1))"
        );
        for (kind, side) in [("LEFT", "lower(b.v)"), ("INNER", "coalesce(b.v, 'n')"), ("RIGHT", "coalesce(b.v, 'n')")] {
            let got = rewrite_statement(&sql(kind, side), &columns).unwrap();
            assert!(got.ends_with("LEFT JOIN w ON w.k = b.__j0"), "{got}");
        }
        // A `LATERAL` item's own key stays one equality.
        let lateral = |name: &str| if name == "x" { Some(vec!["__lat_k1".to_string()]) } else { columns(name) };
        let keyed = "SELECT a.id FROM t a LEFT JOIN u b ON a.id = b.id LEFT JOIN x ON x.__lat_k1 = coalesce('v' || b.v::text, 'n')";
        let got = rewrite_statement(keyed, &lateral).unwrap();
        assert!(got.ends_with("LEFT JOIN x ON x.__lat_k1 = b.__j0"), "{got}");
        let got = rewrite_statement(&sql("RIGHT", "coalesce(a.g, 'n')"), &columns).unwrap();
        assert!(got.ends_with("ON (w.k = a.__j2 OR (a.__j0 IS NULL AND w.k = w.__j1))"), "{got}");
    }

    /// Arrays of a text without case are equal by their elements' keys; what
    /// only the evaluator can tell is left to it.
    #[test]
    fn arrays_of_a_text_without_case_are_joined_by_their_keys() {
        let read = |on: &str| {
            super::rewrite_with(&format!("SELECT a.id FROM t a JOIN u b ON {on}"), &columns, &|table, column| {
                (table == "t" && column == "g").then_some(crate::core::rql::collation::Strength::CaseInsensitive)
            })
        };
        assert_eq!(
            read("ARRAY[a.g, 'x'] = ARRAY[b.v, 'X']").unwrap(),
            "SELECT a.id FROM (SELECT \"id\", \"g\", \"n\", __rdb_ci_keys(ARRAY[a.g, 'x'], '') AS __j0 FROM t a) a \
             JOIN (SELECT \"id\", \"v\", __rdb_ci_keys(ARRAY[b.v, 'X'], '') AS __j1 FROM u b) b ON a.__j0 = b.__j1"
        );
        for left in [
            "ARRAY[upper(a.g)] = ARRAY[b.v]",
            "ARRAY[a.g] || 'x' = ARRAY[b.v]",
            "a.g || ARRAY[]::text[] = ARRAY[b.v]",
            "CASE WHEN true THEN ARRAY[a.g] END = ARRAY[b.v]",
            "string_to_array(a.g, ',') = ARRAY[b.v]",
        ] {
            assert_eq!(read(left), None, "{left}");
        }
        assert!(read("ARRAY[a.n] = ARRAY[b.id]").unwrap().ends_with("ON a.__j0 = b.__j1"));
        assert!(read("array_length(ARRAY[a.g], 1) = b.id").unwrap().ends_with("ON a.__j0 = b.id"));
    }

    /// A client's statement: the columns it names, and every one where it
    /// reads whole rows.
    #[test]
    fn a_clients_derived_table_has_the_columns_it_names() {
        let derived = |sql: &str| {
            let text = rewrite_client_statement(sql, &columns, &|_, _| None).unwrap_or_else(|| panic!("{sql}"));
            let from = text.find("(SELECT ").unwrap() + "(SELECT ".len();
            text[from..from + text[from..].find(" AS __j0").unwrap()].to_string()
        };
        for (sql, expected) in [
            ("SELECT x.id FROM t x JOIN w ON w.k = x.n + 1 ORDER BY 1", "\"id\", \"n\", x.n + 1"),
            ("SELECT count(*) FROM t x JOIN w ON w.k = x.n + 1", "\"n\", x.n + 1"),
            ("SELECT x.id AS g FROM t x JOIN w ON w.k = x.n + 1", "\"id\", \"n\", x.n + 1"),
            ("SELECT id FROM t JOIN w ON w.k = t.n + 1 WHERE \"g\" = 'a'", "\"id\", \"g\", \"n\", t.n + 1"),
            ("SELECT 1 FROM t x JOIN w ON w.k = x.n + 1 WHERE EXISTS (SELECT 1 FROM u WHERE v = G)", "\"g\", \"n\", x.n + 1"),
        ] {
            assert_eq!(derived(sql), expected, "{sql}");
        }
        for sql in [
            "SELECT * FROM t x JOIN w ON w.k = x.n + 1",
            "SELECT x.* FROM t x JOIN w ON w.k = x.n + 1",
            "SELECT count(x.*) FROM t x JOIN w ON w.k = x.n + 1",
            "SELECT row_to_json(x) FROM t x JOIN w ON w.k = x.n + 1",
            "SELECT 1 FROM t x JOIN w ON w.k = x.n + 1 WHERE x IS NOT NULL",
        ] {
            assert_eq!(derived(sql), "\"id\", \"g\", \"n\", x.n + 1", "{sql}");
        }
        // What it hides goes with the column it belongs to.
        let hidden = |_: &str| Some(vec!["k".to_string(), "at".into(), "o".into(), "__t7_at".into(), "__row_version".into()]);
        let text = rewrite_client_statement("SELECT x.at FROM q x JOIN r y ON y.k = x.k + 1", &hidden, &|_, _| None).unwrap();
        assert!(text.contains("__t7_at") && !text.contains("__row_version") && !text.contains("\"o\""), "{text}");
    }

    #[test]
    fn what_it_cannot_rewrite_faithfully_is_left_alone() {
        for sql in [
            "SELECT a.id FROM t a JOIN u b ON a.id = b.id",
            "SELECT a.id FROM t a JOIN u b ON a.id = b.id::int OR a.g = b.v",
            "SELECT a.id FROM t a JOIN u b ON a.n + b.id = 3",
            "SELECT a.id FROM t a JOIN x b ON a.g = b.id::text",
            "SELECT a.id FROM t a JOIN u b USING (id)",
            "SELECT a.id FROM t a JOIN u b ON a.id < b.id + 1",
            "SELECT a.id FROM t a JOIN u b ON b.id::text = '3' AND a.id = b.id",
            "WITH c AS (SELECT 1) SELECT a.id FROM t a JOIN u b ON a.g = b.id::text",
            "UPDATE t SET n = 1 FROM u b WHERE t.g = b.id::text",
        ] {
            assert!(rewrite_statement(sql, &columns).is_none(), "{sql}");
        }
    }
}

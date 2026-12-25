//! `MERGE INTO t USING a JOIN b ON … ON …`: a source that is a join, in
//! parentheses or not, has no name of its own. A `MERGE` here reads one
//! relation by its name, so the join is written as a derived table and what
//! names one of its tables' columns as that column of it. A subquery without a
//! name is given one.

use super::repeated_names::{Known, Stop, is_star, star, stands_as_a_column};
use super::whole_rows::{CLAUSES, ColumnsOf, Kind, NONE, Reader, Text, identifier};
use crate::core::sql_scan::contains_ignore_ascii_case;

type Edit = (usize, usize, String);

/// The derived table's name.
const SOURCE: &str = "merge_source";

/// A column of the join: how the join calls it, as what a statement reads it
/// (`a.id`, or `id` where the join merges it), the name it has in the derived
/// table, and PostgreSQL's.
struct Joined {
    alias: Option<String>,
    column: String,
    read: String,
    name: String,
    key: String,
    /// `*` shows it.
    shown: bool,
}

/// Whether the statement may be one.
pub(super) fn may_be_one(sql: &str) -> bool {
    contains_ignore_ascii_case(sql, b"merge") && contains_ignore_ascii_case(sql, b"using")
}

/// The edits that name the join; none for every other statement.
pub(super) fn edits(r: &Reader<'_>, columns_of: ColumnsOf<'_>) -> Result<Vec<Edit>, Stop> {
    let Some(merge) = (0..r.t.len()).find(|&i| r.is(i, "MERGE") && r.is(i + 1, "INTO") && starts_a_statement(r, i)) else {
        return Ok(Vec::new());
    };
    let hi = match r.t[merge].up {
        NONE => r.t.len(),
        up => r.t[up].mate,
    };
    let Some(using) = r.find(merge, hi, &["USING"]) else { return Ok(Vec::new()) };
    // The first `WHEN [NOT] MATCHED`, and the `ON` before it: a join has its own.
    let mut at = using;
    let when = loop {
        let Some(i) = r.find(at, hi, &["WHEN"]) else { return Ok(Vec::new()) };
        if r.is(i + 1, "MATCHED") || (r.is(i + 1, "NOT") && r.is(i + 2, "MATCHED")) {
            break i;
        }
        at = i + 1;
    };
    let (mut on, mut at) = (None, using);
    while let Some(i) = r.find(at, when, &["ON"]) {
        (on, at) = (Some(i), i + 1);
    }
    let Some(on) = on else { return Ok(Vec::new()) };
    let (mut lo, mut end) = (using + 1, on);
    while r.paren(lo) && r.t[lo].mate + 1 == end && !r.opens_query(lo + 1) {
        (lo, end) = (lo + 1, end - 1);
    }
    if r.paren(lo) && r.t[lo].mate + 1 == end && r.opens_query(lo + 1) {
        // A query with no name, which needs none.
        return Ok(vec![(r.t[end - 1].end, r.t[end - 1].end, format!(" AS {SOURCE}"))]);
    }
    if r.find(lo, end, &["JOIN"]).is_none() {
        return Ok(Vec::new());
    }
    let columns = joined(r, merge, (lo, end), columns_of)?;
    let list = columns.iter().map(|c| format!("{} AS {}", c.read, identifier(&c.name))).collect::<Vec<_>>().join(", ");
    let source = format!("(SELECT {list} FROM {}) AS {SOURCE}", r.span(lo, end));
    let mut edits = vec![(r.t[using + 1].start, r.t[on - 1].end, source)];
    let returning = r.find(when, hi, &["RETURNING"]);
    let mut names = Vec::new();
    for i in on + 1..hi {
        if let Some((end, text)) = reference(r, &columns, merge, when, i, returning)? {
            names.push((r.t[i].start, end, text));
        }
    }
    // A `RETURNING` item keeps the name it had.
    if let Some(returning) = returning {
        for (l, h) in r.split(returning + 1, hi) {
            if l >= h {
                return Err(Stop::Unsure);
            }
            if h == l + 1 && r.kind(l) == Some(Kind::Star) {
                names.push((r.t[l].start, r.t[l].end, format!("{}, {}.*", shown(&columns, None), target_alias(r, merge, using)?)));
                continue;
            }
            if is_star(r, l, h) {
                let label = r.name(h - 3).ok_or(Stop::Unsure)?;
                if h - l == 3 && columns.iter().any(|c| c.alias.as_deref() == Some(label.as_str())) {
                    names.push((r.t[l].start, r.t[h - 1].end, shown(&columns, Some(&label))));
                }
                continue;
            }
            let (from, to) = (r.t[l].start, r.t[h - 1].end);
            let inside: Vec<Edit> = names.iter().filter(|e| from <= e.0 && e.1 <= to).map(|e| (e.0 - from, e.1 - from, e.2.clone())).collect();
            if inside.is_empty() {
                continue;
            }
            let label = |text: &str| super::cte::stored_label(text);
            let before = label(&r.sql[from..to]);
            let after = super::whole_rows::with_edits(&r.sql[from..to], inside);
            if let Some(name) = before.clone().filter(|_| label(&after) != before) {
                names.push((to, to, format!(" AS {}", identifier(&name))));
            }
        }
    }
    edits.extend(names);
    Ok(edits)
}

/// Whether a statement starts at `i`: it is the first, the first in
/// parentheses, or what follows a `WITH`'s last query.
fn starts_a_statement(r: &Reader<'_>, i: usize) -> bool {
    i == 0 || r.paren(i - 1) || r.kind(i - 1) == Some(Kind::Close) || r.is_any(i - 1, &["EXPLAIN", "ANALYZE", "AS"])
}

/// What the target is read by.
fn target_alias(r: &Reader<'_>, merge: usize, using: usize) -> Result<String, Stop> {
    r.name(using - 1).filter(|_| using > merge + 2).map(|n| identifier(&n)).ok_or(Stop::Unsure)
}

/// What `*`, or `alias.*`, shows of the join.
fn shown(columns: &[Joined], alias: Option<&str>) -> String {
    let mine = |c: &&Joined| match alias {
        Some(alias) => c.alias.as_deref() == Some(alias),
        None => c.shown,
    };
    columns.iter().filter(mine).map(|c| format!("{SOURCE}.{} AS {}", identifier(&c.name), identifier(&c.key))).collect::<Vec<_>>().join(", ")
}

/// The columns of the join in tokens `lo..end`, each under a name of its own.
fn joined(r: &Reader<'_>, merge: usize, (lo, end): (usize, usize), columns_of: ColumnsOf<'_>) -> Result<Vec<Joined>, Stop> {
    // Read as a query, after the statement's `WITH`.
    let with = if r.t[merge].up == NONE && !r.is(0, "EXPLAIN") { &r.sql[..r.t[merge].start] } else { "" };
    let query = format!("{with}SELECT * FROM {}", r.span(lo, end));
    let text = Text::new(&query).ok_or(Stop::Unsure)?;
    let len = text.t.len();
    let read = Reader::new(text, columns_of);
    let (_, main) = read.main(0, len).ok_or(Stop::Unsure)?;
    let from = (main + 3, read.find(main + 3, len, CLAUSES).unwrap_or(len));
    let relations = read.relations(0, len, main + 1).ok_or(Stop::Unsure)?;
    for (n, x) in relations.iter().enumerate() {
        if x.alias.is_empty() || relations[..n].iter().any(|b| b.alias == x.alias) {
            return Err(Stop::Unsure);
        }
    }
    let none = Known::new();
    let star = star(&read, &relations, from, &none)?;
    let mut out: Vec<Joined> = Vec::new();
    for (read, column) in &star {
        let owner = relations.iter().find(|x| *read == format!("{}.{}", identifier(&x.alias), identifier(&column.name)));
        out.push(Joined {
            alias: owner.map(|x| x.alias.clone()),
            column: column.name.clone(),
            read: read.clone(),
            name: String::new(),
            key: column.key.clone(),
            shown: true,
        });
    }
    // Those a `USING` merged, which `a.id` still reads.
    for x in &relations {
        for column in x.columns.as_ref().ok_or(Stop::Unsure)? {
            let read = format!("{}.{}", identifier(&x.alias), identifier(&column.name));
            if !out.iter().any(|c| c.read == read) {
                let (alias, column, key) = (Some(x.alias.clone()), column.name.clone(), column.key.clone());
                out.push(Joined { alias, column, read, name: String::new(), key, shown: false });
            }
        }
    }
    for n in 0..out.len() {
        let c = &out[n];
        let alone = c.alias.is_none() || !out.iter().enumerate().any(|(m, o)| m != n && o.column == c.column);
        let mut name = match (&c.alias, alone) {
            (Some(alias), false) => format!("{alias}_{}", c.column),
            _ => c.column.clone(),
        };
        while out.iter().any(|o| o.name == name || (!alone && o.column == name)) {
            name.push('_');
        }
        out[n].name = name;
    }
    Ok(out)
}

/// Token `i` as it reads the derived table, and where it ends, when it names a
/// column of the join.
fn reference(
    r: &Reader<'_>,
    columns: &[Joined],
    merge: usize,
    when: usize,
    i: usize,
    returning: Option<usize>,
) -> Result<Option<(usize, String)>, Stop> {
    if r.kind(i.wrapping_sub(1)) == Some(Kind::Dot) {
        return Ok(None);
    }
    let Some(name) = r.name(i) else { return Ok(None) };
    let own = |c: &&Joined, alias: Option<&str>, name: &str| c.alias.as_deref() == alias && c.column == name;
    if r.kind(i + 1) == Some(Kind::Dot) {
        let Some(column) = r.name(i + 2) else { return Ok(None) };
        if r.paren(i + 3) || !columns.iter().any(|c| c.alias.as_deref() == Some(name.as_str())) || hidden(r, merge, i, |x| x.alias == name) {
            return Ok(None);
        }
        let Some(c) = columns.iter().find(|c| own(c, Some(name.as_str()), &column)) else {
            return Err(Stop::Refused("42703", format!("column {name}.{column} does not exist")));
        };
        return Ok(Some((r.t[i + 2].end, format!("{SOURCE}.{}", identifier(&c.name)))));
    }
    // A bare name two of its tables have, and the join did not merge.
    let mine = columns.iter().filter(|c| c.column == name).count();
    if mine < 2 || columns.iter().any(|c| own(&c, None, &name)) || r.paren(i + 1) || !stands_as_a_column(r, i) {
        return Ok(None);
    }
    // A column an action writes, or one where the target alone is read.
    let clause = (when..i).rev().find(|&w| r.is(w, "WHEN") && r.t[w].up == r.t[merge].up).filter(|_| returning.is_none_or(|at| i < at));
    if clause.is_some_and(|w| (w..w + 5).any(|at| r.is(at, "SOURCE"))) {
        return Ok(None);
    }
    let top = r.levels(i).into_iter().find(|&(lo, hi, _)| lo <= merge && merge < hi).map(|(.., here)| here).ok_or(Stop::Unsure)?;
    let written = (r.t[i].up == r.t[merge].up && r.text(i + 1) == "=" && (r.is(i - 1, "SET") || r.kind(i - 1) == Some(Kind::Comma)))
        || (r.paren(top) && (r.is(top - 1, "INSERT") || r.text(r.t[top].mate + 1) == "="));
    if written || hidden(r, merge, i, |x| x.columns.as_ref().is_none_or(|c| c.iter().any(|c| c.name == name))) {
        return Ok(None);
    }
    Err(Stop::Refused("42702", format!("column reference \"{name}\" is ambiguous")))
}

/// Whether a query between token `i` and the `MERGE` reads a relation that
/// `has` the name there.
fn hidden(r: &Reader<'_>, merge: usize, i: usize, has: impl Fn(&super::whole_rows::Relation) -> bool) -> bool {
    r.levels(i)
        .into_iter()
        .take_while(|&(lo, hi, _)| !(lo <= merge && merge < hi))
        .filter(|&(lo, ..)| r.opens_query(lo))
        .any(|(lo, hi, here)| r.relations(lo, hi, here).is_some_and(|all| all.iter().any(&has)))
}

#[cfg(test)]
mod tests {
    use super::super::repeated_names::rewritten_for_tests as rewrite;

    #[track_caller]
    fn check(sql: &str, expected: &str) {
        assert_eq!(rewrite(sql).unwrap().as_deref().unwrap_or("(as written)"), expected, "{sql}");
    }

    #[test]
    fn a_join_is_a_derived_table() {
        let source = "(SELECT a.id AS a_id, a.v AS a_v, b.id AS b_id, b.v AS b_v, b.\"Up\" AS \"Up\" FROM a JOIN b ON a.id = b.id) AS merge_source";
        check(
            "MERGE INTO r USING a JOIN b ON a.id = b.id ON r.x = a.id WHEN MATCHED THEN UPDATE SET y = b.v RETURNING r.x, a.id, b.v + 1",
            &format!(
                "MERGE INTO r USING {source} ON r.x = merge_source.a_id WHEN MATCHED THEN UPDATE SET y = merge_source.b_v RETURNING r.x, merge_source.a_id AS id, merge_source.b_v + 1"
            ),
        );
        check(
            "MERGE INTO r USING (a JOIN b USING (id)) ON r.x = id WHEN NOT MATCHED THEN INSERT (x, y) VALUES (id, a.v) RETURNING *",
            "MERGE INTO r USING (SELECT id AS id, a.v AS a_v, b.v AS b_v, b.\"Up\" AS \"Up\", a.id AS a_id, b.id AS b_id FROM a JOIN b USING (id)) \
             AS merge_source ON r.x = id WHEN NOT MATCHED THEN INSERT (x, y) VALUES (id, merge_source.a_v) RETURNING merge_source.id AS id, \
             merge_source.a_v AS v, merge_source.b_v AS v, merge_source.\"Up\" AS \"Up\", r.*",
        );
        check(
            "MERGE INTO r USING (SELECT 1 AS n) ON x = n WHEN MATCHED THEN DELETE",
            "MERGE INTO r USING (SELECT 1 AS n) AS merge_source ON x = n WHEN MATCHED THEN DELETE",
        );
        check("MERGE INTO r USING a ON r.x = a.id WHEN MATCHED THEN DELETE", "(as written)");
        check("MERGE INTO r USING (SELECT a.id FROM a JOIN b ON a.id = b.id) s ON r.x = s.id WHEN MATCHED THEN DELETE", "(as written)");
        let twice = "MERGE INTO r USING a JOIN b ON a.id = b.id ON r.x = a.id WHEN MATCHED THEN UPDATE SET y = v";
        assert_eq!(rewrite(twice), Err(("42702", "column reference \"v\" is ambiguous".to_string())));
    }
}

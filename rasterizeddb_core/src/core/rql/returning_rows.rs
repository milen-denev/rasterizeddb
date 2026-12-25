//! The row a write found and the row it leaves, as its `RETURNING` names them:
//! `old.a`, `new.a`, and by names of the statement's own, `RETURNING WITH (OLD
//! AS o, NEW AS n) o.a, n.a`.
//!
//! The engine's writes give back the stored row alone. One that asks for the
//! two of them is made a row at a time (`pgwire::trigger_exec`), as one with
//! row triggers is, which reads them by `old` and `new` ([`renamed`]). So is
//! one whose list holds a query, which reads what was there before the
//! statement and the row beside it ([`asks_a_query`]).

use crate::core::rql::lock_set::{Tok, column_key, depth_at, find_at_depth, is_kw, label_of, relation_references, relation_span_at, tokens_spanned};
use crate::core::rql::call_scope::{Columns, Text};
use crate::core::rql::views::quote_ident;
use std::ops::Range;

type Refusal = (&'static str, String);

const VERBS: [&str; 4] = ["INSERT", "UPDATE", "DELETE", "MERGE"];

/// A `RETURNING` clause, by the tokens of the statement.
struct Clause {
    /// The write's first word.
    verb: usize,
    returning: usize,
    /// Its list, and what follows that.
    list: Range<usize>,
}

fn verb_at(toks: &[Tok<'_>], at: usize) -> bool {
    toks.get(at).is_some_and(|t| VERBS.iter().any(|verb| is_kw(t, verb)))
}

/// The `RETURNING` clauses of the writes in a statement: not that of a JSON
/// function.
fn clauses(toks: &[Tok<'_>]) -> Vec<Clause> {
    let mut out = Vec::new();
    let mut open: Vec<usize> = Vec::new();
    for (i, t) in toks.iter().enumerate() {
        match t {
            Tok::Punct('(') => open.push(i),
            Tok::Punct(')') => {
                open.pop();
            }
            t if is_kw(t, "RETURNING") && i > 0 && toks[i - 1] != Tok::Punct('.') => {
                let begin = open.last().map_or(0, |open| open + 1);
                let verb = match toks.get(begin) {
                    _ if verb_at(toks, begin) => begin,
                    Some(first) if is_kw(first, "WITH") => match find_at_depth(toks, begin..i, |at| verb_at(toks, at)) {
                        Some(verb) => verb,
                        None => continue,
                    },
                    _ => continue,
                };
                let mut depth = 0usize;
                let end = toks[i + 1..].iter().position(|t| match t {
                    Tok::Punct('(') => {
                        depth += 1;
                        false
                    }
                    Tok::Punct(')') if depth == 0 => true,
                    Tok::Punct(')') => {
                        depth -= 1;
                        false
                    }
                    Tok::Punct(';') => depth == 0,
                    _ => false,
                });
                out.push(Clause { verb, returning: i, list: i + 1..end.map_or(toks.len(), |n| i + 1 + n) });
            }
            _ => {}
        }
    }
    out
}

/// The name the target of the write at `verb` goes by, and its table.
fn target(toks: &[Tok<'_>], verb: usize) -> Option<(String, String)> {
    let at = if is_kw(&toks[verb], "UPDATE") { verb + 1 } else { verb + 2 };
    let (name, _, next) = relation_span_at(toks, at)?;
    // What follows the table of an INSERT is no alias without its AS.
    let bare = is_kw(&toks[verb], "INSERT") && !toks.get(next).is_some_and(|t| is_kw(t, "AS"));
    let label = if bare { name.clone() } else { label_of(toks, next, &name) };
    Some((label, name))
}

/// The names the relations `text` names go by: the write's own, or with
/// `inner` those of its subqueries as well.
fn labels(text: &str, inner: bool) -> Vec<String> {
    let (toks, spans) = tokens_spanned(text);
    let own = |at: usize| inner || depth_at(&toks, at) == 0;
    let mut out: Vec<String> = relation_references(text)
        .into_iter()
        .map(|r| (spans.partition_point(|s| s.start < r.span.end), r.name))
        .filter(|(next, _)| own(next.saturating_sub(1)))
        .map(|(next, name)| label_of(&toks, next, &name))
        .collect();
    // A query in parentheses is named after them.
    for i in (1..toks.len()).filter(|i| own(*i)) {
        let after = if is_kw(&toks[i - 1], "AS") { i.checked_sub(2) } else { Some(i - 1) };
        if let (Tok::Word { text, quoted }, Some(true)) = (&toks[i], after.map(|at| toks[at] == Tok::Punct(')'))) {
            out.push(column_key(text, *quoted));
        }
    }
    out
}

/// The tables the write `head` names itself; none when it reads something
/// else beside them.
fn own_tables(head: &str) -> Vec<String> {
    let (toks, spans) = tokens_spanned(head);
    let own = |at: usize| depth_at(&toks, at) == 0;
    // `(SELECT …) s`, `(VALUES …) AS s (a)`, `f(…) s`.
    let derived = (1..toks.len()).any(|i| {
        let open = toks[i] == Tok::Punct('(') && own(i);
        open && ["FROM", "JOIN", "USING", "LATERAL"].iter().any(|kw| is_kw(&toks[i - 1], kw))
            || open && i > 1 && matches!(toks[i - 1], Tok::Word { .. }) && ["FROM", "JOIN", "USING", "LATERAL"].iter().any(|kw| is_kw(&toks[i - 2], kw))
            || open && i > 1 && toks[i - 2] == Tok::Punct(',')
            || open && toks[i - 1] == Tok::Punct(',')
    });
    if derived {
        return Vec::new();
    }
    relation_references(head)
        .into_iter()
        .filter(|r| own(spans.partition_point(|s| s.start < r.span.end).saturating_sub(1)))
        .map(|r| r.name)
        .collect()
}

/// Whether token `i` is the name before a dot: `o` of `o.a`.
fn qualifies(toks: &[Tok<'_>], i: usize) -> Option<String> {
    let Tok::Word { text, quoted } = &toks[i] else { return None };
    (toks.get(i + 1) == Some(&Tok::Punct('.')) && (i == 0 || toks[i - 1] != Tok::Punct('.'))).then(|| column_key(text, *quoted))
}

/// All that a statement pays which gives its rows no names.
pub(crate) fn may_name(sql: &str) -> bool {
    let holds = |word: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(sql, word);
    holds(b"RETURNING") && holds(b"WITH") && (holds(b"old") || holds(b"new"))
}

/// `sql` with the names a `RETURNING WITH (OLD AS o, NEW AS n)` gives the rows
/// put back to `old` and `new`; `None` when there is none. `is_column` says
/// whether a table has a column of a name, where that is known.
pub(crate) fn renamed(sql: &str, is_column: &dyn Fn(&str, &str) -> Option<bool>) -> Result<Option<String>, Refusal> {
    if !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"RETURNING") || !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"WITH") {
        return Ok(None);
    }
    let (toks, spans) = tokens_spanned(sql);
    let is = |i: usize, c: char| toks.get(i) == Some(&Tok::Punct(c));
    let written = |i: usize| spans.get(i).map_or(";", |span| &sql[span.clone()]);
    let unread = |i: usize| ("42601", format!("syntax error at or near \"{}\"", written(i)));
    let mut edits: Vec<(Range<usize>, String)> = Vec::new();
    for clause in clauses(&toks) {
        let with = clause.list.start;
        if !toks.get(with).is_some_and(|t| is_kw(t, "WITH")) || !is(with + 1, '(') {
            continue;
        }
        // Each row, by its own name and the one given.
        let mut given: Vec<(&'static str, String)> = Vec::new();
        let mut i = with + 2;
        loop {
            let row = ["old", "new"].into_iter().find(|row| toks.get(i).is_some_and(|t| is_kw(t, row))).ok_or_else(|| unread(i))?;
            if !toks.get(i + 1).is_some_and(|t| is_kw(t, "AS")) {
                return Err(unread(i + 1));
            }
            let Some(Tok::Word { text, quoted }) = toks.get(i + 2) else { return Err(unread(i + 2)) };
            if given.iter().any(|(known, _)| *known == row) {
                return Err(("42601", format!("{} cannot be specified multiple times", row.to_ascii_uppercase())));
            }
            given.push((row, column_key(text, *quoted)));
            i += 3;
            if is(i, ',') {
                i += 1;
            } else if is(i, ')') {
                break;
            } else {
                return Err(unread(i));
            }
        }
        let list = i + 1..clause.list.end;
        if list.is_empty() {
            return Err(unread(list.start));
        }
        let head = &sql[spans[clause.verb].start..spans[clause.returning].start];
        let there = labels(head, false);
        for (n, (_, name)) in given.iter().enumerate() {
            if there.contains(name) || given[..n].iter().any(|(_, other)| other == name) {
                return Err(("42712", format!("table name \"{name}\" specified more than once")));
            }
        }
        let inside = labels(&sql[spans[list.start].start..spans[list.end - 1].end], true);
        let own = |name: &str| given.iter().find(|(_, given)| given == name).map(|(row, _)| *row);
        let named = |row: &str| given.iter().any(|(known, _)| *known == row);
        // No relation the list may read has a column of that name. An INSERT's
        // source is not read there; what is in parentheses may have any.
        let tables: Vec<String> = match target(&toks, clause.verb) {
            Some((_, table)) if is_kw(&toks[clause.verb], "INSERT") => vec![table],
            Some((_, table)) => {
                let mut read = own_tables(head);
                if !read.is_empty() && !read.contains(&table) {
                    read.push(table);
                }
                read
            }
            None => Vec::new(),
        };
        let no_column = |name: &str| !tables.is_empty() && tables.iter().all(|table| is_column(table, name) == Some(false));
        for at in list.clone() {
            let Some(name) = qualifies(&toks, at) else {
                // The row whole: an item or an argument by itself, cast, or
                // asked whether it is NULL.
                let follows = |kw: &str| toks.get(at + 1).is_some_and(|t| is_kw(t, kw));
                let ends = at + 1 == list.end || is(at + 1, ',');
                let cast = is(at + 1, ':') && is(at + 2, ':');
                if let Tok::Word { text, quoted } = &toks[at]
                    && let name = column_key(text, *quoted)
                    && let Some(row) = own(&name)
                    && (at == list.start || is(at - 1, ',') || is(at - 1, '('))
                    && (ends || cast || is(at + 1, ')') || follows("AS") || follows("IS"))
                    && no_column(&name)
                    && inside.is_empty()
                {
                    edits.push((spans[at].clone(), row.to_string()));
                    // An item is called by the name it was given: cast to a
                    // type of one word, too.
                    let item = at == list.start || is(at - 1, ',') && depth_at(&toks, at) == depth_at(&toks, list.start);
                    let last = if ends { at } else { at + 3 };
                    if item && (ends || cast && (last + 1 == list.end || is(last + 1, ','))) {
                        let end = spans[last].end;
                        edits.push((end..end, format!(" AS {}", quote_ident(&name))));
                    }
                }
                continue;
            };
            if let Some(row) = own(&name) {
                if inside.contains(&name) || there.iter().chain(&inside).any(|label| label == row) {
                    let message = format!("the name \"{name}\" of a RETURNING list is not supported beside a relation called \"{name}\" or \"{row}\"");
                    return Err(("0A000", message));
                }
                edits.push((spans[at].clone(), row.to_string()));
            } else if ["old", "new"].contains(&name.as_str()) && named(&name) && !there.contains(&name) && !inside.contains(&name) {
                // By its given name alone.
                return Err(("42P01", crate::core::sql_scan::missing_from_entry(&name)));
            }
        }
        edits.push((spans[with].start..spans[list.start].start, String::new()));
    }
    if edits.is_empty() {
        return Ok(None);
    }
    // (A name is put after what ends where it stands.)
    edits.sort_by_key(|(span, _)| (span.start, span.end));
    let mut text = sql.to_string();
    for (span, with) in edits.into_iter().rev() {
        text.replace_range(span, &with);
    }
    Ok(Some(text))
}

/// Whether the list of `clause` names a row by `old` or `new`, which no
/// relation of the write is called.
fn names_rows(sql: &str, toks: &[Tok<'_>], spans: &[Range<usize>], clause: &Clause) -> bool {
    let rows: Vec<String> = clause.list.clone().filter_map(|at| qualifies(toks, at)).filter(|name| name == "old" || name == "new").collect();
    if rows.is_empty() {
        return false;
    }
    let there = labels(&sql[spans[clause.verb].start..spans[clause.returning].start], false);
    rows.iter().any(|row| !there.contains(row))
}

/// Whether the list of `clause` holds a query at all.
fn holds_a_query(toks: &[Tok<'_>], clause: &Clause) -> bool {
    clause.list.clone().any(|i| {
        toks[i] == Tok::Punct('(') && toks.get(i + 1).is_some_and(|t| ["SELECT", "WITH", "VALUES", "TABLE"].iter().any(|kw| is_kw(t, kw)))
    })
}

/// Whether the list of `clause` holds a query that the write of the rows does
/// not answer: any, but of an `INSERT` of new rows, whose queries are answered
/// before it is run, only one that reads the row. `columns` gives those of a
/// table.
fn asks_a_query(sql: &str, toks: &[Tok<'_>], spans: &[Range<usize>], clause: &Clause, columns: Columns<'_>) -> bool {
    if !holds_a_query(toks, clause) {
        return false;
    }
    let updates = |i: usize| is_kw(&toks[i], "DO") && is_kw(&toks[i + 1], "UPDATE");
    if !is_kw(&toks[clause.verb], "INSERT") || (clause.verb..clause.returning.saturating_sub(1)).any(updates) {
        return true;
    }
    let Some((label, table)) = target(toks, clause.verb) else { return false };
    let own = columns(&table).unwrap_or_default();
    let first = spans[clause.list.start].start;
    let text = Text::new(&sql[first..spans[clause.list.end - 1].end]);
    clause.list.clone().any(|at| {
        let Tok::Word { text: word, quoted } = &toks[at] else { return false };
        let (word, begin) = (column_key(word, *quoted), spans[at].start - first);
        if !text.in_a_query(begin) {
            return false;
        }
        // (`public.t.a` too.)
        if toks.get(at + 1) == Some(&Tok::Punct('.')) {
            return word == label && !text.sees_label(begin, &label);
        }
        toks[at - 1] != Tok::Punct('.')
            && (own.iter().any(|c| c.eq_ignore_ascii_case(&word)) && text.is_own(begin, columns) == Some(false)
                || own.contains(&word) && text.is_spelt_by_none(begin, columns))
    })
}

/// Whether the write of `clause` is made a row at a time for its `RETURNING`.
fn by_row(sql: &str, toks: &[Tok<'_>], spans: &[Range<usize>], clause: &Clause, columns: Columns<'_>) -> bool {
    !is_kw(&toks[clause.verb], "MERGE")
        && !clause.list.is_empty()
        && (names_rows(sql, toks, spans, clause) || asks_a_query(sql, toks, spans, clause, columns))
}

/// All that a statement whose `RETURNING` is of the stored row alone pays.
fn may_name_rows(sql: &str) -> bool {
    let holds = |word: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(sql, word);
    let verb = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    ["INSERT", "UPDATE", "DELETE", "WITH"].iter().any(|word| crate::core::sql_scan::starts_with_keyword(verb, word))
        && holds(b"RETURNING")
        && (holds(b"old") || holds(b"new") || holds(b"select") || holds(b"values") && holds(b"(values") || holds(b"(table"))
}

/// The writes of `sql` whose `RETURNING` names the row as it was or as it is,
/// or holds a query of the row: which each is
/// ([`crate::core::rql::policies::RowChecks::part`]), and its table. A `MERGE`
/// reads them by itself.
pub(crate) fn asked(sql: &str, columns: Columns<'_>) -> Vec<(Option<usize>, String)> {
    if !may_name_rows(sql) {
        return Vec::new();
    }
    let (toks, spans) = tokens_spanned(sql);
    clauses(&toks)
        .iter()
        .filter(|clause| by_row(sql, &toks, &spans, clause, columns))
        .filter_map(|clause| {
            let at = if is_kw(&toks[clause.verb], "UPDATE") { clause.verb + 1 } else { clause.verb + 2 };
            let (_, start, _) = relation_span_at(&toks, at)?;
            crate::core::rql::policies::write_at(sql, spans[start].start)
        })
        .collect()
}

/// The write that `sql`, an `INSERT`, `UPDATE` or `DELETE` with no `WITH`,
/// is, as [`asked`] gives one.
pub(crate) fn written(sql: &str) -> Option<(Option<usize>, String)> {
    let (toks, spans) = tokens_spanned(sql);
    if !verb_at(&toks, 0) || is_kw(&toks[0], "MERGE") {
        return None;
    }
    let at = if is_kw(&toks[0], "UPDATE") { 1 } else { 2 };
    let (_, start, _) = relation_span_at(&toks, at)?;
    crate::core::rql::policies::write_at(sql, spans[start].start)
}

/// `sql` for one who asks what it answers with: each write [`asked`] finds,
/// and each `INSERT` whose list holds a query, which is answered before that
/// is run, as a query of its table, whose columns have their types. `None`
/// when it has none.
pub(crate) fn described(sql: &str, columns: Columns<'_>) -> Option<String> {
    if !may_name_rows(sql) {
        return None;
    }
    let (toks, spans) = tokens_spanned(sql);
    let mut text = sql.to_string();
    let mut changed = false;
    // From the last on, so that what is before one stays where it is.
    for clause in clauses(&toks).iter().rev() {
        let of_new_rows = is_kw(&toks[clause.verb], "INSERT") && holds_a_query(&toks, clause);
        if !of_new_rows && !by_row(sql, &toks, &spans, clause, columns) {
            continue;
        }
        let (label, table) = target(&toks, clause.verb)?;
        let (from, to) = (spans[clause.verb].start, spans[clause.list.end - 1].end);
        let head = &sql[from..spans[clause.returning].start];
        let read = match crate::core::rql::policies::write_target(head) {
            Some(write) => write.joined.map_or_else(|| write.text.clone(), |joined| format!("{}, {joined}", write.text)),
            None => format!("{} AS {}", quote_ident(&table), quote_ident(&label)),
        };
        let first = spans[clause.list.start].start;
        let mut list = sql[first..to].to_string();
        for at in clause.list.clone().rev() {
            if qualifies(&toks, at).is_some_and(|name| name == "old" || name == "new") {
                list.replace_range(spans[at].start - first..spans[at].end - first, &quote_ident(&label));
            }
        }
        text.replace_range(from..to, &format!("SELECT {list} FROM {read}"));
        changed = true;
    }
    changed.then_some(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn renamed(sql: &str) -> Result<Option<String>, Refusal> {
        super::renamed(sql, &|table, column| (table == "t").then_some(column == "a"))
    }

    #[test]
    fn the_names_given_are_put_back() {
        let of = |sql: &str| renamed(sql).unwrap();
        assert_eq!(
            of("DELETE FROM t RETURNING WITH (OLD AS o, NEW AS n) o::text, n IS NULL, (o)::text, o :: text x").as_deref(),
            Some("DELETE FROM t RETURNING old::text AS \"o\", new IS NULL, (old)::text, old :: text x")
        );
        assert_eq!(
            of("DELETE FROM t RETURNING WITH (OLD AS o, NEW AS a) o, to_jsonb(o), a, 1 o").as_deref(),
            Some("DELETE FROM t RETURNING old AS \"o\", to_jsonb(old), a, 1 o")
        );
        assert_eq!(
            of("INSERT INTO t (b) SELECT b FROM u RETURNING WITH (NEW AS n) n").as_deref(),
            Some("INSERT INTO t (b) SELECT b FROM u RETURNING new AS \"n\"")
        );
        assert_eq!(
            of("MERGE INTO t USING t s ON t.a = s.a WHEN MATCHED THEN DELETE RETURNING WITH (OLD AS o) o").as_deref(),
            Some("MERGE INTO t USING t s ON t.a = s.a WHEN MATCHED THEN DELETE RETURNING old AS \"o\"")
        );
        // What the other has for columns is not known here.
        for from in ["u", "(SELECT 1 AS o) u", "f(1) u", "t s, LATERAL (SELECT 1 AS o) u"] {
            let sql = format!("UPDATE t SET b = 1 FROM {from} RETURNING WITH (OLD AS o) o");
            assert_eq!(of(&sql), Some(format!("UPDATE t SET b = 1 FROM {from} RETURNING o")));
        }
        assert_eq!(
            of("UPDATE t SET a = 1 RETURNING WITH (OLD AS o, NEW AS \"N\") id, o.a, \"N\".a - o.a AS d, 'o.a', x.o").as_deref(),
            Some("UPDATE t SET a = 1 RETURNING id, old.a, new.a - old.a AS d, 'o.a', x.o")
        );
        assert_eq!(
            of("WITH q AS (DELETE FROM t RETURNING WITH (old AS o) o.*) SELECT * FROM q o").as_deref(),
            Some("WITH q AS (DELETE FROM t RETURNING old.*) SELECT * FROM q o")
        );
        assert_eq!(
            of("UPDATE t SET a = (SELECT max(o.a) FROM t o) RETURNING WITH (OLD AS o) o.a").as_deref(),
            Some("UPDATE t SET a = (SELECT max(o.a) FROM t o) RETURNING old.a")
        );
        for sql in ["UPDATE t SET a = 1 RETURNING old.a", "WITH q AS (SELECT 1) SELECT * FROM q", "SELECT 'RETURNING WITH (OLD AS o)'"] {
            assert_eq!(of(sql), None, "{sql}");
        }
    }

    #[test]
    fn names_that_cannot_be_are_refused() {
        for (list, code) in [
            ("WITH (OLD AS o, OLD AS p) o.a", "42601"),
            ("WITH (OLD o) o.a", "42601"),
            ("WITH (OLD AS o)", "42601"),
            ("WITH (OLD AS o, NEW AS o) o.a", "42712"),
            ("WITH (OLD AS t) t.a", "42712"),
            ("WITH (OLD AS o) old.a", "42P01"),
            ("WITH (OLD AS o) (SELECT o.w FROM u o)", "0A000"),
        ] {
            assert_eq!(renamed(&format!("UPDATE t SET a = 1 RETURNING {list}")).unwrap_err().0, code, "{list}");
        }
        assert_eq!(renamed("UPDATE old SET a = 1 RETURNING WITH (OLD AS o) o.a").unwrap_err().0, "0A000");
    }

    /// `t (a, b)` and `u (k, c)`.
    fn columns(table: &str) -> Option<Vec<String>> {
        let of = |names: [&str; 2]| Some(names.map(str::to_string).to_vec());
        match table {
            "t" => of(["a", "b"]),
            "u" => of(["k", "c"]),
            _ => None,
        }
    }

    #[test]
    fn the_writes_whose_list_asks_a_query_are_found() {
        let of = |sql: &str| asked(sql, &columns);
        for sql in [
            "UPDATE t SET a = 1 RETURNING a, (SELECT count(*) FROM u)",
            "UPDATE t SET a = 1 RETURNING EXISTS (SELECT 1 FROM u WHERE k = a)",
            "DELETE FROM t RETURNING a IN (SELECT k FROM u)",
            "DELETE FROM t USING u WHERE k = a RETURNING (SELECT max(k) FROM u)",
            "INSERT INTO t VALUES (1, 2) ON CONFLICT (a) DO UPDATE SET b = 1 RETURNING (SELECT count(*) FROM u)",
            "INSERT INTO t VALUES (1, 2) RETURNING (SELECT c FROM u WHERE k = t.a)",
            "INSERT INTO t AS n VALUES (1, 2) RETURNING (SELECT c FROM u WHERE k = n.a)",
            "INSERT INTO t VALUES (1, 2) RETURNING (SELECT c FROM u WHERE k = a)",
            // Another query's `t` is not what the first reads.
            "INSERT INTO t VALUES (1, 2) RETURNING (SELECT c FROM u WHERE k = t.a), (SELECT count(*) FROM t)",
            "INSERT INTO t VALUES (1, 2) RETURNING (SELECT max(k) FROM (SELECT a AS k FROM t) q WHERE q.k < t.a)",
            "INSERT INTO t VALUES (1, 2) RETURNING (SELECT c FROM u WHERE k = public.t.a)",
        ] {
            assert_eq!(of(sql), [(None, "t".to_string())], "{sql}");
        }
        for sql in [
            "INSERT INTO t VALUES (1, 2) RETURNING a, (SELECT count(*) FROM u)",
            "INSERT INTO t VALUES (1, 2) RETURNING a, (SELECT max(a) FROM t)",
            "INSERT INTO t VALUES (1, 2) RETURNING a, (SELECT max(t.a) FROM t)",
            "INSERT INTO t VALUES (1, 2) RETURNING a, (SELECT max(a) FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = t.a)), (SELECT 1 FROM u)",
            "INSERT INTO t VALUES (1, 2) ON CONFLICT DO NOTHING RETURNING (SELECT count(*) FROM u)",
            "INSERT INTO t SELECT k, c FROM u RETURNING a",
            "UPDATE t SET a = (SELECT max(k) FROM u) RETURNING a, (a + 1)",
        ] {
            assert!(of(sql).is_empty(), "{sql}");
        }
        assert_eq!(
            described("UPDATE t SET a = 1 RETURNING a, (SELECT c FROM u WHERE k = a) AS c", &columns).as_deref(),
            Some("SELECT a, (SELECT c FROM u WHERE k = a) AS c FROM t")
        );
        // An INSERT's too, whose queries are answered before it is run.
        assert_eq!(
            described("INSERT INTO t VALUES (1, 2) RETURNING a, (SELECT count(*) FROM u)", &columns).as_deref(),
            Some("SELECT a, (SELECT count(*) FROM u) FROM \"t\" AS \"t\"")
        );
    }

    #[test]
    fn the_writes_that_name_the_rows_are_found() {
        let of = |sql: &str| asked(sql, &|_| None);
        assert_eq!(of("UPDATE t SET a = 1 RETURNING old.a"), [(None, "t".to_string())]);
        assert_eq!(of("WITH q AS (INSERT INTO u VALUES (1) RETURNING new.a) DELETE FROM t RETURNING a"), [(Some(0), "u".to_string())]);
        for sql in ["UPDATE old SET a = 1 RETURNING old.a", "UPDATE t SET a = 1 RETURNING a, 'old.a'", "UPDATE t SET a = new.b FROM new RETURNING new.b"] {
            assert!(of(sql).is_empty(), "{sql}");
        }
    }

    #[test]
    fn a_write_is_described_as_a_query_of_its_table() {
        let described = |sql: &str| super::described(sql, &|_| None);
        assert_eq!(
            described("UPDATE t AS x SET a = u.b FROM u WHERE u.k = x.k RETURNING old.a AS was, u.b").as_deref(),
            Some("SELECT \"x\".a AS was, u.b FROM t AS x, u")
        );
        assert_eq!(
            described("WITH q AS (INSERT INTO t VALUES (1) RETURNING new.*) SELECT * FROM q").as_deref(),
            Some("WITH q AS (SELECT \"t\".* FROM \"t\" AS \"t\") SELECT * FROM q")
        );
        assert_eq!(described("UPDATE t SET a = 1 RETURNING a"), None);
    }
}

//! `SELECT (SELECT max(t.id) FROM u) FROM t`: an aggregate in a subquery whose
//! argument reads the outer query's columns alone. In SQL it is the outer
//! query's own, computed over its rows and not over the subquery's. The outer
//! query is written as one over its own groups: `SELECT (SELECT __outer_1.a1
//! FROM u) FROM (SELECT max(t.id) AS a1 FROM t) AS __outer_1`.
//!
//! Asked of the statement as the client wrote it: a function's body put in
//! place of its call may hold one (`max($1)`, with `t.id` for its argument),
//! which is the body's own.
//!
//! A subquery with no `FROM` has no columns of its own, so an aggregate of any
//! column in one is an outer query's: `SELECT (SELECT sum(t.id)) FROM t` is
//! `SELECT (sum(t.id)) FROM t` (`from_less_values::folds_as_values`). One that
//! is more than its value is written over the groups, as the others are.

use super::distinct_on::{AGGREGATES, figure_name, may_call_an_aggregate, norm};
use super::lateral::binds_name;
use super::lock_set::{Tok, find_at_depth, is_kw, past_parens, query_around, tokens_spanned};
use super::outer_columns::KEYWORDS;
use crate::core::sql_scan::contains_ignore_ascii_case;
use std::ops::Range;

/// A refusal: its SQLSTATE and message.
pub(crate) type Refusal = (&'static str, String);

type ColumnsOf<'a> = &'a dyn Fn(&str) -> Option<Vec<String>>;

/// `sql` with each such aggregate computed in the query it is of; `None` when
/// it holds none. `own` tells of the names that may be functions of the
/// database.
pub(crate) fn rewrite(sql: &str, columns_of: ColumnsOf<'_>, own: &dyn Fn(&str) -> bool) -> Result<Option<String>, Refusal> {
    // Asked for every statement: a parenthesis that opens a query, first.
    let nests = memchr::memchr_iter(b'(', sql.as_bytes()).any(|open| {
        let inner = sql.as_bytes()[open + 1..].trim_ascii_start();
        inner.len() > 6 && inner[..6].eq_ignore_ascii_case(b"SELECT")
    });
    const PARTS: &[&str] = &["max", "min", "sum", "avg", "count", "_agg", "bool_", "bit_", "every", "stddev", "var", "any_value", "percentile_", "mode"];
    if !nests || !PARTS.iter().any(|name| contains_ignore_ascii_case(sql, name.as_bytes())) {
        return Ok(None);
    }
    // A bare name is qualified where it is an outer column's.
    let mut text = super::outer_columns::qualify(sql, columns_of).unwrap_or_else(|| sql.to_string());
    let mut changed = false;
    if !super::from_less_values::defines_a_routine(sql)
        && let Some(inlined) = super::from_less_values::folds_as_values(&text, own)
    {
        text = inlined;
        changed = true;
    }
    for round in 1..=16 {
        let next = {
            let read = Read::of(&text);
            match read.first_of_an_outer_query() {
                Some(found) => Some(read.over_groups(&found, round, columns_of)?),
                None => None,
            }
        };
        let Some(next) = next else { return Ok(changed.then_some(text)) };
        text = next;
        changed = true;
    }
    Err(("0A000", "a statement with aggregates of outer queries in so many subqueries is not supported".to_string()))
}

/// An aggregate in a subquery that is of the query `around`.
struct Found {
    around: Range<usize>,
    /// The parenthesis that opens the subquery it stands in, among the tokens
    /// of `around` itself.
    open: usize,
}

/// A call of an aggregate.
struct Call<'a> {
    /// Its tokens, `WITHIN GROUP` and `FILTER` among them.
    range: Range<usize>,
    /// The qualifiers of the columns it reads; `None` where one has none.
    of: Option<Vec<&'a str>>,
    /// Whether it reads a column with no qualifier.
    bare: bool,
}

/// What stands for the outer query's columns once it is grouped.
struct Groups {
    alias: String,
    /// Each key: its qualifier and name where it is a column, and its text.
    keys: Vec<(Option<(Option<String>, String)>, String)>,
    aggregates: Vec<String>,
}

impl Groups {
    fn key(&self, qualifier: Option<&str>, name: &str) -> Option<String> {
        let at = self.keys.iter().position(|(column, _)| {
            column.as_ref().is_some_and(|(q, n)| {
                n.eq_ignore_ascii_case(name) && !matches!((q, qualifier), (Some(a), Some(b)) if !a.eq_ignore_ascii_case(b))
            })
        })?;
        Some(format!("{}.k{}", self.alias, at + 1))
    }

    fn whole(&self, text: &str) -> Option<String> {
        let text = norm(text);
        self.keys.iter().position(|(_, key)| norm(key) == text).map(|at| format!("{}.k{}", self.alias, at + 1))
    }

    fn aggregate(&mut self, text: &str) -> String {
        let at = self.aggregates.iter().position(|a| a == text).unwrap_or_else(|| {
            self.aggregates.push(text.to_string());
            self.aggregates.len() - 1
        });
        format!("{}.a{}", self.alias, at + 1)
    }
}

struct Read<'a> {
    sql: &'a str,
    toks: Vec<Tok<'a>>,
    spans: Vec<Range<usize>>,
}

impl<'a> Read<'a> {
    fn of(sql: &'a str) -> Self {
        let (toks, spans) = tokens_spanned(sql);
        Self { sql, toks, spans }
    }

    fn text(&self, range: &Range<usize>) -> &'a str {
        match (self.spans.get(range.start), range.end.checked_sub(1).and_then(|last| self.spans.get(last))) {
            (Some(first), Some(last)) if first.start < last.end => &self.sql[first.start..last.end],
            _ => "",
        }
    }

    /// Whether the query `query` itself, no query within it, has a relation
    /// called `name`.
    fn binds(&self, query: &Range<usize>, name: &str) -> bool {
        let mut own = String::new();
        let mut i = query.start;
        while i < query.end {
            let opens = self.toks[i] == Tok::Punct('(')
                && self.toks.get(i + 1).is_some_and(|t| ["SELECT", "WITH", "VALUES"].iter().any(|w| is_kw(t, w)));
            if opens {
                own.push_str(" ()");
                i = past_parens(&self.toks, i);
                continue;
            }
            // (`a.b` keeps its dot beside it.)
            if self.toks[i] != Tok::Punct('.') && i.checked_sub(1).is_none_or(|p| self.toks[p] != Tok::Punct('.')) {
                own.push(' ');
            }
            own.push_str(&self.sql[self.spans[i].clone()]);
            i += 1;
        }
        binds(&own, name)
    }

    /// The query around `query`, and the parenthesis that opens the latter.
    fn outside(&self, query: &Range<usize>) -> Option<(Range<usize>, usize)> {
        let open = query.start.checked_sub(1)?;
        Some((query_around(&self.toks, open), open))
    }

    /// The aggregate whose name is `toks[i]`; `None` for any other token, and
    /// for a window function, which is of the query it stands in.
    fn call(&self, i: usize) -> Option<Call<'a>> {
        let toks = &self.toks;
        let Tok::Word { text: name, quoted: false } = &toks[i] else { return None };
        if toks.get(i + 1) != Some(&Tok::Punct('('))
            || i.checked_sub(1).is_some_and(|p| toks[p] == Tok::Punct('.'))
            || !AGGREGATES.iter().any(|a| name.eq_ignore_ascii_case(a))
        {
            return None;
        }
        // `WITHIN GROUP (…)` and `FILTER (…)` are read with the arguments.
        let is = |at: usize, word: &str| toks.get(at).is_some_and(|t| is_kw(t, word));
        let mut end = past_parens(toks, i + 1);
        loop {
            let open = if is(end, "WITHIN") && is(end + 1, "GROUP") {
                end + 2
            } else if is(end, "FILTER") {
                end + 1
            } else {
                break;
            };
            if toks.get(open) != Some(&Tok::Punct('(')) {
                break;
            }
            end = past_parens(toks, open);
        }
        if is(end, "OVER") {
            return None;
        }
        let of = qualifiers(toks, i + 2..end);
        let bare = of.is_none() && reads_a_bare_name(toks, i + 2..end);
        Some(Call { range: i..end, of, bare })
    }

    /// The query an aggregate in the subquery `query` is of, where that is one
    /// around it: the nearest that has a column it reads.
    fn owner(&self, query: &Range<usize>, call: &Call<'_>) -> Option<Found> {
        if call.bare {
            return self.owner_of_a_bare_name(query);
        }
        let of = call.of.as_ref().filter(|of| !of.is_empty())?;
        let mut own = query.clone();
        loop {
            if of.iter().any(|q| self.binds(&own, q)) {
                return None;
            }
            let (around, open) = self.outside(&own)?;
            if of.iter().any(|q| self.binds(&around, q)) {
                return Some(Found { around, open });
            }
            own = around;
        }
    }

    /// [`Self::owner`] of an aggregate over a name whose table is not told
    /// (`outer_columns` qualifies the others): in a subquery with no `FROM` it
    /// is a column of the nearest query around it that has one.
    fn owner_of_a_bare_name(&self, query: &Range<usize>) -> Option<Found> {
        let reads_rows = |query: &Range<usize>| {
            find_at_depth(&self.toks, query.clone(), |t| {
                is_kw(&self.toks[t], "FROM") && !(t > 0 && is_kw(&self.toks[t - 1], "DISTINCT"))
            })
            .is_some()
        };
        // (Of a routine's body it may be a parameter.)
        if super::from_less_values::defines_a_routine(self.sql) {
            return None;
        }
        let mut own = query.clone();
        while !reads_rows(&own) {
            let (around, open) = self.outside(&own)?;
            if reads_rows(&around) {
                // (A derived table or a `WITH` query reads nothing around it.)
                let read = !matches!(self.clause(&around, open).1, "" | "FROM");
                return read.then_some(Found { around, open });
            }
            own = around;
        }
        None
    }

    fn first_of_an_outer_query(&self) -> Option<Found> {
        (1..self.toks.len()).find_map(|i| {
            let call = self.call(i)?;
            let query = query_around(&self.toks, i);
            let reads = query.start > 0 && is_kw(&self.toks[query.start], "SELECT");
            if reads { self.owner(&query, &call) } else { None }
        })
    }

    /// Whether `toks[t]`, the word of a clause, opens one: `IS DISTINCT FROM`,
    /// `DISTINCT ON (…)` and `WITHIN GROUP` do not.
    fn opens_a_clause(&self, t: usize) -> bool {
        let toks = &self.toks;
        !(t > 0
            && (is_kw(&toks[t - 1], "DISTINCT") && (is_kw(&toks[t], "FROM") || is_kw(&toks[t], "ON"))
                || is_kw(&toks[t - 1], "WITHIN") && is_kw(&toks[t], "GROUP")))
    }

    /// The clause of the query `around` its token `open` stands in, and the
    /// last `SELECT` before that.
    fn clause(&self, around: &Range<usize>, open: usize) -> (Option<usize>, &'static str) {
        const CLAUSES: &[&str] =
            &["SELECT", "FROM", "ON", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "SET", "VALUES", "RETURNING"];
        let (mut select, mut clause, mut from) = (None, "", around.start);
        let word = |t: usize| CLAUSES.iter().find(|w| is_kw(&self.toks[t], w)).copied();
        while let Some(at) = find_at_depth(&self.toks, from..open, |t| word(t).is_some() && self.opens_a_clause(t)) {
            clause = word(at).unwrap_or("");
            if clause == "SELECT" {
                select = Some(at);
            }
            from = at + 1;
        }
        (select, clause)
    }

    /// The query that has the relation `name` for `toks[i]`: the nearest
    /// around it.
    fn binder(&self, i: usize, name: &str) -> Option<Range<usize>> {
        let mut query = query_around(&self.toks, i);
        while !self.binds(&query, name) {
            query = self.outside(&query)?.0;
        }
        Some(query)
    }

    /// The statement with the query of `found` written over its groups.
    fn over_groups(&self, found: &Found, round: usize, columns_of: ColumnsOf<'_>) -> Result<String, Refusal> {
        let toks = &self.toks;
        let around = &found.around;
        let not_here = |clause: &str| ("42803", format!("aggregate functions are not allowed in {clause}"));
        let unsupported = |what: &str| {
            ("0A000", format!("an aggregate of an outer query in a subquery is not supported {what}; compute it in a derived table of that query"))
        };
        let at_depth = |from: usize, to: usize, words: &[&str]| {
            find_at_depth(toks, from..to, |t| words.iter().any(|w| is_kw(&toks[t], w)) && self.opens_a_clause(t))
        };
        // The clause of the query the subquery stands in.
        let (select, clause) = self.clause(around, found.open);
        match clause {
            "WHERE" | "RETURNING" | "VALUES" => return Err(not_here(clause)),
            "GROUP" => return Err(not_here("GROUP BY")),
            "ON" => return Err(not_here("JOIN conditions")),
            "SET" => return Err(not_here("UPDATE")),
            "FROM" => return Err(not_here("FROM clause of their own query level")),
            "LIMIT" | "OFFSET" | "FETCH" => return Err(not_here(if clause == "OFFSET" { "OFFSET" } else { "LIMIT" })),
            "SELECT" | "HAVING" | "WINDOW" | "ORDER" => {}
            _ => return Err(unsupported("there")),
        }
        let Some(select) = select else { return Err(unsupported("there")) };
        // The query ends where the next of a set operation begins, and an
        // `INSERT`'s where its own clauses do.
        let ends = |t: usize| {
            ["UNION", "INTERSECT", "EXCEPT", "RETURNING"].iter().any(|w| is_kw(&toks[t], w))
                || (is_kw(&toks[t], "ON") && toks.get(t + 1).is_some_and(|n| is_kw(n, "CONFLICT")))
                || toks[t] == Tok::Punct(';')
                || (is_kw(&toks[t], "WITH") && toks.get(t + 1).is_some_and(|n| is_kw(n, "DATA") || is_kw(n, "NO") || is_kw(n, "CHECK")))
        };
        let mut end = find_at_depth(toks, select + 1..around.end, ends).unwrap_or(around.end);
        // The last of a set operation is followed by the whole's `ORDER BY`.
        let follows = at_depth(around.start, select, &["UNION", "INTERSECT", "EXCEPT"]).is_some();
        if follows && let Some(at) = at_depth(select, end, &["ORDER", "LIMIT", "OFFSET", "FETCH"]) {
            if found.open > at {
                return Err(unsupported("in the ORDER BY of a set operation"));
            }
            end = at;
        }
        let Some(from) = at_depth(select, end, &["FROM"]) else { return Err(unsupported("there")) };
        let locking = find_at_depth(toks, from..end, |t| {
            is_kw(&toks[t], "FOR") && toks.get(t + 1).is_some_and(|n| ["UPDATE", "SHARE", "NO", "KEY"].iter().any(|w| is_kw(n, w)))
        });
        if let Some(at) = locking {
            let name = match toks.get(at + 1) {
                Some(t) if is_kw(t, "UPDATE") => "FOR UPDATE",
                Some(t) if is_kw(t, "SHARE") => "FOR SHARE",
                Some(t) if is_kw(t, "NO") => "FOR NO KEY UPDATE",
                _ => "FOR KEY SHARE",
            };
            return Err(("0A000", format!("{name} is not allowed with aggregate functions")));
        }
        let tail = at_depth(from, end, &["HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH"]).unwrap_or(end);
        let group = at_depth(from, tail, &["GROUP"]);
        let having = (tail < end && is_kw(&toks[tail], "HAVING")).then_some(tail);
        let after = match having {
            Some(at) => at_depth(at + 1, end, &["WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH"]).unwrap_or(end),
            None => tail,
        };

        // The select list, past `DISTINCT` and `DISTINCT ON (…)`.
        let mut list = select + 1;
        if is_kw(&toks[list], "ALL") || is_kw(&toks[list], "DISTINCT") {
            list += 1;
            if is_kw(&toks[list], "ON") {
                list = past_parens(toks, list + 1);
            }
        }
        let items = self.pieces(list..from);
        let aliased: Vec<(&str, Option<String>)> = items.iter().map(|item| super::lexer_query::split_alias(self.text(item))).collect();

        let relations: Vec<(String, Option<Vec<String>>)> = super::lock_set::relation_references(self.text(&(from..group.unwrap_or(tail))))
            .into_iter()
            .map(|r| {
                let columns = columns_of(&r.name);
                (r.name, columns)
            })
            .collect();
        let is_column = |name: &str| relations.iter().any(|(_, columns)| columns.as_ref().is_some_and(|c| c.iter().any(|c| c.eq_ignore_ascii_case(name))));

        let mut alias = format!("__outer_{round}");
        while contains_ignore_ascii_case(self.sql, alias.as_bytes()) {
            alias.push('_');
        }
        let mut groups = Groups { alias, keys: Vec::new(), aggregates: Vec::new() };
        if let Some(group) = group {
            for key in self.pieces(group + 2..tail) {
                let text = self.text(&key);
                let sets = ["ROLLUP", "CUBE", "GROUPING", "ALL", "DISTINCT"].iter().any(|w| is_kw(&toks[key.start], w));
                if sets || text == "()" {
                    return Err(unsupported("with grouping sets"));
                }
                let named = |name: &str| aliased.iter().find(|(_, a)| a.as_deref().is_some_and(|a| a.eq_ignore_ascii_case(name))).map(|(e, _)| *e);
                // `GROUP BY 1`, and the name of an item no column has.
                let text = match text.parse::<usize>() {
                    Ok(n) => match n.checked_sub(1).and_then(|n| aliased.get(n)) {
                        Some((expr, _)) => *expr,
                        None => return Err(("42P10", format!("GROUP BY position {n} is not in select list"))),
                    },
                    Err(_) if key.len() == 1 && !is_column(text) => named(text.trim_matches('"')).unwrap_or(text),
                    Err(_) => text,
                };
                if may_call_an_aggregate(text) {
                    return Err(not_here("GROUP BY"));
                }
                groups.keys.push((column_of(text), text.to_string()));
            }
        }

        let lone = relations.len() == 1 && self.pieces(from + 1..group.unwrap_or(tail)).len() == 1;
        let mut edits: Vec<(Range<usize>, String)> = Vec::new();
        // The items, each under the name it had.
        for (item, (expr, given)) in items.iter().zip(&aliased) {
            if toks[item.end - 1] == Tok::Punct('*') && (item.len() == 1 || toks[item.end - 2] == Tok::Punct('.')) {
                return match relations.first() {
                    Some((name, Some(columns))) if !columns.is_empty() => Err(ungrouped(&format!("{name}.{}", columns[0]))),
                    _ => Err(unsupported("beside a *")),
                };
            }
            let whole = groups.whole(expr);
            let before = edits.len();
            let named = item.start + tokens_spanned(expr).0.len();
            match whole {
                Some(key) => edits.push((self.spans[item.start].start..self.spans[named - 1].end, key)),
                None => self.swap(item.start..named, around, &mut groups, &mut edits, &is_column, lone.then(|| relations[0].0.as_str()))?,
            }
            if given.is_none() && edits.len() > before {
                let at = self.spans[named - 1].end;
                edits.push((at..at, format!(" AS {}", crate::core::rql::views::quote_ident(&figure_name(expr)))));
            }
        }
        // `DISTINCT ON (…)`, `HAVING`, and what follows.
        let relation = lone.then(|| relations[0].0.as_str());
        self.swap(select + 1..list, around, &mut groups, &mut edits, &is_column, relation)?;
        if let Some(having) = having {
            self.swap(having + 1..after, around, &mut groups, &mut edits, &is_column, relation)?;
            edits.push((self.spans[having].clone(), "WHERE".to_string()));
        }
        let order = at_depth(after, end, &["ORDER"]);
        let order_end = order.map_or(after, |at| at_depth(at, end, &["LIMIT", "OFFSET", "FETCH"]).unwrap_or(end));
        self.swap(after..order.unwrap_or(end), around, &mut groups, &mut edits, &is_column, relation)?;
        for term in order.map_or_else(Vec::new, |at| self.pieces(at + 2..order_end)) {
            // The name of an item is that item.
            let first = self.text(&(term.start..term.start + 1)).trim_matches('"');
            let alone = toks.get(term.start + 1).is_none_or(|t| term.len() == 1 || ["ASC", "DESC", "NULLS", "USING"].iter().any(|w| is_kw(t, w)));
            let item = aliased.iter().any(|(expr, given)| match given {
                Some(given) => given.eq_ignore_ascii_case(first),
                None => figure_name(expr).eq_ignore_ascii_case(first),
            });
            if alone && item {
                continue;
            }
            self.swap(term, around, &mut groups, &mut edits, &is_column, relation)?;
        }

        // What the groups are made of must not read a query further out: a
        // derived table does not see it.
        let inner = from..tail;
        for i in inner.clone().chain(select..from).chain(tail..end) {
            let Some(name) = self.qualifier(i) else { continue };
            let of_groups = inner.contains(&i) || self.stands_in_an_aggregate(i, around);
            if of_groups && self.binder(i, name).is_some_and(|query| query.start < around.start) {
                return Err(unsupported("in a query that is itself correlated"));
            }
        }

        let mut made: Vec<String> = groups.keys.iter().enumerate().map(|(n, (_, key))| format!("{key} AS k{}", n + 1)).collect();
        made.extend(groups.aggregates.iter().enumerate().map(|(n, call)| format!("{call} AS a{}", n + 1)));
        let source = self.text(&(from..group.unwrap_or(tail)));
        let by = match groups.keys.is_empty() {
            true => String::new(),
            false => format!(" GROUP BY {}", groups.keys.iter().map(|(_, key)| key.as_str()).collect::<Vec<_>>().join(", ")),
        };
        edits.push((
            self.spans[from].start..self.spans[tail - 1].end,
            format!("FROM (SELECT {} {source}{by}) AS {}", made.join(", "), groups.alias),
        ));
        edits.sort_by_key(|(range, _)| (range.start, range.end));
        let mut out = String::with_capacity(self.sql.len() + 128);
        let mut copied = 0;
        for (range, text) in edits {
            out.push_str(&self.sql[copied..range.start]);
            out.push_str(&text);
            copied = range.end;
        }
        out.push_str(&self.sql[copied..]);
        Ok(out)
    }

    /// The pieces of `range` between the commas outside its parentheses.
    fn pieces(&self, range: Range<usize>) -> Vec<Range<usize>> {
        let mut pieces = Vec::new();
        let mut start = range.start;
        while let Some(at) = find_punct(&self.toks, start..range.end, ',') {
            pieces.push(start..at);
            start = at + 1;
        }
        pieces.push(start..range.end);
        pieces.retain(|piece| !piece.is_empty());
        pieces
    }

    /// The name `toks[i]`, where it stands before a column's: `t` of `t.id`.
    fn qualifier(&self, i: usize) -> Option<&'a str> {
        let Tok::Word { text, .. } = &self.toks[i] else { return None };
        let after_a_dot = i.checked_sub(1).is_some_and(|p| self.toks[p] == Tok::Punct('.'));
        (!after_a_dot && self.toks.get(i + 1) == Some(&Tok::Punct('.'))).then_some(*text)
    }

    /// Whether `toks[i]` is in an aggregate that is of the query `around`.
    fn stands_in_an_aggregate(&self, i: usize, around: &Range<usize>) -> bool {
        (around.start..i).any(|at| {
            self.call(at).is_some_and(|call| call.range.contains(&i) && self.is_of(at, &call, around))
        })
    }

    /// Whether the aggregate `call` at `at` is of the query `around`.
    fn is_of(&self, at: usize, call: &Call<'_>, around: &Range<usize>) -> bool {
        let query = query_around(&self.toks, at);
        query.start == around.start || self.owner(&query, call).is_some_and(|found| found.around.start == around.start)
    }

    /// Writes each aggregate and each column of the query `around` in `range`
    /// as its groups have it.
    fn swap(
        &self,
        range: Range<usize>,
        around: &Range<usize>,
        groups: &mut Groups,
        edits: &mut Vec<(Range<usize>, String)>,
        is_column: &dyn Fn(&str) -> bool,
        relation: Option<&str>,
    ) -> Result<(), Refusal> {
        let toks = &self.toks;
        let mut i = range.start;
        while i < range.end {
            if let Some(call) = self.call(i)
                && self.is_of(i, &call, around)
            {
                edits.push((self.spans[i].start..self.spans[call.range.end - 1].end, groups.aggregate(self.text(&call.range))));
                i = call.range.end;
                continue;
            }
            let Tok::Word { text, quoted } = &toks[i] else {
                i += 1;
                continue;
            };
            let direct = query_around(toks, i).start == around.start;
            if let Some(qualifier) = self.qualifier(i) {
                let called = toks.get(i + 3).is_some_and(|t| matches!(t, Tok::Punct('(' | '.')));
                let of_it = !called && self.binder(i, qualifier).is_some_and(|query| query.start == around.start);
                if of_it {
                    let name = match toks.get(i + 2) {
                        Some(Tok::Word { text, .. }) => *text,
                        _ => return Err(("0A000", "a whole row beside an aggregate of an outer query is not supported".to_string())),
                    };
                    match groups.key(Some(qualifier), name) {
                        Some(key) => edits.push((self.spans[i].start..self.spans[i + 2].end, key)),
                        None if direct => return Err(ungrouped(&format!("{qualifier}.{name}"))),
                        None => return Err(("42803", format!("subquery uses ungrouped column \"{qualifier}.{name}\" from outer query"))),
                    }
                }
                i += 3;
                continue;
            }
            let before = i.checked_sub(1).map(|p| &toks[p]);
            let next = toks.get(i + 1);
            if direct && next == Some(&Tok::Punct('(')) && !quoted && may_call_an_aggregate(&format!("{text}(")) && self.call(i).is_none() {
                // (A window function keeps its place; its arguments are read.)
                let past = past_parens(toks, i + 1);
                let past = if toks.get(past).is_some_and(|t| is_kw(t, "FILTER")) { past_parens(toks, past + 1) } else { past };
                if !toks.get(past).is_some_and(|t| is_kw(t, "OVER")) {
                    return Err(("0A000", format!("{text}() beside an aggregate of an outer query is not supported")));
                }
            }
            // (`CAST(a AS date)` names a type.)
            let plain = !before.is_some_and(|t| matches!(t, Tok::Punct('.' | ':')) || is_kw(t, "AS")) && !matches!(next, Some(Tok::Punct('(') | Tok::Other));
            if direct && plain && (*quoted || !KEYWORDS.iter().any(|k| text.eq_ignore_ascii_case(k))) {
                if let Some(key) = groups.key(None, text) {
                    edits.push((self.spans[i].clone(), key));
                } else if is_column(text) {
                    return Err(ungrouped(&relation.map_or_else(|| text.to_string(), |r| format!("{r}.{text}"))));
                }
            }
            i += 1;
        }
        Ok(())
    }
}

fn ungrouped(column: &str) -> Refusal {
    ("42803", format!("column \"{column}\" must appear in the GROUP BY clause or be used in an aggregate function"))
}

/// `a.b` or `b` as its qualifier and its name; `None` for what is no column.
fn column_of(text: &str) -> Option<(Option<String>, String)> {
    let (toks, _) = tokens_spanned(text);
    match &toks[..] {
        [Tok::Word { text, .. }] => Some((None, text.to_string())),
        [Tok::Word { text: of, .. }, Tok::Punct('.'), Tok::Word { text, .. }] => Some((Some(of.to_string()), text.to_string())),
        _ => None,
    }
}

/// The first `mark` of `range` outside parentheses and brackets.
fn find_punct(toks: &[Tok<'_>], range: Range<usize>, mark: char) -> Option<usize> {
    let mut depth = 0usize;
    for i in range {
        match &toks[i] {
            Tok::Punct('(' | '[') => depth += 1,
            Tok::Punct(')' | ']') => depth = depth.saturating_sub(1),
            Tok::Punct(p) if depth == 0 && *p == mark => return Some(i),
            _ => {}
        }
    }
    None
}

/// [`binds_name`], and of a name in quotes (`FROM "t"`), which that passes
/// over.
fn binds(body: &str, name: &str) -> bool {
    let quoted = format!("\"{name}\"");
    let bytes = body.as_bytes();
    binds_name(body, name)
        || memchr::memmem::find_iter(bytes, quoted.as_bytes())
            .any(|at| bytes.get(at + quoted.len()) != Some(&b'.') && (at == 0 || bytes[at - 1] != b'.'))
}

/// The qualifiers of the columns `toks[range]` names; `None` where a name
/// stands without one, or a query of its own.
fn qualifiers<'a>(toks: &[Tok<'a>], range: std::ops::Range<usize>) -> Option<Vec<&'a str>> {
    let mut found = Vec::new();
    let mut i = range.start;
    while i < range.end {
        let Tok::Word { text, quoted } = &toks[i] else {
            i += 1;
            continue;
        };
        if is_kw(&toks[i], "SELECT") {
            return None;
        }
        if names_no_column(toks, i) {
            i += 1;
            while i + 1 < range.end && toks[i] == Tok::Punct('.') {
                i += 2;
            }
            continue;
        }
        let next = toks.get(i + 1).filter(|_| i + 1 < range.end);
        if next == Some(&Tok::Punct('.')) {
            // `a.b`; of `s.a.b` the table is not told here.
            // (`count(t.*)` reads `t`.)
            if toks.get(i + 3) == Some(&Tok::Punct('.')) || !matches!(toks.get(i + 2), Some(Tok::Word { .. } | Tok::Punct('*'))) {
                return None;
            }
            found.push(*text);
            i += 3;
            continue;
        }
        let of_a_type = i > 0 && toks[i - 1] == Tok::Punct(':');
        let called = next == Some(&Tok::Punct('('));
        if *quoted || !(of_a_type || called || KEYWORDS.iter().any(|k| text.eq_ignore_ascii_case(k))) {
            return None;
        }
        i += 1;
    }
    Some(found)
}

/// Whether the word `toks[i]` begins the name of a type (`a::mood`, `CAST(a AS
/// mood)`) or of a collation.
fn names_no_column(toks: &[Tok<'_>], i: usize) -> bool {
    let Some(before) = i.checked_sub(1).map(|p| &toks[p]) else { return false };
    is_kw(before, "AS") || is_kw(before, "COLLATE") || *before == Tok::Punct(':') && i > 1 && toks[i - 2] == Tok::Punct(':')
}

/// Whether `toks[range]`, a call's arguments and what is read with them, names
/// a column without its table outside a query of its own.
fn reads_a_bare_name(toks: &[Tok<'_>], range: Range<usize>) -> bool {
    let mut i = range.start;
    while i < range.end {
        let opens = toks[i] == Tok::Punct('(')
            && toks.get(i + 1).is_some_and(|t| ["SELECT", "WITH", "VALUES"].iter().any(|w| is_kw(t, w)));
        if opens {
            i = past_parens(toks, i);
            continue;
        }
        let Tok::Word { text, quoted } = &toks[i] else {
            i += 1;
            continue;
        };
        let after = toks.get(i + 1);
        // (The last part of a longer name; a call; `date '…'`.)
        let named = !names_no_column(toks, i)
            && !(i > 0 && toks[i - 1] == Tok::Punct('.'))
            && !matches!(after, Some(Tok::Punct('(' | '.') | Tok::Other));
        let word = || KEYWORDS.iter().chain(super::from_less_values::NO_COLUMN).any(|k| text.eq_ignore_ascii_case(k));
        if named && (*quoted || !word()) {
            return true;
        }
        i += 1;
    }
    false
}

/// The first aggregate or window call of `sql` that stands where PostgreSQL
/// takes none (`WHERE count(*) > 1`, `sum(max(a))`): its byte, and the refusal.
/// Asked once a statement has failed, as each reader words it its own way.
pub(crate) fn misplaced(sql: &str, columns_of: ColumnsOf<'_>) -> Option<(usize, Refusal)> {
    let read = Read::of(sql);
    (0..read.toks.len()).find_map(|i| read.misplaced_call(i, columns_of).map(|refusal| (read.spans[i].start, refusal)))
}

/// PostgreSQL's refusal of `FROM name(…)` in `sql`, `name` being an aggregate
/// or a window function.
pub(crate) fn called_as_relation(sql: &str, name: &str) -> Option<Refusal> {
    let aggregate = AGGREGATES.iter().any(|a| name.eq_ignore_ascii_case(a));
    let window = super::declared_text::WINDOW.iter().any(|w| name.eq_ignore_ascii_case(w));
    if !(aggregate || window) || !super::lock_set::function_references(sql).iter().any(|f| f.name.eq_ignore_ascii_case(name)) {
        return None;
    }
    Some(match aggregate {
        true => ("42803", "aggregate functions are not allowed in functions in FROM".to_string()),
        false => ("42809", format!("window function {} requires an OVER clause", name.to_ascii_lowercase())),
    })
}

impl Read<'_> {
    /// Whether `toks[i]` names a call of an aggregate or a window function,
    /// and then whether `OVER` follows it.
    fn folds(&self, i: usize) -> Option<bool> {
        let toks = &self.toks;
        let Some(Tok::Word { text: name, quoted: false }) = toks.get(i) else { return None };
        let qualified = i.checked_sub(1).is_some_and(|p| toks[p] == Tok::Punct('.'))
            && i.checked_sub(2).is_none_or(|q| !is_kw(&toks[q], "pg_catalog"));
        let aggregate = AGGREGATES.iter().any(|a| name.eq_ignore_ascii_case(a));
        let window = super::declared_text::WINDOW.iter().any(|w| name.eq_ignore_ascii_case(w));
        if qualified || !(aggregate || window) || toks.get(i + 1) != Some(&Tok::Punct('(')) {
            return None;
        }
        let mut end = past_parens(toks, i + 1);
        let is = |at: usize, word: &str| toks.get(at).is_some_and(|t| is_kw(t, word));
        loop {
            end = match () {
                _ if is(end, "WITHIN") && is(end + 1, "GROUP") => past_parens(toks, end + 2),
                _ if is(end, "FILTER") => past_parens(toks, end + 1),
                _ if (is(end, "IGNORE") || is(end, "RESPECT")) && is(end + 1, "NULLS") => end + 2,
                _ => break,
            };
        }
        let over = is(end, "OVER");
        (aggregate || over).then_some(over)
    }

    fn misplaced_call(&self, i: usize, columns_of: ColumnsOf<'_>) -> Option<Refusal> {
        let toks = &self.toks;
        let over = self.folds(i)?;
        let refuse = |clause: &str| {
            Some(match over {
                true => ("42P20", format!("window functions are not allowed in {clause}")),
                false => ("42803", format!("aggregate functions are not allowed in {clause}")),
            })
        };
        let query = query_around(toks, i);
        // One of an outer query's columns is that query's, and may stand there.
        if query.start > 0 && !over {
            let own = |name: &str| {
                super::lock_set::relation_references(self.text(&query))
                    .iter()
                    .any(|r| columns_of(&r.name).is_none_or(|columns| columns.iter().any(|c| c.eq_ignore_ascii_case(name))))
            };
            let inside = i + 2..past_parens(toks, i + 1).saturating_sub(1);
            let of_another = match qualifiers(toks, inside.clone()) {
                Some(of) => !of.is_empty() && !of.iter().any(|q| self.binds(&query, q)),
                None => !inside.clone().any(|t| matches!(&toks[t], Tok::Word { text, .. } if own(text))),
            };
            if of_another {
                return None;
            }
        }
        let is = |at: Option<usize>, word: &str| at.and_then(|at| toks.get(at)).is_some_and(|t| is_kw(t, word));
        let before = |at: usize, word: &str| is(at.checked_sub(1), word);
        // The parentheses around it in its own query, the innermost last.
        let mut open: Vec<usize> = Vec::new();
        for at in query.start..i {
            match toks[at] {
                Tok::Punct('(') => open.push(at),
                Tok::Punct(')') => {
                    open.pop();
                }
                _ => {}
            }
        }
        let joins = |t: usize| is_kw(&toks[t], "ON") && !before(t, "DISTINCT") && !is(Some(t + 1), "CONFLICT");
        for &at in open.iter().rev() {
            if find_at_depth(toks, at + 1..i, joins).is_some() {
                return refuse("JOIN conditions");
            }
            if before(at, "FILTER") {
                return refuse("FILTER");
            }
            if before(at, "OVER") && over {
                return refuse("window definitions");
            }
            let within = before(at, "GROUP") && at.checked_sub(2).is_some_and(|p| is_kw(&toks[p], "WITHIN"));
            match at.checked_sub(1).and_then(|p| self.folds(p)) {
                Some(false) if over => {
                    return Some(("42803", "aggregate function calls cannot contain window function calls".to_string()));
                }
                Some(true) if over => return Some(("42P20", "window function calls cannot be nested".to_string())),
                Some(false) => return Some(("42803", "aggregate function calls cannot be nested".to_string())),
                _ if within && !over => return Some(("42803", "aggregate function calls cannot be nested".to_string())),
                _ => {}
            }
        }
        const CLAUSES: &[&str] =
            &["SELECT", "FROM", "ON", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "SET", "VALUES", "RETURNING"];
        let clause = |t: usize| {
            CLAUSES.iter().find(|w| is_kw(&toks[t], w)).copied().filter(|w| match *w {
                "ON" => joins(t),
                "FROM" => !before(t, "DISTINCT"),
                "GROUP" => !before(t, "WITHIN"),
                _ => t.checked_sub(1).is_none_or(|p| toks[p] != Tok::Punct('.')),
            })
        };
        let (mut last, mut from) = ("", query.start);
        while let Some(at) = find_at_depth(toks, from..i, |t| clause(t).is_some()) {
            last = clause(at).unwrap_or("");
            from = at + 1;
        }
        match last {
            "WHERE" | "RETURNING" | "VALUES" | "LIMIT" | "OFFSET" => refuse(last),
            "FETCH" => refuse("LIMIT"),
            "GROUP" => refuse("GROUP BY"),
            "ON" => refuse("JOIN conditions"),
            "SET" => refuse("UPDATE"),
            "FROM" => refuse("functions in FROM"),
            "HAVING" if over => refuse("HAVING"),
            _ => None,
        }
    }
}

/// [`rewrite`] over `database`'s tables, those of a session's own among them
/// by the names `real` gives.
pub(crate) fn rewrite_in(
    database: &crate::core::database::Database,
    sql: &str,
    real: &dyn Fn(&str) -> Option<String>,
) -> Result<Option<String>, Refusal> {
    let columns = |name: &str| super::table_column_lists::columns_in(database, real(name).as_deref().unwrap_or(name));
    rewrite(sql, &columns, &|name: &str| database.functions.may_hold(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn written(sql: &str) -> Result<Option<String>, Refusal> {
        let columns = |name: &str| match name {
            "t" => Some(vec!["id".to_string(), "n".to_string()]),
            "u" => Some(vec!["k".to_string(), "total".to_string()]),
            _ => None,
        };
        rewrite(sql, &columns, &|_| false)
    }

    fn run(sql: &str) -> bool {
        written(sql).as_ref() != Ok(&None)
    }

    #[test]
    fn the_outer_query_is_written_over_its_groups() {
        for (sql, over) in [
            ("SELECT (SELECT max(t.id) FROM u) FROM t", "SELECT (SELECT __outer_1.a1 FROM u) AS \"max\" FROM (SELECT max(t.id) AS a1 FROM t) AS __outer_1"),
            (
                "SELECT n, count(*), (SELECT max(t.id) FROM u WHERE u.k = t.n) AS m FROM t WHERE id > 1 GROUP BY n HAVING count(*) > 1 ORDER BY min(t.id), m",
                "SELECT __outer_1.k1 AS \"n\", __outer_1.a1 AS \"count\", (SELECT __outer_1.a2 FROM u WHERE u.k = __outer_1.k1) AS m \
                 FROM (SELECT n AS k1, count(*) AS a1, max(t.id) AS a2, min(t.id) AS a3 FROM t WHERE id > 1 GROUP BY n) AS __outer_1 \
                 WHERE __outer_1.a1 > 1 ORDER BY __outer_1.a3, m",
            ),
            (
                "SELECT CAST(id AS n), (SELECT max(t.n) FROM u) AS m FROM t GROUP BY id",
                "SELECT CAST(__outer_1.k1 AS n) AS \"id\", (SELECT __outer_1.a1 FROM u) AS m FROM (SELECT id AS k1, max(t.n) AS a1 FROM t GROUP BY id) AS __outer_1",
            ),
            (
                "SELECT (SELECT max(t.id) FROM u) FROM t UNION ALL SELECT 5 ORDER BY 1",
                "SELECT (SELECT __outer_1.a1 FROM u) AS \"max\" FROM (SELECT max(t.id) AS a1 FROM t) AS __outer_1 UNION ALL SELECT 5 ORDER BY 1",
            ),
            // With no `FROM` of its own: the value, where it is no more.
            ("SELECT (SELECT sum(t.id)) FROM t", "SELECT (sum(t.id)) AS \"sum\" FROM t"),
            ("SELECT n, (SELECT sum(id) + 1 AS s) FROM t GROUP BY n", "SELECT n, (sum(t.id) + 1) AS \"s\" FROM t GROUP BY n"),
            ("SELECT (SELECT sum(x.a)) FROM (VALUES (1), (2)) x(a)", "SELECT (sum(x.a)) AS \"sum\" FROM (VALUES (1), (2)) x(a)"),
            ("SELECT n FROM t GROUP BY n HAVING (SELECT sum(t.id)) > 1 ORDER BY (SELECT max(t.id))", "SELECT n FROM t GROUP BY n HAVING (sum(t.id)) > 1 ORDER BY (max(t.id))"),
            ("SELECT u.k, (SELECT (SELECT sum(t.id)) FROM t WHERE t.n = u.k) FROM u", "SELECT u.k, (SELECT (sum(t.id)) AS \"sum\" FROM t WHERE t.n = u.k) FROM u"),
            ("SELECT (SELECT (SELECT sum(t.id))) FROM t", "SELECT ((sum(t.id))) AS \"sum\" FROM t"),
            ("SELECT (SELECT sum(t.id) LIMIT 1) AS s FROM t", "SELECT (SELECT __outer_1.a1 LIMIT 1) AS s FROM (SELECT sum(t.id) AS a1 FROM t) AS __outer_1"),
            (
                "SELECT (SELECT sum(t.id) + count(*)) AS s FROM t",
                "SELECT (SELECT __outer_1.a1 + count(*)) AS s FROM (SELECT sum(t.id) AS a1 FROM t) AS __outer_1",
            ),
            (
                "SELECT EXISTS (SELECT sum(a)) AS e FROM v",
                "SELECT EXISTS (SELECT __outer_1.a1) AS e FROM (SELECT sum(a) AS a1 FROM v) AS __outer_1",
            ),
        ] {
            assert_eq!(written(sql).unwrap().as_deref(), Some(over), "{sql}");
        }
    }

    #[test]
    fn a_call_is_refused_by_the_clause_it_stands_in() {
        let columns = |name: &str| match name {
            "t" => Some(vec!["id".to_string(), "n".to_string()]),
            "u" => Some(vec!["k".to_string(), "total".to_string()]),
            _ => None,
        };
        let aggregate = |clause: &str| Some(("42803", format!("aggregate functions are not allowed in {clause}")));
        let window = |clause: &str| Some(("42P20", format!("window functions are not allowed in {clause}")));
        let nested = Some(("42803", "aggregate function calls cannot be nested".to_string()));
        for (sql, said) in [
            ("SELECT id FROM t WHERE id = 1 AND count(*) > 1", aggregate("WHERE")),
            ("SELECT id FROM t WHERE id IN (sum(n))", aggregate("WHERE")),
            ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE max(k) = 1)", aggregate("WHERE")),
            ("SELECT id FROM t WHERE percentile_cont(0.5) WITHIN GROUP (ORDER BY n) > 1", aggregate("WHERE")),
            ("SELECT id FROM t GROUP BY id, sum(n)", aggregate("GROUP BY")),
            ("SELECT t.id FROM t JOIN u ON max(u.k) = t.id", aggregate("JOIN conditions")),
            ("SELECT t.id FROM (t JOIN u ON max(u.k) = t.id)", aggregate("JOIN conditions")),
            ("SELECT id FROM t, generate_series(1, max(n)) g", aggregate("functions in FROM")),
            ("SELECT id FROM t LIMIT max(id)", aggregate("LIMIT")),
            ("SELECT sum(id) FILTER (WHERE max(n) > 1) FROM t", aggregate("FILTER")),
            ("UPDATE t SET n = max(id)", aggregate("UPDATE")),
            ("INSERT INTO t VALUES (max(1), 2)", aggregate("VALUES")),
            ("DELETE FROM t RETURNING count(*)", aggregate("RETURNING")),
            ("SELECT id FROM t WHERE sum(id) OVER () > 1", window("WHERE")),
            ("SELECT id FROM t GROUP BY id HAVING row_number() OVER () = 1", window("HAVING")),
            ("SELECT rank() OVER (ORDER BY rank() OVER ()) FROM t", window("window definitions")),
            ("SELECT sum(count(*)) FROM t", nested.clone()),
            ("SELECT id FROM t GROUP BY id HAVING max(sum(n) + 1) > 1", nested),
            // Each of these may stand where it does.
            ("SELECT sum(count(*)) OVER (ORDER BY max(n)) FROM t GROUP BY id", None),
            ("SELECT id FROM t WHERE id = (SELECT max(k) FROM u)", None),
            ("SELECT n FROM t GROUP BY n HAVING EXISTS (SELECT 1 FROM u WHERE k = max(t.id))", None),
            ("SELECT n FROM t GROUP BY n HAVING EXISTS (SELECT 1 FROM u WHERE k = max(id))", None),
            ("SELECT a.count(1), \"max\"(n) FROM t WHERE max > 1", None),
            ("SELECT DISTINCT ON (max(n)) id FROM t GROUP BY id ORDER BY max(n), sum(id)", None),
            ("SELECT n IS DISTINCT FROM max(id) FROM t GROUP BY n", None),
        ] {
            assert_eq!(misplaced(sql, &columns).map(|(_, refusal)| refusal), said, "{sql}");
        }
        assert_eq!(misplaced("SELECT id FROM t WHERE sum(n) > 1", &columns).map(|(at, _)| at), Some(23));
    }

    #[test]
    fn what_has_no_groups_is_refused() {
        for (sql, code, said) in [
            ("SELECT (SELECT max(t.id) FROM u), t.n FROM t", "42803", "column \"t.n\" must appear"),
            ("SELECT (SELECT max(t.id) FROM u), n FROM t", "42803", "column \"t.n\" must appear"),
            ("SELECT *, (SELECT max(t.id) FROM u) FROM t", "42803", "column \"t.id\" must appear"),
            ("SELECT (SELECT max(t.id) FROM u WHERE t.n = 1) FROM t", "42803", "subquery uses ungrouped column \"t.n\""),
            ("SELECT id FROM t WHERE id = (SELECT max(t.id) FROM u)", "42803", "not allowed in WHERE"),
            ("SELECT id FROM t WHERE id = (SELECT max(t.id))", "42803", "not allowed in WHERE"),
            ("UPDATE t SET n = (SELECT max(t.id))", "42803", "not allowed in UPDATE"),
            ("UPDATE t SET n = (SELECT max(t.id) FROM u)", "42803", "not allowed in UPDATE"),
            ("SELECT k FROM u JOIN t ON t.id = (SELECT max(t.id) FROM u z)", "42803", "not allowed in JOIN conditions"),
            ("SELECT (SELECT max(t.id) FROM u) FROM t FOR UPDATE", "0A000", "FOR UPDATE is not allowed"),
            ("SELECT (SELECT (SELECT max(t.id) FROM u y) FROM t WHERE t.n = x.k) FROM u x", "0A000", "correlated"),
        ] {
            let (got, message) = written(sql).unwrap_err();
            assert!(got == code && message.contains(said), "{sql}: {got} {message}");
        }
    }

    #[test]
    fn an_aggregate_of_the_outer_query_is_told() {
        for sql in [
            "SELECT (SELECT max(t.id) FROM u) FROM t",
            "SELECT (SELECT max(n) FROM u) FROM t",
            "SELECT (SELECT sum(x.n * 2 + 1) FROM u WHERE u.k = x.id) FROM t x",
            "SELECT id FROM t WHERE id = (SELECT max(t.id::bigint) FROM u)",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u HAVING max(t.id) > 3)",
            "SELECT (SELECT (SELECT max(t.id) FROM u) FROM u z) FROM t",
            "SELECT (SELECT max(t.id) FILTER (WHERE t.n > 1) FROM u) FROM t",
            "SELECT (SELECT bool_and(t.id > 0) FROM u) FROM t",
            "SELECT (SELECT max(\"T\".id) FROM u) FROM \"T\"",
            "SELECT (SELECT count(t.*) FROM u) FROM t",
            "SELECT (SELECT max(t.id) FROM u WHERE EXISTS (SELECT 1 FROM t)) FROM t",
            "SELECT (SELECT count(t.n)) FROM t",
            "SELECT (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY t.id) FROM u) FROM t",
            "SELECT (SELECT count(*) FILTER (WHERE t.id > 1)) FROM t",
            "SELECT (SELECT max(t.n COLLATE \"C\") FROM u) FROM t",
            "SELECT (SELECT max(CAST(t.id AS public.mood)) LIMIT 1) FROM t",
        ] {
            assert!(run(sql), "{sql}");
        }
    }

    #[test]
    fn an_aggregate_of_the_subquery_is_left() {
        for sql in [
            "SELECT (SELECT max(k) FROM u) FROM t",
            "SELECT (SELECT max(u.k + t.id) FROM u) FROM t",
            "SELECT (SELECT __outer_1.a1 FROM u) FROM (SELECT max(t.id) AS a1 FROM t) AS __outer_1",
            "SELECT (SELECT count(*) FROM u WHERE u.k = t.id) FROM t",
            "SELECT (SELECT max(1) FROM u) FROM t",
            "SELECT (SELECT max(t.id) OVER () FROM u LIMIT 1) FROM t",
            "SELECT (SELECT sum(1)), (SELECT count(*)), (SELECT sum(t.id) OVER ()) FROM t",
            "SELECT (SELECT sum(id))",
            "SELECT (SELECT max(current_schema)), (SELECT string_agg('a', ',' ORDER BY 'x' COLLATE \"C\")) FROM t",
            "CREATE FUNCTION f(x int) RETURNS bigint BEGIN ATOMIC SELECT (SELECT sum(x)) FROM t; END",
            "CREATE FUNCTION f(x int) RETURNS bigint BEGIN ATOMIC SELECT (SELECT sum(x) LIMIT 1) FROM t; END",
            "SELECT x.a FROM t, (SELECT sum(z) AS a) x",
            "WITH x AS (SELECT sum(z) AS a) SELECT a FROM x",
            "SELECT (SELECT max(t.id) FROM t) FROM t",
            "SELECT (SELECT max(\"t\".id) FROM \"t\") FROM t",
            "SELECT (SELECT max(t.id) FILTER (WHERE u.k > 1) FROM u) FROM t",
            "SELECT (SELECT max(t.id) FILTER (WHERE t.n > 1) OVER () FROM u LIMIT 1) FROM t",
            "SELECT (SELECT max(v.x) FROM (SELECT t.id AS x) v) FROM t",
            "SELECT max(t.id) FROM t WHERE id IN (SELECT k FROM u)",
            "SELECT id, ARRAY(SELECT t.id FROM u) FROM t",
        ] {
            assert!(!run(sql), "{sql}");
        }
    }
}

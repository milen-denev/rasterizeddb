//! `pg_cancel_backend(pid)` and `pg_terminate_backend(pid)` where only
//! running the statement tells which rows they are evaluated for: under a
//! `CASE`, a `COALESCE` or an `OR`, in a `FILTER`, an `ORDER BY`, a join's
//! condition, a `WHERE` beside a `LIMIT`, a lateral item or a subquery.
//!
//! Each call is written as an expression the engine evaluates
//! (`rql::session_calls`), and the statement is run. What is written here is
//! the statement in a form that evaluates it for the rows PostgreSQL's reaches
//! and for no other: a condition with a call is asked under a `CASE`, after
//! the conditions beside it that hold none, and a condition of the query
//! around a subquery that has a call is asked in the subquery too. A
//! statement whose rows the engine may read past those is refused, and nobody
//! is signalled.

use super::signal::{conditions, item_end, refusal, Call, Failure, AGGREGATES, MAYBE};
use crate::core::rql::lock_set::{self, Tok};
use crate::core::rql::views::quote_ident;
use std::ops::Range;

/// The aggregates whose arguments are no call's boolean, but whose `SELECT`
/// has one row for its groups all the same.
const OTHER_AGGREGATES: &[&str] = &[
    "stddev", "stddev_pop", "stddev_samp", "variance", "var_pop", "var_samp", "json_object_agg", "jsonb_object_agg", "percentile_cont",
    "percentile_disc", "mode", "corr", "bit_and", "bit_or", "bit_xor", "any_value",
];

/// How deep the subqueries around a call may stand.
const DEEPEST: usize = 32;

/// How a piece of the statement is written instead. Pieces lie apart or one
/// in another.
enum What {
    /// The call `n`, or a NULL where it is never evaluated.
    Call { n: usize, never: bool },
    /// The call `n` as a relation: `(SELECT …) AS label`.
    Relation { n: usize, never: bool, label: String, aliased: bool, lateral: bool },
    /// `(SELECT x WHERE c)`, whose expression and condition these are.
    Alone { item: Range<usize>, condition: Option<Range<usize>> },
    /// A condition: its parts without a call, those with one, and what the
    /// query around it asks of its rows.
    Condition { others: Vec<Range<usize>>, own: Vec<Range<usize>>, more: Vec<String>, having: bool },
    /// A `FROM` clause without a `WHERE`, which gets one.
    From { more: Vec<String> },
}

struct Edit {
    tokens: Range<usize>,
    what: What,
}

/// One `SELECT` and where its clauses are, each up to the next.
struct Part {
    all: Range<usize>,
    list: Range<usize>,
    from: Option<Range<usize>>,
    condition: Option<Range<usize>>,
    having: Option<Range<usize>>,
    order: Option<Range<usize>>,
    grouped: bool,
    cut: bool,
    /// `LIMIT 0`.
    empty: bool,
}

/// `stmt` with each of its `calls` (their tokens beside them) as `with`
/// writes it, read for the rows it is reached for; or why it is refused.
/// `with` is given the call's place among `calls`. `partitioned`: a relation
/// may be a partitioned table.
pub(super) fn rewritten(
    stmt: &str,
    toks: &[Tok<'_>],
    spans: &[Range<usize>],
    calls: &[(Range<usize>, Call)],
    partitioned: bool,
    with: &dyn Fn(usize) -> String,
) -> Result<String, Failure> {
    let mut end = toks.len();
    while end > 0 && matches!(toks[end - 1], Tok::Punct(';')) {
        end -= 1;
    }
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| lock_set::is_kw(t, kw));
    let main = if is(0, "SELECT") { 0 } else { lock_set::find_at_depth(toks, 1..end, |i| is(i, "SELECT")).unwrap_or(end) };
    if main >= end || lock_set::find_at_depth(toks, 1..main, |i| ["INSERT", "UPDATE", "DELETE", "MERGE"].iter().any(|w| is(i, w))).is_some() {
        return Err(refusal("in a statement that writes"));
    }
    let mut reader = Reader { stmt, toks, spans, main, end, calls, partitioned, edits: Vec::new() };
    for n in 0..calls.len() {
        reader.call(n)?;
    }
    // Those around others first: each is written with what is in it.
    let rank = |w: &What| match w {
        What::Condition { .. } | What::From { .. } => 0,
        What::Alone { .. } => 1,
        What::Call { .. } | What::Relation { .. } => 2,
    };
    reader.edits.sort_by_key(|e| (e.tokens.start, std::cmp::Reverse(e.tokens.end), rank(&e.what)));
    let mut out = reader.render(0..end, 0, with);
    out.push_str(&stmt[spans[end - 1].end..]);
    Ok(out)
}

struct Reader<'a> {
    stmt: &'a str,
    toks: &'a [Tok<'a>],
    spans: &'a [Range<usize>],
    main: usize,
    end: usize,
    calls: &'a [(Range<usize>, Call)],
    partitioned: bool,
    edits: Vec<Edit>,
}

impl Reader<'_> {
    fn is(&self, i: usize, kw: &str) -> bool {
        self.toks.get(i).is_some_and(|t| lock_set::is_kw(t, kw))
    }

    fn any(&self, i: usize, words: &[&str]) -> bool {
        words.iter().any(|w| self.is(i, w))
    }

    fn punct(&self, i: usize, c: char) -> bool {
        self.toks.get(i) == Some(&Tok::Punct(c))
    }

    fn text(&self, range: Range<usize>) -> &str {
        if range.is_empty() { "" } else { &self.stmt[self.spans[range.start].start..self.spans[range.end - 1].end] }
    }

    /// The query token `at` stands in.
    fn around(&self, at: usize) -> Range<usize> {
        let query = lock_set::query_around(self.toks, at);
        if query.start == 0 && at >= self.main { self.main..self.end } else { query }
    }

    fn holds_a_call(&self, range: &Range<usize>) -> bool {
        self.calls.iter().any(|(at, _)| range.contains(&at.start))
    }

    /// The parts a set operation joins, one for a plain query.
    fn parts(&self, query: Range<usize>) -> Vec<Range<usize>> {
        let mut parts = Vec::new();
        let mut start = query.start;
        while let Some(at) = lock_set::find_at_depth(self.toks, start..query.end, |i| self.any(i, &["UNION", "INTERSECT", "EXCEPT"])) {
            parts.push(start..at);
            start = at + if self.any(at + 1, &["ALL", "DISTINCT"]) { 2 } else { 1 };
        }
        parts.push(start..query.end);
        parts
    }

    fn part(&self, all: Range<usize>) -> Result<Part, Failure> {
        if !self.is(all.start, "SELECT") {
            return Err(refusal("in a VALUES, a query in parentheses or a WITH of its own"));
        }
        let first = |words: &[&str], from: usize| {
            lock_set::find_at_depth(self.toks, from..all.end, |i| {
                self.any(i, words)
                    && !(self.is(i, "FROM") && self.is(i - 1, "DISTINCT"))
                    // `percentile_cont(…) WITHIN GROUP (…)`.
                    && !(self.is(i, "GROUP") && !self.is(i + 1, "BY"))
            })
        };
        let from = first(&["FROM"], all.start + 1);
        let after = from.map_or(all.start + 1, |f| f + 1);
        let clauses = ["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "INTO"];
        let mut starts: Vec<usize> = from.into_iter().chain(clauses.iter().filter_map(|w| first(&[*w], after))).collect();
        starts.sort_unstable();
        if first(&["FOR", "INTO"], after).is_some() {
            return Err(refusal("beside another clause of its SELECT"));
        }
        let upto = |at: usize| starts.iter().copied().find(|s| *s > at).unwrap_or(all.end);
        let clause = |word: &str| first(&[word], after).map(|at| at + 1..upto(at));
        let limit = first(&["LIMIT"], after);
        Ok(Part {
            list: all.start + 1..starts.first().copied().unwrap_or(all.end),
            from: from.map(|f| f + 1..upto(f)),
            condition: clause("WHERE"),
            having: clause("HAVING"),
            order: clause("ORDER"),
            grouped: first(&["GROUP", "HAVING"], after).is_some(),
            cut: first(&["LIMIT", "OFFSET", "FETCH"], after).is_some(),
            empty: limit.is_some_and(|at| upto(at) == at + 2 && self.text(at + 1..at + 2) == "0"),
            all,
        })
    }

    /// The aggregate at token `i` that is no window function: where its call
    /// and its `FILTER` end, and the condition of that.
    fn aggregate(&self, i: usize) -> Option<(usize, Option<Range<usize>>)> {
        let named = AGGREGATES.iter().chain(OTHER_AGGREGATES).any(|f| self.is(i, f));
        if !named || !self.punct(i + 1, '(') || self.punct(i.wrapping_sub(1), '.') && !self.is(i.wrapping_sub(2), "pg_catalog") {
            return None;
        }
        let mut past = lock_set::past_parens(self.toks, i + 1);
        if self.is(past, "WITHIN") && self.is(past + 1, "GROUP") {
            past = lock_set::past_parens(self.toks, past + 2);
        }
        let mut filter = None;
        if self.is(past, "FILTER") && self.punct(past + 1, '(') && self.is(past + 2, "WHERE") {
            let open = past + 1;
            past = lock_set::past_parens(self.toks, open);
            filter = Some(open + 2..past - 1);
        }
        (!self.is(past, "OVER")).then_some((past, filter))
    }

    /// Whether the `SELECT` `part` has one row for many: a `GROUP BY`, a
    /// `HAVING` or an aggregate of its own.
    fn folds(&self, part: &Part) -> bool {
        let query = self.around(part.all.start).start;
        let own = |i: usize| self.aggregate(i).is_some() && self.around(i).start == query;
        part.grouped || part.list.clone().any(own) || part.order.clone().is_some_and(|order| order.into_iter().any(own))
    }

    /// Whether every row the `FROM` and the `WHERE` of `part` give is read.
    fn reads_all(&self, part: &Part) -> bool {
        !part.cut || part.order.is_some() || self.folds(part)
    }

    fn joins(&self, part: &Part) -> bool {
        self.joined(part) > 0
    }

    /// How many relations the first of the `FROM` is joined to.
    fn joined(&self, part: &Part) -> usize {
        let Some(from) = part.from.clone() else { return 0 };
        let mut depth = 0usize;
        let mut joined = 0;
        for i in from {
            match self.toks[i] {
                Tok::Punct('(') => depth += 1,
                Tok::Punct(')') => depth = depth.saturating_sub(1),
                _ if depth == 0 && (self.punct(i, ',') || self.is(i, "JOIN")) => joined += 1,
                _ => {}
            }
        }
        joined
    }

    /// The `ON` conditions of the `FROM` clause `from`, outside parentheses.
    fn joined_on(&self, from: &Range<usize>) -> Vec<Range<usize>> {
        let mut out = Vec::new();
        let mut at = from.start;
        while let Some(on) = lock_set::find_at_depth(self.toks, at..from.end, |i| self.is(i, "ON")) {
            let ends = |i: usize| {
                self.any(i, &["JOIN", "CROSS", "NATURAL"]) || (self.any(i, &["LEFT", "RIGHT", "FULL", "INNER"]) && !self.punct(i + 1, '('))
            };
            let mut depth = 0usize;
            let mut end = on + 1;
            while end < from.end {
                match self.toks[end] {
                    Tok::Punct('(') => depth += 1,
                    Tok::Punct(')') => depth = depth.saturating_sub(1),
                    Tok::Punct(',') if depth == 0 => break,
                    _ if depth == 0 && ends(end) => break,
                    _ => {}
                }
                end += 1;
            }
            out.push(on + 1..end);
            at = end;
        }
        out
    }

    /// Follows the call `n` from the query it is in to the statement's own.
    fn call(&mut self, n: usize) -> Result<(), Failure> {
        let tokens = self.calls[n].0.clone();
        // What stands at `at` in the query around it: the call, and then the
        // parentheses of the query before.
        let mut at = tokens.start;
        let mut inner: Option<Range<usize>> = None;
        // The subquery with a FROM the call is in, whose value the engine
        // computes ahead of the expression it stands in.
        let mut ahead: Option<Range<usize>> = None;
        let mut never = false;
        let mut relation: Option<(String, bool, bool)> = None;
        for round in 0.. {
            if round > DEEPEST {
                return Err(refusal("in subqueries this deep"));
            }
            let query = self.around(at);
            let parts = self.parts(query.clone());
            let several = parts.len() > 1;
            let last = self.part(parts[parts.len() - 1].clone())?;
            let Some(own) = parts.into_iter().find(|p| p.contains(&at)) else { return Err(refusal("here")) };
            let mut part = self.part(own)?;
            if several {
                // A `LIMIT` and an `ORDER BY` behind it are of the whole.
                if last.order.as_ref().is_some_and(|o| o.contains(&at)) {
                    return Err(refusal("in the ORDER BY of a UNION"));
                }
                never |= last.empty;
                if last.cut && last.order.is_none() && !never {
                    return Err(refusal("beside the LIMIT of a UNION"));
                }
                (part.cut, part.empty) = (false, false);
                if part.order.as_ref().is_some_and(|_| part.all == last.all) {
                    part.order = None;
                }
            }
            never |= part.empty;
            let exists = query.start >= 2 && self.is(query.start - 2, "EXISTS");
            if exists {
                if several {
                    return Err(refusal("in a UNION under an EXISTS"));
                }
                // No value of its list is asked for, and one row is enough.
                never |= part.list.contains(&at) && !self.folds(&part);
                (part.cut, part.order) = (true, None);
            }
            if let Some(subquery) = &ahead
                && !never
                && !self.surely_read(&part, at, subquery)
                && !self.asked_of_the_row(&part, at, subquery, tokens.start)?
            {
                return Err(refusal("in a subquery that may not be evaluated, or not for every row"));
            }
            if part.list.contains(&at) {
                self.item(&part, at, never)?;
            } else if part.condition.as_ref().is_some_and(|c| c.contains(&at)) {
                // A join's rows are found before they are counted, and so are
                // each partition's.
                if (self.joins(&part) || self.partitioned) && !self.reads_all(&part) && !never {
                    return Err(refusal("in a condition of a join or a partitioned table beside a LIMIT without ORDER BY"));
                }
                self.condition(part.condition.clone().unwrap_or_default(), false);
            } else if part.having.as_ref().is_some_and(|c| c.contains(&at)) {
                if part.cut && part.order.is_none() && !never {
                    return Err(refusal("in a HAVING beside a LIMIT without ORDER BY"));
                }
                if lock_set::find_at_depth(self.toks, part.all.clone(), |i| self.is(i, "GROUP") && self.is(i + 1, "BY")).is_none() {
                    return Err(refusal("in a HAVING without a GROUP BY"));
                }
                self.condition(part.having.clone().unwrap_or_default(), true);
            } else if part.order.as_ref().is_some_and(|c| c.contains(&at)) {
                if self.folds(&part) || self.is(part.list.start, "DISTINCT") {
                    return Err(refusal("in the ORDER BY of a grouped SELECT"));
                }
            } else if let Some(from) = part.from.clone().filter(|f| f.contains(&at)) {
                if let Some(named) = self.from(&part, &from, at, inner.clone(), never)? {
                    relation = Some(named);
                }
            } else {
                return Err(refusal("in this clause of a SELECT"));
            }
            if query.start == self.main {
                break;
            }
            let open = query.start - 1;
            if open < self.main && lock_set::depth_at(self.toks, open) == 0 {
                never |= !self.with_item(open)?;
                break;
            }
            if !self.alone(open, &query, &part, several) {
                ahead = Some(query.clone());
            }
            inner = Some(query);
            at = open;
        }
        let what = match relation {
            Some((label, aliased, lateral)) => What::Relation { n, never, label, aliased, lateral },
            None => What::Call { n, never },
        };
        self.edits.push(Edit { tokens, what });
        Ok(())
    }

    /// What stands at `at` in the select list of `part`: whether its rows
    /// are those the statement gives.
    fn item(&mut self, part: &Part, at: usize, never: bool) -> Result<(), Failure> {
        let within = part.list.clone().take_while(|i| *i < at).find_map(|i| self.aggregate(i).filter(|(past, _)| *past > at));
        if let Some((_, filter)) = within {
            if let Some(filter) = filter.filter(|f| f.contains(&at)) {
                self.condition(filter, false);
            }
            return Ok(());
        }
        if self.folds(part) {
            return Err(refusal("outside the aggregates of a grouped SELECT"));
        }
        if !part.cut || never {
            return Ok(());
        }
        let window = part.list.clone().any(|i| self.is(i, "OVER"));
        if self.is(part.list.start, "DISTINCT") || window || (self.joins(part) && part.order.is_some()) {
            return Err(refusal("beside this LIMIT"));
        }
        // Rows ordered by what the call gives are all needed.
        let labels: Vec<usize> = part.list.clone().skip(1).filter(|i| self.is(i - 1, "AS")).collect();
        for i in part.order.clone().into_iter().flatten().skip(1) {
            let named = matches!(&self.toks[i], Tok::Word { text, .. }
                if labels.iter().any(|l| matches!(&self.toks[*l], Tok::Word { text: label, .. } if label.eq_ignore_ascii_case(text))));
            if named || self.text(i..i + 1).starts_with(|c: char| c.is_ascii_digit()) {
                return Err(refusal("beside a LIMIT ordered by the place or the name of a select item"));
            }
        }
        Ok(())
    }

    /// The condition `range`, which has a call, asked so that the call comes
    /// last and only where the rest holds.
    fn condition(&mut self, range: Range<usize>, having: bool) {
        if self.edits.iter().any(|e| e.tokens == range && matches!(e.what, What::Condition { .. })) {
            return;
        }
        let (own, others) = conditions(self.toks, range.clone()).into_iter().partition(|part| self.holds_a_call(part));
        self.edits.push(Edit { tokens: range, what: What::Condition { others, own, more: Vec::new(), having } });
    }

    /// `(SELECT x WHERE c)` around a call, a value of the query around it,
    /// becomes that value: whether it does.
    fn alone(&mut self, open: usize, query: &Range<usize>, part: &Part, several: bool) -> bool {
        let relation = open == 0
            || (self.punct(open - 1, ',') && self.in_from(open))
            || self.any(open - 1, &["EXISTS", "ARRAY", "IN", "ANY", "SOME", "ALL", "FROM", "JOIN", "LATERAL", "AS", "MATERIALIZED"]);
        let plain = !several && part.from.is_none() && !part.cut && !self.folds(part) && part.order.is_none() && !self.is(part.list.start, "DISTINCT");
        if relation || !plain || item_end(self.toks, part.list.start, part.list.end) != part.list.end {
            return false;
        }
        // Its name is of no use inside an expression.
        let named = lock_set::find_at_depth(self.toks, part.list.clone(), |i| self.is(i, "AS"));
        let tokens = open..query.end + 1;
        if !self.edits.iter().any(|e| e.tokens == tokens) {
            let item = part.list.start..named.unwrap_or(part.list.end);
            self.edits.push(Edit { tokens, what: What::Alone { item, condition: part.condition.clone() } });
        }
        true
    }

    /// Whether the `subquery`, which stands at `at` in `part` or in an
    /// expression there, is evaluated for every row PostgreSQL's evaluates
    /// it for and no other: the engine computes one that reads nothing of
    /// the row once, though no row asks for it, and one that does for every
    /// row of the relation.
    fn surely_read(&self, part: &Part, at: usize, subquery: &Range<usize>) -> bool {
        let maybe = |range: Range<usize>| range.into_iter().any(|i| !subquery.contains(&i) && self.any(i, MAYBE));
        if let Some(from) = part.from.as_ref().filter(|f| f.contains(&at)) {
            // A relation of its own (`from`).
            return !self.joined_on(from).into_iter().any(|on| on.contains(&at));
        }
        if part.list.contains(&at) {
            let mut item = part.list.start;
            while item_end(self.toks, item, part.list.end) < at {
                item = item_end(self.toks, item, part.list.end) + 1;
            }
            return !part.cut
                && part.condition.is_none()
                && !maybe(item..item_end(self.toks, item, part.list.end))
                && part.from.as_ref().is_none_or(|from| self.joined(part) == 0 && self.reads_a_row_of(subquery, from));
        }
        part.from.is_none()
            && !part.cut
            && part.condition.as_ref().is_some_and(|c| c.contains(&at) && conditions(self.toks, c.clone()).len() == 1 && !maybe(c.clone()))
    }

    /// Has the `subquery`, in the select list of `part` at `at` and computed for
    /// each row of its one relation, ask itself whether that row asks for it: by
    /// the conditions of the `WHERE` beside it and by the `CASE` it is an arm
    /// of. Whether that says all of it. `call`: where the call is.
    fn asked_of_the_row(&mut self, part: &Part, at: usize, subquery: &Range<usize>, call: usize) -> Result<bool, Failure> {
        let Some(from) = part.from.clone() else { return Ok(false) };
        if !part.list.contains(&at)
            || part.cut
            || self.joined(part) > 0
            || self.folds(part)
            || self.is(part.list.start, "DISTINCT")
            || subquery.start != at + 1
            || self.around(call) != *subquery
            || self.any(at - 1, &["EXISTS", "ARRAY", "IN", "ANY", "SOME", "ALL"])
            || !self.reads_a_row_of(subquery, &from)
        {
            return Ok(false);
        }
        let mut parts = self.parts(subquery.clone());
        let (Some(one), true) = (parts.pop(), parts.is_empty()) else { return Ok(false) };
        let inside = self.part(one)?;
        // One in its WHERE or its FROM may be made before that is asked.
        if !inside.list.contains(&call) || inside.from.is_none() {
            return Ok(false);
        }
        let maybe = |range: Range<usize>| range.into_iter().any(|i| !subquery.contains(&i) && self.any(i, MAYBE));
        let mut asked = part.condition.clone().map(|c| conditions(self.toks, c)).unwrap_or_default();
        let mut item = part.list.start;
        while item_end(self.toks, item, part.list.end) < at {
            item = item_end(self.toks, item, part.list.end) + 1;
        }
        // `CASE WHEN c THEN (SELECT …) …`, or nothing it may depend on.
        if self.is(item, "CASE") && self.is(item + 1, "WHEN") && self.is(at - 1, "THEN") {
            let when = item + 2..at - 1;
            if when.clone().any(|i| self.any(i, &["WHEN", "THEN", "ELSE"])) {
                return Ok(false);
            }
            asked.push(when);
        } else if maybe(item..item_end(self.toks, item, part.list.end)) {
            return Ok(false);
        }
        if asked.is_empty() || !asked.iter().all(|one| self.is_of_the_row(one, &from, subquery)) {
            return Ok(false);
        }
        let more = asked.into_iter().map(|one| format!("({})", self.text(one))).collect();
        Ok(self.ask(&inside, more))
    }

    /// Whether `condition` reads nothing but constants and columns of the
    /// relations of `from`, each by its relation's name, one that `subquery`
    /// has no relation of: what it says there, it says in the subquery too.
    fn is_of_the_row(&self, condition: &Range<usize>, from: &Range<usize>, subquery: &Range<usize>) -> bool {
        const WORDS: &[&str] =
            &["AND", "OR", "NOT", "IS", "NULL", "IN", "LIKE", "ILIKE", "BETWEEN", "TRUE", "FALSE", "UNKNOWN", "DISTINCT", "FROM", "ISNULL", "NOTNULL"];
        let name = |i: usize| match &self.toks[i] {
            Tok::Word { text, quoted } => Some(lock_set::column_key(text, *quoted)),
            _ => None,
        };
        let named = |range: &Range<usize>, wanted: &str| range.clone().any(|i| !self.punct(i + 1, '.') && name(i).is_some_and(|n| n == wanted));
        let mut i = condition.start;
        while i < condition.end {
            let Some(word) = name(i) else {
                i += 1;
                continue;
            };
            if self.punct(i + 1, '.') {
                if i + 2 >= condition.end || self.punct(i + 3, '.') || self.punct(i + 3, '(') || !named(from, &word) || named(subquery, &word) {
                    return false;
                }
                i += 3;
            } else if self.any(i, WORDS) || (i > condition.start && self.punct(i - 1, ':') && !self.punct(i + 1, '(')) {
                i += 1;
            } else {
                return false;
            }
        }
        true
    }

    /// Whether `subquery` names a column of a relation of `from`, the `FROM`
    /// around it, by that relation's name.
    fn reads_a_row_of(&self, subquery: &Range<usize>, from: &Range<usize>) -> bool {
        let name = |i: usize| match &self.toks[i] {
            Tok::Word { text, quoted } => Some(lock_set::column_key(text, *quoted)),
            _ => None,
        };
        let named = |range: &Range<usize>, wanted: &str| range.clone().any(|i| !self.punct(i + 1, '.') && name(i).is_some_and(|n| n == wanted));
        // Of a few, all of one relation: the first says it.
        subquery.clone().filter(|i| self.punct(i + 1, '.')).take(16).any(|i| name(i).is_some_and(|n| named(from, &n) && !named(subquery, &n)))
    }

    /// Whether token `at` stands in the `FROM` clause of its query.
    fn in_from(&self, at: usize) -> bool {
        self.parts(self.around(at))
            .into_iter()
            .find(|p| p.contains(&at))
            .and_then(|p| self.part(p).ok())
            .and_then(|p| p.from)
            .is_some_and(|f| f.contains(&at))
    }

    /// Whether the `WITH` item whose body opens at `open` is read, every row
    /// of it.
    fn with_item(&self, open: usize) -> Result<bool, Failure> {
        let items = lock_set::cte_items(self.toks);
        let item = items
            .into_iter()
            .filter(|c| c.name_at < open && lock_set::depth_at(self.toks, c.name_at) == 0)
            .max_by_key(|c| c.name_at)
            .ok_or_else(|| refusal("in this WITH"))?;
        let mut read = false;
        for i in item.name_at + 1..self.end {
            if !matches!(&self.toks[i], Tok::Word { text, quoted } if lock_set::column_key(text, *quoted) == item.name) {
                continue;
            }
            // Its name before a column, or another thing of that name.
            if !(self.any(i - 1, &["FROM", "JOIN", "ONLY"]) || self.punct(i - 1, ',')) || self.punct(i + 1, '.') || !self.in_from(i) {
                continue;
            }
            let query = self.around(i);
            let whole = i > self.main && query.start == self.main && {
                let parts = self.parts(query);
                let last = self.part(parts[parts.len() - 1].clone())?;
                let own = match parts.iter().find(|p| p.contains(&i)) {
                    Some(own) => self.part(own.clone())?,
                    None => return Err(refusal("in this WITH")),
                };
                if parts.len() > 1 { !last.cut || last.order.is_some() } else { !own.empty && self.reads_all(&own) }
            };
            if !whole {
                return Err(refusal("in a WITH whose rows may not all be read"));
            }
            read = true;
        }
        Ok(read)
    }

    /// What stands at `at` in the `FROM` clause `from` of `part`: a
    /// condition of a join, or a relation, `inner` being its query and `None`
    /// for a call itself, which is then given its name, whether that is an
    /// alias, and whether it reads the relations before it.
    fn from(
        &mut self,
        part: &Part,
        from: &Range<usize>,
        at: usize,
        inner: Option<Range<usize>>,
        never: bool,
    ) -> Result<Option<(String, bool, bool)>, Failure> {
        if let Some(on) = self.joined_on(from).into_iter().find(|on| on.contains(&at)) {
            if !self.reads_all(part) && !never {
                return Err(refusal("in a join's condition beside a LIMIT without ORDER BY"));
            }
            self.condition(on, false);
            return Ok(None);
        }
        let lateral = self.is(at - 1, "LATERAL");
        let before = if lateral { at - 2 } else { at - 1 };
        let relation = lock_set::depth_at(self.toks, at) == lock_set::depth_at(self.toks, from.start)
            && (before < from.start || self.punct(before, ',') || self.is(before, "JOIN"));
        if !relation {
            return Err(refusal("in this place of a FROM"));
        }
        let direct = inner.is_none();
        let past = match &inner {
            Some(query) => query.end + 1,
            None => self.calls.iter().find(|(tokens, _)| tokens.start == at).map_or(at, |(tokens, _)| tokens.end),
        };
        if self.is(past, "WITH") {
            return Err(refusal("beside WITH ORDINALITY"));
        }
        let after = lock_set::skip_alias(self.toks, past);
        let aliased = after > past;
        let label = lock_set::label_of(self.toks, past, "");
        if !never {
            if !self.reads_all(part) {
                return Err(refusal("in a relation beside a LIMIT without ORDER BY"));
            }
            let joined = self.joins(part);
            if joined && (lateral || direct) {
                // It is made for the rows of the relation before it, not of a
                // join, and one with a FROM for those the WHERE leaves out too.
                let reads = inner.as_ref().is_some_and(|query| lock_set::find_at_depth(self.toks, query.clone(), |i| self.is(i, "FROM")).is_some());
                if self.joined(part) > 1 || (reads && part.condition.is_some()) {
                    return Err(refusal("in a lateral relation beside a join or a WHERE"));
                }
                // Read for the rows before it, each of which is kept until
                // its own condition.
                if let Some(on) = self.joined_on(from).into_iter().find(|on| on.start == after + 1) {
                    let of_itself = matches!(&self.toks[on.start], Tok::Word { text, quoted } if lock_set::column_key(text, *quoted) == label)
                        && !on.clone().any(|i| self.any(i, &["AND", "OR", "SELECT", "CASE"]));
                    if !(on.len() == 1 && self.is(on.start, "TRUE")) && !of_itself {
                        return Err(refusal("in a relation joined under a condition"));
                    }
                }
            } else if joined {
                if part.condition.is_some() || self.joined_on(from).into_iter().any(|on| conditions(self.toks, on).len() != 1) {
                    return Err(refusal("in a subquery joined under other conditions"));
                }
            } else if let Some(condition) = part.condition.clone() {
                let Some(query) = inner else { return Err(refusal("in a FROM beside a WHERE")) };
                if aliased && self.punct(after - 1, ')') {
                    // `AS x(a, b)` names its columns anew.
                    return Err(refusal("in a subquery whose columns are named anew beside a WHERE"));
                }
                self.ask_inside(query, condition, &label)?;
            }
        }
        if !direct {
            return Ok(None);
        }
        let name = self.calls.iter().find(|(tokens, _)| tokens.start == at).map_or("", |(_, call)| call.name());
        Ok(Some((if aliased { label } else { name.to_string() }, aliased, !lateral && before >= from.start)))
    }

    /// Has the subquery `query`, the one relation of a `FROM`, known there
    /// as `label`, ask what the `condition` around it says of its rows, as
    /// PostgreSQL does: a row left out by it is not made.
    fn ask_inside(&mut self, query: Range<usize>, condition: Range<usize>, label: &str) -> Result<(), Failure> {
        let unread = || refusal("in a subquery whose rows are chosen by a WHERE around it");
        let mut parts = self.parts(query);
        let (Some(one), true) = (parts.pop(), parts.is_empty()) else { return Err(unread()) };
        let part = self.part(one)?;
        if part.cut {
            // Its rows are counted before.
            return Ok(());
        }
        if self.folds(&part) || self.is(part.list.start, "DISTINCT") || part.list.clone().any(|i| self.is(i, "OVER")) {
            return Err(unread());
        }
        // Its columns: each its name, what computes it, whether a call does.
        let mut columns: Vec<(String, String, bool)> = Vec::new();
        let mut star = false;
        let mut item = part.list.start;
        while item < part.list.end {
            let next = item_end(self.toks, item, part.list.end);
            let last = next - 1;
            let calls = self.holds_a_call(&(item..next));
            if self.punct(last, '*') && (last == item || self.punct(last - 1, '.')) {
                star = true;
            } else if last > item + 1 && self.is(last - 1, "AS") {
                let Tok::Word { text, quoted } = &self.toks[last] else { return Err(unread()) };
                columns.push((lock_set::column_key(text, *quoted), self.text(item..last - 1).to_string(), calls));
            } else if let (Some((_, call)), true) = (self.calls.iter().find(|(tokens, _)| *tokens == (item..next)), calls) {
                columns.push((call.name().to_string(), String::new(), true));
            } else {
                match &self.toks[last] {
                    Tok::Word { text, quoted } if last == item || self.punct(last - 1, '.') => {
                        columns.push((lock_set::column_key(text, *quoted), self.text(item..next).to_string(), calls));
                    }
                    _ => return Err(unread()),
                }
            }
            item = next + 1;
        }
        const KEPT: &[&str] = &[
            "AND", "OR", "NOT", "IS", "NULL", "IN", "LIKE", "ILIKE", "BETWEEN", "TRUE", "FALSE", "UNKNOWN", "CASE", "WHEN", "THEN", "ELSE", "END",
            "DISTINCT", "FROM", "ISNULL", "NOTNULL",
        ];
        let mut more = Vec::new();
        for one in conditions(self.toks, condition) {
            if self.holds_a_call(&one) {
                return Err(unread());
            }
            let mut said = String::new();
            let mut of_a_call = false;
            let mut at = self.spans[one.start].start;
            let mut i = one.start;
            while i < one.end {
                let mut word = i;
                i += 1;
                if !matches!(self.toks[word], Tok::Word { .. }) {
                    continue;
                }
                if self.is(word, "SELECT") {
                    return Err(unread());
                }
                let key = |i: usize| match &self.toks[i] {
                    Tok::Word { text, quoted } => lock_set::column_key(text, *quoted),
                    _ => String::new(),
                };
                let begin = self.spans[word].start;
                let qualified = self.punct(word + 1, '.');
                if qualified {
                    if key(word) != label || word + 2 >= one.end {
                        return Err(unread());
                    }
                    word += 2;
                    i = word + 1;
                } else if self.punct(word + 1, '(') || (word > one.start && self.punct(word - 1, ':')) {
                    // A function's name, a type's.
                    continue;
                }
                let name = key(word);
                match columns.iter().find(|(c, _, _)| *c == name) {
                    Some((_, _, true)) => of_a_call = true,
                    Some((_, text, false)) => {
                        said.push_str(&self.stmt[at..begin]);
                        said.push_str(&format!("({text})"));
                        at = self.spans[word].end;
                    }
                    None if !qualified && self.any(word, KEPT) => {}
                    None if star => {
                        said.push_str(&self.stmt[at..begin]);
                        said.push_str(self.text(word..word + 1));
                        at = self.spans[word].end;
                    }
                    None => return Err(unread()),
                }
            }
            if !of_a_call {
                said.push_str(&self.stmt[at..self.spans[one.end - 1].end]);
                more.push(if one.clone().any(|i| self.is(i, "OR")) { format!("({said})") } else { said });
            }
        }
        if more.is_empty() || self.ask(&part, more) { Ok(()) } else { Err(unread()) }
    }

    /// Has `part` ask `more` of its rows, beside its own `WHERE`; `false` when
    /// it has no `FROM`.
    fn ask(&mut self, part: &Part, more: Vec<String>) -> bool {
        let Some(range) = part.condition.clone().or_else(|| part.from.clone()) else { return false };
        let bare = part.condition.is_none();
        // Another call's way through here has asked it already.
        let place = self.edits.iter().position(|e| {
            e.tokens == range && if bare { matches!(e.what, What::From { .. }) } else { matches!(e.what, What::Condition { .. }) }
        });
        let place = match place {
            Some(place) => place,
            None if bare => {
                self.edits.push(Edit { tokens: range, what: What::From { more } });
                return true;
            }
            None => {
                self.condition(range, false);
                self.edits.len() - 1
            }
        };
        if let What::Condition { more: there, .. } = &mut self.edits[place].what
            && there.is_empty()
        {
            *there = more;
        }
        true
    }

    /// The tokens `range` as they are written, with the edits from the place
    /// `first` on.
    fn render(&self, range: Range<usize>, first: usize, with: &dyn Fn(usize) -> String) -> String {
        if range.is_empty() {
            return String::new();
        }
        let mut out = String::new();
        let mut at = self.spans[range.start].start;
        let mut token = range.start;
        for (k, edit) in self.edits.iter().enumerate().skip(first) {
            if edit.tokens.start < token || edit.tokens.end > range.end || edit.tokens.is_empty() {
                continue;
            }
            out.push_str(&self.stmt[at..self.spans[edit.tokens.start].start]);
            out.push_str(&self.written(edit, k + 1, with));
            token = edit.tokens.end;
            at = self.spans[token - 1].end;
        }
        out.push_str(&self.stmt[at..self.spans[range.end - 1].end]);
        out
    }

    fn written(&self, edit: &Edit, next: usize, with: &dyn Fn(usize) -> String) -> String {
        let value = |n: usize, never: bool| if never { "NULL::boolean".to_string() } else { with(n) };
        // A whole select item keeps the name it had.
        let unnamed = |name: &str| {
            let (from, to) = (self.spans[edit.tokens.start].start, self.spans[edit.tokens.end - 1].end);
            if super::called_values::unnamed_item(self.stmt, from, to) { format!(" AS {name}") } else { String::new() }
        };
        match &edit.what {
            What::Call { n, never } => {
                let within = |e: &Edit| matches!(&e.what, What::Alone { item, .. } if *item == edit.tokens);
                let label = if self.edits.iter().any(within) { String::new() } else { unnamed(self.calls[*n].1.name()) };
                format!("{}{label}", value(*n, *never))
            }
            What::Relation { n, never, label, aliased, lateral } => {
                let label = quote_ident(label);
                let alias = if *aliased { String::new() } else { format!(" AS {label}") };
                format!("{}(SELECT {} AS {label}){alias}", if *lateral { "LATERAL " } else { "" }, value(*n, *never))
            }
            What::Alone { item, condition } => {
                let name = match self.calls.iter().find(|(tokens, _)| tokens == item) {
                    _ if self.is(item.end, "AS") => unnamed(self.text(item.end + 1..item.end + 2)),
                    Some((_, call)) => unnamed(call.name()),
                    None => String::new(),
                };
                let item = self.render(item.clone(), next, with);
                match condition {
                    Some(condition) => format!("(CASE WHEN {} THEN ({item}) END){name}", self.render(condition.clone(), next, with)),
                    None => format!("({item}){name}"),
                }
            }
            What::Condition { others, own, more, having } => {
                let written = |part: &Range<usize>| {
                    let text = self.render(part.clone(), next, with);
                    if part.clone().any(|i| self.any(i, &["AND", "OR"])) { format!("({text})") } else { text }
                };
                let mut rest: Vec<String> = others.iter().map(written).collect();
                rest.extend(more.iter().cloned());
                let each = |texts: &[String]| texts.iter().map(|t| format!("({t})")).collect::<Vec<_>>().join(" AND ");
                if own.is_empty() {
                    return rest.join(" AND ");
                }
                let mut asked = rest.clone();
                asked.extend(own.iter().map(written));
                let asked = if *having {
                    // A HAVING is taken apart at an AND, one in a CASE too.
                    asked.iter().rev().fold("true".to_string(), |then, c| format!("CASE WHEN {c} THEN {then} ELSE false END"))
                } else {
                    format!("CASE WHEN {} THEN true ELSE false END", each(&asked))
                };
                // Beside it once more, for an index or a join to be read by.
                // Not what may answer otherwise a second time.
                if rest.is_empty() || rest.iter().any(|t| crate::core::rql::generated::is_volatile(t)) {
                    asked
                } else {
                    format!("{} AND {asked}", rest.join(" AND "))
                }
            }
            What::From { more } => {
                format!("{} WHERE {}", self.render(edit.tokens.clone(), next, with), more.join(" AND "))
            }
        }
    }
}

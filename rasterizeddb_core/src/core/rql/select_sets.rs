//! Functions that return rows, called in a select list: `SELECT id,
//! generate_series(1, n) FROM t`, `SELECT (jsonb_each(j)).key FROM t`.
//!
//! PostgreSQL makes a row of the answer for each row such a call returns, and
//! runs several calls side by side, the shorter ones ended with NULLs. The
//! engine reads such functions in a `FROM` list, so the call is moved there,
//! after the items that are there already, whose columns it may read:
//!
//! ```sql
//! SELECT id, __srf1.__srf1c1 AS generate_series
//! FROM t, generate_series(1, n) AS __srf1(__srf1c1)
//! ```
//!
//! Several calls are one `ROWS FROM (…)`. PostgreSQL makes these rows after it
//! groups and after its window functions, so a query that has either becomes a
//! derived table first, unless what it groups by is the call itself.
//!
//! What cannot be written so is refused (0A000), as PostgreSQL refuses a call
//! in a `CASE`, a `COALESCE` or an aggregate.

use super::whole_rows::{Kind, Text, after_quantifier, identifier, with_edits};
use crate::core::sql_scan::contains_ignore_ascii_case;

type Refusal = (&'static str, String);

/// What a call of a function that returns a set gives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Gives {
    /// The columns of its rows, `None` where a row is one value.
    pub(crate) columns: Option<Vec<String>>,
}

/// What tells what a call of the function by this name and with this many
/// arguments gives, `None` for one that returns no set.
pub(crate) type Known<'a> = &'a dyn Fn(&str, usize) -> Option<Gives>;

/// The engine's own functions that return a set. (Those of a column
/// definition list stand in no select list.)
const VALUES: &[&str] = &[
    "generate_series", "generate_subscripts", "unnest", "jsonb_array_elements", "jsonb_array_elements_text", "json_array_elements",
    "json_array_elements_text", "jsonb_object_keys", "json_object_keys", "regexp_split_to_table", "string_to_table", "regexp_matches",
    "jsonb_path_query",
];
const PAIRS: &[&str] = &["jsonb_each", "jsonb_each_text", "json_each", "json_each_text"];

/// What names a relation this module writes.
const ALIAS: &str = "__srf";

/// What a call of one of the engine's own gives.
pub(crate) fn built_in(name: &str) -> Option<Gives> {
    if PAIRS.contains(&name) {
        return Some(Gives { columns: Some(vec!["key".to_string(), "value".to_string()]) });
    }
    VALUES.contains(&name).then_some(Gives { columns: None })
}

/// Whether the text may call one of the engine's own at all.
fn may_call_one(sql: &str) -> bool {
    ["generate_s", "unnest", "_elements", "_object_keys", "_to_table", "regexp_matches", "_path_query", "_each"]
        .iter()
        .any(|w| contains_ignore_ascii_case(sql, w.as_bytes()))
}

/// `sql` with the calls of the engine's own functions moved, `None` where it
/// has none to move.
pub(crate) fn rewrite(sql: &str) -> Result<Option<String>, Refusal> {
    if !contains_ignore_ascii_case(sql, b"select") || !may_call_one(sql) {
        return Ok(None);
    }
    rewrite_with(sql, &|_, _| None)
}

/// [`rewrite`], but for a query whose list calls a function of `database`
/// that gives rows too: the pass that moves those takes the engine's own with
/// them (`functions::set_calls`), side by side.
pub(crate) fn rewrite_in(database: &crate::core::database::Database, sql: &str) -> Result<Option<String>, Refusal> {
    if !contains_ignore_ascii_case(sql, b"select") || !may_call_one(sql) {
        return Ok(None);
    }
    if !super::functions::may_call_for_rows(database, sql) {
        return rewrite_with(sql, &|_, _| None);
    }
    rewrite_leaving(sql, &|_, _| None, &|name| super::functions::may_give_rows(database, name))
}

/// [`rewrite`] for a pass that reports nothing: what is refused is left as it
/// is written, and fails where it is run.
pub(crate) fn rewritten(sql: &str) -> Option<String> {
    rewrite(sql).ok().flatten()
}

/// Whether `query`, a `SELECT`, has one of the engine's own sets in its list:
/// it then gives more rows than its `FROM` list tells.
pub(crate) fn gives_a_set(query: &str) -> bool {
    if !may_call_one(query) {
        return false;
    }
    let Some(t) = Text::new(query) else { return false };
    let found = t.is(0, "SELECT") && Query::at(&t, 0, &|_, _| None).is_some();
    found
}

/// [`rewrite`], the functions `known` tells of included.
pub(crate) fn rewrite_with(sql: &str, known: Known<'_>) -> Result<Option<String>, Refusal> {
    rewrite_leaving(sql, known, &|_| false)
}

/// [`rewrite_with`], a query left as it is whose list calls one that `left`
/// tells of.
fn rewrite_leaving(sql: &str, known: Known<'_>, left: &dyn Fn(&str) -> bool) -> Result<Option<String>, Refusal> {
    let mut text: Option<String> = None;
    let mut taken = 0;
    // A query inside another is written in a round of its own.
    for _ in 0..64 {
        let current = text.as_deref().unwrap_or(sql);
        let Some(t) = Text::new(current) else { break };
        let mut edits = Vec::new();
        for i in 0..t.t.len() {
            if t.is(i, "SELECT")
                && (i == 0 || t.kind(i - 1) != Some(Kind::Dot))
                && let Some(query) = Query::at(&t, i, known)
                && !query.calls_one_of(left)
            {
                edits.extend(query.moved(known, &mut taken)?);
            }
        }
        if edits.is_empty() {
            break;
        }
        let next = with_edits(current, edits);
        crate::core::stack_limit::fits_text(crate::core::stack_limit::most_text(sql.len()), next.len())?;
        text = Some(next);
    }
    Ok(text)
}

/// A call found in a select list.
#[derive(Clone)]
struct Found {
    /// Its name's token, and the parenthesis that closes it.
    at: usize,
    close: usize,
    name: String,
    gives: Gives,
}

/// A `SELECT` and its clauses, by their tokens.
struct Query<'t, 's> {
    t: &'t Text<'s>,
    select: usize,
    /// The select list.
    list: (usize, usize),
    /// The `FROM` list, without the word.
    from: Option<(usize, usize)>,
    /// Where what follows the `FROM` list starts, and the query ends.
    rest: usize,
    end: usize,
    /// One of the queries of a `UNION`: the `ORDER BY` after it is not its own.
    branch: bool,
}

const ENDS: &[&str] = &[
    "FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "RETURNING",
];

impl<'t, 's> Query<'t, 's> {
    /// The query of the `SELECT` at token `select`, `None` where its list has
    /// no call to move.
    fn at(t: &'t Text<'s>, select: usize, known: Known<'_>) -> Option<Self> {
        let level = t.levels(select)[0];
        let sets = ["UNION", "INTERSECT", "EXCEPT"];
        let after = t.find(select + 1, level.1, &sets);
        let mut end = after.unwrap_or(level.1);
        let branch = after.is_some() || t.find(level.0, select, &sets).is_some();
        // `INSERT … SELECT … ON CONFLICT …`, `… RETURNING …`, and the end of
        // the statement.
        let mut i = select;
        while i < end {
            if t.text(i) == ";" || t.is(i, "RETURNING") || (t.is(i, "ON") && t.is(i + 1, "CONFLICT")) {
                end = i;
                break;
            }
            i = t.next(i);
        }
        let first = after_quantifier(t, select + 1);
        let list_end = t.find(first, end, ENDS).unwrap_or(end);
        // `SELECT … INTO t FROM …` is another statement.
        if t.find(first, list_end, &["INTO"]).is_some() {
            return None;
        }
        let from = (list_end < end && t.is(list_end, "FROM")).then(|| {
            let rest = t.find(list_end + 1, end, &ENDS[1..]).unwrap_or(end);
            (list_end + 1, rest)
        });
        let rest = from.map_or(list_end, |(_, rest)| rest);
        let query = Query { t, select, list: (first, list_end), from, rest, end, branch };
        (!query.calls(query.list, known).is_empty()).then_some(query)
    }

    /// The tokens of `lo..hi` that stand in no subquery.
    fn outside_subqueries(&self, (lo, hi): (usize, usize)) -> Vec<usize> {
        let t = self.t;
        let mut out = Vec::with_capacity(hi.saturating_sub(lo));
        let mut i = lo;
        while i < hi {
            if t.paren(i) && t.is_any(i + 1, &["SELECT", "WITH", "VALUES"]) {
                i = t.t[i].mate + 1;
                continue;
            }
            out.push(i);
            i += 1;
        }
        out
    }

    /// Whether the token `i` names an aggregate that is called.
    fn is_aggregate(&self, i: usize) -> bool {
        let t = self.t;
        t.kind(i) == Some(Kind::Word)
            && t.paren(i + 1)
            && crate::core::rql::lexer_query::find_aggregate_calls(t.span(i, t.t[i + 1].mate + 1))
                .first()
                .is_some_and(|(start, _)| *start == 0)
    }

    /// The calls in `lo..hi` of functions that return rows, those in another's
    /// arguments included, but none of a subquery.
    fn calls(&self, (lo, hi): (usize, usize), known: Known<'_>) -> Vec<Found> {
        let t = self.t;
        let mut out = Vec::new();
        for i in self.outside_subqueries((lo, hi)) {
            if t.paren(i + 1)
                && i + 1 < hi
                && !(i > 0 && (t.kind(i - 1) == Some(Kind::Dot) || t.is(i - 1, "AS")))
                && let Some(name) = t.name(i)
            {
                let close = t.t[i + 1].mate;
                let arguments = if close == i + 2 { 0 } else { t.split(i + 2, close).len() };
                let own = if t.kind(i) == Some(Kind::Word) { built_in(&name) } else { None };
                if let Some(gives) = known(&name, arguments).or(own) {
                    out.push(Found { at: i, close, name, gives });
                }
            }
        }
        out
    }

    /// Whether the select list calls a function whose name `left` tells of.
    fn calls_one_of(&self, left: &dyn Fn(&str) -> bool) -> bool {
        let t = self.t;
        self.outside_subqueries(self.list).into_iter().any(|i| {
            t.paren(i + 1) && !(i > 0 && t.kind(i - 1) == Some(Kind::Dot)) && t.name(i).is_some_and(|name| left(&name))
        })
    }

    /// What `(f(x))` is: the parentheses that hold the call and nothing else.
    fn around(&self, call: &Found) -> (usize, usize) {
        let (mut lo, mut hi) = (call.at, call.close + 1);
        while lo > self.list.0 && self.t.paren(lo - 1) && self.t.t[lo - 1].mate == hi {
            lo -= 1;
            hi += 1;
        }
        (lo, hi)
    }

    /// Whether `item` is named by an alias of its own, and what of it is the
    /// expression.
    fn alias(&self, (lo, hi): (usize, usize)) -> Option<(usize, String)> {
        let t = self.t;
        if let Some(at) = t.find(lo, hi, &["AS"]) {
            return Some((at, t.name(at + 1)?));
        }
        // `f(x) y`: a word after what ends a value.
        let last = hi.checked_sub(1).filter(|last| *last > lo)?;
        let ends = matches!(t.kind(last - 1), Some(Kind::Close | Kind::Word | Kind::Quoted | Kind::Star))
            || t.kind(last - 1) == Some(Kind::Other) && !is_operator(t.text(last - 1));
        let a_name = t.kind(last) == Some(Kind::Quoted) || t.kind(last) == Some(Kind::Word) && !t.is_any(last, &["END", "NULL", "TRUE", "FALSE"]);
        let another = t.is_any(last - 1, &["IS", "NOT", "AND", "OR", "LIKE", "COLLATE", "ZONE"])
            || t.is_any(last, &["YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"]);
        if ends && a_name && !another { t.name(last).map(|name| (last, name)) } else { None }
    }

    /// The refusal of a call where PostgreSQL takes none.
    fn misplaced(&self, call: &Found, item: (usize, usize)) -> Option<Refusal> {
        let t = self.t;
        let refuse = |place: &str| Some(("0A000", format!("set-returning functions are not allowed in {place}")));
        let mut at = call.at;
        loop {
            let up = t.t[at].up;
            // Between the bracket around it, or the item's start, and the call.
            let start = if up == usize::MAX || up < item.0 { item.0 } else { up + 1 };
            let mut cases = 0i32;
            let mut i = start;
            while i < at {
                if t.is(i, "CASE") {
                    cases += 1;
                } else if t.is(i, "END") {
                    cases -= 1;
                }
                i = t.next(i);
            }
            if cases > 0 {
                return refuse("CASE");
            }
            if start == item.0 {
                return None;
            }
            if up > item.0 && t.kind(up - 1) == Some(Kind::Word) {
                if t.is(up - 1, "COALESCE") {
                    return refuse("COALESCE");
                }
                let close = t.t[up].mate;
                if t.is(close + 1, "OVER") {
                    return Some(("0A000", "window function calls cannot contain set-returning function calls".to_string()));
                }
                if self.is_aggregate(up - 1) {
                    return Some(("0A000", "aggregate function calls cannot contain set-returning function calls".to_string()));
                }
            }
            at = up;
        }
    }

    /// Whether the query is one the passes for `unnest` and a lone call read
    /// themselves.
    fn left_as_it_is(&self, outermost: &[Found], items: &[(usize, usize)]) -> bool {
        // An `INSERT` reads its query's rows, which those passes answer a
        // client with, and none of them reads a write's subqueries.
        if (0..self.select).any(|i| self.t.is_any(i, &["INSERT", "UPDATE", "DELETE", "MERGE"])) {
            return false;
        }
        let unnests = outermost.iter().all(|c| matches!(c.name.as_str(), "unnest" | "generate_subscripts"));
        if self.from.is_some() {
            return unnests && !self.groups_by_a_call(outermost);
        }
        if self.rest != self.end || self.list.0 != self.select + 1 || written_on(self.t, self.end) {
            return false;
        }
        let whole = |c: &Found, item: (usize, usize)| {
            let expression = self.alias(item).map_or(item.1, |(at, _)| at);
            c.at == item.0 && c.close + 1 == expression
        };
        let bare = outermost.len() == items.len() && outermost.iter().zip(items).all(|(c, item)| whole(c, *item));
        let alone = ["generate_series", "unnest", "regexp_matches", "jsonb_path_query"];
        bare && (unnests && !outermost.iter().any(|c| c.name == "generate_subscripts")
            || items.len() == 1
                && (alone.contains(&outermost[0].name.as_str())
                    || outermost[0].name.ends_with("_elements")
                    || outermost[0].name.ends_with("_elements_text")
                    || outermost[0].name.ends_with("_object_keys")))
    }

    /// Whether a call of the list is written in the `GROUP BY` again.
    fn groups_by_a_call(&self, calls: &[Found]) -> bool {
        let Some((lo, hi)) = self.clause("GROUP") else { return false };
        self.outside_subqueries((lo, hi)).into_iter().any(|i| calls.iter().any(|c| self.same(c, i)))
    }

    /// Whether the call at token `i` is `call` as it is written.
    fn same(&self, call: &Found, i: usize) -> bool {
        let t = self.t;
        t.name(i).as_deref() == Some(call.name.as_str())
            && t.paren(i + 1)
            && t.span(i + 1, t.t[i + 1].mate + 1) == t.span(call.at + 1, call.close + 1)
    }

    /// The terms after `GROUP BY` or `ORDER BY`, or the condition of a
    /// `HAVING`.
    fn clause(&self, word: &str) -> Option<(usize, usize)> {
        let at = self.t.find(self.rest, self.end, &[word])?;
        let from = if self.t.is(at + 1, "BY") { at + 2 } else { at + 1 };
        Some((from, self.t.find(from, self.end, &ENDS[2..]).unwrap_or(self.end)))
    }

    /// The edits that move the calls. `number` is the last one given to a
    /// relation.
    fn moved(&self, known: Known<'_>, number: &mut usize) -> Result<Vec<(usize, usize, String)>, Refusal> {
        let t = self.t;
        let calls = self.calls(self.list, known);
        let outermost: Vec<Found> =
            calls.iter().filter(|c| !calls.iter().any(|o| o.at < c.at && c.close < o.close)).cloned().collect();
        let nested: Vec<Found> = calls.iter().filter(|c| calls.iter().any(|o| o.at < c.at && c.close < o.close)).cloned().collect();
        let items = t.split(self.list.0, self.list.1);
        if nested.is_empty() && self.left_as_it_is(&outermost, &items) {
            return Ok(Vec::new());
        }
        let item_of = |c: &Found| items.iter().position(|(lo, hi)| (*lo..*hi).contains(&c.at)).unwrap_or(0);
        for call in &outermost {
            if let Some(refusal) = self.misplaced(call, items[item_of(call)]) {
                return Err(refusal);
            }
        }
        // What an earlier round moved is in the FROM list: a call beside it
        // would run once for each of its rows.
        if (self.list.0..self.list.1).any(|i| t.kind(i) == Some(Kind::Word) && is_ours(t.text(i))) {
            return Err(beside());
        }

        // The relations' names, unlike any in the statement.
        let mut fresh = || {
            loop {
                *number += 1;
                let name = format!("{ALIAS}{number}");
                if !contains_ignore_ascii_case(t.sql, name.as_bytes()) {
                    return name;
                }
            }
        };
        let sources = self.sources(&outermost, &nested, &mut fresh)?;

        let grouped = self.clause("GROUP").is_some()
            || self.clause("HAVING").is_some()
            || self.outside_subqueries(self.list).into_iter().any(|i| t.is(i, "OVER") || self.is_aggregate(i));
        match grouped && !self.grouped_by_them(&outermost, &items, known)? {
            true => self.over_a_query(&outermost, &nested, &items, &sources, known, &mut fresh),
            false => self.beside_the_from(&outermost, &items, &sources, grouped),
        }
    }

    /// What the calls are in a `FROM` list.
    fn sources(&self, outermost: &[Found], nested: &[Found], fresh: &mut dyn FnMut() -> String) -> Result<Sources, Refusal> {
        let t = self.t;
        let width = |gives: &Gives| gives.columns.as_ref().map_or(1, Vec::len);
        let columns = |alias: &str, gives: &[&Gives]| -> Vec<String> {
            (1..=gives.iter().map(|g| width(g)).sum::<usize>()).map(|n| format!("{alias}c{n}")).collect()
        };
        let mut out = Sources { list: Vec::new(), of: Vec::new(), rows: Vec::new(), inner: None };
        // The same call written twice returns the same rows side by side.
        let mut distinct: Vec<&Found> = Vec::new();
        for call in outermost {
            if !distinct.iter().any(|d| self.same(d, call.at)) {
                distinct.push(call);
            }
        }
        if !nested.is_empty() {
            // `unnest(regexp_matches(…))`: the inner one's rows first.
            let [inner] = nested else { return Err(beside()) };
            if distinct.len() != 1 || inner.gives.columns.is_some() {
                return Err(beside());
            }
            let alias = fresh();
            let names = columns(&alias, &[&inner.gives]);
            out.list.push(Source { call: t.span(inner.at, inner.close + 1).to_string(), alias: alias.clone(), columns: names.clone() });
            out.inner = Some((inner.at, inner.close, format!("{alias}.{}", names[0])));
        }
        let mut together: Option<(String, Vec<String>)> = None;
        // The number of each one's row, NULL past its last.
        let mut numbers: Vec<String> = Vec::new();
        if distinct.len() > 1 {
            let alias = fresh();
            let gives: Vec<&Gives> = distinct.iter().map(|c| &c.gives).collect();
            let names = columns(&alias, &gives);
            let texts: Vec<&str> = distinct.iter().map(|c| t.span(c.at, c.close + 1)).collect();
            let call = if distinct.iter().all(|c| built_in(&c.name).as_ref() == Some(&c.gives)) {
                format!("__rdb_rows_from({})", texts.join(", "))
            } else {
                numbers = (1..=distinct.len()).map(|n| format!("{alias}n{n}")).collect();
                side_by_side(&distinct, &texts, &names)?
            };
            let all = names.iter().chain(&numbers).cloned().collect();
            out.list.push(Source { call, alias: alias.clone(), columns: all });
            numbers.iter_mut().for_each(|n| *n = format!("{alias}.{n}"));
            together = Some((alias, names));
        }
        let mut place = 0;
        let mut of: Vec<(usize, Vec<String>)> = Vec::new();
        for call in &distinct {
            let wide = width(&call.gives);
            let names: Vec<String> = match &together {
                Some((alias, names)) => {
                    let own: Vec<String> = names[place..place + wide].iter().map(|n| format!("{alias}.{n}")).collect();
                    place += wide;
                    own
                }
                None => {
                    let alias = fresh();
                    let names = columns(&alias, &[&call.gives]);
                    let mut text = t.span(call.at, call.close + 1).to_string();
                    if let Some((at, close, value)) = &out.inner {
                        let from = t.t[call.at].start;
                        text.replace_range(t.t[*at].start - from..t.t[*close].end - from, value);
                    }
                    out.list.push(Source { call: text, alias: alias.clone(), columns: names.clone() });
                    names.iter().map(|n| format!("{alias}.{n}")).collect()
                }
            };
            of.push((call.at, names));
        }
        for call in outermost {
            let found = of.iter().find(|(at, _)| {
                distinct.iter().any(|d| d.at == *at && self.same(d, call.at))
            });
            out.of.push(found.map(|(_, names)| names.clone()).unwrap_or_default());
            let n = distinct.iter().position(|d| self.same(d, call.at));
            out.rows.push(n.and_then(|n| numbers.get(n).cloned()));
        }
        // Side by side, a row that is not there is no row of NULLs.
        if distinct.len() > 1 && outermost.iter().zip(&out.rows).any(|(c, row)| c.gives.columns.is_some() && self.field(c).is_none() && row.is_none()) {
            return Err(beside());
        }
        Ok(out)
    }

    /// `(f(x)).a` or `(f(x)).*`: where it starts and ends, and the field, `*`
    /// for all of them.
    fn field(&self, call: &Found) -> Option<(usize, usize, String)> {
        let t = self.t;
        let (lo, hi) = self.around(call);
        if lo == call.at || t.kind(hi) != Some(Kind::Dot) {
            return None;
        }
        let name = if t.kind(hi + 1) == Some(Kind::Star) { "*".to_string() } else { t.name(hi + 1)? };
        Some((lo, hi + 2, name))
    }

    /// What stands where `call` is: its tokens, and the value.
    /// `row` is NULL where the call has no row.
    fn value(&self, call: &Found, columns: &[String], row: Option<&str>, item: (usize, usize)) -> Result<(usize, usize, String), Refusal> {
        let Some(names) = &call.gives.columns else {
            return Ok((call.at, call.close + 1, columns.first().cloned().unwrap_or_default()));
        };
        let Some((lo, hi, field)) = self.field(call) else {
            let fields: Vec<String> =
                names.iter().zip(columns).map(|(name, column)| format!("{}, {column}", crate::auth::quote(name))).collect();
            let record = format!("__rdb_record({})", fields.join(", "));
            let record = match row {
                Some(row) => format!("CASE WHEN {row} IS NOT NULL THEN {record} END"),
                None => record,
            };
            return Ok((call.at, call.close + 1, record));
        };
        if field == "*" {
            if (lo, hi) != item {
                return Err(("0A000", "row expansion via \"*\" is not supported here".to_string()));
            }
            let list: Vec<String> = names.iter().zip(columns).map(|(name, column)| format!("{column} AS {}", identifier(name))).collect();
            return Ok((lo, hi, list.join(", ")));
        }
        match names.iter().position(|name| *name == field) {
            Some(n) => Ok((lo, hi, columns[n].clone())),
            None => Err(("42703", format!("could not identify column \"{field}\" in record data type"))),
        }
    }

    /// The item with its calls as the values they are, and its name written
    /// where PostgreSQL's would be lost.
    /// `beside`: what else of it stands for another text, by the bytes of the
    /// statement.
    fn item(
        &self,
        item: (usize, usize),
        outermost: &[Found],
        sources: &Sources,
        beside: Vec<(usize, usize, String)>,
    ) -> Result<String, Refusal> {
        let t = self.t;
        let base = t.t[item.0].start;
        let written = t.span(item.0, item.1);
        let mut edits: Vec<(usize, usize, String)> = beside.into_iter().map(|(lo, hi, text)| (lo - base, hi - base, text)).collect();
        // `(f(x)).a` is named by its field.
        let mut field = None;
        for ((call, columns), row) in outermost.iter().zip(&sources.of).zip(&sources.rows) {
            if !(item.0..item.1).contains(&call.at) {
                continue;
            }
            let (lo, hi, value) = self.value(call, columns, row.as_deref(), item)?;
            if (lo, hi) == item {
                field = self.field(call).map(|(_, _, name)| name);
            }
            edits.push((t.t[lo].start - base, t.t[hi - 1].end - base, value));
        }
        // (One as it is written keeps its name.)
        let changed = !edits.is_empty();
        let mut text = with_edits(written, edits);
        if changed && field.as_deref() != Some("*") && self.alias(item).is_none() {
            let name = field.unwrap_or_else(|| crate::core::rql::join::pg_column_name(written));
            if name != "?column?" {
                text.push_str(&format!(" AS {}", identifier(&name)));
            }
        }
        Ok(text)
    }

    /// Whether each of the calls is what the query is grouped by: then it is
    /// made before the groups are.
    fn grouped_by_them(&self, outermost: &[Found], items: &[(usize, usize)], known: Known<'_>) -> Result<bool, Refusal> {
        let t = self.t;
        let Some((lo, hi)) = self.clause("GROUP") else { return Ok(false) };
        let with_call: Vec<usize> =
            (0..items.len()).filter(|n| outermost.iter().any(|c| (items[*n].0..items[*n].1).contains(&c.at))).collect();
        let mut grouped = 0;
        for &n in &with_call {
            let alias = self.alias(items[n]);
            let expression = t.span(items[n].0, alias.as_ref().map_or(items[n].1, |(at, _)| *at));
            let name = alias.map_or_else(|| crate::core::rql::join::pg_column_name(expression), |(_, name)| name);
            let by_it = t.split(lo, hi).into_iter().any(|(l, h)| {
                let term = t.span(l, h);
                term == (n + 1).to_string() || term == expression || h == l + 1 && t.name(l).as_ref() == Some(&name)
            });
            grouped += usize::from(by_it);
        }
        match grouped {
            0 if self.calls((lo, hi), known).is_empty() => Ok(false),
            n if n == with_call.len() => Ok(true),
            _ => Err(("0A000", "grouping by some of the set-returning functions of a select list is not supported yet".to_string())),
        }
    }

    /// The query with the calls after its `FROM` list.
    fn beside_the_from(
        &self,
        outermost: &[Found],
        items: &[(usize, usize)],
        sources: &Sources,
        grouped: bool,
    ) -> Result<Vec<(usize, usize, String)>, Refusal> {
        let t = self.t;
        let mut list = Vec::with_capacity(items.len());
        for &item in items {
            // Every column of the FROM list, and none of the calls'.
            if item.1 == item.0 + 1 && t.kind(item.0) == Some(Kind::Star) {
                let names = self.relations().ok_or_else(|| {
                    ("0A000", "* beside a set-returning function is not supported yet over this FROM list; name the columns".to_string())
                })?;
                list.push(names.iter().map(|name| format!("{}.*", identifier(name))).collect::<Vec<_>>().join(", "));
                continue;
            }
            list.push(self.item(item, outermost, sources, Vec::new())?);
        }
        let mut edits = vec![(t.t[self.list.0].start, t.t[self.list.1 - 1].end, list.join(", "))];
        let more: Vec<String> = sources.list.iter().map(Source::written).collect();
        match self.from {
            Some((_, rest)) => {
                let at = t.t[rest - 1].end;
                edits.push((at, at, format!(", {}", more.join(", "))));
            }
            None => edits[0].2.push_str(&format!(" FROM {}", more.join(", "))),
        }
        // A call written again in `DISTINCT ON (…)`, `GROUP BY` or `ORDER BY`
        // is the same one.
        let own_order = if self.branch { None } else { self.clause("ORDER") };
        for place in [Some((self.select + 1, self.list.0)), self.clause("GROUP"), own_order].into_iter().flatten() {
            for i in self.outside_subqueries(place) {
                if let Some((_, columns)) = outermost.iter().zip(&sources.of).find(|(call, _)| self.same(call, i) && call.gives.columns.is_none()) {
                    edits.push((t.t[i].start, t.t[t.t[i + 1].mate].end, columns[0].clone()));
                }
            }
        }
        // A place in the list counts the columns of `*` and of `(f(x)).*`.
        let widened = items.iter().any(|item| item.1 == item.0 + 1 && t.kind(item.0) == Some(Kind::Star))
            || outermost.iter().any(|c| self.field(c).is_some_and(|(_, _, field)| field == "*"));
        if grouped && widened {
            return Err(("0A000", "* beside a set-returning function in a grouped query is not supported yet".to_string()));
        }
        Ok(edits)
    }

    /// The query as a derived table, the calls beside it: they are made for
    /// each of the rows it answers.
    fn over_a_query(
        &self,
        outermost: &[Found],
        nested: &[Found],
        items: &[(usize, usize)],
        sources: &Sources,
        known: Known<'_>,
        fresh: &mut dyn FnMut() -> String,
    ) -> Result<Vec<(usize, usize, String)>, Refusal> {
        let t = self.t;
        let unsupported = |what: &str| Err(("0A000", format!("{what} is not supported yet beside a set-returning function in a grouped query")));
        if self.list.0 > self.select + 2 {
            return unsupported("DISTINCT ON");
        }
        if !nested.is_empty() {
            return unsupported("a call in another's arguments");
        }
        let query = fresh();
        let mut inner: Vec<String> = Vec::new();
        let mut list: Vec<String> = Vec::new();
        // The places the items have in the derived table.
        let mut places: Vec<Option<usize>> = Vec::new();
        let mut own: Vec<String> = Vec::new();
        for &item in items {
            if (item.0..item.1).any(|i| t.kind(i) == Some(Kind::Star) && (i == item.0 || t.kind(i - 1) == Some(Kind::Dot)) && t.t[i].up == t.t[self.select].up)
                && !outermost.iter().any(|c| (item.0..item.1).contains(&c.at))
            {
                return unsupported("*");
            }
            if !outermost.iter().any(|c| (item.0..item.1).contains(&c.at)) {
                let (expression, name) = match self.alias(item) {
                    Some((at, name)) => (t.span(item.0, at), name),
                    None => (t.span(item.0, item.1), crate::core::rql::join::pg_column_name(t.span(item.0, item.1))),
                };
                // Under its own name where it has one, which the GROUP BY may
                // read.
                let column = match self.alias(item) {
                    Some((_, name)) if !own.contains(&name) => {
                        own.push(name.clone());
                        identifier(&name)
                    }
                    _ => format!("{query}a{}", inner.len() + 1),
                };
                inner.push(format!("{expression} AS {column}"));
                places.push(Some(inner.len()));
                list.push(match name.as_str() {
                    "?column?" => format!("{query}.{column} AS \"?column?\""),
                    name => format!("{query}.{column} AS {}", identifier(name)),
                });
                continue;
            }
            places.push(None);
            // What is beside the call is read from the groups, which only the
            // derived table has.
            let calls: Vec<&Found> = outermost.iter().filter(|c| (item.0..item.1).contains(&c.at)).collect();
            let end = self.alias(item).map_or(item.1, |(at, _)| at);
            let mut beside: Vec<(usize, usize, String)> = Vec::new();
            let mut i = item.0;
            while i < end {
                if let Some(call) = calls.iter().find(|c| self.field(c).map_or(c.at, |f| f.0) == i) {
                    i = self.field(call).map_or(call.close + 1, |f| f.1);
                    continue;
                }
                let Some(past) = self.value_of_the_groups(i, (item.0, end))? else {
                    i += 1;
                    continue;
                };
                if calls.iter().any(|c| (i..past).contains(&c.at)) {
                    return unsupported("an expression over a grouping key and the call");
                }
                let column = format!("{query}a{}", inner.len() + 1);
                inner.push(format!("{} AS {column}", t.span(i, past)));
                beside.push((t.t[i].start, t.t[past - 1].end, format!("{query}.{column}")));
                i = past;
            }
            list.push(self.item(item, outermost, sources, beside)?);
        }
        // The arguments are read there too.
        let mut over_the_groups = |call: &Found| {
            let mut arguments = Vec::new();
            for (lo, hi) in t.split(call.at + 2, call.close) {
                if hi == lo + 1 && t.kind(lo) == Some(Kind::Other) {
                    arguments.push(t.span(lo, hi).to_string());
                    continue;
                }
                let column = format!("{query}a{}", inner.len() + 1);
                inner.push(format!("{} AS {column}", t.span(lo, hi)));
                arguments.push(format!("{query}.{column}"));
            }
            format!("{}({})", t.text(call.at), arguments.join(", "))
        };
        let mut calls = Vec::with_capacity(sources.list.len());
        for source in &sources.list {
            let call = match outermost.iter().find(|c| t.span(c.at, c.close + 1) == source.call) {
                Some(call) => over_the_groups(call),
                None if outermost.iter().all(|c| super::functions::is_constant(t.span(c.at, c.close + 1))) => source.call.clone(),
                // Several, side by side.
                None => {
                    let mut texts: Vec<String> = Vec::new();
                    for (n, call) in outermost.iter().enumerate() {
                        if !outermost[..n].iter().any(|c| self.same(c, call.at)) {
                            texts.push(over_the_groups(call));
                        }
                    }
                    format!("__rdb_rows_from({})", texts.join(", "))
                }
            };
            calls.push(Source { call, alias: source.alias.clone(), columns: source.columns.clone() }.written());
        }
        if inner.is_empty() {
            // `SELECT generate_series(1, 2) FROM t HAVING …`.
            inner.push(format!("1 AS {query}a1"));
        }

        // The clauses: those up to the windows are the derived table's.
        let order = t.find(self.rest, self.end, &["ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]).unwrap_or(self.end);
        if t.find(order, self.end, &["FOR"]).is_some() {
            return unsupported("FOR UPDATE");
        }
        let mut grouping = self.rest_with_items(order, items, &places)?;
        if !grouping.is_empty() {
            grouping.insert(0, ' ');
        }
        let from = self.from.map(|(lo, hi)| format!(" FROM {}", t.span(lo, hi))).unwrap_or_default();
        let quantifier = t.span(self.select + 1, self.list.0);
        // (After a `DISTINCT` only an item can be sorted by.)
        let mut sorted = |term: &str| {
            quantifier.is_empty().then(|| {
                let column = format!("{query}a{}", inner.len() + 1);
                inner.push(format!("{term} AS {column}"));
                format!("{query}.{column}")
            })
        };
        let ordered = self.order_of_items(order, items, outermost, sources, known, &mut sorted)?;
        let whole = format!(
            "SELECT {quantifier}{}{} FROM (SELECT {}{from}{grouping}) AS {query}, {}{ordered}",
            if quantifier.is_empty() { "" } else { " " },
            list.join(", "),
            inner.join(", "),
            calls.join(", "),
        );
        Ok(vec![(t.t[self.select].start, t.t[self.end - 1].end, whole)])
    }

    /// `WHERE … GROUP BY …` up to token `to`, a term that is an item's place
    /// as the place it has now.
    fn rest_with_items(&self, to: usize, items: &[(usize, usize)], places: &[Option<usize>]) -> Result<String, Refusal> {
        let t = self.t;
        if self.rest >= to {
            return Ok(String::new());
        }
        let base = t.t[self.rest].start;
        let mut edits = Vec::new();
        if let Some((lo, hi)) = self.clause("GROUP") {
            for (l, h) in t.split(lo, hi.min(to)) {
                if h != l + 1 {
                    continue;
                }
                let Ok(place) = t.text(l).parse::<usize>() else { continue };
                if place == 0 || place > items.len() {
                    return Err(("42P10", format!("GROUP BY position {place} is not in select list")));
                }
                if let Some(now) = places[place - 1] {
                    edits.push((t.t[l].start - base, t.t[h - 1].end - base, now.to_string()));
                }
            }
        }
        Ok(with_edits(t.span(self.rest, to), edits))
    }

    /// Where what stands at token `i` ends, when it is a value the groups give
    /// an expression: a grouping key, an aggregate or a window, a column, or
    /// a subquery. `None` for an operator, a word of the language or a call,
    /// whose arguments are looked at one by one.
    fn value_of_the_groups(&self, i: usize, (first, end): (usize, usize)) -> Result<Option<usize>, Refusal> {
        let t = self.t;
        if let Some((lo, hi)) = self.clause("GROUP") {
            let (item, from) = (t.span(first, end), t.t[first].start);
            for (l, h) in t.split(lo, hi) {
                if h > l + 1 && let Some(past) = super::grouped_select::key_at(item, t.t[i].start - from, t.span(l, h)) {
                    let past = past + from;
                    let past = (i..end).find(|&k| t.t[k].start >= past).unwrap_or(end);
                    return Ok(Some(past));
                }
            }
        }
        if t.paren(i) && t.is_any(i + 1, &["SELECT", "WITH", "VALUES"]) {
            if i > 0 && t.is_any(i - 1, &["IN", "EXISTS", "ANY", "SOME", "ALL", "ARRAY"]) {
                return Err(("0A000", "a subquery's rows are not supported yet beside a set-returning function in a grouped query".to_string()));
            }
            return Ok(Some(t.t[i].mate + 1));
        }
        if !matches!(t.kind(i), Some(Kind::Word | Kind::Quoted)) || i > 0 && (t.text(i - 1) == ":" || t.is(i - 1, "AS")) {
            return Ok(None);
        }
        let mut past = i + 1;
        while t.kind(past) == Some(Kind::Dot) && past + 1 < end {
            past += 2;
        }
        if t.paren(past) {
            let aggregate = self.is_aggregate(i);
            past = t.t[past].mate + 1;
            if t.is(past, "WITHIN") && t.paren(past + 2) {
                past = t.t[past + 2].mate + 1;
            }
            if t.is(past, "FILTER") && t.paren(past + 1) {
                past = t.t[past + 1].mate + 1;
            }
            let window = t.is(past, "OVER");
            if window {
                past = t.next(past + 1);
            }
            return Ok((aggregate || window).then_some(past));
        }
        let word = past == i + 1 && t.is_any(i, super::outer_columns::KEYWORDS);
        Ok((!word).then_some(past))
    }

    /// `ORDER BY … LIMIT …` from token `from`, over the items' names and
    /// places, or what `sorted` makes of another term.
    fn order_of_items(
        &self,
        from: usize,
        items: &[(usize, usize)],
        outermost: &[Found],
        sources: &Sources,
        known: Known<'_>,
        sorted: &mut dyn FnMut(&str) -> Option<String>,
    ) -> Result<String, Refusal> {
        let t = self.t;
        if from >= self.end {
            return Ok(String::new());
        }
        let text = t.span(from, self.end);
        if self.branch || !t.is(from, "ORDER") {
            return Ok(format!(" {text}"));
        }
        let base = t.t[from].start;
        let (lo, hi) = self.clause("ORDER").unwrap_or((from, from));
        let mut edits = Vec::new();
        for (l, h) in t.split(lo, hi) {
            let end = t.find(l, h, &["ASC", "DESC", "NULLS", "USING"]).unwrap_or(h);
            let term = t.span(l, end);
            if term.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            let place = (0..items.len()).find(|n| {
                let alias = self.alias(items[*n]);
                let expression = t.span(items[*n].0, alias.as_ref().map_or(items[*n].1, |(at, _)| *at));
                let name = alias.map_or_else(|| crate::core::rql::join::pg_column_name(expression), |(_, name)| name);
                end == l + 1 && t.name(l).as_ref() == Some(&name) || term == expression
            });
            let call = outermost.iter().zip(&sources.of).find(|(c, _)| self.same(c, l) && c.close - c.at == end - 1 - l && c.gives.columns.is_none());
            let widened = outermost.iter().any(|c| self.field(c).is_some_and(|(_, _, field)| field == "*"));
            let value = match (place.filter(|_| !widened), call) {
                (Some(n), _) => (n + 1).to_string(),
                (None, Some((_, columns))) => columns[0].clone(),
                (None, None) => {
                    if self.calls((l, end), known).is_empty() && let Some(column) = sorted(term) {
                        edits.push((t.t[l].start - base, t.t[end - 1].end - base, column));
                        continue;
                    }
                    let message = format!("ORDER BY {term} is not supported yet beside a set-returning function in a grouped query; sort by an item of the select list");
                    return Err(("0A000", message));
                }
            };
            edits.push((t.t[l].start - base, t.t[end - 1].end - base, value));
        }
        Ok(format!(" {}", with_edits(text, edits)))
    }

    /// The names the relations of the `FROM` list go by, in its order; `None`
    /// where `*` is not simply all of each.
    fn relations(&self) -> Option<Vec<String>> {
        const NEVER: &[&str] = &[
            "JOIN", "LEFT", "RIGHT", "FULL", "INNER", "OUTER", "CROSS", "NATURAL", "USING", "ON", "TABLESAMPLE", "WITH", "LATERAL",
        ];
        let t = self.t;
        let (lo, hi) = self.from?;
        if t.find(lo, hi, &["NATURAL", "USING", "TABLESAMPLE"]).is_some() {
            return None;
        }
        let mut out = Vec::new();
        let mut i = lo;
        loop {
            while t.is_any(i, &["LATERAL", "ONLY"]) {
                i += 1;
            }
            let mut name = None;
            if t.paren(i) {
                if !t.is_any(i + 1, &["SELECT", "VALUES", "WITH"]) {
                    return None;
                }
                i = t.t[i].mate + 1;
            } else {
                name = Some(t.name(i)?);
                i += 1;
                while t.kind(i) == Some(Kind::Dot) {
                    name = Some(t.name(i + 1)?);
                    i += 2;
                }
                if t.paren(i) {
                    i = t.t[i].mate + 1;
                }
                if t.is(i, "WITH") && t.is(i + 1, "ORDINALITY") {
                    i += 2;
                }
            }
            if t.is(i, "AS") {
                name = Some(t.name(i + 1)?);
                i += 2;
            } else if i < hi && matches!(t.kind(i), Some(Kind::Word | Kind::Quoted)) && !t.is_any(i, NEVER) {
                name = Some(t.name(i)?);
                i += 1;
            }
            out.push(name?);
            // On to the next comma or JOIN.
            while i < hi && t.kind(i) != Some(Kind::Comma) && !t.is(i, "JOIN") {
                i = t.next(i);
            }
            if i >= hi {
                return Some(out);
            }
            i += 1;
        }
    }
}

/// A call as an item of a `FROM` list.
struct Source {
    call: String,
    alias: String,
    columns: Vec<String>,
}

impl Source {
    fn written(&self) -> String {
        format!("{} AS {}({})", self.call, self.alias, self.columns.join(", "))
    }
}

struct Sources {
    list: Vec<Source>,
    /// The columns each of the outermost calls is read as.
    of: Vec<Vec<String>>,
    /// The column that is NULL where one of them has no row beside another's.
    rows: Vec<Option<String>>,
    /// A call in another's arguments: its tokens, and the column it is.
    inner: Option<(usize, usize, String)>,
}

/// Calls side by side, one of them a function the database holds: joined by
/// the number of each row, which are its last columns, one for each call.
/// Their arguments are read in no row.
fn side_by_side(sets: &[&Found], texts: &[&str], names: &[String]) -> Result<String, Refusal> {
    if !texts.iter().all(|text| super::functions::is_constant(text)) {
        return Err(beside());
    }
    let numbered = |text: &str, columns: &[String], alias: &str, n: &str| {
        let columns = columns.join(", ");
        format!("(SELECT {columns}, row_number() OVER () AS {n} FROM {text} AS {alias}r({columns})) AS {alias}")
    };
    let first = &names[0];
    let mut wide = sets.iter().map(|c| c.gives.columns.as_ref().map_or(1, Vec::len));
    let mut till = wide.next().ok_or_else(beside)?;
    let mut a = format!("{first}l");
    let mut left = numbered(texts[0], &names[..till], &a, &format!("{a}n"));
    // The number of each call's row, NULL past its last.
    let mut rows = vec![format!("{a}n")];
    let last = sets.len() - 1;
    for (n, wide) in wide.enumerate().map(|(n, wide)| (n + 1, wide)) {
        let b = if n == 1 { format!("{first}r") } else { format!("{first}r{n}") };
        let own = &names[till..till + wide];
        let right = numbered(texts[n], own, &b, &format!("{b}n"));
        let all: Vec<String> = names[..till]
            .iter()
            .map(|c| format!("{a}.{c}"))
            .chain(own.iter().map(|c| format!("{b}.{c}")))
            // Which rows there are, behind them.
            .chain(rows.iter().map(|c| format!("{a}.{c}")))
            .chain([format!("{b}.{b}n")])
            .collect();
        rows.push(format!("{b}n"));
        let number = format!("coalesce({a}.{a}n, {b}.{b}n)");
        let joined = format!("FROM {left} FULL JOIN {right} ON {a}.{a}n = {b}.{b}n");
        till += wide;
        if n == last {
            return Ok(format!("(SELECT {} {joined} ORDER BY {number})", all.join(", ")));
        }
        // The rows of these, and their number, beside the next one's.
        let both = format!("{first}m{n}");
        left = format!("(SELECT {}, {number} AS {both}n {joined}) AS {both}", all.join(", "));
        a = both;
    }
    Err(beside())
}

fn beside() -> Refusal {
    ("0A000", "these set-returning functions are not supported yet in one select list; call them in the FROM list".to_string())
}

/// The query of the different arguments the call at the bytes `call` of a
/// `FROM` list is made with, `arguments` as they are written: over the items
/// before it, and the terms of the `WHERE` that hold for them alone. `columns`
/// are those of its rows. Whether the call is in the statement's outermost
/// query comes with it. `None` where the items cannot be read by themselves.
pub(crate) fn arguments_query(
    sql: &str,
    call: &std::ops::Range<usize>,
    arguments: &[String],
    columns: &[String],
    most: usize,
) -> Option<(String, bool)> {
    let t = Text::new(sql)?;
    let at = t.t.iter().position(|token| token.start == call.start)?;
    let past = t.t.iter().position(|token| token.start >= call.end).unwrap_or(t.t.len());
    let levels = t.levels(at);
    let (lo, hi, _) = *levels.first()?;
    let mut from = None;
    let mut i = lo;
    while i < at {
        if t.is(i, "SELECT") {
            from = None;
        } else if t.is(i, "FROM") && !t.is(i.wrapping_sub(1), "DISTINCT") {
            from = Some(i + 1);
        }
        i = t.next(i);
    }
    let from = from?;
    let mut end = at;
    while end > from && t.is_any(end - 1, &["LATERAL", "JOIN", "INNER", "CROSS", "LEFT", "OUTER"]) {
        end -= 1;
    }
    if end > from && t.kind(end - 1) == Some(Kind::Comma) {
        end -= 1;
    }
    let nested = levels.len() > 1;
    if end == from && !nested || end > from && t.is_any(end - 1, &["RIGHT", "FULL", "NATURAL"]) {
        return None;
    }

    // What the call's rows and the items after it go by.
    let next = t.find(past, hi, &ENDS[1..]).unwrap_or(hi);
    let mut named = past;
    named += usize::from(t.is(named, "AS"));
    named += usize::from(t.name(named).is_some());
    if t.paren(named) {
        named = t.t[named].mate + 1;
    }
    let alone = named >= next || t.is(named, "ON") && t.find(named, next, &["JOIN"]).is_none() && t.split(named, next).len() == 1;
    let function = (at..past).take_while(|&i| !t.paren(i)).last();
    let own: Vec<String> = function.into_iter().chain(past..next).filter_map(|i| t.name(i)).chain(columns.iter().cloned()).collect();
    let own_name = |i: usize| t.name(i).is_some_and(|name| own.contains(&name));
    const WORDS: &[&str] = &[
        "AND", "OR", "NOT", "IS", "NULL", "TRUE", "FALSE", "IN", "ANY", "ALL", "SOME", "BETWEEN", "LIKE", "ILIKE", "DISTINCT", "FROM",
    ];
    // Of an item before the call: named by none of the others, and where there
    // are others, by its relation.
    let holds_before = |lo: usize, hi: usize| {
        (lo..hi).all(|i| {
            let part = t.kind(i + 1) == Some(Kind::Dot) || i > lo && t.kind(i - 1) == Some(Kind::Dot);
            let word = matches!(t.kind(i), Some(Kind::Word | Kind::Quoted));
            !word || !own_name(i) && (alone || part || t.paren(i + 1) || t.is_any(i, WORDS))
        }) && !(lo..hi).any(|i| t.is_any(i, &["SELECT"]))
    };
    let mut terms: Vec<&str> = Vec::new();
    if t.is(next, "WHERE") {
        let mut end = t.find(next + 1, hi, &ENDS[2..]).unwrap_or(hi);
        while end > next + 1 && t.text(end - 1) == ";" {
            end -= 1;
        }
        let conflict = (next + 1..end).find(|&i| t.is(i, "ON") && t.is(i + 1, "CONFLICT"));
        for (lo, hi) in and_terms(&t, next + 1, conflict.unwrap_or(end)) {
            if holds_before(lo, hi) {
                terms.push(t.span(lo, hi));
            }
        }
    }

    // Where the call is in a query of the statement's own, what it reads of
    // the queries around that one is read with theirs.
    let mut read = t.span(from, end).to_string();
    let (beside, items_read_around) = names_of_items(&t, from, end);
    let reads_around = |text: &str| {
        Text::new(text).is_none_or(|t| {
            (0..t.t.len()).any(|i| {
                t.kind(i + 1) == Some(Kind::Dot)
                    && (i == 0 || t.kind(i - 1) != Some(Kind::Dot))
                    && t.name(i).is_some_and(|name| !beside.contains(&name))
            })
        })
    };
    // Where the arguments read those alone, the statement asks for the rows of
    // each row of theirs, whatever the items beside the call leave of them.
    let around_alone =
        nested && arguments.iter().any(|a| reads_around(a)) && arguments.iter().all(|a| reads_none_of(a, &beside));
    if around_alone {
        terms.clear();
    } else if nested && arguments.iter().any(|a| reads_around(a)) {
        // Nor what a condition on those alone leaves.
        terms.retain(|term| !reads_none_of(term, &beside));
    }
    if nested && (around_alone || end == from || items_read_around || arguments.iter().any(|a| reads_around(a)) || terms.iter().any(|term| reads_around(term))) {
        // (An aggregate of theirs is over their groups.)
        if arguments.iter().any(|a| crate::core::rql::distinct_on::calls_an_aggregate(a)) {
            return None;
        }
        let mut lists = vec![if around_alone { (from, from) } else { (from, end) }];
        let mut further = around_alone;
        for &(lo, hi, holder) in &levels[1..] {
            let (list, conditions) = match around(&t, lo, hi, holder)? {
                Some(found) => found,
                None => continue,
            };
            // As well for a query between them and the call.
            further = further && arguments.iter().all(|a| reads_none_of(a, &names_of_items(&t, list.0, list.1).0));
            if further {
                continue;
            }
            lists.push(list);
            terms.extend(conditions);
        }
        lists.retain(|(from, end)| from < end);
        lists.reverse();
        let (outermost, others) = lists.split_first()?;
        read = t.span(outermost.0, outermost.1).to_string();
        for &(from, end) in others {
            read.push_str(", ");
            read.push_str(&after_others(&t, from, end));
        }
    }

    // The `WITH` queries it may name.
    let mut with: Vec<String> = Vec::new();
    let mut names: Vec<String> = Vec::new();
    let mut recursive = false;
    for (lo, hi, holder) in levels.iter().rev() {
        let Some((queries, _)) = t.main(*lo, *hi) else { continue };
        for query in queries {
            if query.lo > *holder {
                break;
            }
            if names.contains(&query.name) {
                return None;
            }
            recursive |= query.recursive;
            let list = query.names.as_ref().map(|n| n.iter().map(|n| identifier(n)).collect::<Vec<_>>().join(", "));
            let list = list.map(|list| format!(" ({list})")).unwrap_or_default();
            with.push(format!("{}{list} AS ({})", identifier(&query.name), t.span(query.lo, query.hi)));
            names.push(query.name);
        }
    }
    let with = match (with.is_empty(), recursive) {
        (true, _) => String::new(),
        (false, true) => format!("WITH RECURSIVE {} ", with.join(", ")),
        (false, false) => format!("WITH {} ", with.join(", ")),
    };
    let filter = match terms.is_empty() {
        true => String::new(),
        false => format!(" WHERE ({})", terms.join(") AND (")),
    };
    let list: Vec<String> = arguments.iter().enumerate().map(|(n, a)| format!("{a} AS __rdb_a{}", n + 1)).collect();
    let query = format!("{with}SELECT DISTINCT {} FROM {}{filter} LIMIT {most}", list.join(", "), read);
    Some((query, levels.len() == 1))
}

/// The names the items `from..end` of a `FROM` list may go by (a table with an
/// alias by the alias alone), and whether one of their calls reads a relation
/// that is none of them.
fn names_of_items(t: &Text<'_>, from: usize, end: usize) -> (Vec<String>, bool) {
    const AFTER_ITEM: &[&str] =
        &["JOIN", "INNER", "CROSS", "LEFT", "RIGHT", "FULL", "NATURAL", "ON", "USING", "LATERAL", "TABLESAMPLE", "WITH"];
    let mut names = Vec::new();
    let mut read = Vec::new();
    // The end of the call the token is in.
    let mut call = from;
    let mut i = from;
    while i < end {
        if t.paren(i) {
            // A derived table's names are its own, but a `LATERAL` one's calls
            // may read those around it: any qualifier but its relations'.
            if t.opens_query(i + 1) {
                let inside = i + 1..t.t[i].mate;
                let own: Vec<String> = inside.clone().filter(|&i| t.kind(i + 1) != Some(Kind::Dot)).filter_map(|i| t.name(i)).collect();
                read.extend(inside.filter_map(|i| qualifier(t, i)).filter(|name| !own.contains(name)));
                i = t.next(i);
                continue;
            }
            if i > from && t.name(i - 1).is_some() && !t.is_any(i - 1, AFTER_ITEM) {
                call = call.max(t.t[i].mate);
            }
        } else if i < call {
            read.extend(qualifier(t, i));
        } else if let Some(name) = t.name(i)
            && t.kind(i + 1) != Some(Kind::Dot)
            && !t.is(i + 1, "AS")
            // (Past the list a clause begins, whose word is no alias.)
            && (i + 1 >= end || t.name(i + 1).is_none() || t.is_any(i + 1, AFTER_ITEM))
        {
            names.push(name);
        }
        i += 1;
    }
    let around = read.iter().any(|name| !names.contains(name));
    (names, around)
}

/// Whether `argument` names none of the items `beside` the call. Not so where
/// it has a name that cannot be told: a column without its relation.
fn reads_none_of(argument: &str, beside: &[String]) -> bool {
    const WORDS: &[&str] = &[
        "CAST", "CASE", "WHEN", "THEN", "ELSE", "END", "AND", "OR", "NOT", "IS", "NULL", "TRUE", "FALSE", "IN", "BETWEEN", "LIKE",
        "ILIKE", "DISTINCT", "FROM", "ARRAY",
    ];
    let Some(t) = Text::new(argument) else { return false };
    let mut i = 0;
    while i < t.t.len() {
        // `CAST(x AS double precision)`: the type.
        if t.is(i, "AS") {
            while i < t.t.len() && t.kind(i) != Some(Kind::Close) {
                i = t.next(i);
            }
            continue;
        }
        let part = i > 0 && t.kind(i - 1) == Some(Kind::Dot);
        let of_a_type = i > 1 && t.text(i - 1) == ":" && t.text(i - 2) == ":";
        if let Some(name) = t.name(i)
            // (`q` in `public.q.n`.)
            && (!part || t.kind(i + 1) == Some(Kind::Dot))
            && !of_a_type
            && !t.paren(i + 1)
            && !t.is_any(i, WORDS)
            && (t.kind(i + 1) != Some(Kind::Dot) || beside.contains(&name))
        {
            return false;
        }
        i += 1;
    }
    true
}

/// The items `from..end` of a `FROM` list, put behind those of the queries
/// around them: a derived table that reads one of these is beside it then,
/// which takes a `LATERAL`.
fn after_others(t: &Text<'_>, from: usize, end: usize) -> String {
    let start = t.t[from].start;
    let mut edits = Vec::new();
    let mut item = true;
    let mut i = from;
    while i < end {
        if t.paren(i) && item {
            if !t.opens_query(i + 1) {
                // Joined items in parentheses.
                i += 1;
                continue;
            }
            if names_of_items(t, i, t.next(i)).1 {
                let at = t.t[i].start - start;
                edits.push((at..at, "LATERAL ".to_string()));
            }
        }
        item = t.kind(i) == Some(Kind::Comma) || t.is(i, "JOIN");
        i = t.next(i);
    }
    crate::core::sql_scan::put_in(t.span(from, end), edits)
}

/// The name at token `i` where it qualifies another: `t` of `t.a`.
fn qualifier(t: &Text<'_>, i: usize) -> Option<String> {
    (t.kind(i + 1) == Some(Kind::Dot) && (i == 0 || t.kind(i - 1) != Some(Kind::Dot))).then(|| t.name(i)).flatten()
}

/// Of the query in `lo..hi` whose token `holder` is, or holds, a query of its
/// own: the relations that one can read, by their tokens, and the terms of the
/// `WHERE` that hold for their rows. `Some(None)` where there is no query or
/// none of them; `None` where they cannot be read by themselves.
fn around<'s>(t: &Text<'s>, lo: usize, hi: usize, holder: usize) -> Option<Option<((usize, usize), Vec<&'s str>)>> {
    let mut select = None;
    let mut i = lo;
    while i < holder {
        if t.is(i, "SELECT") {
            select = Some(i);
        }
        i = t.next(i);
    }
    let Some(select) = select else { return Some(None) };
    let hi = t.find(select, hi, &["UNION", "INTERSECT", "EXCEPT"]).unwrap_or(hi);
    let Some(from) = t.find(select, hi, &["FROM"]) else { return Some(None) };
    let past = t.find(from + 1, hi, &ENDS[1..]).unwrap_or(hi);
    if (from..past).contains(&holder) {
        // One of its items: what stands before it.
        let mut end = holder;
        while t.is_any(end - 1, &["LATERAL", "JOIN", "INNER", "CROSS", "LEFT", "OUTER"]) {
            end -= 1;
        }
        if t.kind(end - 1) == Some(Kind::Comma) {
            end -= 1;
        }
        return match end == from + 1 {
            true => Some(None),
            // (Or a condition of a join, or one that keeps the item's rows.)
            false if end == holder || t.is_any(end - 1, &["RIGHT", "FULL", "NATURAL"]) => None,
            false => Some(Some(((from + 1, end), Vec::new()))),
        };
    }
    let mut terms = Vec::new();
    if t.is(past, "WHERE") {
        let end = t.find(past + 1, hi, &ENDS[2..]).unwrap_or(hi);
        for (lo, hi) in and_terms(t, past + 1, end) {
            if !(lo..hi).any(|i| t.is_any(i, &["SELECT"]) || t.text(i) == ";") {
                terms.push(t.span(lo, hi));
            }
        }
    }
    let mut end = past;
    while end > from + 1 && t.text(end - 1) == ";" {
        end -= 1;
    }
    Some(Some(((from + 1, end), terms)))
}

/// The terms of a condition that an `AND` joins; the whole of one with an `OR`
/// beside them.
fn and_terms(t: &Text<'_>, lo: usize, hi: usize) -> Vec<(usize, usize)> {
    if t.find(lo, hi, &["OR"]).is_some() {
        return vec![(lo, hi)];
    }
    let mut out = Vec::new();
    let (mut start, mut i, mut cases, mut between) = (lo, lo, 0usize, false);
    while i < hi {
        if t.is(i, "CASE") {
            cases += 1;
        } else if t.is(i, "END") {
            cases = cases.saturating_sub(1);
        } else if t.is(i, "BETWEEN") && cases == 0 {
            between = true;
        } else if t.is(i, "AND") && cases == 0 && !std::mem::take(&mut between) {
            out.push((start, i));
            start = i + 1;
        }
        i = t.next(i);
    }
    out.push((start, hi));
    out.retain(|(lo, hi)| lo < hi);
    out
}

/// A name this module, or the pass for `unnest`, gave a relation.
pub(super) fn is_ours(word: &str) -> bool {
    word.starts_with(ALIAS) || word.starts_with("__ea")
}

/// Whether an `ON CONFLICT` or a `RETURNING` follows the query.
fn written_on(t: &Text<'_>, end: usize) -> bool {
    t.is_any(end, &["ON", "RETURNING"])
}

fn is_operator(text: &str) -> bool {
    text.len() == 1 && b"+-*/%<>=!~&|^#@:?".contains(&text.as_bytes()[0])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn moved(sql: &str) -> String {
        rewrite(sql).unwrap().unwrap_or_else(|| "as written".to_string())
    }

    #[test]
    fn the_arguments_of_a_call_are_read_from_the_items_before_it() {
        for (sql, want) in [
            ("SELECT * FROM st, f(st.n) x WHERE st.id = 1 AND x.a > 2", Some("SELECT DISTINCT st.n AS __rdb_a1 FROM st WHERE (st.id = 1) LIMIT 9")),
            (
                "SELECT * FROM st LEFT JOIN LATERAL f(st.n) AS x(p, q) ON p = 1 WHERE q = 1 AND id BETWEEN 1 AND 2",
                Some("SELECT DISTINCT st.n AS __rdb_a1 FROM st WHERE (id BETWEEN 1 AND 2) LIMIT 9"),
            ),
            (
                "WITH w AS (SELECT 1 AS n) SELECT * FROM w JOIN st ON st.id = n CROSS JOIN f(st.n) WHERE st.id = 1 OR w.n = 2 ORDER BY 1",
                Some("WITH w AS (SELECT 1 AS n) SELECT DISTINCT st.n AS __rdb_a1 FROM w JOIN st ON st.id = n WHERE (st.id = 1 OR w.n = 2) LIMIT 9"),
            ),
            (
                "SELECT * FROM st, f(st.n) x, su WHERE su.id = st.id AND v = 'x' AND st.id = 3",
                Some("SELECT DISTINCT st.n AS __rdb_a1 FROM st WHERE (st.id = 3) LIMIT 9"),
            ),
            ("SELECT (SELECT max(a) FROM f(st.n) x) FROM st", Some("SELECT DISTINCT st.n AS __rdb_a1 FROM st LIMIT 9")),
            (
                "SELECT id FROM st, su WHERE su.id = st.id AND EXISTS (SELECT 1 FROM f(st.n) x WHERE x.a > su.id)",
                Some("SELECT DISTINCT st.n AS __rdb_a1 FROM st, su WHERE (su.id = st.id) LIMIT 9"),
            ),
            (
                "SELECT * FROM st, LATERAL (SELECT max(a) FROM sv, f(st.n) x WHERE sv.id = st.id) l WHERE st.id = 1",
                Some("SELECT DISTINCT st.n AS __rdb_a1 FROM st LIMIT 9"),
            ),
            // A table that goes by its alias is not the one around it.
            (
                "SELECT (SELECT count(*) FROM st q, f(st.n) x WHERE q.id = st.id) FROM st",
                Some("SELECT DISTINCT st.n AS __rdb_a1 FROM st LIMIT 9"),
            ),
            (
                "SELECT (SELECT count(*) FROM g(st.id) AS y, f(st.n) x) FROM st",
                Some("SELECT DISTINCT st.n AS __rdb_a1 FROM st LIMIT 9"),
            ),
            (
                "SELECT (SELECT count(*) FROM (SELECT st.id AS a) y, f(st.n) x WHERE y.a = 1 AND st.id = 2) FROM st WHERE st.id > 0",
                Some("SELECT DISTINCT st.n AS __rdb_a1 FROM st WHERE (st.id > 0) LIMIT 9"),
            ),
            (
                "SELECT (SELECT (SELECT count(*) FROM f(st.n) x) FROM su q WHERE q.id = st.id AND q.id > 2) FROM st",
                Some("SELECT DISTINCT st.n AS __rdb_a1 FROM st LIMIT 9"),
            ),
            (
                "SELECT (SELECT (SELECT count(*) FROM f(st.n) x) FROM st WHERE st.id > 2) FROM su",
                Some("SELECT DISTINCT st.n AS __rdb_a1 FROM su, st WHERE (st.id > 2) LIMIT 9"),
            ),
            (
                "SELECT (SELECT count(*) FROM (sv JOIN st ON st.id = sv.id), f(st.n) x WHERE sv.id > 1) FROM su",
                Some("SELECT DISTINCT st.n AS __rdb_a1 FROM (sv JOIN st ON st.id = sv.id) WHERE (sv.id > 1) LIMIT 9"),
            ),
            ("SELECT * FROM st JOIN su ON su.id IN (SELECT a FROM f(st.n) x)", None),
            ("SELECT * FROM su RIGHT JOIN f(st.n) x ON true", None),
        ] {
            let start = sql.find("f(st.n)").unwrap();
            let found = arguments_query(sql, &(start..start + 7), &["st.n".to_string()], &["a".to_string()], 9);
            assert_eq!(found.as_ref().map(|(text, _)| text.as_str()), want, "{sql}");
        }
    }

    /// An argument that reads an item beside the call: what the item reads of
    /// the queries around them is read with it.
    #[test]
    fn the_arguments_of_a_call_are_read_from_the_items_beside_it() {
        for (sql, argument, want) in [
            (
                "SELECT (SELECT count(*) FROM st q, f(q.n) x WHERE q.id = st.id) FROM st",
                "CAST((q.n) AS text)",
                "SELECT DISTINCT CAST((q.n) AS text) AS __rdb_a1 FROM st, st q WHERE (q.id = st.id) LIMIT 9",
            ),
            (
                "SELECT (SELECT count(*) FROM (SELECT st.id AS a) y, f(y.a) x) FROM st",
                "y.a",
                "SELECT DISTINCT y.a AS __rdb_a1 FROM st, LATERAL (SELECT st.id AS a) y LIMIT 9",
            ),
            (
                "SELECT (SELECT count(*) FROM (su JOIN (SELECT st.id AS a) y ON su.id IN (SELECT 1)), g(y.a, 2) z, f(y.a) x) FROM st",
                "y.a + st.n",
                "SELECT DISTINCT y.a + st.n AS __rdb_a1 FROM st, (su JOIN LATERAL (SELECT st.id AS a) y ON su.id IN (SELECT 1)), g(y.a, 2) z LIMIT 9",
            ),
            (
                "SELECT (SELECT count(*) FROM (SELECT id FROM su) y, f(y.id) x WHERE y.id = st.id) FROM st",
                "y.id",
                "SELECT DISTINCT y.id AS __rdb_a1 FROM st, (SELECT id FROM su) y WHERE (y.id = st.id) LIMIT 9",
            ),
            (
                "SELECT (SELECT count(*) FROM su q, f(q.n) x WHERE q.id = st.id AND st.id < 3 AND q.id > 1) FROM st",
                "q.n + st.n",
                "SELECT DISTINCT q.n + st.n AS __rdb_a1 FROM st, su q WHERE (q.id = st.id) AND (q.id > 1) LIMIT 9",
            ),
        ] {
            let start = sql.find("f(").unwrap();
            let end = start + sql[start..].find(')').unwrap() + 1;
            let found = arguments_query(sql, &(start..end), &[argument.to_string()], &["a".to_string()], 9);
            assert_eq!(found.as_ref().map(|(text, _)| text.as_str()), Some(want), "{sql}");
        }
    }

    #[test]
    fn an_argument_of_the_queries_around_the_call() {
        let beside = ["q".to_string()];
        for (argument, alone) in [
            ("CAST((CAST((st.n) AS double precision)) AS text)", true),
            ("(CASE WHEN TRUE THEN CAST((st.n + 1) AS text) END)", true),
            ("abs(st.n)::text", true),
            ("st.n + q.n", false),
            ("st.n + n", false),
            ("f(q)", false),
            ("public.q.n", false),
            ("public.st.n", true),
        ] {
            assert_eq!(reads_none_of(argument, &beside), alone, "{argument}");
        }
    }

    #[test]
    fn a_call_is_moved_into_the_from_list() {
        for (sql, want) in [
            (
                "SELECT n, generate_series(a, b) FROM sr ORDER BY 1, 2",
                "SELECT n, __srf1.__srf1c1 AS generate_series FROM sr, generate_series(a, b) AS __srf1(__srf1c1) ORDER BY 1, 2",
            ),
            (
                "SELECT generate_series(1, 3) + 1 AS g, 'x'",
                "SELECT __srf1.__srf1c1 + 1 AS g, 'x' FROM generate_series(1, 3) AS __srf1(__srf1c1)",
            ),
            (
                "SELECT (jsonb_each(j)).key FROM t WHERE id = 1",
                "SELECT __srf1.__srf1c1 AS key FROM t, jsonb_each(j) AS __srf1(__srf1c1, __srf1c2) WHERE id = 1",
            ),
            (
                "SELECT generate_series(1, 2), generate_series(1, 3)",
                "SELECT __srf1.__srf1c1 AS generate_series, __srf1.__srf1c2 AS generate_series FROM \
                 __rdb_rows_from(generate_series(1, 2), generate_series(1, 3)) AS __srf1(__srf1c1, __srf1c2)",
            ),
            (
                "SELECT *, generate_series(1, 2) FROM a x, b ORDER BY generate_series(1, 2)",
                "SELECT x.*, b.*, __srf1.__srf1c1 AS generate_series FROM a x, b, generate_series(1, 2) AS __srf1(__srf1c1) \
                 ORDER BY __srf1.__srf1c1",
            ),
            (
                "SELECT unnest(regexp_matches(s, 'x', 'g')) FROM t",
                "SELECT __srf2.__srf2c1 AS unnest FROM t, regexp_matches(s, 'x', 'g') AS __srf1(__srf1c1), \
                 unnest(__srf1.__srf1c1) AS __srf2(__srf2c1)",
            ),
            (
                "SELECT string_to_table(s, ' ') AS w, count(*) FROM t GROUP BY w",
                "SELECT __srf1.__srf1c1 AS w, count(*) FROM t, string_to_table(s, ' ') AS __srf1(__srf1c1) GROUP BY w",
            ),
            (
                "SELECT count(*), generate_series(1, max(a)) FROM t WHERE b ORDER BY 1 LIMIT 2",
                "SELECT __srf2.__srf2a1 AS count, __srf1.__srf1c1 AS generate_series FROM (SELECT count(*) AS __srf2a1, \
                 max(a) AS __srf2a2 FROM t WHERE b) AS __srf2, generate_series(1, __srf2.__srf2a2) AS __srf1(__srf1c1) ORDER BY 1 LIMIT 2",
            ),
            (
                "SELECT g % 2 + generate_series(1, 2) * count(*) AS n FROM t GROUP BY g % 2 ORDER BY max(a), 1",
                "SELECT __srf2.__srf2a1 + __srf1.__srf1c1 * __srf2.__srf2a2 AS n FROM (SELECT g % 2 AS __srf2a1, count(*) AS __srf2a2, \
                 max(a) AS __srf2a3 FROM t GROUP BY g % 2) AS __srf2, generate_series(1, 2) AS __srf1(__srf1c1) ORDER BY __srf2.__srf2a3, 1",
            ),
            (
                "SELECT generate_series(1, g), generate_series(1, max(a)) FROM t GROUP BY g",
                "SELECT __srf1.__srf1c1 AS generate_series, __srf1.__srf1c2 AS generate_series FROM (SELECT g AS __srf2a1, max(a) AS __srf2a2 \
                 FROM t GROUP BY g) AS __srf2, __rdb_rows_from(generate_series(1, __srf2.__srf2a1), generate_series(1, __srf2.__srf2a2)) \
                 AS __srf1(__srf1c1, __srf1c2)",
            ),
        ] {
            assert_eq!(moved(sql), want, "{sql}");
        }
    }

    #[test]
    fn what_other_passes_read_is_left() {
        for sql in [
            "SELECT generate_series(1, 3)",
            "SELECT generate_series(1, 3) AS g",
            "SELECT g FROM generate_series(1, 3) g",
            "SELECT unnest(a), id FROM t",
            "SELECT unnest(ARRAY[1]) AS a, unnest(ARRAY[2]) b",
            "SELECT x FROM t WHERE x IN (SELECT unnest(ARRAY[1, 2]))",
            "SELECT 'generate_series(1, 2)', a FROM t",
        ] {
            assert_eq!(moved(sql), "as written", "{sql}");
        }
    }

    /// `DELETE … WHERE id IN (SELECT unnest(…))` was "function 'unnest' is
    /// not supported yet".
    #[test]
    fn a_writes_subquery_is_not_left() {
        for (sql, want) in [
            (
                "DELETE FROM t WHERE x IN (SELECT unnest(ARRAY[1, 2]))",
                "DELETE FROM t WHERE x IN (SELECT __srf1.__srf1c1 AS unnest FROM unnest(ARRAY[1, 2]) AS __srf1(__srf1c1))",
            ),
            (
                "UPDATE t SET a = 1 WHERE x IN (SELECT generate_series(1, 3))",
                "UPDATE t SET a = 1 WHERE x IN (SELECT __srf1.__srf1c1 AS generate_series FROM generate_series(1, 3) AS __srf1(__srf1c1))",
            ),
        ] {
            assert_eq!(moved(sql), want, "{sql}");
        }
    }

    #[test]
    fn a_call_is_refused_where_there_can_be_none() {
        for (sql, want) in [
            ("SELECT CASE WHEN a THEN generate_series(1, 2) END FROM t", "set-returning functions are not allowed in CASE"),
            ("SELECT coalesce(string_to_table(a, ','), 'x') FROM t", "set-returning functions are not allowed in COALESCE"),
            ("SELECT sum(generate_series(1, 2))", "aggregate function calls cannot contain set-returning function calls"),
        ] {
            assert_eq!(rewrite(sql), Err(("0A000", want.to_string())), "{sql}");
        }
    }
}

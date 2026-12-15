//! Aggregates over a partitioned table, computed in each partition.
//!
//! A read of a parent is written as its partitions under `UNION ALL`
//! (`declared_partition_statements`), a derived table the statement then
//! reads: `SELECT count(*) FROM parent` copied every column of every row of
//! every partition to count them (900,000 rows in three partitions: 2.5 s,
//! where the three counted apart take 11 ms).
//!
//! [`per_partition`] writes such a statement so each partition aggregates
//! its own rows and the statement combines one row per partition and group:
//!
//! ```sql
//! SELECT host, count(*) AS n FROM parent WHERE ts >= $1 GROUP BY host ORDER BY n DESC
//! -- becomes
//! SELECT host, (COALESCE(sum(__pa0), 0)::bigint) AS n
//! FROM (SELECT host, count(*) AS __pa0 FROM p1 AS "parent" WHERE ts >= $1 GROUP BY 1
//!       UNION ALL SELECT host, count(*) AS __pa0 FROM p2 AS "parent" WHERE ts >= $1 GROUP BY 1) AS "parent"
//! GROUP BY host ORDER BY n DESC
//! ```
//!
//! It answers only for what it can combine to the same rows, names and
//! types, and is `None` for the rest, which is read through the union as
//! before:
//!
//! - one `SELECT` over the parent alone (`lock_set::single_relation`), with
//!   no `DISTINCT`, window, `FETCH` or `FOR`;
//! - aggregates among `count`, `sum`, `min`, `max`, `bool_and`, `bool_or`
//!   and `every`, with or without `FILTER`, anywhere in the select list,
//!   `HAVING` and `ORDER BY`. `avg` and the rest are not combined;
//! - `sum` over a column whose type says what the sum's is (a `sum` of
//!   `int` partials is `bigint`, whose own sum would be `numeric`), or
//!   directly under a cast, which decides the type whatever is summed;
//! - `GROUP BY` of columns, ordinals, select aliases and expressions. A
//!   column key keeps its name in the combined rows, so `host(a)` beside
//!   `GROUP BY a` still reads `a`; an expression key is a column of its own
//!   there and may only be used whole;
//! - nothing outside an aggregate reads a column that is not a key.

use std::ops::Range;

use crate::core::db_type::DbType;
use crate::core::row::schema::SchemaField;
use crate::core::rql::lock_set::{self, Tok, is_kw};

/// What the statement reads, for [`per_partition`].
pub(super) struct Source<'a> {
    pub fields: &'a [SchemaField],
    /// The parent's name, as stored.
    pub parent: &'a str,
    /// The partitions to read, quoted.
    pub partitions: Vec<String>,
    /// The name the rows go by in the statement, quoted or as written: the
    /// alias, or the parent's name.
    pub alias: String,
    /// The alias when the statement wrote one, as written.
    pub written_alias: Option<&'a str>,
    /// The bytes of the `WHERE`'s condition.
    pub condition: Option<Range<usize>>,
}

/// Off with `RDB_PARTITION_AGGREGATES=0`: every read of a parent goes
/// through the union of its partitions.
fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("RDB_PARTITION_AGGREGATES").map_or(true, |v| v != "0"))
}

/// Aggregates combined from one value per partition.
const COMBINED: &[&str] = &["count", "sum", "min", "max", "bool_and", "bool_or", "every"];

/// Aggregates PostgreSQL has that [`crate::core::rql::distinct_on::AGGREGATES`]
/// does not list: a statement calling one is left alone too.
const OTHER_AGGREGATES: &[&str] = &[
    "any_value", "corr", "covar_pop", "covar_samp", "regr_avgx", "regr_avgy", "regr_count", "regr_intercept",
    "regr_r2", "regr_slope", "regr_sxx", "regr_sxy", "regr_syy", "xmlagg", "range_agg", "range_intersect_agg",
    "group_concat", "grouping", "rank", "dense_rank", "percent_rank", "cume_dist", "json_arrayagg",
    "json_objectagg",
];

/// Clause words at the statement's own depth, in the order they may come.
const CLAUSES: &[&str] = &["FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET"];

/// Words that stop the rewrite wherever they are.
const REFUSED: &[&str] = &["DISTINCT", "OVER", "WINDOW", "FETCH", "FOR", "WITHIN", "INTO", "TABLESAMPLE", "NATURAL"];

struct Scan<'a> {
    sql: &'a str,
    toks: Vec<Tok<'a>>,
    spans: Vec<Range<usize>>,
}

impl<'a> Scan<'a> {
    fn text(&self, toks: Range<usize>) -> &'a str {
        if toks.is_empty() {
            return "";
        }
        &self.sql[self.spans[toks.start].start..self.spans[toks.end - 1].end]
    }

    /// The token closing the parenthesis opened at `open`.
    fn close_of(&self, open: usize, end: usize) -> Option<usize> {
        let mut depth = 0usize;
        for i in open..end {
            match self.toks[i] {
                Tok::Punct('(') => depth += 1,
                Tok::Punct(')') => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(i);
                    }
                }
                _ => {}
            }
        }
        None
    }

    /// `range` cut at its top-level commas.
    fn split(&self, range: Range<usize>) -> Vec<Range<usize>> {
        let mut out = Vec::new();
        let mut depth = 0usize;
        let mut start = range.start;
        for i in range.clone() {
            match self.toks[i] {
                Tok::Punct('(') | Tok::Punct('[') => depth += 1,
                Tok::Punct(')') | Tok::Punct(']') => depth = depth.saturating_sub(1),
                Tok::Punct(',') if depth == 0 => {
                    out.push(start..i);
                    start = i + 1;
                }
                _ => {}
            }
        }
        out.push(start..range.end);
        out
    }

    fn word(&self, i: usize) -> Option<(&'a str, bool)> {
        match self.toks.get(i) {
            Some(Tok::Word { text, quoted }) => Some((text, *quoted)),
            _ => None,
        }
    }

    fn punct(&self, i: usize, c: char) -> bool {
        self.toks.get(i) == Some(&Tok::Punct(c))
    }
}

/// An expression's text for comparing two spellings of it: whitespace
/// collapsed outside quotes, nothing else changed.
fn normal(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut quote: Option<char> = None;
    let mut space = false;
    for c in text.trim().chars() {
        match quote {
            Some(q) => {
                out.push(c);
                if c == q {
                    quote = None;
                }
            }
            None if c.is_whitespace() => space = true,
            None => {
                if space && !out.is_empty() {
                    out.push(' ');
                }
                space = false;
                if c == '\'' || c == '"' {
                    quote = Some(c);
                }
                out.push(c);
            }
        }
    }
    out
}

/// One aggregate call of the statement.
struct Call {
    /// Its tokens, the `FILTER (…)` included.
    toks: Range<usize>,
    /// What stands for it over the partitions' rows.
    combined: String,
    /// The same as one aggregate call and nothing around it, which is all a
    /// `HAVING` compares: its value is `combined`'s, its type may be wider
    /// (`numeric` for a count).
    plain: String,
}

enum Key {
    /// A column of the table, as the statement wrote it.
    Column { written: String, name: String },
    /// Anything else, a column of its own in a partition's row.
    Expression { text: String },
}

struct Plan<'a, 's> {
    scan: &'s Scan<'a>,
    source: &'s Source<'a>,
    /// Each distinct aggregate's text in a partition's select list.
    inner_calls: Vec<String>,
    keys: Vec<Key>,
    /// The select list's aliases, for `GROUP BY` and `ORDER BY` names.
    aliases: Vec<String>,
}

impl Plan<'_, '_> {
    fn column(&self, text: &str, quoted: bool) -> Option<&SchemaField> {
        self.source.fields.iter().find(|f| if quoted { f.name == text } else { f.name.eq_ignore_ascii_case(text) })
    }

    /// Whether the word names the relation: its alias, or the parent when
    /// none was written.
    fn names_relation(&self, text: &str, quoted: bool) -> bool {
        let own = match self.source.written_alias {
            Some(alias) => alias.trim_matches('"'),
            None => self.source.parent,
        };
        if quoted { own == text } else { own.eq_ignore_ascii_case(text) }
    }

    /// The aggregate calls among `range`'s tokens, outermost only, each
    /// given its column. `None` for a call that cannot be combined.
    fn calls(&mut self, range: Range<usize>) -> Option<Vec<Call>> {
        let scan = self.scan;
        let mut out = Vec::new();
        let mut i = range.start;
        while i < range.end {
            let Some((name, false)) = scan.word(i) else {
                i += 1;
                continue;
            };
            if !scan.punct(i + 1, '(') {
                i += 1;
                continue;
            }
            let lower = name.to_ascii_lowercase();
            let known = crate::core::rql::distinct_on::AGGREGATES.contains(&lower.as_str())
                || OTHER_AGGREGATES.contains(&lower.as_str());
            if !COMBINED.contains(&lower.as_str()) {
                if known {
                    return None;
                }
                i += 1;
                continue;
            }
            // `pg_catalog.count(…)`, or a column of that name called on.
            if i > 0 && scan.punct(i - 1, '.') {
                return None;
            }
            let close = scan.close_of(i + 1, range.end)?;
            let args = i + 2..close;
            // An aggregate of an aggregate is an error for the statement to
            // report as it is.
            if self.has_aggregate(args.clone()) {
                return None;
            }
            let mut end = close + 1;
            if scan.toks.get(end).is_some_and(|t| is_kw(t, "FILTER")) {
                if !scan.punct(end + 1, '(') {
                    return None;
                }
                let filter_close = scan.close_of(end + 1, range.end)?;
                if self.has_aggregate(end + 2..filter_close) {
                    return None;
                }
                end = filter_close + 1;
            }
            let combined = match lower.as_str() {
                "count" => "(COALESCE(sum({}), 0)::bigint)".to_string(),
                // A `real` read back from the partitions' rows is `double
                // precision`: cast back for a column, and anything else that
                // could be `real` is left alone.
                "min" | "max" => match self.summed_column(args.clone()).map(|f| &f.db_type) {
                    Some(DbType::F32) => format!("({lower}({{}})::real)"),
                    Some(_) => format!("({lower}({{}}))"),
                    None if self.may_be_real(args.clone()) => return None,
                    None => format!("({lower}({{}}))"),
                },
                "bool_or" => "(bool_or({}))".to_string(),
                "bool_and" | "every" => "(bool_and({}))".to_string(),
                "sum" => {
                    let cast_follows = scan.punct(end, ':') && scan.punct(end + 1, ':');
                    match self.summed_column(args.clone()).map(|f| &f.db_type) {
                        // `sum(int)` is `bigint`, and a `sum` of those would
                        // be `numeric`.
                        Some(DbType::I16 | DbType::I32) => "(sum({})::bigint)".to_string(),
                        Some(DbType::F32) => "(sum({})::real)".to_string(),
                        Some(DbType::I64 | DbType::F64 | DbType::DECIMAL) => "(sum({}))".to_string(),
                        _ if cast_follows => "(sum({}))".to_string(),
                        _ => return None,
                    }
                }
                _ => return None,
            };
            let text = normal(scan.text(i..end));
            let inner = match self.inner_calls.iter().position(|t| *t == text) {
                Some(at) => at,
                None => {
                    self.inner_calls.push(text);
                    self.inner_calls.len() - 1
                }
            };
            let plain = match lower.as_str() {
                "count" | "sum" => format!("sum(__pa{inner})"),
                "every" => format!("bool_and(__pa{inner})"),
                name => format!("{name}(__pa{inner})"),
            };
            out.push(Call { toks: i..end, combined: combined.replace("{}", &format!("__pa{inner}")), plain });
            i = end;
        }
        Some(out)
    }

    fn has_aggregate(&self, range: Range<usize>) -> bool {
        range.clone().any(|i| {
            self.scan.punct(i + 1, '(')
                && self.scan.word(i).is_some_and(|(name, quoted)| {
                    let lower = name.to_ascii_lowercase();
                    !quoted
                        && (crate::core::rql::distinct_on::AGGREGATES.contains(&lower.as_str())
                            || OTHER_AGGREGATES.contains(&lower.as_str()))
                })
        })
    }

    /// Whether an expression could be `real`: it reads a `real` column or
    /// names the type.
    fn may_be_real(&self, range: Range<usize>) -> bool {
        range.clone().any(|i| {
            self.scan.word(i).is_some_and(|(text, quoted)| {
                (!quoted && (text.eq_ignore_ascii_case("real") || text.eq_ignore_ascii_case("float4")))
                    || self.column(text, quoted).is_some_and(|f| f.db_type == DbType::F32)
            })
        })
    }

    /// The column an aggregate's arguments are, when they are one column and
    /// nothing else.
    fn summed_column(&self, args: Range<usize>) -> Option<&SchemaField> {
        let at = match args.len() {
            1 => args.start,
            3 if self.scan.punct(args.start + 1, '.')
                && self.scan.word(args.start).is_some_and(|(t, q)| self.names_relation(t, q)) =>
            {
                args.start + 2
            }
            _ => return None,
        };
        let (text, quoted) = self.scan.word(at)?;
        self.column(text, quoted)
    }

    /// `range` with each of `calls` replaced by what combines it, or `None`
    /// when what is left reads a column the combined rows do not have.
    /// `aliases_resolve` for an `ORDER BY`'s item, where a lone word may be
    /// a select alias.
    fn combined(&self, range: Range<usize>, calls: &[Call], aliases_resolve: bool) -> Option<String> {
        self.combined_as(range, calls, aliases_resolve, false)
    }

    /// [`Plan::combined`], each call as its plain aggregate when `plain`.
    fn combined_as(&self, range: Range<usize>, calls: &[Call], aliases_resolve: bool, plain: bool) -> Option<String> {
        let scan = self.scan;
        if range.is_empty() {
            return None;
        }
        // The whole of it an expression key: that key's column.
        if calls.is_empty() {
            let text = normal(scan.text(range.clone()));
            for (k, key) in self.keys.iter().enumerate() {
                if matches!(key, Key::Expression { text: t } if *t == text) {
                    return Some(format!("__pg{k}"));
                }
            }
            if aliases_resolve
                && range.len() == 1
                && let Some((word, _)) = scan.word(range.start)
                && self.aliases.iter().any(|a| a.trim_matches('"').eq_ignore_ascii_case(word))
            {
                return Some(scan.text(range).to_string());
            }
        }
        let mut out = String::new();
        let mut at = range.start;
        let mut from = scan.spans[range.start].start;
        let end = scan.spans[range.end - 1].end;
        while at < range.end {
            if let Some(call) = calls.iter().find(|c| c.toks.start == at) {
                out.push_str(&scan.sql[from..scan.spans[at].start]);
                out.push_str(if plain { &call.plain } else { &call.combined });
                from = scan.spans[call.toks.end - 1].end;
                at = call.toks.end;
                continue;
            }
            if !self.readable(at, range.clone()) {
                return None;
            }
            at += 1;
        }
        out.push_str(&scan.sql[from..end]);
        Some(out)
    }

    /// Whether the token at `at`, outside every aggregate, can be read from
    /// the combined rows.
    fn readable(&self, at: usize, range: Range<usize>) -> bool {
        let scan = self.scan;
        match &scan.toks[at] {
            // `*` as an operand's neighbour multiplies; anywhere else it is
            // every column.
            Tok::Punct('*') => {
                let operand_before = at > range.start
                    && matches!(scan.toks[at - 1], Tok::Word { .. } | Tok::Other | Tok::Punct(')') | Tok::Punct(']'))
                    && !scan.toks.get(at - 1).is_some_and(|t| is_kw(t, "SELECT") || is_kw(t, "ALL"));
                operand_before && at + 1 < range.end
            }
            Tok::Word { text, quoted } => {
                // A type's name after a cast, a function's before its call.
                let after_cast = at >= 2 && scan.punct(at - 1, ':') && scan.punct(at - 2, ':');
                let after_as = at >= 1 && scan.toks.get(at - 1).is_some_and(|t| is_kw(t, "AS"));
                if after_cast || after_as {
                    return true;
                }
                let qualified = at >= 1 && scan.punct(at - 1, '.');
                if self.names_relation(text, *quoted) && !qualified {
                    // `alias.column` goes by its column; the relation alone
                    // is the whole row.
                    return scan.punct(at + 1, '.') && scan.word(at + 2).is_some();
                }
                if scan.punct(at + 1, '(') && !qualified {
                    return true;
                }
                match self.column(text, *quoted) {
                    None => true,
                    Some(field) => self.keys.iter().any(|k| matches!(k, Key::Column { name, .. } if *name == field.name)),
                }
            }
            _ => true,
        }
    }
}

/// `stmt`, a `SELECT` over the parent `source` describes alone, written so
/// each partition aggregates its own rows. `None` when it is not one this
/// can combine (see the module docs).
pub(super) fn per_partition(stmt: &str, source: &Source<'_>) -> Option<String> {
    if !enabled() || source.partitions.len() < 2 || stmt.contains("__pa") || stmt.contains("__pg") {
        return None;
    }
    let (mut toks, mut spans) = lock_set::tokens_spanned(stmt);
    while toks.last() == Some(&Tok::Punct(';')) {
        toks.pop();
        spans.pop();
    }
    if !toks.first().is_some_and(|t| is_kw(t, "SELECT")) || toks.contains(&Tok::Punct(';')) {
        return None;
    }
    if toks.iter().any(|t| REFUSED.iter().any(|w| is_kw(t, w))) {
        return None;
    }
    let scan = Scan { sql: stmt, toks, spans };
    let end = scan.toks.len();

    // The clauses, at the statement's own depth and in order.
    let mut clause: [Option<usize>; 7] = [None; 7];
    let mut depth = 0usize;
    let mut reached = 0usize;
    for i in 1..end {
        match scan.toks[i] {
            Tok::Punct('(') | Tok::Punct('[') => depth += 1,
            Tok::Punct(')') | Tok::Punct(']') => depth = depth.checked_sub(1)?,
            _ if depth == 0 => {
                let Some(which) = CLAUSES.iter().position(|w| is_kw(&scan.toks[i], w)) else {
                    continue;
                };
                // `IS DISTINCT FROM` was refused with `DISTINCT`; a clause
                // word out of order or twice is nothing this reads.
                if which < reached || clause[which].is_some() {
                    return None;
                }
                clause[which] = Some(i);
                reached = which;
            }
            // An `ORDER BY` inside a call orders an aggregate's input.
            _ if is_kw(&scan.toks[i], "ORDER") => return None,
            _ => {}
        }
    }
    let [from, where_at, group, having, order, limit, offset] = clause;
    let from = from?;
    let next_after = |i: usize| clause.iter().flatten().copied().filter(|c| *c > i).min().unwrap_or(end);
    if scan.toks.get(1).is_some_and(|t| is_kw(t, "ALL")) {
        return None;
    }
    let by = |at: Option<usize>| -> Option<Option<Range<usize>>> {
        match at {
            None => Some(None),
            Some(at) if scan.toks.get(at + 1).is_some_and(|t| is_kw(t, "BY")) => Some(Some(at + 2..next_after(at))),
            Some(_) => None,
        }
    };
    let group_range = by(group)?;
    let order_range = by(order)?;
    let having_range = having.map(|at| at + 1..next_after(at));
    let _ = where_at;

    let mut plan = Plan { scan: &scan, source, inner_calls: Vec::new(), keys: Vec::new(), aliases: Vec::new() };

    // The select list: each item's expression and alias.
    struct Item {
        expr: Range<usize>,
        alias: Option<String>,
        calls: Vec<Call>,
    }
    let mut items: Vec<Item> = Vec::new();
    for range in scan.split(1..from) {
        if range.is_empty() {
            return None;
        }
        let last = range.end - 1;
        let (expr, alias) = if range.len() >= 3 && is_kw(&scan.toks[last - 1], "AS") && scan.word(last).is_some() {
            (range.start..last - 1, Some(scan.text(last..last + 1).to_string()))
        } else if range.len() >= 2 && scan.word(last).is_some() && scan.punct(last - 1, ')') {
            // `count(*) n`: after a closing parenthesis a last word is a name.
            (range.start..last, Some(scan.text(last..last + 1).to_string()))
        } else if range.len() >= 2
            && scan.word(last).is_some()
            && matches!(scan.toks[last - 1], Tok::Word { .. } | Tok::Other)
        {
            // `a b`, `1 x`, `x::double precision`: a name or not, unread.
            return None;
        } else {
            (range.clone(), None)
        };
        if expr.is_empty() {
            return None;
        }
        let calls = plan.calls(expr.clone())?;
        if let Some(alias) = &alias {
            plan.aliases.push(alias.clone());
        }
        items.push(Item { expr, alias, calls });
    }

    // The keys.
    if let Some(range) = group_range.clone() {
        for key in scan.split(range) {
            if key.is_empty() {
                return None;
            }
            // `ROLLUP (…)`, `CUBE (…)`, `GROUPING SETS (…)`, `()`.
            if scan.punct(key.start, '(') && key.len() == 2 {
                return None;
            }
            if let Some((word, false)) = scan.word(key.start)
                && ["rollup", "cube", "grouping"].contains(&word.to_ascii_lowercase().as_str())
            {
                return None;
            }
            if plan.has_aggregate(key.clone()) {
                return None;
            }
            let text = scan.text(key.clone());
            // A column, bare or under the relation's name.
            let column = match key.len() {
                1 => scan.word(key.start).and_then(|(t, q)| plan.column(t, q)),
                3 if scan.punct(key.start + 1, '.')
                    && scan.word(key.start).is_some_and(|(t, q)| plan.names_relation(t, q)) =>
                {
                    scan.word(key.start + 2).and_then(|(t, q)| plan.column(t, q))
                }
                _ => None,
            };
            let found = if let Some(field) = column {
                Key::Column { written: text.to_string(), name: field.name.clone() }
            } else if key.len() == 1 && matches!(scan.toks[key.start], Tok::Other) {
                // An ordinal: that select item.
                let item = text.parse::<usize>().ok().and_then(|n| items.get(n.checked_sub(1)?))?;
                if !item.calls.is_empty() {
                    return None;
                }
                match plan.key_column(item.expr.clone()) {
                    Some(key) => key,
                    None => Key::Expression { text: normal(scan.text(item.expr.clone())) },
                }
            } else if key.len() == 1 && scan.word(key.start).is_some() {
                // A select alias: a name that is no column.
                let (word, _) = scan.word(key.start)?;
                let item = items.iter().find(|i| i.alias.as_deref().is_some_and(|a| a.trim_matches('"').eq_ignore_ascii_case(word)))?;
                if !item.calls.is_empty() {
                    return None;
                }
                match plan.key_column(item.expr.clone()) {
                    Some(key) => key,
                    None => Key::Expression { text: normal(scan.text(item.expr.clone())) },
                }
            } else {
                Key::Expression { text: normal(text) }
            };
            let seen = plan.keys.iter().any(|k| match (k, &found) {
                (Key::Column { name: a, .. }, Key::Column { name: b, .. }) => a == b,
                (Key::Expression { text: a }, Key::Expression { text: b }) => a == b,
                _ => false,
            });
            if !seen {
                plan.keys.push(found);
            }
        }
    }

    // What combines `HAVING` and `ORDER BY`, their aggregates given columns.
    let having_calls = match &having_range {
        Some(range) => Some(plan.calls(range.clone())?),
        None => None,
    };
    let mut order_items: Vec<(Range<usize>, Vec<Call>)> = Vec::new();
    if let Some(range) = order_range.clone() {
        for item in scan.split(range) {
            if item.is_empty() {
                return None;
            }
            // Its direction and its nulls' place stay as written after it.
            let mut expr_end = item.end;
            loop {
                let Some((word, false)) = scan.word(expr_end - 1) else { break };
                let upper = word.to_ascii_uppercase();
                if expr_end - 1 > item.start && ["ASC", "DESC", "FIRST", "LAST", "NULLS"].contains(&upper.as_str()) {
                    expr_end -= 1;
                } else {
                    break;
                }
            }
            if scan.toks[item.start..item.end].iter().any(|t| is_kw(t, "USING")) {
                return None;
            }
            let calls = plan.calls(item.start..expr_end)?;
            order_items.push((item.start..expr_end, calls));
        }
    }

    let aggregates = !plan.inner_calls.is_empty();
    if !aggregates && plan.keys.is_empty() {
        return None;
    }

    // The combining statement's select list.
    let mut list: Vec<String> = Vec::new();
    for item in &items {
        let text = plan.combined(item.expr.clone(), &item.calls, false)?;
        let original = scan.text(item.expr.clone());
        let changed = normal(&text) != normal(original);
        let name = match &item.alias {
            Some(alias) => Some(alias.clone()),
            // Named as the statement's own item would have been.
            None if changed => {
                let cut = lock_set::tokens_spanned(original);
                let filter = cut.0.iter().position(|t| is_kw(t, "FILTER")).filter(|at| lock_set::depth_at(&cut.0, *at) == 0);
                let named = filter.map_or(original, |at| original[..cut.1[at].start].trim_end());
                Some(super::trigger_exec::quote_ident(&crate::core::rql::join::pg_column_name(named)))
            }
            None => None,
        };
        list.push(match name {
            Some(name) => format!("{text} AS {name}"),
            None => text,
        });
    }
    let having_text = match (&having_range, &having_calls) {
        (Some(range), Some(calls)) => Some(plan.combined_as(range.clone(), calls, false, true)?),
        _ => None,
    };
    let mut order_text: Vec<String> = Vec::new();
    for (expr, calls) in &order_items {
        // An `ORDER BY` term with an aggregate is read as one of the select
        // list's or as plain aggregates: by its place when the list has it,
        // each call plain when not.
        let written = normal(scan.text(expr.clone()));
        let listed = (!calls.is_empty())
            .then(|| items.iter().position(|item| normal(scan.text(item.expr.clone())) == written))
            .flatten();
        order_text.push(match listed {
            Some(at) => (at + 1).to_string(),
            None => plan.combined_as(expr.clone(), calls, true, true)?,
        });
    }

    // A partition's statement: its keys, then its aggregates.
    let mut inner: Vec<String> = Vec::new();
    for (k, key) in plan.keys.iter().enumerate() {
        inner.push(match key {
            Key::Column { written, .. } => written.clone(),
            Key::Expression { text } => format!("{text} AS __pg{k}"),
        });
    }
    for (n, call) in plan.inner_calls.iter().enumerate() {
        inner.push(format!("{call} AS __pa{n}"));
    }
    let inner_list = inner.join(", ");
    let condition = match &source.condition {
        Some(range) => {
            let text = stmt.get(range.clone())?.trim().trim_end_matches(';').trim_end();
            (!text.is_empty()).then(|| format!(" WHERE {text}"))
        }
        None => None,
    }
    .unwrap_or_default();
    let inner_group = match plan.keys.len() {
        0 => String::new(),
        n => format!(" GROUP BY {}", (1..=n).map(|i| i.to_string()).collect::<Vec<_>>().join(", ")),
    };
    let branches: Vec<String> = source
        .partitions
        .iter()
        .map(|p| format!("SELECT {inner_list} FROM {p} AS {}{condition}{inner_group}", source.alias))
        .collect();

    let mut out = format!("SELECT {} FROM ({}) AS {}", list.join(", "), branches.join(" UNION ALL "), source.alias);
    if !plan.keys.is_empty() {
        let keys: Vec<String> = plan
            .keys
            .iter()
            .enumerate()
            .map(|(k, key)| match key {
                Key::Column { written, .. } => written.clone(),
                Key::Expression { .. } => format!("__pg{k}"),
            })
            .collect();
        out.push_str(&format!(" GROUP BY {}", keys.join(", ")));
    }
    if let Some(having) = having_text {
        out.push_str(&format!(" HAVING {having}"));
    }
    if !order_items.is_empty() {
        let mut parts: Vec<String> = Vec::new();
        let whole = scan.split(order_range.clone()?);
        for ((expr, _), (text, item)) in order_items.iter().zip(order_text.iter().zip(whole.iter())) {
            // The direction words it was cut from, back after it.
            let tail = scan.text(expr.end..item.end);
            parts.push(if tail.is_empty() { text.clone() } else { format!("{text} {tail}") });
        }
        out.push_str(&format!(" ORDER BY {}", parts.join(", ")));
    }
    // `LIMIT` and `OFFSET`, as written.
    if let Some(at) = [limit, offset].into_iter().flatten().min() {
        out.push(' ');
        out.push_str(scan.text(at..end));
    }
    Some(out)
}

impl Plan<'_, '_> {
    /// A key for `expr` when it is one column, bare or under the relation's
    /// name.
    fn key_column(&self, expr: Range<usize>) -> Option<Key> {
        let scan = self.scan;
        let at = match expr.len() {
            1 => expr.start,
            3 if scan.punct(expr.start + 1, '.') && scan.word(expr.start).is_some_and(|(t, q)| self.names_relation(t, q)) => {
                expr.start + 2
            }
            _ => return None,
        };
        let (text, quoted) = scan.word(at)?;
        let field = self.column(text, quoted)?;
        Some(Key::Column { written: scan.text(expr).to_string(), name: field.name.clone() })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(name: &str, db_type: DbType) -> SchemaField {
        SchemaField::new(name.to_string(), db_type, 8, 0, 0, false)
    }

    fn rewritten(stmt: &str) -> Option<String> {
        let fields = vec![
            field("id", DbType::I64),
            field("ts", DbType::DATETIME),
            field("host", DbType::STRING),
            field("n", DbType::I32),
            field("v", DbType::F64),
        ];
        let condition = lock_set::single_relation(stmt).and_then(|s| s.condition);
        let source = Source {
            fields: &fields,
            parent: "cp",
            partitions: vec!["\"p1\"".into(), "\"p2\"".into()],
            alias: "\"cp\"".into(),
            written_alias: None,
            condition,
        };
        per_partition(stmt, &source)
    }

    #[test]
    fn a_count_is_summed_from_each_partition() {
        assert_eq!(
            rewritten("SELECT count(*) FROM cp").unwrap(),
            "SELECT (COALESCE(sum(__pa0), 0)::bigint) AS \"count\" FROM (SELECT count(*) AS __pa0 FROM \"p1\" AS \"cp\" \
             UNION ALL SELECT count(*) AS __pa0 FROM \"p2\" AS \"cp\") AS \"cp\""
        );
    }

    #[test]
    fn keys_and_a_condition_go_to_each_partition() {
        assert_eq!(
            rewritten("SELECT host, count(*) AS c, max(ts) FROM cp WHERE n > 1 GROUP BY host ORDER BY count(*) DESC, host LIMIT 3")
                .unwrap(),
            "SELECT host, (COALESCE(sum(__pa0), 0)::bigint) AS c, (max(__pa1)) AS \"max\" FROM (SELECT host, count(*) AS __pa0, \
             max(ts) AS __pa1 FROM \"p1\" AS \"cp\" WHERE n > 1 GROUP BY 1 UNION ALL SELECT host, count(*) AS __pa0, max(ts) AS \
             __pa1 FROM \"p2\" AS \"cp\" WHERE n > 1 GROUP BY 1) AS \"cp\" GROUP BY host ORDER BY 2 DESC, host LIMIT 3"
        );
    }

    #[test]
    fn an_expression_key_is_a_column_of_its_own() {
        let text = rewritten(
            "SELECT extract(epoch FROM ts)::bigint / 60 AS b, sum(n)::bigint AS s FROM cp GROUP BY 1 ORDER BY 1",
        )
        .unwrap();
        assert!(text.starts_with("SELECT __pg0 AS b, (sum(__pa0)::bigint)::bigint AS s FROM (SELECT extract(epoch FROM ts)::bigint / 60 AS __pg0, sum(n) AS __pa0 FROM \"p1\""), "{text}");
        assert!(text.ends_with("AS \"cp\" GROUP BY __pg0 ORDER BY 1"), "{text}");
    }

    #[test]
    fn a_sum_needs_its_type_known() {
        // A column's type, or a cast, says what the sum is.
        assert!(rewritten("SELECT sum(n) FROM cp").unwrap().contains("(sum(__pa0)::bigint)"));
        assert!(rewritten("SELECT sum(id) FROM cp").unwrap().contains("(sum(__pa0)) AS"));
        assert!(rewritten("SELECT sum(n + 1)::bigint FROM cp").is_some());
        assert!(rewritten("SELECT sum(n + 1) FROM cp").is_none());
    }

    #[test]
    fn what_cannot_be_combined_is_left() {
        for stmt in [
            "SELECT avg(v) FROM cp",
            "SELECT count(DISTINCT host) FROM cp",
            "SELECT count(*) OVER () FROM cp",
            "SELECT host, count(*) FROM cp GROUP BY ROLLUP (host)",
            "SELECT id, count(*) FROM cp GROUP BY host",
            "SELECT * FROM cp",
            "SELECT host FROM cp",
            "SELECT string_agg(host, ',') FROM cp",
            "SELECT date_trunc('hour', ts) + interval '1 hour', count(*) FROM cp GROUP BY date_trunc('hour', ts)",
            "SELECT cp, count(*) FROM cp GROUP BY host",
            "SELECT count(*) n2 x FROM cp",
        ] {
            assert_eq!(rewritten(stmt), None, "{stmt}");
        }
    }

    #[test]
    fn a_key_column_is_read_by_name_around_it() {
        let text = rewritten("SELECT upper(host) AS h, count(*) FILTER (WHERE n > 0) AS c FROM cp GROUP BY host HAVING max(v) > 1").unwrap();
        assert!(text.starts_with("SELECT upper(host) AS h, (COALESCE(sum(__pa0), 0)::bigint) AS c FROM (SELECT host, count(*) FILTER (WHERE n > 0) AS __pa0, max(v) AS __pa1 FROM"), "{text}");
        assert!(text.ends_with("GROUP BY host HAVING max(__pa1) > 1"), "{text}");
    }
}

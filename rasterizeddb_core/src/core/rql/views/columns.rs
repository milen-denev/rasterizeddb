//! A renamed column in the text of a query.
//!
//! PostgreSQL's views know a column by its number: renamed, it is read under
//! its new name, and the view still shows the old one. A view is kept as
//! text here, so the text is written again: `SELECT a FROM t` becomes
//! `SELECT "b" AS "a" FROM t` when `t.a` is renamed to `b`.
//!
//! The text is read as far as it takes to say whose column a name is. Where
//! it does not say, nothing is written and the rename is refused: a view
//! that reads another column under the same name is worse than either.

use super::quote_ident;
use crate::core::rql::lock_set::{
    Tok, column_key, cte_items, function_references, is_kw, label_of, past_parens, relation_references, skip_alias, tokens_spanned,
};
use std::ops::Range;

/// A column renamed: `from` of each of `tables` is `to` from now on.
pub struct Rename<'a> {
    pub tables: &'a [&'a str],
    pub from: &'a str,
    pub to: &'a str,
    /// The columns a relation shows, in order, as they were named before;
    /// `None` when that is not known.
    pub columns: &'a dyn Fn(&str) -> Option<Vec<String>>,
}

/// The text does not tell whose a name is.
#[derive(Debug, PartialEq, Eq)]
pub struct Untold;

/// Words an operand follows. After any other word a name is an alias, or
/// part of what the word began.
pub(in crate::core::rql) const BEFORE_AN_OPERAND: &[&str] = &[
    "SELECT", "DISTINCT", "ALL", "ANY", "SOME", "WHERE", "HAVING", "ON", "AND", "OR", "NOT", "CASE", "WHEN", "THEN", "ELSE", "BY", "IN",
    "LIKE", "ILIKE", "TO", "ESCAPE", "BETWEEN", "SYMMETRIC", "ASYMMETRIC", "FROM", "FOR", "LIMIT", "OFFSET", "USING", "VALUES", "PLACING",
    "ZONE", "BOTH", "LEADING", "TRAILING", "ROWS", "RANGE", "GROUPS", "FILTER",
];

/// Words that are no column's name unless they are quoted.
const NEVER_A_NAME: &[&str] = &[
    "ALL", "ANALYSE", "ANALYZE", "AND", "ANY", "ARRAY", "AS", "ASC", "ASYMMETRIC", "BOTH", "CASE", "CAST", "CHECK", "COLLATE", "COLUMN",
    "CONSTRAINT", "CREATE", "CROSS", "CURRENT_CATALOG", "CURRENT_DATE", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_TIME",
    "CURRENT_TIMESTAMP", "CURRENT_USER", "DEFAULT", "DEFERRABLE", "DESC", "DISTINCT", "DO", "ELSE", "END", "EXCEPT", "FALSE", "FETCH", "FOR",
    "FOREIGN", "FROM", "FULL", "GRANT", "GROUP", "HAVING", "ILIKE", "IN", "INITIALLY", "INNER", "INTERSECT", "INTO", "IS", "ISNULL", "JOIN",
    "LATERAL", "LEADING", "LEFT", "LIKE", "LIMIT", "LOCALTIME", "LOCALTIMESTAMP", "NATURAL", "NOT", "NOTNULL", "NULL", "OFFSET", "ON", "ONLY",
    "OR", "ORDER", "OUTER", "OVERLAPS", "PLACING", "PRIMARY", "REFERENCES", "RETURNING", "RIGHT", "SELECT", "SESSION_USER", "SIMILAR", "SOME",
    "SYMMETRIC", "TABLE", "TABLESAMPLE", "THEN", "TO", "TRAILING", "TRUE", "UNION", "UNIQUE", "USER", "USING", "VARIADIC", "WHEN", "WHERE",
    "WINDOW", "WITH",
];

const SET_OPERATIONS: &[&str] = &["UNION", "INTERSECT", "EXCEPT"];

/// Words that end a query's `FROM` list.
const AFTER_FROM: &[&str] = &["WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"];

fn one_of(t: &Tok<'_>, words: &[&str]) -> bool {
    words.iter().any(|w| is_kw(t, w))
}

fn same(a: &str, b: &str) -> bool {
    a.eq_ignore_ascii_case(b)
}

/// What a query reads in its `FROM` list.
struct Item {
    /// The token its name begins at.
    at: usize,
    /// What its columns are qualified by; empty when nothing says.
    label: String,
    /// Its columns; `None` for a subquery, a function, a `WITH` item and a
    /// relation whose columns are not known.
    columns: Option<Vec<String>>,
    /// Whether the renamed column is one of them.
    ours: bool,
}

impl Item {
    fn has(&self, column: &str) -> bool {
        self.columns.as_ref().is_some_and(|c| c.iter().any(|c| same(c, column)))
    }
}

/// One item of a select list.
#[derive(Default)]
struct Output {
    /// The name it is shown under, where the text says.
    name: Option<String>,
    /// The column it is and nothing else (or with a cast, which keeps the
    /// name): the token of it.
    only: Option<usize>,
    /// `*`, or `label.*`: the token of the star.
    star: Option<usize>,
    /// The token its alias without an `AS` is.
    alias_at: Option<usize>,
    end: usize,
}

/// One `SELECT` of the text.
struct Block {
    tokens: Range<usize>,
    /// The parenthesis it is in, when it is in one.
    open: Option<usize>,
    /// Where its select list begins and ends, and its `FROM` list.
    list: Range<usize>,
    from: Range<usize>,
    /// Where the `ORDER BY` of a set operation begins, whose names are of
    /// what the operation shows.
    order_of_all: usize,
    items: Vec<Item>,
    outputs: Vec<Output>,
}

struct Text<'t> {
    sql: &'t str,
    toks: Vec<Tok<'t>>,
    spans: Vec<Range<usize>>,
    blocks: Vec<Block>,
}

impl<'t> Text<'t> {
    fn key(&self, i: usize) -> Option<String> {
        match self.toks.get(i) {
            Some(Tok::Word { text, quoted }) => Some(column_key(text, *quoted)),
            _ => None,
        }
    }

    fn punct(&self, i: usize, c: char) -> bool {
        self.toks.get(i) == Some(&Tok::Punct(c))
    }

    fn kw(&self, i: usize, word: &str) -> bool {
        self.toks.get(i).is_some_and(|t| is_kw(t, word))
    }

    /// The tokens of `range` outside any parentheses of its own.
    fn shallow(&self, range: Range<usize>) -> Vec<usize> {
        crate::core::cancel::text_read(range.len());
        let mut depth = 0usize;
        let mut out = Vec::new();
        for i in range {
            match self.toks[i] {
                Tok::Punct('(' | '[') => {
                    if depth == 0 {
                        out.push(i);
                    }
                    depth += 1;
                }
                Tok::Punct(')' | ']') => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        out.push(i);
                    }
                }
                _ if depth == 0 => out.push(i),
                _ => {}
            }
        }
        out
    }

    /// Whether `t` ends an operand, so that a name after it is no operand.
    fn ends_an_operand(&self, i: usize) -> bool {
        match &self.toks[i] {
            Tok::Punct(')') => !self.ends_an_operator(i),
            Tok::Other | Tok::Punct(']') | Tok::Word { quoted: true, .. } => true,
            t @ Tok::Word { .. } => !one_of(t, BEFORE_AN_OPERAND) && !is_kw(t, "IS"),
            Tok::Punct(_) => false,
        }
    }

    /// Whether the `)` at `i` is that of `a OPERATOR(pg_catalog.+) b`.
    fn ends_an_operator(&self, i: usize) -> bool {
        let mut depth = 0usize;
        for at in (0..=i).rev() {
            match self.toks[at] {
                Tok::Punct(')') => depth += 1,
                Tok::Punct('(') => {
                    depth -= 1;
                    if depth == 0 {
                        return at > 0 && self.kw(at - 1, "OPERATOR");
                    }
                }
                _ => {}
            }
        }
        false
    }

    fn read(sql: &'t str) -> Self {
        let (toks, spans) = tokens_spanned(sql);
        let mut text = Text { sql, toks, spans, blocks: Vec::new() };
        let opens = |t: Option<&Tok<'_>>| t.is_some_and(|t| one_of(t, &["SELECT", "WITH", "VALUES"]));
        let mut queries = vec![(None, 0..text.toks.len())];
        for i in 0..text.toks.len() {
            if text.punct(i, '(') && opens(text.toks.get(i + 1)) {
                queries.push((Some(i), i + 1..(past_parens(&text.toks, i).max(i + 2) - 1)));
            }
        }
        for (open, query) in queries {
            let shallow = text.shallow(query.clone());
            let mut starts = vec![query.start];
            starts.extend(shallow.iter().copied().filter(|i| one_of(&text.toks[*i], SET_OPERATIONS)));
            for (n, start) in starts.iter().enumerate() {
                let end = starts.get(n + 1).copied().unwrap_or(query.end);
                let within: Vec<usize> = shallow.iter().copied().filter(|i| (*start..end).contains(i)).collect();
                let find = |after: usize, wanted: &dyn Fn(usize) -> bool| within.iter().copied().find(|i| *i >= after && wanted(*i));
                let order = find(*start, &|i| text.kw(i, "ORDER"));
                let order_of_all = if starts.len() > 1 && n + 1 == starts.len() { order.unwrap_or(end) } else { usize::MAX };
                let (mut list, mut from) = (end..end, end..end);
                if let Some(select) = find(*start, &|i| text.kw(i, "SELECT")) {
                    let from_at = find(select, &|i| text.kw(i, "FROM") && !text.kw(i - 1, "DISTINCT"));
                    let after = find(from_at.unwrap_or(select), &|i| one_of(&text.toks[i], AFTER_FROM)).unwrap_or(end);
                    let mut first = select + 1;
                    if text.kw(first, "ALL") {
                        first += 1;
                    } else if text.kw(first, "DISTINCT") {
                        first += 1;
                        if text.kw(first, "ON") && text.punct(first + 1, '(') {
                            first = past_parens(&text.toks, first + 1);
                        }
                    }
                    let until = from_at.unwrap_or(after);
                    list = first.min(until)..until;
                    from = from_at.map_or(after..after, |f| (f + 1).min(after)..after);
                }
                let outputs = text.outputs(list.clone());
                text.blocks.push(Block { tokens: *start..end, open, list, from, order_of_all, items: Vec::new(), outputs });
            }
        }
        text
    }

    fn outputs(&self, list: Range<usize>) -> Vec<Output> {
        let mut out = Vec::new();
        let mut start = list.start;
        let mut ends: Vec<usize> = self.shallow(list.clone()).into_iter().filter(|i| self.punct(*i, ',')).collect();
        ends.push(list.end);
        for end in ends {
            if start < end {
                out.push(self.output(start..end));
            }
            start = end + 1;
        }
        out
    }

    fn output(&self, item: Range<usize>) -> Output {
        let (start, end) = (item.start, item.end);
        let last = end - 1;
        let mut out = Output { end, ..Output::default() };
        if self.punct(last, '*') && (end - start == 1 || self.punct(last - 1, '.')) {
            out.star = Some(last);
            return out;
        }
        if end - start >= 3 && self.kw(last - 1, "AS") {
            out.name = self.key(last);
            return out;
        }
        // The column it begins with, by its path.
        let mut at = start;
        let mut path = self.key(at).is_some();
        while path && at + 2 < end && self.punct(at + 1, '.') {
            path = self.key(at + 2).is_some();
            at += 2;
        }
        if path && at + 1 == end {
            (out.name, out.only) = (self.key(at), Some(at));
            return out;
        }
        let of_a_type = |i: usize| ["PRECISION", "VARYING", "ZONE"].iter().any(|w| self.kw(i, w));
        if end - start >= 2 && self.key(last).is_some() && self.ends_an_operand(last - 1) && !of_a_type(last) {
            out.name = self.key(last);
            out.alias_at = Some(last);
            return out;
        }
        // `a::text` is shown as `a`.
        let plain = |i: usize| matches!(self.toks[i], Tok::Word { .. } | Tok::Other | Tok::Punct('(' | ')' | '[' | ']' | ',' | ':'));
        if path && self.punct(at + 1, ':') && self.punct(at + 2, ':') && (at + 3..end).all(plain) {
            (out.name, out.only) = (self.key(at), Some(at));
        }
        out
    }

    /// The innermost `SELECT` token `i` is in.
    fn block_of(&self, i: usize) -> Option<usize> {
        // Asked for each token of the text.
        crate::core::cancel::text_read(self.blocks.len());
        self.blocks
            .iter()
            .enumerate()
            .filter(|(_, b)| b.tokens.contains(&i))
            .max_by_key(|(_, b)| b.open.map_or(0, |o| o + 1))
            .map(|(n, _)| n)
    }

    /// The `SELECT`s whose items a name at token `i` may be of, the
    /// innermost first.
    fn levels(&self, i: usize) -> Vec<usize> {
        let mut out = Vec::new();
        let Some(mut at) = self.block_of(i) else { return out };
        out.push(at);
        while let Some(open) = self.blocks[at].open {
            let Some(outer) = self.block_of(open) else { break };
            let b = &self.blocks[outer];
            // A subquery of the FROM list sees what stands beside it only
            // when it is LATERAL; a WITH item's never does.
            let beside = b.from.contains(&open) && self.stands_as_an_item(open, &b.from) && !self.kw(open.saturating_sub(1), "LATERAL");
            let above = open < b.list.start && !self.kw(open.saturating_sub(1), "ON");
            if !(beside || above) {
                out.push(outer);
            }
            at = outer;
        }
        out
    }

    /// Whether the subquery opened at `open` in the FROM list `from` is read
    /// as a relation is: not one in a join's condition.
    fn stands_as_an_item(&self, open: usize, from: &Range<usize>) -> bool {
        crate::core::cancel::text_read(open.saturating_sub(from.start));
        let mut open = open;
        loop {
            let Some(p) = open.checked_sub(1) else { return false };
            if one_of(&self.toks[p], &["FROM", "JOIN", "LATERAL"]) {
                return true;
            }
            if !(self.punct(p, ',') || self.punct(p, '(')) {
                return false;
            }
            // By the parentheses around it: a join's, or a function's.
            let mut depth = 0usize;
            let around = (from.start..=p).rev().find(|&i| match self.toks[i] {
                Tok::Punct(')') => {
                    depth += 1;
                    false
                }
                Tok::Punct('(') if depth == 0 => true,
                Tok::Punct('(') => {
                    depth -= 1;
                    false
                }
                _ => false,
            });
            match around {
                Some(i) => open = i,
                None => return true,
            }
        }
    }
}

/// `query` as it reads once the column is renamed; `None` when it does not
/// name it.
pub fn rename_in_query(query: &str, rename: &Rename<'_>) -> Result<Option<String>, Untold> {
    let (from, to) = (rename.from, rename.to);
    let ours = |name: &str| rename.tables.iter().any(|t| same(t, name));
    let references = relation_references(query);
    if !references.iter().any(|r| ours(&r.name)) {
        return Ok(None);
    }
    if same(from, to) {
        return Err(Untold);
    }
    let mut text = Text::read(query);
    let ctes = cte_items(&text.toks);
    // The tokens that write a relation's name or an alias of one.
    let mut skip = vec![false; text.toks.len()];
    let mut items: Vec<(usize, Item)> = Vec::new();
    for r in &references {
        let at = text.spans.binary_search_by_key(&r.span.start, |s| s.start).map_err(|_| Untold)?;
        let next = text.spans.partition_point(|s| s.start < r.span.end);
        let end = skip_alias(&text.toks, next);
        skip[at..end].fill(true);
        let of_with = ctes.iter().any(|c| same(&c.name, &r.name) && c.scopes.iter().any(|s| s.contains(&at)));
        let mut columns = if of_with { None } else { (rename.columns)(&r.name) };
        let is_ours = !of_with && ours(&r.name);
        if is_ours && columns.as_ref().is_none_or(|c| c.iter().filter(|c| same(c, from)).count() > 1) {
            return Err(Untold);
        }
        // `t AS x (c1, c2)`: its first columns go by these names.
        let first = next + usize::from(text.kw(next, "AS")) + 1;
        if first < end && text.punct(first, '(') {
            let named: Vec<String> = (first + 1..end).filter_map(|i| text.key(i)).collect();
            if let Some(columns) = &mut columns {
                for (column, name) in columns.iter_mut().zip(named) {
                    *column = name;
                }
            }
        }
        let block = text.block_of(at).ok_or(Untold)?;
        let mut item = Item { at, label: label_of(&text.toks, next, &r.name), columns, ours: false };
        item.ours = is_ours && item.has(from);
        // (A column list may give the old name to another column of it.)
        if item.ours && first < end && text.punct(first, '(') {
            return Err(Untold);
        }
        items.push((block, item));
    }
    for r in function_references(query) {
        let at = text.spans.binary_search_by_key(&r.span.start, |s| s.start).map_err(|_| Untold)?;
        let mut next = text.spans.partition_point(|s| s.start < r.span.end);
        if text.kw(next, "WITH") && text.kw(next + 1, "ORDINALITY") {
            skip[next..next + 2].fill(true);
            next += 2;
        }
        let end = skip_alias(&text.toks, next);
        skip[next..end].fill(true);
        let block = text.block_of(at).ok_or(Untold)?;
        items.push((block, Item { at, label: label_of(&text.toks, next, &r.name), columns: None, ours: false }));
    }
    for open in 0..text.toks.len() {
        if !text.punct(open, '(') || !text.toks.get(open + 1).is_some_and(|t| one_of(t, &["SELECT", "WITH", "VALUES"])) {
            continue;
        }
        let Some(block) = text.block_of(open) else { continue };
        let from = &text.blocks[block].from;
        if !from.contains(&open) || !text.stands_as_an_item(open, from) {
            continue;
        }
        let next = past_parens(&text.toks, open);
        let end = skip_alias(&text.toks, next);
        skip[next..end].fill(true);
        items.push((block, Item { at: open, label: label_of(&text.toks, next, ""), columns: None, ours: false }));
    }
    if !items.iter().any(|(_, item)| item.ours) {
        return Ok(None);
    }
    items.sort_by_key(|(_, item)| item.at);
    for (block, item) in items {
        text.blocks[block].items.push(item);
    }
    let mut merged = vec![false; text.blocks.len()];
    for i in 0..text.toks.len() {
        let Some(block) = text.block_of(i) else { continue };
        let b = &text.blocks[block];
        if !b.from.contains(&i) || !b.items.iter().any(|item| item.ours) {
            continue;
        }
        if text.kw(i, "NATURAL") {
            return Err(Untold);
        }
        if text.kw(i, "USING") && text.punct(i + 1, '(') {
            merged[block] = true;
            let names = i + 2..past_parens(&text.toks, i + 1);
            skip[names.clone()].fill(true);
            if names.filter_map(|n| text.key(n)).any(|n| same(&n, from) || same(&n, to)) {
                return Err(Untold);
            }
        }
    }
    let mut edits: Vec<(Range<usize>, String)> = Vec::new();
    for (block, merged) in text.blocks.iter().zip(&merged) {
        if !block.items.iter().any(|item| item.ours) {
            continue;
        }
        for star in block.outputs.iter().filter_map(|o| o.star) {
            stars(&text, block, star, *merged, rename, &mut edits)?;
        }
    }
    for i in 0..text.toks.len() {
        if !skip[i] {
            name(&text, i, rename, &mut edits)?;
        }
    }
    if edits.is_empty() {
        return Ok(None);
    }
    // From the end; what follows a name before the name.
    edits.sort_by_key(|(span, _)| std::cmp::Reverse((span.start, span.end)));
    let mut out = query.to_string();
    for (span, written) in edits {
        out.replace_range(span, &written);
    }
    Ok(Some(out))
}

/// The columns a `*` stands for written out, those of the renamed column's
/// relation at least: the others' stay a `*` of their own.
fn stars(
    text: &Text<'_>,
    block: &Block,
    star: usize,
    merged: bool,
    rename: &Rename<'_>,
    edits: &mut Vec<(Range<usize>, String)>,
) -> Result<(), Untold> {
    let written = |item: &Item, qualified: bool| -> Result<String, Untold> {
        let before = if qualified { format!("{}.", quote_ident(&item.label)) } else { String::new() };
        if !item.ours {
            return if item.label.is_empty() { Err(Untold) } else { Ok(format!("{before}*")) };
        }
        let columns: Vec<String> = item
            .columns
            .iter()
            .flatten()
            .map(|c| match same(c, rename.from) {
                true => format!("{before}{} AS {}", quote_ident(rename.to), quote_ident(c)),
                false => format!("{before}{}", quote_ident(c)),
            })
            .collect();
        Ok(columns.join(", "))
    };
    if star > 0 && text.punct(star - 1, '.') {
        let label = star.checked_sub(2).and_then(|p| text.key(p)).ok_or(Untold)?;
        let item = block.items.iter().find(|item| same(&item.label, &label)).ok_or(Untold)?;
        if item.ours {
            let mut first = star - 2;
            while first >= 2 && text.punct(first - 1, '.') {
                first -= 2;
            }
            edits.push((text.spans[first].start..text.spans[star].end, written(item, true)?));
        }
        return Ok(());
    }
    // (`USING` shows a column of two relations once.)
    if merged {
        return Err(Untold);
    }
    let several = block.items.len() > 1;
    let all = block.items.iter().map(|item| written(item, several)).collect::<Result<Vec<_>, _>>()?;
    edits.push((text.spans[star].clone(), all.join(", ")));
    Ok(())
}

/// Token `i`, when it is a column's name that the rename concerns.
fn name(text: &Text<'_>, i: usize, rename: &Rename<'_>, edits: &mut Vec<(Range<usize>, String)>) -> Result<(), Untold> {
    let Tok::Word { quoted, .. } = &text.toks[i] else { return Ok(()) };
    let Some(key) = text.key(i) else { return Ok(()) };
    let (is_from, is_to) = (same(&key, rename.from), same(&key, rename.to));
    if !(is_from || is_to) || !quoted && one_of(&text.toks[i], NEVER_A_NAME) {
        return Ok(());
    }
    let before = |n: usize| i.checked_sub(n);
    let before_is = |n: usize, word: &str| before(n).is_some_and(|p| text.kw(p, word));
    let before_punct = |n: usize, c: char| before(n).is_some_and(|p| text.punct(p, c));
    // A function, a qualifier, a type, an alias, a literal's type, the field
    // of an EXTRACT, a window's name, an argument's.
    let of_a_literal = text.spans.get(i + 1).is_some_and(|s| text.sql[s.start..].starts_with('\''));
    let of_an_argument = text.punct(i + 1, '=') && text.punct(i + 2, '>') && text.spans[i + 1].end == text.spans[i + 2].start;
    if text.punct(i + 1, '(')
        || text.punct(i + 1, '.')
        || before_punct(1, ':') && before_punct(2, ':')
        || before_is(1, "AS")
        || of_a_literal
        || of_an_argument
        || before_punct(1, '(') && (before_is(2, "EXTRACT") && text.kw(i + 1, "FROM") || before_is(2, "OVER"))
        || ["OVER", "WINDOW", "COLLATE"].iter().any(|w| before_is(1, w))
        || text.kw(i + 1, "AS") && text.punct(i + 2, '(')
        || !quoted && text.kw(i, "TIME") && text.kw(i + 1, "ZONE")
    {
        return Ok(());
    }
    let levels = text.levels(i);
    let blocks: Vec<&Block> = levels.iter().map(|b| &text.blocks[*b]).collect();
    let Some(block) = blocks.first() else { return Ok(()) };
    // The old name stays what the select list shows.
    let shown = |edits: &mut Vec<(Range<usize>, String)>| {
        if let Some(o) = block.outputs.iter().find(|o| o.only == Some(i)) {
            let end = text.spans[o.end - 1].end;
            edits.push((end..end, format!(" AS {}", quote_ident(o.name.as_deref().unwrap_or(rename.from)))));
        }
    };
    if before_punct(1, '.') {
        if !is_from {
            return Ok(());
        }
        // (`(row).column` may be any row's.)
        let label = before(2).and_then(|p| text.key(p)).ok_or(Untold)?;
        let item = blocks.iter().find_map(|b| b.items.iter().find(|item| same(&item.label, &label))).ok_or(Untold)?;
        if item.ours {
            shown(edits);
            edits.push((text.spans[i].clone(), quote_ident(rename.to)));
        }
        return Ok(());
    }
    if i >= block.order_of_all || block.outputs.iter().any(|o| o.alias_at == Some(i)) || sorts_by_an_output(text, block, i, &key) {
        return Ok(());
    }
    if let Some(p) = before(1)
        && text.ends_an_operand(p)
    {
        // No operand stands here. After a word this does not know, it may.
        let unknown = matches!(text.toks[p], Tok::Word { quoted: false, .. });
        return if is_from && unknown { Err(Untold) } else { Ok(()) };
    }
    // Under the name `item` has for it, unless a nearer relation has that.
    let qualified = |level: usize, item: &Item, column: &str| -> Result<String, Untold> {
        let hidden = blocks[..level].iter().any(|b| b.items.iter().any(|other| same(&other.label, &item.label)));
        if item.label.is_empty() || hidden { Err(Untold) } else { Ok(format!("{}.{}", quote_ident(&item.label), quote_ident(column))) }
    };
    let unknown = |b: &Block| b.items.iter().any(|item| item.columns.is_none());
    if is_from {
        for (level, b) in blocks.iter().enumerate() {
            let Some(item) = b.items.iter().find(|item| item.has(rename.from)) else {
                if unknown(b) {
                    // It may be this one's, or a farther one's.
                    let farther = blocks[level + 1..].iter().any(|b| b.items.iter().any(|item| item.ours));
                    return if farther { Err(Untold) } else { Ok(()) };
                }
                continue;
            };
            if !item.ours {
                return Ok(());
            }
            // Bare, the new name may be another's.
            let taken = blocks[..=level]
                .iter()
                .flat_map(|b| &b.items)
                .any(|other| !std::ptr::eq(other, item) && (other.columns.is_none() || other.has(rename.to)))
                || block.outputs.iter().any(|o| o.name.as_deref().is_some_and(|n| same(n, rename.to)));
            let written = if taken { qualified(level, item, rename.to)? } else { quote_ident(rename.to) };
            shown(edits);
            edits.push((text.spans[i].clone(), written));
            return Ok(());
        }
        return Ok(());
    }
    // The new name, already in the text: what it stands for must not become
    // the renamed column.
    let Some(ours) = blocks.iter().position(|b| b.items.iter().any(|item| item.ours)) else { return Ok(()) };
    for (level, b) in blocks.iter().enumerate() {
        if let Some(item) = b.items.iter().find(|item| item.has(rename.to)) {
            if level >= ours {
                edits.push((text.spans[i].clone(), qualified(level, item, &key)?));
            }
            return Ok(());
        }
        if unknown(b) {
            // The one subquery that can have it.
            let mut others = b.items.iter().filter(|item| item.columns.is_none());
            let (Some(item), None) = (others.next(), others.next()) else { return Err(Untold) };
            if level != ours || blocks.len() > level + 1 {
                return Err(Untold);
            }
            edits.push((text.spans[i].clone(), qualified(level, item, &key)?));
            return Ok(());
        }
    }
    Err(Untold)
}

/// Whether token `i` is a whole item of `block`'s `ORDER BY` and the name of
/// something its select list shows, which it then stands for.
fn sorts_by_an_output(text: &Text<'_>, block: &Block, i: usize, key: &str) -> bool {
    let shows = |o: &Output| match o.star {
        Some(_) => block.items.iter().any(|item| item.has(key)),
        None => o.name.as_deref().is_some_and(|n| same(n, key)),
    };
    if !block.outputs.iter().any(shows) {
        return false;
    }
    let shallow = text.shallow(block.tokens.clone());
    let Some(order) = shallow.iter().copied().find(|n| text.kw(*n, "ORDER")) else { return false };
    let ends = |n: usize| {
        n >= block.tokens.end
            || text.punct(n, ',')
            || ["ASC", "DESC", "NULLS", "LIMIT", "OFFSET", "FETCH", "FOR"].iter().any(|w| text.kw(n, w))
    };
    i > order && shallow.contains(&i) && (text.punct(i - 1, ',') || text.kw(i - 1, "BY")) && ends(i + 1)
}

/// Whether token `i` is a whole item of `block`'s `GROUP BY` and a name its
/// select list gives, which it stands for where no column has it.
fn groups_by_an_output(text: &Text<'_>, block: &Block, i: usize, key: &str) -> bool {
    if !block.outputs.iter().any(|o| o.name.as_deref().is_some_and(|n| same(n, key))) {
        return false;
    }
    let shallow = text.shallow(block.tokens.clone());
    let Some(group) = shallow.iter().copied().find(|n| text.kw(*n, "GROUP")) else { return false };
    let ends = |n: usize| {
        n >= block.tokens.end
            || text.punct(n, ',')
            || ["HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"].iter().any(|w| text.kw(n, w))
    };
    i > group && shallow.contains(&i) && (text.punct(i - 1, ',') || text.kw(i - 1, "BY")) && ends(i + 1)
}

/// The tokens of a query that stand for what its select lists show, and for
/// nothing it reads.
pub(super) struct Labels {
    /// An alias, or a name an `ORDER BY` sorts by: whatever columns there are.
    pub shown: Vec<bool>,
    /// A name a `GROUP BY` groups by: where no column has it.
    pub grouped: Vec<bool>,
}

pub(super) fn labels(query: &str) -> Labels {
    let text = Text::read(query);
    let mut out = Labels { shown: vec![false; text.toks.len()], grouped: vec![false; text.toks.len()] };
    for i in 0..text.toks.len() {
        let Some(key) = text.key(i) else { continue };
        let Some(block) = text.block_of(i).map(|b| &text.blocks[b]) else { continue };
        out.shown[i] = i >= block.order_of_all
            || block.outputs.iter().any(|o| o.alias_at == Some(i) || i > 0 && i + 1 == o.end && text.kw(i - 1, "AS"))
            || sorts_by_an_output(&text, block, i, &key);
        out.grouped[i] = groups_by_an_output(&text, block, i, &key);
    }
    out
}

/// [`rename_in_query`] of `expression`, a condition over the rows of `table`
/// read as `label`.
pub fn rename_in_expression(expression: &str, table: &str, label: &str, rename: &Rename<'_>) -> Result<Option<String>, Untold> {
    let before = format!("SELECT 1 FROM {} AS {} WHERE (", quote_ident(table), quote_ident(label));
    let Some(renamed) = rename_in_query(&format!("{before}{expression})"), rename)? else { return Ok(None) };
    let inner = renamed.strip_prefix(&before).and_then(|rest| rest.strip_suffix(')')).ok_or(Untold)?;
    Ok(Some(inner.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns(relation: &str) -> Option<Vec<String>> {
        let names: &[&str] = match relation {
            "t" => &["id", "a", "c"],
            "u" => &["id", "b", "z"],
            "w" => &["id", "a"],
            _ => return None,
        };
        Some(names.iter().map(|n| n.to_string()).collect())
    }

    fn renamed(query: &str) -> Result<Option<String>, Untold> {
        rename_in_query(query, &Rename { tables: &["t"], from: "a", to: "b", columns: &columns })
    }

    #[test]
    fn a_renamed_column_is_read_under_its_new_name_and_shown_under_the_old() {
        for (query, wanted) in [
            ("SELECT a FROM t", "SELECT \"b\" AS \"a\" FROM t"),
            ("SELECT x.A, id FROM public.t AS x WHERE x.a > 1", "SELECT x.\"b\" AS \"a\", id FROM public.t AS x WHERE x.\"b\" > 1"),
            ("SELECT id, sum(a) total FROM t GROUP BY id HAVING sum(a) > 1", "SELECT id, sum(\"b\") total FROM t GROUP BY id HAVING sum(\"b\") > 1"),
            ("SELECT a::numeric(10,2), a AS n FROM t", "SELECT \"b\"::numeric(10,2) AS \"a\", \"b\" AS n FROM t"),
            ("SELECT a::text shown FROM t", "SELECT \"b\"::text shown FROM t"),
            ("SELECT c OPERATOR(pg_catalog.+) a FROM t", "SELECT c OPERATOR(pg_catalog.+) \"b\" FROM t"),
            // What is sorted by is what is shown under the name.
            ("SELECT a FROM t ORDER BY a DESC LIMIT 3", "SELECT \"b\" AS \"a\" FROM t ORDER BY a DESC LIMIT 3"),
            ("SELECT id FROM t ORDER BY a, a + 1", "SELECT id FROM t ORDER BY \"b\", \"b\" + 1"),
            ("SELECT a FROM t UNION ALL SELECT z FROM u ORDER BY a", "SELECT \"b\" AS \"a\" FROM t UNION ALL SELECT z FROM u ORDER BY a"),
            ("SELECT * FROM t", "SELECT \"id\", \"b\" AS \"a\", \"c\" FROM t"),
            (
                "SELECT * FROM t JOIN u ON t.id = u.id",
                "SELECT \"t\".\"id\", \"t\".\"b\" AS \"a\", \"t\".\"c\", \"u\".* FROM t JOIN u ON t.id = u.id",
            ),
            ("SELECT x.*, 1 AS n FROM t x", "SELECT \"x\".\"id\", \"x\".\"b\" AS \"a\", \"x\".\"c\", 1 AS n FROM t x"),
            // The new name is another relation's too.
            ("SELECT a, b FROM t JOIN u ON true", "SELECT \"t\".\"b\" AS \"a\", \"u\".\"b\" FROM t JOIN u ON true"),
            (
                "SELECT z FROM u WHERE EXISTS (SELECT 1 FROM t WHERE a = b)",
                "SELECT z FROM u WHERE EXISTS (SELECT 1 FROM t WHERE \"b\" = \"u\".\"b\")",
            ),
            // One of the inner query's own name stays its.
            ("SELECT id FROM t WHERE EXISTS (SELECT a FROM w WHERE w.id = t.a)", "SELECT id FROM t WHERE EXISTS (SELECT a FROM w WHERE w.id = t.\"b\")"),
            ("SELECT q.a FROM (SELECT a FROM t) q", "SELECT q.a FROM (SELECT \"b\" AS \"a\" FROM t) q"),
            ("SELECT a FROM (SELECT * FROM t) AS q", "SELECT a FROM (SELECT \"id\", \"b\" AS \"a\", \"c\" FROM t) AS q"),
            ("WITH q AS (SELECT a FROM t) SELECT a FROM q", "WITH q AS (SELECT \"b\" AS \"a\" FROM t) SELECT a FROM q"),
            (
                "SELECT CASE WHEN a > 1 THEN 'a' ELSE c END AS k, count(*) FROM t GROUP BY 1",
                "SELECT CASE WHEN \"b\" > 1 THEN 'a' ELSE c END AS k, count(*) FROM t GROUP BY 1",
            ),
            ("SELECT id, c AS b FROM t WHERE a > 1", "SELECT id, c AS b FROM t WHERE \"t\".\"b\" > 1"),
        ] {
            assert_eq!(renamed(query), Ok(Some(wanted.to_string())), "{query}");
        }
    }

    #[test]
    fn a_query_that_does_not_name_it_stays() {
        for query in [
            "SELECT id, c FROM t",
            "SELECT a FROM w",
            "SELECT c AS a FROM t",
            "SELECT c a FROM t",
            "SELECT count(*), 'a', c::a FROM t",
            "SELECT a(c) FROM t",
            "SELECT w.a FROM w JOIN t ON t.id = w.id",
            "SELECT t FROM t",
            "SELECT n FROM t AS x (i, n) WHERE i = 1",
        ] {
            assert_eq!(renamed(query), Ok(None), "{query}");
        }
    }

    #[test]
    fn a_name_the_text_does_not_place_is_not_written() {
        for query in [
            "SELECT id FROM t NATURAL JOIN u",
            "SELECT id FROM t JOIN w USING (id, a)",
            "SELECT * FROM t JOIN u USING (id)",
            "SELECT c AS b, count(*) FROM t WHERE a > 1 GROUP BY b",
            "SELECT (t).a FROM t",
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM (SELECT z FROM u) q WHERE a = z)",
        ] {
            assert_eq!(renamed(query), Err(Untold), "{query}");
        }
    }

    #[test]
    fn a_condition_is_written_alone() {
        let rename = Rename { tables: &["t"], from: "a", to: "b", columns: &columns };
        assert_eq!(rename_in_expression("a = 'x' AND NOT c", "t", "t", &rename), Ok(Some("\"b\" = 'x' AND NOT c".to_string())));
        assert_eq!(rename_in_expression("sum(m.a)", "t", "m", &rename), Ok(Some("sum(m.\"b\")".to_string())));
        assert_eq!(rename_in_expression("c > now()", "t", "t", &rename), Ok(None));
    }
}

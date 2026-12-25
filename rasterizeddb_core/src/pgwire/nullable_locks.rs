//! Which relations of a `FROM` may still have no row once PostgreSQL has read
//! the outer joins it can as inner ones: those a locking clause is refused
//! over. A condition that is not true of a row of NULLs does that, and
//! PostgreSQL tells one by a rule of its own (`find_nonnullable_rels`,
//! `reduce_outer_joins`), which this follows, no more and no less: what it
//! refuses is refused, and what it locks is locked.

use crate::core::rql::lock_set::{self, Tok, is_kw};
use std::collections::BTreeSet;
use std::ops::Range;

type Set = BTreeSet<usize>;

/// A relation of the `FROM`.
pub(super) struct Rel {
    /// The name its columns go by.
    pub(super) label: String,
    /// The token it begins at: a name's first, or a derived table's `(`.
    pub(super) at: usize,
    /// Its columns' names, where they are known.
    pub(super) columns: Option<Vec<String>>,
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Inner,
    Left,
    Right,
    Full,
}

enum Tree {
    Rel(usize),
    Join { kind: Kind, left: Box<Tree>, right: Box<Tree>, on: Range<usize>, using: Vec<String> },
}

/// Where a condition stands.
#[derive(Clone, Copy, PartialEq)]
enum Place {
    /// A condition by itself, or one of an `AND`: a subquery's is a join's.
    Whole,
    /// Under an `OR`.
    Arm,
    /// An operand: what matters is that it is NULL, not that it is not true.
    Below,
}

/// The column a bare name is.
enum Owner {
    Of(usize),
    /// Of the one relation whose columns are not known.
    Perhaps(usize),
    /// No relation's, or a `FULL JOIN`'s own.
    No,
}

/// Calls that are not NULL for a NULL.
const NOT_STRICT: &[&str] = &[
    "coalesce", "nullif", "greatest", "least", "concat", "concat_ws", "format", "num_nulls", "num_nonnulls", "array_append",
    "array_prepend", "array_cat", "array_position", "array_positions", "array_remove", "array_replace", "array_fill",
    "json_build_object", "json_build_array", "jsonb_build_object", "jsonb_build_array", "json_object", "json_array", "jsonb_set_lax",
    "string_to_array", "string_to_table", "quote_nullable", "pg_typeof", "format_type", "set_config", "int4range", "int8range",
    "numrange", "daterange", "tsrange", "tstzrange", "row", "overlaps", "xmlelement", "xmlforest", "xmlconcat", "exists", "grouping",
];

/// Words of an expression that are no column's name.
const WORDS: &[&str] = &[
    "AND", "OR", "NOT", "IS", "NULL", "TRUE", "FALSE", "UNKNOWN", "IN", "LIKE", "ILIKE", "SIMILAR", "TO", "ESCAPE", "BETWEEN", "SYMMETRIC",
    "ANY", "ALL", "SOME", "AT", "TIME", "ZONE", "LOCAL", "FROM", "FOR", "BOTH", "LEADING", "TRAILING", "WITH", "WITHOUT", "VARYING",
    "PRECISION", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT_USER", "SESSION_USER", "LOCALTIMESTAMP",
];

struct Query<'a> {
    toks: &'a [Tok<'a>],
    rels: &'a [Rel],
    roots: Vec<Tree>,
    /// Whether a function of this name is the database's own to define: one
    /// is not strict unless it is declared so.
    made: &'a dyn Fn(&str) -> bool,
}

/// Which of `rels`, in the order the `FROM` list `toks[from]` writes them, an
/// outer join may leave without a row under the condition `toks[condition]`.
/// `None` for a list that is not read here.
pub(super) fn without_rows(
    toks: &[Tok<'_>],
    rels: &[Rel],
    from: Range<usize>,
    condition: Range<usize>,
    made: &dyn Fn(&str) -> bool,
) -> Option<BTreeSet<usize>> {
    let mut query = Query { toks, rels, roots: Vec::new(), made };
    let mut at = from.start;
    loop {
        let (tree, next) = query.joined(at, from.end)?;
        query.roots.push(tree);
        if next == from.end {
            break;
        }
        if toks[next] != Tok::Punct(',') {
            return None;
        }
        at = next + 1;
    }
    let of_where = query.strict(condition, Place::Whole, false, &[]);
    let mut out = Set::new();
    query.roots.iter().for_each(|root| query.reduce(root, &of_where, &mut out));
    Some(out)
}

impl Query<'_> {
    fn is(&self, i: usize, end: usize, kw: &str) -> bool {
        i < end && is_kw(&self.toks[i], kw)
    }

    fn punct(&self, i: usize, end: usize, c: char) -> bool {
        i < end && self.toks[i] == Tok::Punct(c)
    }

    /// The join at `toks[i]`: its kind, whether it is `NATURAL` or a `CROSS`
    /// one, which have no condition after them, and the token past `JOIN`.
    fn join_at(&self, mut i: usize, end: usize) -> Option<(Kind, bool, bool, usize)> {
        let natural = self.is(i, end, "NATURAL");
        i += usize::from(natural);
        let sides = [("INNER", Kind::Inner), ("CROSS", Kind::Inner), ("LEFT", Kind::Left), ("RIGHT", Kind::Right), ("FULL", Kind::Full)];
        let side = sides.iter().find(|(word, _)| self.is(i, end, word));
        let cross = side.is_some_and(|(word, _)| *word == "CROSS");
        i += usize::from(side.is_some());
        i += usize::from(self.is(i, end, "OUTER"));
        self.is(i, end, "JOIN").then(|| (side.map_or(Kind::Inner, |(_, kind)| *kind), natural, cross, i + 1))
    }

    /// The joins from `toks[at]` on, and the token past them.
    fn joined(&self, at: usize, end: usize) -> Option<(Tree, usize)> {
        crate::core::stack_limit::must();
        let (mut left, mut at) = self.one(at, end)?;
        while let Some((kind, natural, cross, past)) = self.join_at(at, end) {
            // (`a JOIN b JOIN c ON … ON …`: what has no condition yet is the
            // right side of the one before it.)
            let (right, next) = if natural || cross { self.one(past, end)? } else { self.joined_until_on(past, end)? };
            at = next;
            let (mut on, mut using) = (at..at, Vec::new());
            if natural {
                let ours = self.columns(&left);
                using = self.columns(&right).into_iter().filter(|c| ours.contains(c)).collect();
            } else if self.is(at, end, "ON") {
                let past = self.condition_end(at + 1, end);
                on = at + 1..past;
                at = past;
            } else if self.is(at, end, "USING") && self.punct(at + 1, end, '(') {
                let past = lock_set::past_parens(self.toks, at + 1);
                using = self.toks[at + 2..past - 1]
                    .iter()
                    .filter_map(|t| match t {
                        Tok::Word { text, quoted } => Some(lock_set::column_key(text, *quoted)),
                        _ => None,
                    })
                    .collect();
                // (`USING (id) AS j`.)
                at = lock_set::skip_alias(self.toks, past).min(end);
            }
            left = Tree::Join { kind, left: Box::new(left), right: Box::new(right), on, using };
        }
        Some((left, at))
    }

    fn joined_until_on(&self, at: usize, end: usize) -> Option<(Tree, usize)> {
        let (one, next) = self.one(at, end)?;
        // One more join before the condition: it is that one's.
        if self.join_at(next, end).is_none() {
            return Some((one, next));
        }
        // (Its own condition is read there, and this one's is left.)
        let (kind, natural, cross, past) = self.join_at(next, end)?;
        if natural || cross {
            return None;
        }
        let (right, after) = self.joined_until_on(past, end)?;
        if !self.is(after, end, "ON") {
            return None;
        }
        let past = self.condition_end(after + 1, end);
        let tree = Tree::Join { kind, left: Box::new(one), right: Box::new(right), on: after + 1..past, using: Vec::new() };
        // (Two of them in a row are rare enough not to be read.)
        self.join_at(past, end).is_none().then_some((tree, past))
    }

    /// One relation, or joins in parentheses.
    fn one(&self, mut at: usize, end: usize) -> Option<(Tree, usize)> {
        while self.is(at, end, "ONLY") || self.is(at, end, "LATERAL") {
            at += 1;
        }
        if at >= end {
            return None;
        }
        if let Some(n) = self.rels.iter().position(|rel| rel.at == at) {
            let next = match self.toks[at] {
                Tok::Punct('(') => lock_set::past_parens(self.toks, at),
                _ => lock_set::relation_span_at(self.toks, at)?.2,
            };
            let next = if self.punct(next, end, '(') { lock_set::past_parens(self.toks, next) } else { next };
            let next = if self.is(next, end, "WITH") && self.is(next + 1, end, "ORDINALITY") { next + 2 } else { next };
            let mut next = lock_set::skip_alias(self.toks, next).min(end);
            if self.is(next, end, "TABLESAMPLE") {
                next = (next..end).find(|i| self.punct(*i, end, '(')).map(|open| lock_set::past_parens(self.toks, open))?;
            }
            return Some((Tree::Rel(n), next.min(end)));
        }
        if self.toks[at] != Tok::Punct('(') {
            return None;
        }
        let past = lock_set::past_parens(self.toks, at).min(end);
        let (tree, next) = self.joined(at + 1, past - 1)?;
        (next == past - 1).then_some((tree, past))
    }

    /// Where the condition from `toks[at]` ends: at the next join or item.
    fn condition_end(&self, at: usize, end: usize) -> usize {
        self.outside(at..end)
            .into_iter()
            .find(|i| {
                self.punct(*i, end, ',')
                    || self.is(*i, end, "ON")
                    || self.is(*i, end, "USING")
                    || self.join_at(*i, end).is_some()
            })
            .unwrap_or(end)
    }

    /// The tokens of `range` that stand in no parentheses, brackets or `CASE`.
    fn outside(&self, range: Range<usize>) -> Vec<usize> {
        let mut depth = 0usize;
        let mut out = Vec::new();
        for i in range {
            let t = &self.toks[i];
            let opens = matches!(t, Tok::Punct('(' | '[')) || is_kw(t, "CASE");
            let closes = matches!(t, Tok::Punct(')' | ']')) || depth > 0 && is_kw(t, "END");
            if closes {
                depth = depth.saturating_sub(1);
                continue;
            }
            if depth == 0 {
                out.push(i);
            }
            depth += usize::from(opens);
        }
        out
    }

    fn columns(&self, tree: &Tree) -> Vec<String> {
        match tree {
            Tree::Rel(n) => self.rels[*n].columns.clone().unwrap_or_default(),
            Tree::Join { left, right, .. } => {
                let mut all = self.columns(left);
                all.extend(self.columns(right));
                all
            }
        }
    }

    fn members(tree: &Tree) -> Set {
        match tree {
            Tree::Rel(n) => Set::from([*n]),
            Tree::Join { left, right, .. } => &Self::members(left) | &Self::members(right),
        }
    }

    fn owner(&self, tree: &Tree, name: &str) -> Owner {
        match tree {
            Tree::Rel(n) => match &self.rels[*n].columns {
                Some(columns) if columns.iter().any(|c| c == name) => Owner::Of(*n),
                Some(_) => Owner::No,
                None => Owner::Perhaps(*n),
            },
            Tree::Join { kind, left, right, using, .. } if using.iter().any(|c| c == name) => match kind {
                Kind::Full => Owner::No,
                Kind::Right => self.owner(right, name),
                _ => self.owner(left, name),
            },
            Tree::Join { left, right, .. } => Self::either(self.owner(left, name), self.owner(right, name)),
        }
    }

    fn either(a: Owner, b: Owner) -> Owner {
        match (a, b) {
            (Owner::Of(n), _) | (_, Owner::Of(n)) => Owner::Of(n),
            (Owner::Perhaps(n), Owner::No) | (Owner::No, Owner::Perhaps(n)) => Owner::Perhaps(n),
            _ => Owner::No,
        }
    }

    /// The relations of `tree` that may have no row, where the conditions over
    /// it are not true of a NULL row of `upper`: `reduce_outer_joins_pass2`.
    fn reduce(&self, tree: &Tree, upper: &Set, out: &mut Set) {
        let Tree::Join { kind, left, right, on, using } = tree else { return };
        let (of_left, of_right) = (Self::members(left), Self::members(right));
        let (left_has, right_has) = (!upper.is_disjoint(&of_left), !upper.is_disjoint(&of_right));
        let kind = match kind {
            Kind::Left if right_has => Kind::Inner,
            Kind::Right if left_has => Kind::Inner,
            Kind::Full if left_has && right_has => Kind::Inner,
            Kind::Full if left_has => Kind::Left,
            Kind::Full if right_has => Kind::Right,
            kind => *kind,
        };
        let mut local = self.strict(on.clone(), Place::Whole, false, &[]);
        for name in using {
            for side in [left, right] {
                if let Owner::Of(n) | Owner::Perhaps(n) = self.owner(side, name) {
                    local.insert(n);
                }
            }
        }
        let none = Set::new();
        let both = &local | upper;
        let (to_left, to_right) = match kind {
            Kind::Inner => (&both, &both),
            Kind::Left => (upper, &local),
            Kind::Right => (&local, upper),
            Kind::Full => (&none, &none),
        };
        if matches!(kind, Kind::Left | Kind::Full) {
            out.extend(of_right);
        }
        if matches!(kind, Kind::Right | Kind::Full) {
            out.extend(of_left);
        }
        self.reduce(left, to_left, out);
        self.reduce(right, to_right, out);
    }

    /// The range without the parentheses around all of it.
    fn bare(&self, mut r: Range<usize>) -> Range<usize> {
        while r.len() > 2 && self.toks[r.start] == Tok::Punct('(') && lock_set::past_parens(self.toks, r.start) == r.end {
            r = r.start + 1..r.end - 1;
        }
        r
    }

    fn is_query(&self, r: &Range<usize>) -> bool {
        ["SELECT", "WITH", "VALUES", "TABLE"].iter().any(|w| self.is(r.start, r.end, w))
    }

    /// `r` at each of the tokens `at` that is not in parentheses.
    fn split(r: &Range<usize>, at: &[usize]) -> Vec<Range<usize>> {
        let mut parts = Vec::with_capacity(at.len() + 1);
        let mut start = r.start;
        for i in at {
            parts.push(start..*i);
            start = i + 1;
        }
        parts.push(start..r.end);
        parts
    }

    fn commas(&self, r: &Range<usize>) -> Vec<Range<usize>> {
        let commas: Vec<usize> = self.outside(r.clone()).into_iter().filter(|i| self.punct(*i, r.end, ',')).collect();
        Self::split(r, &commas)
    }

    /// The values of the row `(a, b)` that is all of `r`.
    fn row(&self, r: &Range<usize>) -> Option<Vec<Range<usize>>> {
        let start = if self.is(r.start, r.end, "ROW") { r.start + 1 } else { r.start };
        if !self.punct(start, r.end, '(') || lock_set::past_parens(self.toks, start) != r.end || self.is_query(&(start + 1..r.end)) {
            return None;
        }
        let values = self.commas(&(start + 1..r.end - 1));
        (values.len() > 1).then_some(values)
    }

    fn joined_sets(sets: Vec<Set>, all: bool) -> Set {
        let mut sets = sets.into_iter();
        let first = sets.next().unwrap_or_default();
        sets.fold(first, |a, b| if all { &a & &b } else { &a | &b })
    }

    fn value(&self, r: Range<usize>, hidden: &[String]) -> Set {
        self.strict(r, Place::Below, false, hidden)
    }

    /// The relations whose row of NULLs leaves the condition `toks[r]`, or its
    /// opposite if `not`, other than true, or NULL where it stands
    /// `Place::Below`. `hidden` are the labels a subquery around it has too,
    /// whose bare names are not looked at.
    fn strict(&self, r: Range<usize>, place: Place, not: bool, hidden: &[String]) -> Set {
        crate::core::stack_limit::must();
        // (A row is not NULL, whatever is in it.)
        if self.row(&r).is_some() {
            return Set::new();
        }
        let r = self.bare(r);
        if r.is_empty() || self.is_query(&r) {
            return Set::new();
        }
        let top = place != Place::Below;
        let at = self.outside(r.clone());
        let word = |w: &str| at.iter().copied().find(|i| self.is(*i, r.end, w));
        let literal = |r: &Range<usize>, w: &str| {
            let r = self.bare(r.clone());
            r.len() == 1 && self.is(r.start, r.end, w)
        };

        let ors: Vec<usize> = at.iter().copied().filter(|i| self.is(*i, r.end, "OR")).collect();
        // (That of a `BETWEEN` is not one.)
        let mut between = false;
        let mut ands = Vec::new();
        for i in &at {
            if self.is(*i, r.end, "BETWEEN") {
                between = true;
            } else if self.is(*i, r.end, "AND") && !std::mem::take(&mut between) {
                ands.push(*i);
            }
        }
        if !ors.is_empty() || !ands.is_empty() {
            let is_or = !ors.is_empty();
            // `NOT (a OR b)` is `NOT a AND NOT b`.
            let any = is_or != not;
            let parts = Self::split(&r, if is_or { &ors } else { &ands });
            let of = |w: &str| if not { if w == "TRUE" { "FALSE" } else { "TRUE" } } else { w }.to_string();
            if parts.iter().any(|part| literal(part, &of(if any { "TRUE" } else { "FALSE" }))) {
                return Set::new();
            }
            let inner = if any && place == Place::Whole { Place::Arm } else { place };
            let sets = parts
                .into_iter()
                .filter(|part| !literal(part, &of(if any { "FALSE" } else { "TRUE" })))
                .map(|part| self.strict(part, inner, not, hidden))
                .collect();
            return Self::joined_sets(sets, any || !top);
        }
        if self.is(r.start, r.end, "NOT") {
            return self.strict(r.start + 1..r.end, place, !not, hidden);
        }
        if self.is(r.start, r.end, "EXISTS") {
            return if place == Place::Whole && !not { self.of_exists(r.start + 1..r.end, hidden) } else { Set::new() };
        }

        // `x IS …`, and what it is short for.
        let is_at = at.iter().rev().copied().find(|i| ["IS", "ISNULL", "NOTNULL"].iter().any(|w| self.is(*i, r.end, w)));
        if let Some(i) = is_at {
            let operand = r.start..i;
            let negated = self.is(i, r.end, "NOTNULL") || self.is(i, r.end, "IS") && self.is(i + 1, r.end, "NOT");
            let what = if self.is(i, r.end, "IS") { i + 1 + usize::from(negated) } else { i };
            let last = what + 1 == r.end;
            let holds = negated != not;
            if !top || !last {
                return Set::new();
            }
            if self.is(what, r.end, "NULL") || !self.is(i, r.end, "IS") {
                if !holds {
                    return Set::new();
                }
                let operand = if self.row(&operand).is_some() { operand } else { self.bare(operand) };
                if let Some(values) = self.row(&operand) {
                    if not {
                        return Set::new();
                    }
                    return Self::joined_sets(values.into_iter().map(|v| self.value(v, hidden)).collect(), false);
                }
                // Of a whole row it asks for each column.
                let whole = operand.len() == 1
                    && matches!(&self.toks[operand.start], Tok::Word { text, quoted }
                        if self.rels.iter().any(|rel| rel.label == lock_set::column_key(text, *quoted)));
                return if whole { Set::new() } else { self.value(operand, hidden) };
            }
            let asks = !holds && (self.is(what, r.end, "TRUE") || self.is(what, r.end, "FALSE")) || holds && self.is(what, r.end, "UNKNOWN");
            return if asks { self.value(operand, hidden) } else { Set::new() };
        }

        if let Some(i) = word("BETWEEN") {
            let negated = i > r.start && self.is(i - 1, r.end, "NOT");
            let operand = r.start..i - usize::from(negated);
            let symmetric = self.is(i + 1, r.end, "SYMMETRIC");
            let from = i + 1 + usize::from(symmetric || self.is(i + 1, r.end, "ASYMMETRIC"));
            let Some(and) = at.iter().copied().find(|a| *a > from && self.is(*a, r.end, "AND")) else { return Set::new() };
            let of = self.value(operand, hidden);
            let (low, high) = (self.value(from..and, hidden), self.value(and + 1..r.end, hidden));
            let every = top && negated == not;
            return match (symmetric, every) {
                (true, false) => of,
                _ => Self::joined_sets(vec![&of | &low, &of | &high], !every),
            };
        }

        if let Some(i) = word("IN").filter(|i| self.punct(*i + 1, r.end, '(')) {
            let negated = i > r.start && self.is(i - 1, r.end, "NOT");
            let list = i + 2..lock_set::past_parens(self.toks, i + 1) - 1;
            let operand = r.start..i - usize::from(negated);
            let of = match self.row(&operand) {
                Some(values) => Self::joined_sets(values.into_iter().map(|v| self.value(v, hidden)).collect(), false),
                None => self.value(operand, hidden),
            };
            if self.is_query(&list) {
                // Read as a join, where it stands by itself.
                return if place == Place::Whole && negated == not { of } else { Set::new() };
            }
            let values = self.commas(&list).into_iter().map(|v| self.value(v, hidden)).collect();
            return &of | &Self::joined_sets(values, !top || negated == not);
        }

        if let Some(i) = ["ANY", "SOME", "ALL"].iter().find_map(|w| word(*w)).filter(|i| self.punct(*i + 1, r.end, '(')) {
            let list = i + 2..lock_set::past_parens(self.toks, i + 1) - 1;
            let of = self.flat(r.start..i, hidden);
            let any = !self.is(i, r.end, "ALL");
            if self.is_query(&list) {
                return if any && place == Place::Whole && !not { of } else { Set::new() };
            }
            let array = self.bare(list);
            let filled = self.is(array.start, array.end, "ARRAY") && self.punct(array.start + 1, array.end, '[') && !self.punct(array.start + 2, array.end, ']');
            return if any {
                &of | &self.value(array, hidden)
            } else if filled {
                of
            } else {
                Set::new()
            };
        }

        // `x = true` is `x`, and `(a, b) = (c, d)` is `a = c AND b = d`.
        let operator = |i: &usize| matches!(self.toks[*i], Tok::Punct('=' | '<' | '>' | '!'));
        let signs: Vec<usize> = at.iter().copied().filter(operator).collect();
        if let (Some(first), Some(last)) = (signs.first().copied(), signs.last().copied()) {
            let equal = signs.len() == 1 && self.punct(first, r.end, '=');
            let differs = signs.len() == 2
                && last == first + 1
                && (self.punct(first, r.end, '<') && self.punct(last, r.end, '>') || self.punct(first, r.end, '!') && self.punct(last, r.end, '='));
            let (a, b) = (r.start..first, last + 1..r.end);
            if equal || differs {
                for (one, other) in [(&a, &b), (&b, &a)] {
                    for (w, of) in [("TRUE", differs), ("FALSE", equal)] {
                        if literal(one, w) {
                            return self.strict(other.clone(), place, not != of, hidden);
                        }
                    }
                }
            }
            if let (Some(a), Some(b)) = (self.row(&a), self.row(&b)) {
                if !(equal || differs) {
                    return Set::new();
                }
                let pairs = a.into_iter().zip(b).map(|(a, b)| &self.value(a, hidden) | &self.value(b, hidden)).collect();
                return Self::joined_sets(pairs, !top || equal == not);
            }
        }
        self.flat(r, hidden)
    }

    /// The condition of the subquery in the parentheses `r`, which is a
    /// join's where the `EXISTS` stands by itself.
    fn of_exists(&self, r: Range<usize>, hidden: &[String]) -> Set {
        let r = self.bare(r);
        let at = self.outside(r.clone());
        let word = |w: &str| at.iter().copied().find(|i| self.is(*i, r.end, w));
        if !self.is(r.start, r.end, "SELECT")
            || ["GROUP", "HAVING", "LIMIT", "OFFSET", "FETCH", "WINDOW", "UNION", "INTERSECT", "EXCEPT", "FOR"].iter().any(|w| word(w).is_some())
        {
            return Set::new();
        }
        let Some(condition) = word("WHERE") else { return Set::new() };
        let mut hidden = hidden.to_vec();
        // (An empty one too: the names without a relation in front are not
        // looked at in here.)
        hidden.push(String::new());
        if let Some(from) = word("FROM") {
            hidden.extend(self.toks[from + 1..condition].iter().filter_map(|t| match t {
                Tok::Word { text, quoted } => Some(lock_set::column_key(text, *quoted)),
                _ => None,
            }));
        }
        self.strict(condition + 1..word("ORDER").unwrap_or(r.end), Place::Whole, false, &hidden)
    }

    /// Those of an expression of operators, casts and calls, which is NULL
    /// where any of its operands is.
    fn flat(&self, r: Range<usize>, hidden: &[String]) -> Set {
        let mut out = Set::new();
        let end = r.end;
        let mut i = r.start;
        while i < end {
            let here = i;
            i += 1;
            match &self.toks[here] {
                Tok::Punct('(') => {
                    i = lock_set::past_parens(self.toks, here).min(end);
                    if self.row(&(here..i)).is_none() && !self.punct(i, end, '[') {
                        out.extend(self.value(here..i, hidden));
                    }
                }
                Tok::Punct('[') => i = self.past_brackets(here, end),
                Tok::Punct(':') if self.punct(i, end, ':') => {
                    // The type's name is no column's.
                    i += 1;
                    while self.punct(i + 1, end, '.') {
                        i += 2;
                    }
                    i += 1;
                    while ["PRECISION", "VARYING", "WITH", "WITHOUT", "TIME", "ZONE"].iter().any(|w| self.is(i, end, w)) {
                        i += 1;
                    }
                    if self.punct(i, end, '(') {
                        i = lock_set::past_parens(self.toks, i).min(end);
                    }
                    while self.punct(i, end, '[') {
                        i = self.past_brackets(i, end);
                    }
                }
                t @ Tok::Word { text, quoted } => {
                    if is_kw(t, "NULL") {
                        return Set::new();
                    }
                    if is_kw(t, "CASE") {
                        let mut depth = 1usize;
                        while i < end && depth > 0 {
                            depth += usize::from(is_kw(&self.toks[i], "CASE"));
                            depth -= usize::from(is_kw(&self.toks[i], "END"));
                            i += 1;
                        }
                        continue;
                    }
                    if is_kw(t, "COLLATE") {
                        i += 1;
                        while self.punct(i, end, '.') {
                            i += 2;
                        }
                        continue;
                    }
                    let mut names = vec![lock_set::column_key(text, *quoted)];
                    while self.punct(i, end, '.') && matches!(self.toks.get(i + 1), Some(Tok::Word { .. })) && i + 1 < end {
                        if let Tok::Word { text, quoted } = &self.toks[i + 1] {
                            names.push(lock_set::column_key(text, *quoted));
                        }
                        i += 2;
                    }
                    if self.punct(i, end, '(') {
                        let past = lock_set::past_parens(self.toks, i).min(end);
                        out.extend(self.of_call(&names, i + 1..past - 1, hidden));
                        i = past;
                        continue;
                    }
                    // `date '…'`, `ARRAY[…]`, `a.n[1]`.
                    if self.punct(i, end, '[') {
                        i = self.past_brackets(i, end);
                        continue;
                    }
                    if names.len() == 1 && matches!(self.toks.get(i), Some(Tok::Other)) && i < end {
                        continue;
                    }
                    if names.len() > 1 {
                        let label = &names[names.len() - 2];
                        if !hidden.contains(label) {
                            out.extend(self.rels.iter().position(|rel| rel.label == *label));
                        }
                    } else if hidden.is_empty() && (*quoted || !WORDS.iter().any(|w| is_kw(t, w))) {
                        let owner = self.roots.iter().fold(Owner::No, |found, root| Self::either(found, self.owner(root, &names[0])));
                        if let Owner::Of(n) | Owner::Perhaps(n) = owner {
                            out.insert(n);
                        }
                    }
                }
                _ => {}
            }
        }
        out
    }

    fn of_call(&self, names: &[String], args: Range<usize>, hidden: &[String]) -> Set {
        let Some(name) = names.last() else { return Set::new() };
        if NOT_STRICT.contains(&name.as_str()) || (self.made)(name) || self.is_query(&args) {
            return Set::new();
        }
        if name == "cast" {
            let to = self.outside(args.clone()).into_iter().rev().find(|i| self.is(*i, args.end, "AS")).unwrap_or(args.end);
            return self.value(args.start..to, hidden);
        }
        // `extract(year FROM d)`, `position(a IN b)`: words among the values.
        if ["extract", "substring", "position", "trim", "overlay"].contains(&name.as_str()) {
            let from = args.start + usize::from(name == "extract");
            return self.flat(from.min(args.end)..args.end, hidden);
        }
        let args = self.commas(&args);
        if name == "array_to_string" && args.len() == 3 {
            return Set::new();
        }
        Self::joined_sets(args.into_iter().map(|arg| self.value(arg, hidden)).collect(), false)
    }

    fn past_brackets(&self, open: usize, end: usize) -> usize {
        let mut depth = 0usize;
        for i in open..end {
            depth += usize::from(self.toks[i] == Tok::Punct('['));
            if self.toks[i] == Tok::Punct(']') {
                depth -= 1;
                if depth == 0 {
                    return i + 1;
                }
            }
        }
        end
    }
}

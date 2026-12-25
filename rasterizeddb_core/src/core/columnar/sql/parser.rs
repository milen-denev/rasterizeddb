//! A recursive-descent parser for the SELECT language (PostgreSQL's grammar
//! for queries). It refuses what it does not know with an error; the caller
//! then runs the statement on the row executor, so a refusal is never wrong,
//! only slower.

use super::ast::*;
use super::lexer::{lex, Tok};

/// Parses one query. A trailing `;` is allowed; anything after it is not.
pub fn parse_query(sql: &str) -> Result<Query, String> {
    parsed(sql, false)
}

/// [`parse_query`] of a statement whose subqueries the row executor has
/// answered: one of no row is written as the list `()`.
pub fn parse_answered(sql: &str) -> Result<Query, String> {
    parsed(sql, true)
}

fn parsed(sql: &str, empty_lists: bool) -> Result<Query, String> {
    let toks = lex(sql)?;
    let mut p = Parser { toks, at: 0, windows: Vec::new(), empty_lists };
    let q = p.query()?;
    while p.eat_sym(";") {}
    if p.at != p.toks.len() {
        return Err(format!("unexpected {:?} after the query", p.toks[p.at]));
    }
    Ok(q)
}

/// Both lists of places, each place once.
fn union(a: &[usize], b: &[usize]) -> Vec<usize> {
    let mut out = a.to_vec();
    out.extend(b.iter().filter(|x| !a.contains(x)));
    out
}

/// One more level of a tree a loop makes (`a OR b OR …`): an error when it
/// would be deeper than the stack can let go of, or the planner walk.
fn deeper(levels: &mut usize) -> Result<(), String> {
    *levels += 1;
    crate::core::stack_limit::spare(*levels * 4)
}

struct Parser {
    toks: Vec<Tok>,
    at: usize,
    /// The query's `WINDOW` clause: each name, with what stands for a call
    /// of no function over it.
    windows: Vec<(String, Expr)>,
    /// Whether `x IN ()` is one ([`parse_answered`]).
    empty_lists: bool,
}

/// Words that end an expression or a select item where an alias could stand.
const RESERVED: &[&str] = &[
    "SELECT", "FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION", "INTERSECT", "EXCEPT", "JOIN",
    "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "ON", "AS", "AND", "OR", "NOT", "IN", "IS", "LIKE", "ILIKE", "BETWEEN",
    "CASE", "WHEN", "THEN", "ELSE", "END", "WITH", "DISTINCT", "ALL", "BY", "ASC", "DESC", "NULLS", "FETCH", "FOR",
    "WINDOW", "OVER", "USING", "NATURAL", "LATERAL", "RETURNING", "INTO", "VALUES", "OUTER", "EXISTS", "NULL", "TRUE",
    "FALSE", "QUALIFY",
];

fn reserved(w: &str) -> bool {
    RESERVED.iter().any(|r| r.eq_ignore_ascii_case(w))
}

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.at)
    }

    fn peek_at(&self, n: usize) -> Option<&Tok> {
        self.toks.get(self.at + n)
    }

    fn next(&mut self) -> Result<Tok, String> {
        let t = self.toks.get(self.at).cloned().ok_or("the query ends early")?;
        self.at += 1;
        Ok(t)
    }

    fn is_kw(&self, kw: &str) -> bool {
        self.peek().is_some_and(|t| t.is_kw(kw))
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.is_kw(kw) {
            self.at += 1;
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, kw: &str) -> Result<(), String> {
        if self.eat_kw(kw) { Ok(()) } else { Err(format!("expected {kw}, found {:?}", self.peek())) }
    }

    fn eat_sym(&mut self, s: &str) -> bool {
        if self.peek().is_some_and(|t| t.is_sym(s)) {
            self.at += 1;
            true
        } else {
            false
        }
    }

    fn expect_sym(&mut self, s: &str) -> Result<(), String> {
        if self.eat_sym(s) { Ok(()) } else { Err(format!("expected {s}, found {:?}", self.peek())) }
    }

    fn ident(&mut self) -> Result<Ident, String> {
        match self.next()? {
            Tok::Word(w) if !reserved(&w) => Ok(Ident { text: w, quoted: false }),
            Tok::Quoted(q) => Ok(Ident { text: q, quoted: true }),
            t => Err(format!("expected a name, found {t:?}")),
        }
    }

    /// An alias after `AS`, or a bare one where a non-reserved word stands.
    fn alias(&mut self) -> Result<Option<Ident>, String> {
        if self.eat_kw("AS") {
            return self.ident().map(Some);
        }
        match self.peek() {
            Some(Tok::Word(w)) if !reserved(w) => self.ident().map(Some),
            Some(Tok::Quoted(_)) => self.ident().map(Some),
            _ => Ok(None),
        }
    }

    // ------------------------------------------------------------ queries

    fn query(&mut self) -> Result<Query, String> {
        crate::core::stack_limit::check()?;
        let outer = std::mem::take(&mut self.windows);
        let q = self.query_body();
        self.windows = outer;
        q
    }

    fn query_body(&mut self) -> Result<Query, String> {
        let mut with = Vec::new();
        if self.eat_kw("WITH") {
            if self.is_kw("RECURSIVE") {
                return Err("WITH RECURSIVE".into());
            }
            loop {
                let name = self.ident()?;
                let mut columns = Vec::new();
                if self.eat_sym("(") {
                    loop {
                        columns.push(self.ident()?);
                        if !self.eat_sym(",") {
                            break;
                        }
                    }
                    self.expect_sym(")")?;
                }
                self.expect_kw("AS")?;
                // (Read in more than one place, it is made once either way.)
                if self.eat_kw("NOT") {
                    self.expect_kw("MATERIALIZED")?;
                } else {
                    self.eat_kw("MATERIALIZED");
                }
                self.expect_sym("(")?;
                let query = self.query()?;
                self.expect_sym(")")?;
                with.push(Cte { name, columns, query });
                if !self.eat_sym(",") {
                    break;
                }
            }
        }
        let body = self.set_expr(0)?;
        let order_by = self.order_by()?;
        let (mut limit, mut offset) = (None, None);
        loop {
            if self.eat_kw("LIMIT") {
                if self.eat_kw("ALL") {
                    continue;
                }
                limit = Some(self.count()?);
            } else if self.eat_kw("OFFSET") {
                offset = Some(self.count()?);
                let _ = self.eat_kw("ROWS") || self.eat_kw("ROW");
            } else if self.eat_kw("FETCH") {
                if !(self.eat_kw("FIRST") || self.eat_kw("NEXT")) {
                    return Err("FETCH".into());
                }
                limit = Some(if matches!(self.peek(), Some(Tok::Number(_))) { self.count()? } else { 1 });
                let _ = self.eat_kw("ROWS") || self.eat_kw("ROW");
                self.expect_kw("ONLY")?;
            } else {
                break;
            }
        }
        if self.is_kw("FOR") {
            return Err("locking clause".into());
        }
        Ok(Query { with, body, order_by, limit, offset })
    }

    /// `ORDER BY …`, where one is.
    fn order_by(&mut self) -> Result<Vec<OrderItem>, String> {
        let mut order_by = Vec::new();
        if self.eat_kw("ORDER") {
            self.expect_kw("BY")?;
            loop {
                let expr = if self.eat_kw("ALL") {
                    Expr::Column { qualifier: None, name: Ident { text: ALL_COLUMNS.into(), quoted: true } }
                } else {
                    self.expr()?
                };
                let desc = if self.eat_kw("DESC") {
                    true
                } else {
                    self.eat_kw("ASC");
                    false
                };
                let mut nulls_first = None;
                if self.eat_kw("NULLS") {
                    nulls_first = Some(if self.eat_kw("FIRST") {
                        true
                    } else {
                        self.expect_kw("LAST")?;
                        false
                    });
                }
                order_by.push(OrderItem { expr, desc, nulls_first });
                if !self.eat_sym(",") {
                    break;
                }
            }
        }
        Ok(order_by)
    }

    fn count(&mut self) -> Result<u64, String> {
        match self.next()? {
            Tok::Number(n) => n.parse().map_err(|_| format!("bad count {n}")),
            t => Err(format!("expected a count, found {t:?}")),
        }
    }

    /// Set operations: INTERSECT binds tighter than UNION and EXCEPT.
    fn set_expr(&mut self, min: u8) -> Result<SetExpr, String> {
        crate::core::stack_limit::check()?;
        let mut left = self.set_primary()?;
        let mut levels = 0;
        loop {
            let (op, prec) = if self.is_kw("UNION") {
                (SetOp::Union, 1)
            } else if self.is_kw("EXCEPT") {
                (SetOp::Except, 1)
            } else if self.is_kw("INTERSECT") {
                (SetOp::Intersect, 2)
            } else {
                break;
            };
            if prec < min {
                break;
            }
            self.at += 1;
            let all = self.eat_kw("ALL");
            if !all {
                self.eat_kw("DISTINCT");
            }
            let right = self.set_expr(prec + 1)?;
            deeper(&mut levels)?;
            left = SetExpr::SetOp { op, all, left: Box::new(left), right: Box::new(right) };
        }
        Ok(left)
    }

    fn set_primary(&mut self) -> Result<SetExpr, String> {
        if self.eat_sym("(") {
            let q = self.query()?;
            self.expect_sym(")")?;
            return Ok(SetExpr::Query(Box::new(q)));
        }
        self.expect_kw("SELECT")?;
        Ok(SetExpr::Select(Box::new(self.select()?)))
    }

    fn select(&mut self) -> Result<Select, String> {
        self.windows = self.window_clause()?;
        let mut distinct_on = Vec::new();
        let distinct = if self.eat_kw("DISTINCT") {
            if self.eat_kw("ON") {
                self.expect_sym("(")?;
                loop {
                    distinct_on.push(self.expr()?);
                    if !self.eat_sym(",") {
                        break;
                    }
                }
                self.expect_sym(")")?;
            }
            distinct_on.is_empty()
        } else {
            self.eat_kw("ALL");
            false
        };
        let mut items = Vec::new();
        loop {
            if self.eat_sym("*") {
                items.push(self.wildcard(None)?);
            } else if matches!(self.peek(), Some(Tok::Word(_) | Tok::Quoted(_)))
                && self.peek_at(1).is_some_and(|t| t.is_sym("."))
                && self.peek_at(2).is_some_and(|t| t.is_sym("*"))
            {
                let q = self.ident()?;
                self.at += 2;
                items.push(self.wildcard(Some(q))?);
            } else {
                let expr = self.expr()?;
                let alias = self.alias()?;
                items.push(SelectItem::Expr { expr, alias });
            }
            if !self.eat_sym(",") {
                break;
            }
        }
        let mut from = Vec::new();
        if self.eat_kw("FROM") {
            loop {
                from.push(self.table_ref()?);
                if !self.eat_sym(",") {
                    break;
                }
            }
        }
        let selection = if self.eat_kw("WHERE") { Some(self.expr()?) } else { None };
        let mut group_by = Vec::new();
        let (mut sets, mut several) = (None, false);
        let grouped = self.eat_kw("GROUP");
        if grouped {
            self.expect_kw("BY")?;
        }
        let group_all = grouped && self.eat_kw("ALL");
        if grouped && !group_all {
            // Each item's alternatives; the sets are one of each, combined.
            let mut all: Vec<Vec<usize>> = vec![Vec::new()];
            loop {
                let item = self.grouping(&mut group_by)?;
                several |= item.len() != 1;
                all = all.iter().flat_map(|a| item.iter().map(|b| union(a, b))).collect();
                if all.len() > 4096 {
                    return Err("54001: too many grouping sets present (maximum 4096)".into());
                }
                if !self.eat_sym(",") {
                    break;
                }
            }
            if several {
                sets = Some(all);
            }
        }
        let having = if self.eat_kw("HAVING") { Some(self.expr()?) } else { None };
        if self.is_kw("WINDOW") {
            // Read already, before the calls that name its windows.
            self.window_defs()?;
        }
        let qualify = if self.eat_kw("QUALIFY") { Some(self.expr()?) } else { None };
        Ok(Select { distinct, distinct_on, items, from, selection, group_by, sets, group_all, having, qualify })
    }

    /// The rest of a `*`: `EXCLUDE (a, b)`, `REPLACE (x + 1 AS x)`.
    fn wildcard(&mut self, of: Option<Ident>) -> Result<SelectItem, String> {
        let (mut exclude, mut replace) = (Vec::new(), Vec::new());
        if self.eat_kw("EXCLUDE") {
            let many = self.eat_sym("(");
            loop {
                exclude.push(self.ident()?);
                if !many || !self.eat_sym(",") {
                    break;
                }
            }
            if many {
                self.expect_sym(")")?;
            }
        }
        if self.eat_kw("REPLACE") {
            self.expect_sym("(")?;
            loop {
                let e = self.expr()?;
                self.expect_kw("AS")?;
                if e.has_subquery() {
                    return Err("a subquery in REPLACE".into());
                }
                replace.push((e, self.ident()?));
                if !self.eat_sym(",") {
                    break;
                }
            }
            self.expect_sym(")")?;
        }
        Ok(SelectItem::Wildcard { of, exclude, replace })
    }

    /// The `WINDOW` clause of the SELECT whose items start here, read ahead.
    fn window_clause(&mut self) -> Result<Vec<(String, Expr)>, String> {
        let start = self.at;
        let mut depth = 0usize;
        let at = (start..self.toks.len()).find(|i| {
            let t = &self.toks[*i];
            if t.is_sym("(") {
                depth += 1;
            } else if t.is_sym(")") {
                if depth == 0 {
                    return true;
                }
                depth -= 1;
            }
            depth == 0 && ["WINDOW", "UNION", "INTERSECT", "EXCEPT", "SELECT"].iter().any(|k| t.is_kw(k))
        });
        let Some(at) = at.filter(|i| self.toks[*i].is_kw("WINDOW")) else { return Ok(Vec::new()) };
        self.at = at;
        self.windows.clear();
        let defs = self.window_defs();
        self.at = start;
        defs
    }

    fn window_defs(&mut self) -> Result<Vec<(String, Expr)>, String> {
        self.expect_kw("WINDOW")?;
        let kept = std::mem::take(&mut self.windows);
        loop {
            let name = self.ident()?.folded();
            self.expect_kw("AS")?;
            let none = Expr::Function { name: String::new(), args: Vec::new(), distinct: false, star: false };
            if !self.peek().is_some_and(|t| t.is_sym("(")) {
                return Err("a window without its definition".into());
            }
            let def = self.window(none)?;
            self.windows.push((name, def));
            if !self.eat_sym(",") {
                break;
            }
        }
        Ok(std::mem::replace(&mut self.windows, kept))
    }

    /// One GROUP BY item as the sets it stands for, its expressions added to
    /// `keys` where they are not there yet.
    fn grouping(&mut self, keys: &mut Vec<Expr>) -> Result<Vec<Vec<usize>>, String> {
        crate::core::stack_limit::check()?;
        let next_opens = self.peek_at(1).is_some_and(|t| t.is_sym("("));
        if (self.is_kw("ROLLUP") || self.is_kw("CUBE")) && next_opens {
            let cube = self.next()?.is_kw("CUBE");
            self.expect_sym("(")?;
            let mut parts = Vec::new();
            loop {
                parts.push(self.grouping_part(keys)?);
                if !self.eat_sym(",") {
                    break;
                }
            }
            self.expect_sym(")")?;
            if cube && parts.len() > 12 {
                return Err("54001: too many grouping sets present (maximum 4096)".into());
            }
            let of = |picked: &dyn Fn(usize) -> bool| {
                parts.iter().enumerate().filter(|(i, _)| picked(*i)).fold(Vec::new(), |a, (_, p)| union(&a, p))
            };
            return Ok(if cube {
                (0..1usize << parts.len()).rev().map(|m| of(&|i| m >> (parts.len() - 1 - i) & 1 == 1)).collect()
            } else {
                (0..=parts.len()).rev().map(|n| of(&|i| i < n)).collect()
            });
        }
        if self.is_kw("GROUPING") && self.peek_at(1).is_some_and(|t| t.is_kw("SETS")) {
            self.at += 2;
            self.expect_sym("(")?;
            let mut out = Vec::new();
            loop {
                out.extend(self.grouping(keys)?);
                if !self.eat_sym(",") {
                    break;
                }
            }
            self.expect_sym(")")?;
            return Ok(out);
        }
        Ok(vec![self.grouping_part(keys)?])
    }

    /// `a` or `(a, b)`, as places in `keys`.
    fn grouping_part(&mut self, keys: &mut Vec<Expr>) -> Result<Vec<usize>, String> {
        let mut out = Vec::new();
        let start = self.at;
        let mut place = |e: Expr| {
            let at = keys.iter().position(|k| *k == e).unwrap_or_else(|| {
                keys.push(e);
                keys.len() - 1
            });
            if !out.contains(&at) {
                out.push(at);
            }
        };
        if self.eat_sym("(") {
            if self.eat_sym(")") {
                return Ok(Vec::new());
            }
            let mut list = Vec::new();
            let closed = loop {
                match self.expr() {
                    Ok(e) => list.push(e),
                    Err(_) => break false,
                }
                if !self.eat_sym(",") {
                    break self.eat_sym(")");
                }
            };
            // `(a + b) * c` opens with a bracket too.
            let ends = self.peek().is_none_or(|t| {
                t.is_sym(",") || t.is_sym(")") || t.is_sym(";") || matches!(t, Tok::Word(w) if reserved(w))
            });
            if closed && ends {
                list.into_iter().for_each(&mut place);
                return Ok(out);
            }
            self.at = start;
        }
        let e = self.expr()?;
        place(e);
        Ok(out)
    }

    fn table_ref(&mut self) -> Result<TableRef, String> {
        crate::core::stack_limit::check()?;
        let mut left = self.table_primary()?;
        let mut levels = 0;
        loop {
            deeper(&mut levels)?;
            let natural = self.eat_kw("NATURAL");
            let kind = if self.eat_kw("CROSS") {
                self.expect_kw("JOIN")?;
                JoinKind::Cross
            } else if self.eat_kw("JOIN") {
                JoinKind::Inner
            } else if self.eat_kw("INNER") {
                self.expect_kw("JOIN")?;
                JoinKind::Inner
            } else if self.is_kw("LEFT") || self.is_kw("RIGHT") || self.is_kw("FULL") {
                let k = match self.next()? {
                    t if t.is_kw("LEFT") => JoinKind::Left,
                    t if t.is_kw("RIGHT") => JoinKind::Right,
                    _ => JoinKind::Full,
                };
                self.eat_kw("OUTER");
                self.expect_kw("JOIN")?;
                k
            } else if natural {
                return Err("NATURAL without JOIN".into());
            } else {
                break;
            };
            let right = self.table_primary()?;
            let on = if natural {
                if kind == JoinKind::Cross {
                    return Err("NATURAL CROSS JOIN".into());
                }
                Some(Expr::Function { name: BY_NAMES.into(), args: Vec::new(), distinct: false, star: true })
            } else if kind == JoinKind::Cross {
                None
            } else if self.eat_kw("USING") {
                self.expect_sym("(")?;
                let mut names = Vec::new();
                loop {
                    names.push(Expr::Column { qualifier: None, name: self.ident()? });
                    if !self.eat_sym(",") {
                        break;
                    }
                }
                self.expect_sym(")")?;
                if self.is_kw("AS") {
                    return Err("USING with an alias".into());
                }
                Some(Expr::Function { name: BY_NAMES.into(), args: names, distinct: false, star: true })
            } else if self.eat_kw("ON") {
                Some(self.expr()?)
            } else {
                return Err("JOIN without ON".into());
            };
            left = TableRef::Join { left: Box::new(left), right: Box::new(right), kind, on };
        }
        Ok(left)
    }

    fn table_primary(&mut self) -> Result<TableRef, String> {
        if self.is_kw("LATERAL") {
            return Err("LATERAL".into());
        }
        if self.eat_sym("(") {
            if self.is_kw("SELECT") || self.is_kw("WITH") || self.peek().is_some_and(|t| t.is_sym("(")) {
                let query = self.query()?;
                self.expect_sym(")")?;
                let alias = self.alias()?.ok_or("a derived table needs an alias")?;
                let mut columns = Vec::new();
                if self.eat_sym("(") {
                    loop {
                        columns.push(self.ident()?);
                        if !self.eat_sym(",") {
                            break;
                        }
                    }
                    self.expect_sym(")")?;
                }
                return Ok(TableRef::Derived { query: Box::new(query), alias, columns });
            }
            let inner = self.table_ref()?;
            self.expect_sym(")")?;
            return Ok(inner);
        }
        let mut name = self.ident()?;
        if self.eat_sym(".") {
            // `schema.table`: one namespace (memory: SQL schemas are one).
            name = self.ident()?;
        }
        if self.peek().is_some_and(|t| t.is_sym("(")) {
            return Err("table function".into());
        }
        let alias = self.alias()?;
        if self.peek().is_some_and(|t| t.is_sym("(")) {
            return Err("alias column list on a table".into());
        }
        Ok(TableRef::Table { name, alias })
    }

    // ------------------------------------------------------- expressions

    pub fn expr(&mut self) -> Result<Expr, String> {
        crate::core::stack_limit::check()?;
        self.or()
    }

    fn or(&mut self) -> Result<Expr, String> {
        let mut l = self.and()?;
        let mut levels = 0;
        while self.eat_kw("OR") {
            deeper(&mut levels)?;
            let r = self.and()?;
            l = Expr::Binary { op: BinOp::Or, left: l.boxed(), right: r.boxed() };
        }
        Ok(l)
    }

    fn and(&mut self) -> Result<Expr, String> {
        let mut l = self.not()?;
        let mut levels = 0;
        while self.eat_kw("AND") {
            deeper(&mut levels)?;
            let r = self.not()?;
            l = Expr::Binary { op: BinOp::And, left: l.boxed(), right: r.boxed() };
        }
        Ok(l)
    }

    fn not(&mut self) -> Result<Expr, String> {
        crate::core::stack_limit::check()?;
        if self.is_kw("NOT") && !self.peek_at(1).is_some_and(|t| t.is_kw("EXISTS")) {
            self.at += 1;
            let e = self.not()?;
            return Ok(Expr::Unary { op: UnOp::Not, expr: e.boxed() });
        }
        self.predicate()
    }

    fn predicate(&mut self) -> Result<Expr, String> {
        let l = self.concat()?;
        if self.eat_kw("IS") {
            let negated = self.eat_kw("NOT");
            if self.eat_kw("NULL") {
                return Ok(Expr::IsNull { expr: l.boxed(), negated });
            }
            if self.eat_kw("UNKNOWN") {
                return Ok(Expr::IsNull { expr: l.boxed(), negated });
            }
            // Never NULL: what is not so is the other.
            let says = |whens: Vec<Expr>, yes: bool| {
                let is = |b: bool| Expr::Literal(Literal::Bool(b));
                let whens = whens.into_iter().map(|w| (w, is(yes))).collect();
                Expr::Case { operand: None, whens, otherwise: Some(is(!yes).boxed()) }
            };
            if self.eat_kw("TRUE") {
                return Ok(says(vec![l], !negated));
            }
            if self.eat_kw("FALSE") {
                return Ok(says(vec![Expr::Unary { op: UnOp::Not, expr: l.boxed() }], !negated));
            }
            if self.eat_kw("DISTINCT") {
                self.expect_kw("FROM")?;
                let r = self.concat()?;
                if l.has_subquery() || r.has_subquery() {
                    return Err("IS DISTINCT FROM a subquery".into());
                }
                let none = |e: &Expr| Expr::IsNull { expr: e.clone().boxed(), negated: false };
                let both = Expr::Binary { op: BinOp::And, left: none(&l).boxed(), right: none(&r).boxed() };
                let same = Expr::Binary { op: BinOp::Eq, left: l.boxed(), right: r.boxed() };
                return Ok(says(vec![same, both], negated));
            }
            return Err(format!("IS {:?}", self.peek()));
        }
        let negated = if self.is_kw("NOT")
            && self.peek_at(1).is_some_and(|t| t.is_kw("IN") || t.is_kw("LIKE") || t.is_kw("ILIKE") || t.is_kw("BETWEEN") || t.is_kw("SIMILAR"))
        {
            self.at += 1;
            true
        } else {
            false
        };
        if self.eat_kw("BETWEEN") {
            if self.is_kw("SYMMETRIC") {
                return Err("BETWEEN SYMMETRIC".into());
            }
            self.eat_kw("ASYMMETRIC");
            let low = self.concat()?;
            self.expect_kw("AND")?;
            let high = self.concat()?;
            return Ok(Expr::Between { expr: l.boxed(), low: low.boxed(), high: high.boxed(), negated });
        }
        if self.is_kw("LIKE") || self.is_kw("ILIKE") {
            let case_insensitive = self.next()?.is_kw("ILIKE");
            let mut pattern = self.concat()?;
            // `ESCAPE 'e'` with a constant pattern: the pattern rewritten
            // with `\` as its escape, which is what the matcher reads.
            if self.eat_kw("ESCAPE") {
                let (Expr::Literal(Literal::Str(p)), Tok::Str(e)) = (&pattern, self.next()?) else {
                    return Err("LIKE … ESCAPE of a computed pattern".into());
                };
                pattern = Expr::Literal(Literal::Str(like_escaped(p, &e)?));
            }
            return Ok(Expr::Like { expr: l.boxed(), pattern: pattern.boxed(), negated, case_insensitive });
        }
        if self.eat_kw("IN") {
            self.expect_sym("(")?;
            if self.is_kw("SELECT") || self.is_kw("WITH") {
                let q = self.query()?;
                self.expect_sym(")")?;
                return Ok(Expr::InSubquery { expr: l.boxed(), query: Box::new(q), negated });
            }
            // Of no value: false, and NOT IN true, for a NULL too. (The
            // operand stays, for its column to be looked up.)
            if self.empty_lists && self.eat_sym(")") {
                let none = Expr::IsNull { expr: l.boxed(), negated: false };
                let op = if negated { BinOp::Or } else { BinOp::And };
                return Ok(Expr::Binary { op, left: none.boxed(), right: Expr::Literal(Literal::Bool(negated)).boxed() });
            }
            let mut list = Vec::new();
            loop {
                list.push(self.expr()?);
                if !self.eat_sym(",") {
                    break;
                }
            }
            self.expect_sym(")")?;
            return Ok(Expr::InList { expr: l.boxed(), list, negated });
        }
        // `x SIMILAR TO p [ESCAPE e]`, as PostgreSQL runs it: `x ~
        // similar_to_escape(p [, e])`, both the row executor's.
        if self.is_kw("SIMILAR") && self.peek_at(1).is_some_and(|t| t.is_kw("TO")) {
            self.at += 2;
            let pattern = self.concat()?;
            let mut esc = vec![pattern];
            if self.eat_kw("ESCAPE") {
                esc.push(self.concat()?);
            }
            let regex = Expr::Function { name: "SIMILAR_TO_ESCAPE".into(), args: esc, distinct: false, star: false };
            let call = Expr::Function { name: "__RDB_REGEXP".into(), args: vec![l, regex], distinct: false, star: false };
            return Ok(if negated { Expr::Unary { op: UnOp::Not, expr: call.boxed() } } else { call });
        }
        if negated {
            return Err("NOT before an unknown predicate".into());
        }
        // inet containment: `a <<= b`, `a >>= b`.
        for (sym, name) in [("<<=", "__INET_WITHIN_EQ"), (">>=", "__INET_CONTAINS_EQ")] {
            if self.peek().is_some_and(|t| t.is_sym(sym)) {
                self.at += 1;
                let r = self.concat()?;
                return Ok(Expr::Function { name: name.into(), args: vec![l, r], distinct: false, star: false });
            }
        }
        // POSIX regular expressions: the row executor's `regexp_like`,
        // over a `character(n)` with its blanks.
        for (sym, flags, not) in [("~", false, false), ("~*", true, false), ("!~", false, true), ("!~*", true, true)] {
            if self.peek().is_some_and(|t| t.is_sym(sym)) {
                self.at += 1;
                let r = self.concat()?;
                let mut args = vec![l, r];
                if flags {
                    args.push(Expr::Literal(Literal::Str("i".into())));
                }
                let call = Expr::Function { name: "__RDB_REGEXP".into(), args, distinct: false, star: false };
                return Ok(if not { Expr::Unary { op: UnOp::Not, expr: call.boxed() } } else { call });
            }
        }
        let op = match self.peek() {
            Some(t) if t.is_sym("=") => BinOp::Eq,
            Some(t) if t.is_sym("<>") || t.is_sym("!=") => BinOp::Ne,
            Some(t) if t.is_sym("<") => BinOp::Lt,
            Some(t) if t.is_sym("<=") => BinOp::Le,
            Some(t) if t.is_sym(">") => BinOp::Gt,
            Some(t) if t.is_sym(">=") => BinOp::Ge,
            _ => return Ok(l),
        };
        self.at += 1;
        if self.is_kw("ANY") || self.is_kw("ALL") || self.is_kw("SOME") {
            // `= ANY (ARRAY[…])` is `IN (…)`, `<> ALL (ARRAY[…])` `NOT IN`.
            let any = !self.is_kw("ALL");
            let negated = match (op, any) {
                (BinOp::Eq, true) => false,
                (BinOp::Ne, false) => true,
                _ => return Err("quantified comparison".into()),
            };
            self.at += 1;
            self.expect_sym("(")?;
            if !self.is_kw("ARRAY") {
                return Err("quantified comparison of a non-array".into());
            }
            self.at += 1;
            self.expect_sym("[")?;
            let mut list = Vec::new();
            if !self.eat_sym("]") {
                loop {
                    list.push(self.expr()?);
                    if self.eat_sym("]") {
                        break;
                    }
                    self.expect_sym(",")?;
                }
            }
            self.expect_sym(")")?;
            if list.is_empty() {
                return Err("an empty array".into());
            }
            // Constants alone are an array of text, whose blanks count beside
            // a `character(n)`, where those of a list's do not.
            let texts = list.iter().all(|x| matches!(x, Expr::Literal(Literal::Str(_) | Literal::Null)));
            let blanks = list.iter().any(|x| matches!(x, Expr::Literal(Literal::Str(s)) if s.ends_with(' ')));
            let l = match texts && blanks {
                true => Expr::Cast { expr: l.boxed(), ty: TypeName { name: "TEXT".into(), modifiers: Vec::new() } },
                false => l,
            };
            return Ok(Expr::InList { expr: l.boxed(), list, negated });
        }
        let r = self.concat()?;
        if let (Some(left), Some(right)) = (row_of(&l), row_of(&r)) {
            return row_comparison(op, left, right);
        }
        Ok(Expr::Binary { op, left: l.boxed(), right: r.boxed() })
    }

    /// `||` and the operators that bind as it does, from left to right: those
    /// of bits, and `<<` and `>>`, which are containment between two `inet`.
    fn concat(&mut self) -> Result<Expr, String> {
        const OTHERS: [(&str, &str); 5] =
            [("&", "__BIT_AND"), ("|", "__BIT_OR"), ("#", "__BIT_XOR"), ("<<", "__INET_WITHIN"), (">>", "__INET_CONTAINS")];
        let mut l = self.bits_operand()?;
        let mut levels = 0;
        loop {
            deeper(&mut levels)?;
            if self.eat_sym("||") {
                let r = self.bits_operand()?;
                l = Expr::Binary { op: BinOp::Concat, left: l.boxed(), right: r.boxed() };
                continue;
            }
            let Some((_, name)) = OTHERS.iter().find(|(sym, _)| self.peek().is_some_and(|t| t.is_sym(sym))) else { break };
            self.at += 1;
            let r = self.bits_operand()?;
            l = Expr::Function { name: (*name).into(), args: vec![l, r], distinct: false, star: false };
        }
        Ok(l)
    }

    /// `~ a + b` is `~ (a + b)`.
    fn bits_operand(&mut self) -> Result<Expr, String> {
        crate::core::stack_limit::check()?;
        if self.eat_sym("~") {
            let e = self.bits_operand()?;
            return Ok(Expr::Function { name: "__BIT_NOT".into(), args: vec![e], distinct: false, star: false });
        }
        self.additive()
    }

    fn additive(&mut self) -> Result<Expr, String> {
        let mut l = self.multiplicative()?;
        let mut levels = 0;
        loop {
            deeper(&mut levels)?;
            let op = if self.eat_sym("+") {
                BinOp::Add
            } else if self.eat_sym("-") {
                BinOp::Sub
            } else {
                break;
            };
            let r = self.multiplicative()?;
            l = Expr::Binary { op, left: l.boxed(), right: r.boxed() };
        }
        Ok(l)
    }

    fn multiplicative(&mut self) -> Result<Expr, String> {
        let mut l = self.unary()?;
        let mut levels = 0;
        loop {
            deeper(&mut levels)?;
            let op = if self.eat_sym("*") {
                BinOp::Mul
            } else if self.eat_sym("/") {
                BinOp::Div
            } else if self.eat_sym("%") {
                BinOp::Mod
            } else {
                break;
            };
            let r = self.unary()?;
            l = Expr::Binary { op, left: l.boxed(), right: r.boxed() };
        }
        Ok(l)
    }

    fn unary(&mut self) -> Result<Expr, String> {
        crate::core::stack_limit::check()?;
        if self.eat_sym("-") {
            let e = self.unary()?;
            return Ok(match e {
                Expr::Literal(Literal::Int(n)) => Expr::Literal(Literal::Int(-n)),
                Expr::Literal(Literal::Number(n)) => Expr::Literal(Literal::Number(format!("-{n}"))),
                e => Expr::Unary { op: UnOp::Neg, expr: e.boxed() },
            });
        }
        if self.eat_sym("+") {
            return self.unary();
        }
        self.postfix()
    }

    fn postfix(&mut self) -> Result<Expr, String> {
        let mut e = self.primary()?;
        let mut levels = 0;
        while self.eat_sym("::") {
            deeper(&mut levels)?;
            let ty = self.type_name()?;
            e = cast_expr(e, ty)?;
        }
        // `ts AT TIME ZONE 'UTC'`: every session's zone is UTC, so the
        // instant and the wall-clock time are the same microseconds, read
        // the other way. Another zone is left to the row executor.
        if self.is_kw("AT") && self.toks.get(self.at + 1).is_some_and(|t| matches!(t, Tok::Word(w) if w.eq_ignore_ascii_case("TIME"))) {
            self.at += 1;
            self.expect_kw("TIME")?;
            self.expect_kw("ZONE")?;
            let zone = match self.next()? {
                Tok::Str(z) => z,
                t => return Err(format!("AT TIME ZONE {t:?}")),
            };
            if !["utc", "etc/utc", "gmt", "etc/gmt", "z", "zulu", "+00", "+00:00", "uct", "universal"].contains(&zone.trim().to_ascii_lowercase().as_str()) {
                return Err("AT TIME ZONE of a zone other than UTC".into());
            }
            e = Expr::Function { name: "__AT_UTC".into(), args: vec![e], distinct: false, star: false };
        }
        if self.is_kw("COLLATE") || self.is_kw("AT") {
            return Err("COLLATE / AT TIME ZONE".into());
        }
        Ok(e)
    }

    fn type_name(&mut self) -> Result<TypeName, String> {
        let mut name = match self.next()? {
            Tok::Word(w) => w.to_ascii_uppercase(),
            t => return Err(format!("expected a type, found {t:?}")),
        };
        // Two-word types.
        for (first, second) in [("DOUBLE", "PRECISION"), ("CHARACTER", "VARYING")] {
            if name == first && self.eat_kw(second) {
                name = format!("{first} {second}");
            }
        }
        let mut modifiers = Vec::new();
        if self.eat_sym("(") {
            loop {
                match self.next()? {
                    Tok::Number(n) => modifiers.push(n.parse().map_err(|_| "bad type modifier")?),
                    t => return Err(format!("bad type modifier {t:?}")),
                }
                if !self.eat_sym(",") {
                    break;
                }
            }
            self.expect_sym(")")?;
        }
        let of_time = self.peek_at(1).is_some_and(|t| t.is_kw("TIME"));
        if of_time && (self.is_kw("WITH") || self.is_kw("WITHOUT")) {
            let with = self.next()?.is_kw("WITH");
            self.expect_kw("TIME")?;
            self.expect_kw("ZONE")?;
            if !(name == "TIMESTAMP" || name == "TIME" && !with) || !modifiers.is_empty() {
                return Err(format!("{name} with or without time zone"));
            }
            if with {
                name = "TIMESTAMPTZ".into();
            }
        }
        if self.peek().is_some_and(|t| t.is_sym("(")) {
            return Err("a type of this form".into());
        }
        Ok(TypeName { name, modifiers })
    }

    fn primary(&mut self) -> Result<Expr, String> {
        let t = self.next()?;
        match t {
            Tok::Number(n) => Ok(Expr::Literal(match n.parse::<i128>() {
                Ok(v) if !n.contains(['.', 'e', 'E']) => Literal::Int(v),
                _ => Literal::Number(n),
            })),
            Tok::Str(s) => Ok(Expr::Literal(Literal::Str(s))),
            Tok::Param(_) => Err("bound parameter".into()),
            Tok::Sym("(") => {
                if self.is_kw("SELECT") || self.is_kw("WITH") {
                    let q = self.query()?;
                    self.expect_sym(")")?;
                    return Ok(Expr::Subquery(Box::new(q)));
                }
                if self.is_kw("ARRAY") && self.peek_at(1).is_some_and(|t| t.is_sym("[")) {
                    let labels = self.labels()?;
                    self.expect_sym(")")?;
                    self.expect_sym("[")?;
                    let at = self.expr()?;
                    self.expect_sym("]")?;
                    return Ok(of_labels(LABEL_OF, at, labels));
                }
                let e = self.expr()?;
                if self.peek().is_some_and(|t| t.is_sym(",")) {
                    // A row, which only a comparison with another takes.
                    let mut items = vec![e];
                    while self.eat_sym(",") {
                        items.push(self.expr()?);
                    }
                    self.expect_sym(")")?;
                    return Ok(Expr::Function { name: ROW.into(), args: items, distinct: false, star: false });
                }
                self.expect_sym(")")?;
                Ok(e)
            }
            Tok::Quoted(q) => self.name_rest(Ident { text: q, quoted: true }),
            Tok::Word(w) => {
                let up = w.to_ascii_uppercase();
                match up.as_str() {
                    "NULL" => return Ok(Expr::Literal(Literal::Null)),
                    "TRUE" => return Ok(Expr::Literal(Literal::Bool(true))),
                    "FALSE" => return Ok(Expr::Literal(Literal::Bool(false))),
                    "DATE" | "TIMESTAMP" if matches!(self.peek(), Some(Tok::Str(_))) => {
                        let Tok::Str(s) = self.next()? else { unreachable!() };
                        return Ok(Expr::Literal(if up == "DATE" { Literal::Date(s) } else { Literal::Timestamp(s) }));
                    }
                    "TIME" if matches!(self.peek(), Some(Tok::Str(_))) => {
                        let Tok::Str(s) = self.next()? else { unreachable!() };
                        let ty = TypeName { name: up, modifiers: Vec::new() };
                        return Ok(Expr::Cast { expr: Expr::Literal(Literal::Str(s)).boxed(), ty });
                    }
                    "INTERVAL" => return self.interval(),
                    "CURRENT_DATE" | "CURRENT_TIMESTAMP" | "LOCALTIMESTAMP" if !self.peek().is_some_and(|t| t.is_sym("(")) => {
                        return Ok(Expr::Function { name: up, args: vec![], distinct: false, star: false });
                    }
                    "CASE" => return self.case(),
                    "EXISTS" => {
                        self.expect_sym("(")?;
                        let q = self.query()?;
                        self.expect_sym(")")?;
                        return Ok(Expr::Exists { query: Box::new(q), negated: false });
                    }
                    "NOT" if self.is_kw("EXISTS") => {
                        self.at += 1;
                        self.expect_sym("(")?;
                        let q = self.query()?;
                        self.expect_sym(")")?;
                        return Ok(Expr::Exists { query: Box::new(q), negated: true });
                    }
                    "CAST" => {
                        self.expect_sym("(")?;
                        let e = self.expr()?;
                        self.expect_kw("AS")?;
                        let ty = self.type_name()?;
                        self.expect_sym(")")?;
                        return cast_expr(e, ty);
                    }
                    "EXTRACT" => {
                        self.expect_sym("(")?;
                        let field = match self.next()? {
                            Tok::Word(f) => f.to_ascii_uppercase(),
                            Tok::Str(f) => f.to_ascii_uppercase(),
                            t => return Err(format!("bad EXTRACT field {t:?}")),
                        };
                        self.expect_kw("FROM")?;
                        let e = self.expr()?;
                        self.expect_sym(")")?;
                        return Ok(Expr::Extract { field, expr: e.boxed() });
                    }
                    "SUBSTRING" | "SUBSTR" if self.peek().is_some_and(|t| t.is_sym("(")) => {
                        self.at += 1;
                        let e = self.expr()?;
                        let (mut from, mut len) = (None, None);
                        if self.eat_kw("FROM") {
                            from = Some(self.expr()?.boxed());
                            if self.eat_kw("FOR") {
                                len = Some(self.expr()?.boxed());
                            }
                        } else if self.eat_sym(",") {
                            from = Some(self.expr()?.boxed());
                            if self.eat_sym(",") {
                                len = Some(self.expr()?.boxed());
                            }
                        } else if self.eat_kw("FOR") {
                            len = Some(self.expr()?.boxed());
                        }
                        self.expect_sym(")")?;
                        return Ok(Expr::Substring { expr: e.boxed(), from, len });
                    }
                    _ => {}
                }
                // `left(s, n)` and `right(s, n)` are functions where a value
                // is wanted, though the words begin joins elsewhere.
                let call = self.peek().is_some_and(|t| t.is_sym("("));
                if reserved(&w) && !(call && matches!(up.as_str(), "LEFT" | "RIGHT")) {
                    return Err(format!("unexpected {w}"));
                }
                if call {
                    if up == "ARRAY_POSITION" && self.peek_at(1).is_some_and(|t| t.is_kw("ARRAY")) {
                        self.expect_sym("(")?;
                        let labels = self.labels()?;
                        self.expect_sym(",")?;
                        let x = self.expr()?;
                        self.expect_sym(")")?;
                        return Ok(of_labels(LABEL_AT, x, labels));
                    }
                    return self.function(up);
                }
                self.name_rest(Ident { text: w, quoted: false })
            }
            t => Err(format!("unexpected {t:?}")),
        }
    }

    /// `ARRAY['sad', 'ok']::text[]`: an enum's labels in their order, as the
    /// statement path writes a comparison of two and the greatest of some
    /// (`rql::enum_order`).
    fn labels(&mut self) -> Result<Vec<Expr>, String> {
        self.expect_kw("ARRAY")?;
        self.expect_sym("[")?;
        let mut labels = Vec::new();
        loop {
            match self.next()? {
                Tok::Str(s) => labels.push(Expr::Literal(Literal::Str(s))),
                t => return Err(format!("an array of {t:?}")),
            }
            if !self.eat_sym(",") {
                break;
            }
        }
        self.expect_sym("]")?;
        self.expect_sym("::")?;
        self.expect_kw("TEXT")?;
        self.expect_sym("[")?;
        self.expect_sym("]")?;
        Ok(labels)
    }

    fn name_rest(&mut self, first: Ident) -> Result<Expr, String> {
        if self.eat_sym(".") {
            let name = self.ident()?;
            if self.eat_sym(".") {
                // schema.table.column: the schema is one namespace.
                let col = self.ident()?;
                return Ok(Expr::Column { qualifier: Some(name), name: col });
            }
            return Ok(Expr::Column { qualifier: Some(first), name });
        }
        Ok(Expr::Column { qualifier: None, name: first })
    }

    fn function(&mut self, name: String) -> Result<Expr, String> {
        self.expect_sym("(")?;
        let mut args = Vec::new();
        let mut distinct = false;
        let mut star = false;
        let mut inner = false;
        // `sum(x ORDER BY y)`: whether an order can change the answer is the
        // planner's to say, which knows the types.
        let mut ordered: Vec<Expr> = Vec::new();
        if self.eat_sym("*") {
            star = true;
        } else if !self.peek().is_some_and(|t| t.is_sym(")")) {
            distinct = self.eat_kw("DISTINCT");
            if !distinct {
                self.eat_kw("ALL");
            }
            loop {
                args.push(self.expr()?);
                if !self.eat_sym(",") {
                    break;
                }
            }
            if self.is_kw("ORDER") {
                // As the statement path writes WITHIN GROUP:
                // `percentile_cont(x, 0.5 ORDER BY x)`.
                let order = self.order_by()?;
                inner = matches!(name.as_str(), "PERCENTILE_CONT" | "PERCENTILE_DISC" | "MODE")
                    && matches!(&order[..], [OrderItem { expr, desc: false, .. }] if args.first() == Some(expr));
                if !inner {
                    if args.is_empty() || matches!(name.as_str(), "PERCENTILE_CONT" | "PERCENTILE_DISC" | "MODE") {
                        return Err("ordered aggregate".into());
                    }
                    ordered = order.into_iter().map(|o| o.expr).collect();
                }
            }
        }
        self.expect_sym(")")?;
        let of_sets = !inner
            && (matches!(name.as_str(), "PERCENTILE_CONT" | "PERCENTILE_DISC") || (name == "MODE" && args.is_empty()));
        if of_sets != self.eat_kw("WITHIN") {
            return Err(format!("{name} with or without WITHIN GROUP"));
        }
        if of_sets {
            // What is ordered, then the fraction.
            self.expect_kw("GROUP")?;
            self.expect_sym("(")?;
            let order = self.order_by()?;
            self.expect_sym(")")?;
            let [OrderItem { expr, desc: false, .. }] = &order[..] else {
                return Err(format!("{name} in another order"));
            };
            args.insert(0, expr.clone());
        }
        if self.is_kw("FILTER") && self.peek_at(1).is_some_and(|t| t.is_sym("(")) {
            // The rows it leaves out are NULLs, which no aggregate counts.
            self.at += 2;
            self.expect_kw("WHERE")?;
            let cond = self.expr()?;
            self.expect_sym(")")?;
            if !crate::core::columnar::exec::plan::is_aggregate(&name) || (args.is_empty() && !star) {
                return Err(format!("FILTER of {name}"));
            }
            let value = if star { Expr::Literal(Literal::Int(1)) } else { args.remove(0) };
            args.insert(0, Expr::Case { operand: None, whens: vec![(cond, value)], otherwise: None });
            star = false;
        }
        if !ordered.is_empty() {
            let x = args.remove(0);
            let args_of = std::iter::once(x).chain(ordered).collect();
            args.insert(0, Expr::Function { name: ORDERED.into(), args: args_of, distinct: false, star: false });
        }
        let func = Expr::Function { name, args, distinct, star };
        if !self.eat_kw("OVER") {
            return Ok(func);
        }
        self.window(func)
    }

    /// The rest of `f(…) OVER`.
    fn window(&mut self, func: Expr) -> Result<Expr, String> {
        // `OVER w`, and `OVER (w ORDER BY …)`.
        let open = self.eat_sym("(");
        let named = match self.peek() {
            Some(Tok::Word(w)) if !open || !["PARTITION", "ORDER", "ROWS", "RANGE", "GROUPS"].iter().any(|k| w.eq_ignore_ascii_case(k)) => {
                let name = self.ident()?.folded();
                let of = self.windows.iter().find(|(n, _)| *n == name);
                Some(of.ok_or_else(|| format!("window {name}"))?.1.clone())
            }
            _ => None,
        };
        if !open {
            let Some(Expr::Window { partition, order, frame, .. }) = named else { return Err("OVER nothing".into()) };
            return Ok(Expr::Window { func: func.boxed(), partition, order, frame });
        }
        let (mut partition, before) = match named {
            Some(Expr::Window { partition, order, .. }) => (partition, order),
            _ => (Vec::new(), Vec::new()),
        };
        if self.eat_kw("PARTITION") {
            self.expect_kw("BY")?;
            loop {
                partition.push(self.expr()?);
                if !self.eat_sym(",") {
                    break;
                }
            }
        }
        let mut order = self.order_by()?;
        if !before.is_empty() {
            if !order.is_empty() {
                return Err("42P20: cannot override ORDER BY clause of a window".into());
            }
            order = before;
        }
        let mut frame = Frame { rows: false, start: Bound::All, end: Bound::Rows(0) };
        if self.is_kw("ROWS") || self.is_kw("RANGE") {
            frame.rows = self.next()?.is_kw("ROWS");
            let between = self.eat_kw("BETWEEN");
            frame.start = self.bound(true)?;
            if between {
                self.expect_kw("AND")?;
                frame.end = self.bound(false)?;
            }
            let offset = |b| matches!(b, Bound::Rows(n) if n != 0);
            if !frame.rows && (offset(frame.start) || offset(frame.end)) {
                return Err("RANGE with an offset".into());
            }
        }
        if self.is_kw("GROUPS") || self.is_kw("EXCLUDE") {
            return Err("this window frame".into());
        }
        self.expect_sym(")")?;
        Ok(Expr::Window { func: func.boxed(), partition, order, frame })
    }

    /// One end of a frame.
    fn bound(&mut self, start: bool) -> Result<Bound, String> {
        if self.eat_kw("UNBOUNDED") {
            self.expect_kw(if start { "PRECEDING" } else { "FOLLOWING" })?;
            return Ok(Bound::All);
        }
        if self.eat_kw("CURRENT") {
            self.expect_kw("ROW")?;
            return Ok(Bound::Rows(0));
        }
        let n = i64::try_from(self.count()?).map_err(|_| "a frame that far")?;
        if self.eat_kw("PRECEDING") {
            return Ok(Bound::Rows(-n));
        }
        self.expect_kw("FOLLOWING")?;
        Ok(Bound::Rows(n))
    }

    fn case(&mut self) -> Result<Expr, String> {
        let operand = if self.is_kw("WHEN") { None } else { Some(self.expr()?.boxed()) };
        let mut whens = Vec::new();
        while self.eat_kw("WHEN") {
            let w = self.expr()?;
            self.expect_kw("THEN")?;
            let t = self.expr()?;
            whens.push((w, t));
        }
        if whens.is_empty() {
            return Err("CASE without WHEN".into());
        }
        let otherwise = if self.eat_kw("ELSE") { Some(self.expr()?.boxed()) } else { None };
        self.expect_kw("END")?;
        Ok(Expr::Case { operand, whens, otherwise })
    }

    /// `INTERVAL '3' MONTH`, `INTERVAL '90' DAY (3)`, `INTERVAL '1 year'`.
    fn interval(&mut self) -> Result<Expr, String> {
        let text = match self.next()? {
            Tok::Str(s) => s,
            t => return Err(format!("bad INTERVAL {t:?}")),
        };
        let unit = match self.peek() {
            Some(Tok::Word(w)) if unit_of(w).is_some() => {
                let u = w.clone();
                self.at += 1;
                // `DAY (3)`: a precision, which changes nothing here.
                if self.peek().is_some_and(|t| t.is_sym("(")) && matches!(self.peek_at(1), Some(Tok::Number(_))) {
                    self.at += 3;
                }
                Some(u)
            }
            _ => None,
        };
        let (months, days, micros) = match unit {
            Some(u) => {
                let n: i64 = text.trim().parse().map_err(|_| format!("bad interval quantity {text}"))?;
                scale_unit(n, &u)?
            }
            None => interval_text(&text)?,
        };
        Ok(Expr::Literal(Literal::Interval { months, days, micros }))
    }
}

/// The text of an interval, however PostgreSQL lets it be written.
pub(crate) fn interval_text(text: &str) -> Result<(i64, i64, i64), String> {
    interval_pairs(text).or_else(|e| {
        // (An infinity is the row executor's.)
        let iv = crate::core::pg_types::parse_interval(text).filter(|iv| iv.infinity().is_none()).ok_or(e)?;
        Ok((i64::from(iv.months), i64::from(iv.days), iv.micros))
    })
}

/// `'1 year 2 mons'`: quantity and unit pairs.
fn interval_pairs(text: &str) -> Result<(i64, i64, i64), String> {
    let mut acc = (0i64, 0i64, 0i64);
    let parts: Vec<&str> = text.split_whitespace().collect();
    if parts.len() % 2 != 0 || parts.is_empty() {
        return Err(format!("interval {text:?}"));
    }
    for pair in parts.chunks(2) {
        let n: i64 = pair[0].parse().map_err(|_| format!("interval {text:?}"))?;
        let (m, d, us) = scale_unit(n, pair[1])?;
        acc = (acc.0 + m, acc.1 + d, acc.2 + us);
    }
    Ok(acc)
}

/// `CAST(e AS t)` / `e::t`; a string cast to INTERVAL is an interval literal
/// (a statement path that folds constants writes them so).
fn cast_expr(e: Expr, ty: TypeName) -> Result<Expr, String> {
    if ty.name == "INTERVAL"
        && let Expr::Literal(Literal::Str(text)) = &e
    {
        let (months, days, micros) = interval_text(text)?;
        return Ok(Expr::Literal(Literal::Interval { months, days, micros }));
    }
    Ok(Expr::Cast { expr: Box::new(e), ty })
}

fn unit_of(w: &str) -> Option<&'static str> {
    let u = w.to_ascii_uppercase();
    let u = u.trim_end_matches('S');
    Some(match u {
        "YEAR" => "YEAR",
        "MONTH" | "MON" => "MONTH",
        "DAY" => "DAY",
        "HOUR" => "HOUR",
        "MINUTE" | "MIN" => "MINUTE",
        "SECOND" | "SEC" => "SECOND",
        "WEEK" => "WEEK",
        _ => return None,
    })
}

fn scale_unit(n: i64, unit: &str) -> Result<(i64, i64, i64), String> {
    Ok(match unit_of(unit).ok_or_else(|| format!("interval unit {unit}"))? {
        "YEAR" => (n * 12, 0, 0),
        "MONTH" => (n, 0, 0),
        "WEEK" => (0, n * 7, 0),
        "DAY" => (0, n, 0),
        "HOUR" => (0, 0, n * 3_600_000_000),
        "MINUTE" => (0, 0, n * 60_000_000),
        _ => (0, 0, n * 1_000_000),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What is nested or chained past the stack is an error of the statement:
    /// by the levels a client writes, and by those a loop makes of a chain.
    #[test]
    fn what_is_nested_too_deep_is_refused() {
        // A stack of a known size, whatever the tests run on.
        std::thread::Builder::new().stack_size(2 << 20).spawn(nested_too_deep).unwrap().join().unwrap();
    }

    fn nested_too_deep() {
        let n = 20_000;
        let nested = |open: &str, close: &str, n: usize| format!("select a from t where {}b = 1{}", open.repeat(n), close.repeat(n));
        let chain = |link: &str, n: usize| format!("select a from t where b = 1{}", link.repeat(n));
        let kinds: [(&str, &dyn Fn(usize) -> String); 10] = [
            ("NOT", &|n| nested("not ", "", n)),
            ("~", &|n| nested("~ ", "", n)),
            ("-", &|n| nested("- ", "", n)),
            ("brackets", &|n| nested("(", ")", n)),
            ("OR", &|n| chain(" or b = 1", n)),
            ("+", &|n| chain(" + 1", n)),
            ("casts", &|n| chain("::int", n)),
            ("UNION", &|n| format!("select 1{}", " union select 1".repeat(n))),
            ("bracketed selects", &|n| format!("{}select 1{}", "(".repeat(n), ")".repeat(n))),
            // A second bracket in a row reads as a derived table, so each holds a table first.
            ("bracketed tables", &|n| format!("select a from {}t{}", "(t cross join ".repeat(n), ")".repeat(n))),
        ];
        for (name, text) in kinds {
            if let Err(e) = parse_query(&text(10)) {
                panic!("{name}: {e}");
            }
            let e = parse_query(&text(n)).map(|_| ()).expect_err(name);
            assert!(e.contains(crate::core::stack_limit::MESSAGE), "{name}: {e}");
        }
    }

    #[test]
    fn parses_every_tpch_shape() {
        let q = parse_query(
            "select l_returnflag, sum(l_extendedprice * (1 - l_discount)) as rev, count(*) from lineitem \
             where l_shipdate <= date '1998-12-01' - interval '90' day (3) and l_quantity between 1 and 1 + 10 \
             and p_container in ('SM CASE', 'SM BOX') and o_comment not like '%special%' \
             and not exists (select * from orders where o_custkey = c_custkey) \
             group by l_returnflag order by l_returnflag desc, 2 limit 10;",
        )
        .unwrap();
        assert_eq!(q.limit, Some(10));
        assert_eq!(q.order_by.len(), 2);
        let SetExpr::Select(s) = &q.body else { panic!() };
        assert_eq!(s.items.len(), 3);
        assert!(s.selection.as_ref().unwrap().has_subquery());
        parse_query(
            "with revenue (supplier_no, total_revenue) as (select l_suppkey, sum(x) from lineitem group by l_suppkey) \
             select s_suppkey from supplier, revenue where total_revenue = (select max(total_revenue) from revenue)",
        )
        .unwrap();
        parse_query(
            "select c_count, count(*) as custdist from (select c_custkey, count(o_orderkey) as c_count from customer \
             left outer join orders on c_custkey = o_custkey and o_comment not like '%a%' group by c_custkey) as c_orders \
             group by c_count order by custdist desc",
        )
        .unwrap();
        parse_query("select substring(c_phone from 1 for 2), extract(year from o_orderdate), case when a = 1 then 'x' else 'y' end from t")
            .unwrap();
    }

    #[test]
    fn named_windows_and_shorthands() {
        let items = |sql: &str| match parse_query(sql).unwrap().body {
            SetExpr::Select(s) => s,
            _ => panic!("{sql}"),
        };
        let a = items("select sum(x) over w, rank() over (w order by b) from t window w as (partition by a), v as (order by a) order by 1");
        let b = items("select sum(x) over (partition by a), rank() over (partition by a order by b) from t");
        assert_eq!(a.items, b.items);
        // An inner query's windows are not the outer one's.
        assert!(parse_query("select (select max(x) from t window w as (order by a)), sum(x) over w from t").is_err());
        let s = items("select distinct on (a, b) * exclude (c) replace (d + 1 as d) from t group by all qualify rank() over (order by a) = 1");
        assert_eq!((s.distinct, s.distinct_on.len(), s.group_all, s.qualify.is_some()), (false, 2, true, true));
        let f = items("select percentile_cont(0.9) within group (order by x) filter (where y > 0), median(x) from t");
        let SelectItem::Expr { expr: Expr::Function { args, .. }, .. } = &f.items[0] else { panic!() };
        assert!(matches!(args[0], Expr::Case { .. }) && matches!(args[1], Expr::Literal(_)));
        parse_query("with a as not materialized (select 1), b as materialized (select a is distinct from 1 from t) select x is not true from b order by all desc").unwrap();
    }

    #[test]
    fn refuses_what_it_does_not_know() {
        for sql in [
            "select * from t where a = $1",
            "select row_number() over w from t",
            "select percentile_cont(0.5) from t",
            "select * from t for update",
            "select a from t natural u",
            "select a from t natural cross join u",
            "insert into t values (1)",
        ] {
            assert!(parse_query(sql).is_err(), "{sql}");
        }
    }
}

/// The condition of a join by the names of columns, `USING (a, b)` or
/// `NATURAL` (none said), as a call of them. The planner spells it out.
pub(crate) const BY_NAMES: &str = "__BY_NAMES";

/// The first argument of an aggregate that has an ORDER BY, as a call of it
/// and what it is ordered by. Only an aggregate takes one apart.
pub(crate) const ORDERED: &str = "__ORDERED";

/// `array_position(ARRAY[…]::text[], x)`, as a call of `x` and the labels.
pub(crate) const LABEL_AT: &str = "__LABEL_AT";
/// `(ARRAY[…]::text[])[i]`, as a call of `i` and the labels.
pub(crate) const LABEL_OF: &str = "__LABEL_OF";

fn of_labels(name: &str, x: Expr, labels: Vec<Expr>) -> Expr {
    let args = std::iter::once(x).chain(labels).collect();
    Expr::Function { name: name.into(), args, distinct: false, star: false }
}

/// The name a row constructor `(a, b)` is parsed as, until a comparison
/// spells it out; anywhere else it is a function no one knows.
const ROW: &str = "__ROW";

/// The values of the row constructor `e`, where it is one.
pub(crate) fn row_of(e: &Expr) -> Option<&[Expr]> {
    match e {
        Expr::Function { name, args, .. } if name == ROW => Some(args),
        _ => None,
    }
}

/// `(a, b) < (x, y)` as PostgreSQL compares rows: by the first pair that
/// differs, `a < x OR (a = x AND b < y)`; NULL where that is decided by a
/// NULL.
fn row_comparison(op: BinOp, left: &[Expr], right: &[Expr]) -> Result<Expr, String> {
    if left.len() != right.len() || left.is_empty() {
        return Err("rows of different lengths compared".into());
    }
    let bin = |op, l: &Expr, r: &Expr| Expr::Binary { op, left: l.clone().boxed(), right: r.clone().boxed() };
    let pairs: Vec<(&Expr, &Expr)> = left.iter().zip(right).collect();
    Ok(match op {
        BinOp::Eq | BinOp::Ne => {
            let joined = if op == BinOp::Eq { BinOp::And } else { BinOp::Or };
            let mut it = pairs.iter().map(|(l, r)| bin(op, l, r));
            let first = it.next().expect("not empty");
            it.fold(first, |acc, e| Expr::Binary { op: joined, left: acc.boxed(), right: e.boxed() })
        }
        BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
            let strict = match op {
                BinOp::Le => BinOp::Lt,
                BinOp::Ge => BinOp::Gt,
                o => o,
            };
            let (last_l, last_r) = pairs[pairs.len() - 1];
            let mut out = bin(op, last_l, last_r);
            for (l, r) in pairs[..pairs.len() - 1].iter().rev() {
                let tie = Expr::Binary { op: BinOp::And, left: bin(BinOp::Eq, l, r).boxed(), right: out.boxed() };
                out = Expr::Binary { op: BinOp::Or, left: bin(strict, l, r).boxed(), right: tie.boxed() };
            }
            out
        }
        _ => return Err("this comparison of rows".into()),
    })
}

/// LIKE pattern `p` whose escape character is `e` (none when empty),
/// written with `\\` as its escape.
fn like_escaped(p: &str, e: &str) -> Result<String, String> {
    let mut chars = e.chars();
    let esc = chars.next();
    if chars.next().is_some() {
        return Err("invalid escape string: it must be empty or one character".into());
    }
    let mut out = String::with_capacity(p.len() + 4);
    let mut it = p.chars();
    while let Some(c) = it.next() {
        if Some(c) == esc {
            match it.next() {
                Some(n) => {
                    out.push('\\');
                    out.push(n);
                }
                None => return Err("LIKE pattern must not end with escape character".into()),
            }
        } else if c == '\\' {
            out.push_str("\\\\");
        } else {
            out.push(c);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod like_escape_tests {
    use super::like_escaped;

    #[test]
    fn an_escape_becomes_a_backslash() {
        assert_eq!(like_escaped("1!_%", "!").unwrap(), "1\\_%");
        assert_eq!(like_escaped("a\\b%", "").unwrap(), "a\\\\b%");
        assert_eq!(like_escaped("50#%", "#").unwrap(), "50\\%");
        assert!(like_escaped("x!", "!").is_err());
    }
}

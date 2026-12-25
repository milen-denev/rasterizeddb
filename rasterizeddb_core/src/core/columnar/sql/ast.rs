//! The SELECT language as a tree (plan §3.5): what the parser builds and the
//! binder reads. Names are kept as written; the binder folds case.

#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub with: Vec<Cte>,
    pub body: SetExpr,
    pub order_by: Vec<OrderItem>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Cte {
    pub name: Ident,
    pub columns: Vec<Ident>,
    pub query: Query,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SetExpr {
    Select(Box<Select>),
    SetOp { op: SetOp, all: bool, left: Box<SetExpr>, right: Box<SetExpr> },
    Query(Box<Query>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetOp {
    Union,
    Intersect,
    Except,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Select {
    pub distinct: bool,
    /// `DISTINCT ON (…)`: the first row of each of these.
    pub distinct_on: Vec<Expr>,
    pub items: Vec<SelectItem>,
    pub from: Vec<TableRef>,
    pub selection: Option<Expr>,
    pub group_by: Vec<Expr>,
    /// `ROLLUP`, `CUBE`, `GROUPING SETS`: the sets to group by, each as
    /// places in `group_by`. `None` is the one set of them all.
    pub sets: Option<Vec<Vec<usize>>>,
    /// `GROUP BY ALL`: by every item that is no aggregate.
    pub group_all: bool,
    pub having: Option<Expr>,
    /// `QUALIFY`: which rows stay after the windows.
    pub qualify: Option<Expr>,
}

impl Select {
    /// Every expression but the items' and those of FROM.
    pub fn clauses(&self) -> impl Iterator<Item = &Expr> {
        self.selection.iter().chain(&self.group_by).chain(&self.having).chain(&self.qualify).chain(&self.distinct_on)
    }

    /// Whether it has none of `DISTINCT ON`, `QUALIFY` and `GROUP BY ALL`.
    pub fn plain(&self) -> bool {
        self.distinct_on.is_empty() && self.qualify.is_none() && !self.group_all
    }
}

/// The name of the expression `ORDER BY ALL` is read as, which no column
/// can have: every output column, from left to right.
pub const ALL_COLUMNS: &str = "\u{0}all";

#[derive(Clone, Debug, PartialEq)]
pub enum SelectItem {
    /// `*` or `t.*`, without some columns (`EXCLUDE`) and with others
    /// computed in their place (`REPLACE`).
    Wildcard { of: Option<Ident>, exclude: Vec<Ident>, replace: Vec<(Expr, Ident)> },
    Expr { expr: Expr, alias: Option<Ident> },
}

#[derive(Clone, Debug, PartialEq)]
pub enum TableRef {
    Table { name: Ident, alias: Option<Ident> },
    Derived { query: Box<Query>, alias: Ident, columns: Vec<Ident> },
    Join { left: Box<TableRef>, right: Box<TableRef>, kind: JoinKind, on: Option<Expr> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    Cross,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OrderItem {
    pub expr: Expr,
    pub desc: bool,
    /// `NULLS FIRST` / `NULLS LAST` as written; `None` is PostgreSQL's
    /// default (NULLs largest).
    pub nulls_first: Option<bool>,
}

/// An identifier: its text and whether it was double-quoted (a quoted name
/// keeps its case).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Ident {
    pub text: String,
    pub quoted: bool,
}

impl Ident {
    pub fn new(text: &str) -> Ident {
        Ident { text: text.to_string(), quoted: false }
    }

    /// The name as the catalogue stores it: folded to lower case unless quoted.
    pub fn folded(&self) -> String {
        if self.quoted { self.text.clone() } else { self.text.to_ascii_lowercase() }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Literal {
    /// A whole number, as written.
    Int(i128),
    /// A number with a fraction or exponent, as written.
    Number(String),
    /// A `double precision` value: never written, a subquery's answer.
    Float(f64),
    Str(String),
    Bool(bool),
    Null,
    /// `DATE '…'`.
    Date(String),
    /// `TIMESTAMP '…'`.
    Timestamp(String),
    /// `INTERVAL '3' MONTH`, `INTERVAL '90 days'`: months and days apart,
    /// as PostgreSQL keeps them.
    Interval { months: i64, days: i64, micros: i64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
    Concat,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnOp {
    Neg,
    Not,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Expr {
    Column { qualifier: Option<Ident>, name: Ident },
    Literal(Literal),
    Unary { op: UnOp, expr: Box<Expr> },
    Binary { op: BinOp, left: Box<Expr>, right: Box<Expr> },
    Between { expr: Box<Expr>, low: Box<Expr>, high: Box<Expr>, negated: bool },
    InList { expr: Box<Expr>, list: Vec<Expr>, negated: bool },
    InSubquery { expr: Box<Expr>, query: Box<Query>, negated: bool },
    Exists { query: Box<Query>, negated: bool },
    Subquery(Box<Query>),
    Like { expr: Box<Expr>, pattern: Box<Expr>, negated: bool, case_insensitive: bool },
    IsNull { expr: Box<Expr>, negated: bool },
    Case { operand: Option<Box<Expr>>, whens: Vec<(Expr, Expr)>, otherwise: Option<Box<Expr>> },
    Cast { expr: Box<Expr>, ty: TypeName },
    Extract { field: String, expr: Box<Expr> },
    Substring { expr: Box<Expr>, from: Option<Box<Expr>>, len: Option<Box<Expr>> },
    Function { name: String, args: Vec<Expr>, distinct: bool, star: bool },
    /// `f(…) OVER (PARTITION BY … ORDER BY … frame)`.
    Window { func: Box<Expr>, partition: Vec<Expr>, order: Vec<OrderItem>, frame: Frame },
}

/// A window's frame: the rows around each row its function reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame {
    /// `ROWS`: counted in rows. `RANGE` otherwise, whose current row is all
    /// the rows equal to it in the window's order.
    pub rows: bool,
    pub start: Bound,
    pub end: Bound,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bound {
    /// Unbounded, before or after by which end it is.
    All,
    /// So many rows after the current one (before it when negative).
    Rows(i64),
}

/// A type as written in a cast: its name, upper-cased, and modifiers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypeName {
    pub name: String,
    pub modifiers: Vec<i64>,
}

impl Expr {
    pub fn boxed(self) -> Box<Expr> {
        Box::new(self)
    }

    /// Calls `f` on this expression and every expression under it, not
    /// descending into subqueries.
    pub fn walk(&self, f: &mut dyn FnMut(&Expr)) {
        crate::core::stack_limit::must();
        f(self);
        match self {
            Expr::Column { .. } | Expr::Literal(_) | Expr::Exists { .. } | Expr::Subquery(_) => {}
            Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } | Expr::Cast { expr, .. } | Expr::Extract { expr, .. } => {
                expr.walk(f)
            }
            Expr::InSubquery { expr, .. } => expr.walk(f),
            Expr::Binary { left, right, .. } => {
                left.walk(f);
                right.walk(f);
            }
            Expr::Between { expr, low, high, .. } => {
                expr.walk(f);
                low.walk(f);
                high.walk(f);
            }
            Expr::InList { expr, list, .. } => {
                expr.walk(f);
                for e in list {
                    e.walk(f);
                }
            }
            Expr::Like { expr, pattern, .. } => {
                expr.walk(f);
                pattern.walk(f);
            }
            Expr::Case { operand, whens, otherwise } => {
                if let Some(o) = operand {
                    o.walk(f);
                }
                for (w, t) in whens {
                    w.walk(f);
                    t.walk(f);
                }
                if let Some(o) = otherwise {
                    o.walk(f);
                }
            }
            Expr::Substring { expr, from, len } => {
                expr.walk(f);
                if let Some(e) = from {
                    e.walk(f);
                }
                if let Some(e) = len {
                    e.walk(f);
                }
            }
            Expr::Function { args, .. } => {
                for a in args {
                    a.walk(f);
                }
            }
            // What its function reads; the call itself is the window's, not
            // an aggregate of the query's.
            Expr::Window { func, partition, order, .. } => {
                if let Expr::Function { args, .. } = &**func {
                    args.iter().for_each(|a| a.walk(f));
                }
                for e in partition.iter().chain(order.iter().map(|o| &o.expr)) {
                    e.walk(f);
                }
            }
        }
    }

    /// The expressions directly under this one, not those of a subquery.
    pub fn children_mut(&mut self) -> Vec<&mut Expr> {
        match self {
            Expr::Column { .. } | Expr::Literal(_) | Expr::Exists { .. } | Expr::Subquery(_) => Vec::new(),
            Expr::Unary { expr, .. }
            | Expr::IsNull { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::Extract { expr, .. }
            | Expr::InSubquery { expr, .. } => vec![expr],
            Expr::Binary { left, right, .. } => vec![left, right],
            Expr::Between { expr, low, high, .. } => vec![expr, low, high],
            Expr::InList { expr, list, .. } => std::iter::once(&mut **expr).chain(list).collect(),
            Expr::Like { expr, pattern, .. } => vec![expr, pattern],
            Expr::Case { operand, whens, otherwise } => {
                let mut out: Vec<&mut Expr> = operand.iter_mut().map(|o| &mut **o).collect();
                for (w, t) in whens {
                    out.extend([w, t]);
                }
                out.extend(otherwise.iter_mut().map(|o| &mut **o));
                out
            }
            Expr::Substring { expr, from, len } => {
                let rest = from.iter_mut().chain(len).map(|e| &mut **e);
                std::iter::once(&mut **expr).chain(rest).collect()
            }
            Expr::Function { args, .. } => args.iter_mut().collect(),
            Expr::Window { func, partition, order, .. } => {
                let mut out = func.children_mut();
                out.extend(partition);
                out.extend(order.iter_mut().map(|o| &mut o.expr));
                out
            }
        }
    }

    /// Whether the expression holds a subquery anywhere.
    pub fn has_subquery(&self) -> bool {
        let mut found = false;
        self.walk(&mut |e| {
            if matches!(e, Expr::Exists { .. } | Expr::Subquery(_) | Expr::InSubquery { .. }) {
                found = true;
            }
        });
        found
    }
}

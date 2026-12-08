//! Deeply nested queries. Every relation exposes the same three columns —
//! `k` (an integer key, may be NULL), `v` (an integer), `s` (text) — so any
//! relation can stand wherever another can: under a derived table, on
//! either side of a join, in a set operation, a CTE, a correlated EXISTS.
//! Nesting several levels exercises the planner's pushdowns, the derived-table
//! and CTE materialisation, join reordering and the NULL handling of each.

use crate::sqlgen::{Gen, Scope, Stmt};

impl Gen {
    fn alias(&mut self, p: &str) -> String {
        self.sub_id += 1;
        format!("{p}{}", self.sub_id)
    }

    /// A condition over a relation's columns, by alias.
    fn rcond(&mut self, r: &str, depth: u32) -> String {
        let d = depth.saturating_sub(1);
        match self.rng.below(if depth == 0 { 9 } else { 14 }) {
            0 => format!("{r}.v {} {}", self.cmp(), self.small_lit()),
            1 => format!("{r}.k {} {}", self.cmp(), self.rng.range(0, 70)),
            2 => format!("{r}.s {} {}", self.cmp(), self.str_lit()),
            3 => {
                let not = if self.rng.chance(40) { "NOT " } else { "" };
                format!("{r}.{} IS {not}NULL", self.rng.pick(&["k", "v", "s"]))
            }
            4 => {
                let pat = self.rng.pick(&["'a%'", "'%an%'", "'_i%'", "'%e'", "'%'"]).to_string();
                format!("{r}.s LIKE {pat}")
            }
            5 => format!("({r}.v + {r}.k) {} {}", self.cmp(), self.small_lit()),
            // Arithmetic around a CASE, parenthesised: the CASE's own
            // comparison once made the group read as a predicate.
            6 => format!(
                "({r}.v {} CASE WHEN {r}.k {} {} THEN {r}.k ELSE {} END) {} {}",
                self.rng.pick(&["+", "-", "*"]),
                self.cmp(),
                self.rng.range(0, 60),
                self.small_lit(),
                self.cmp(),
                self.small_lit()
            ),
            7 => {
                let (lo, hi) = (self.rng.range(-50, 10), self.rng.range(0, 60));
                let not = if self.rng.chance(30) { "NOT " } else { "" };
                format!("{r}.v {not}BETWEEN {lo} AND {hi}")
            }
            // A term over literals only, true or false for every row.
            8 => format!("ABS({}) {} {}", self.small_lit(), self.cmp(), self.small_lit()),
            9 => format!("({} AND {})", self.rcond(r, d), self.rcond(r, d)),
            10 => format!("({} OR {})", self.rcond(r, d), self.rcond(r, d)),
            11 => format!("NOT ({})", self.rcond(r, d)),
            12 => {
                let w = self.alias("w");
                let not = if self.rng.chance(35) { "NOT " } else { "" };
                format!("{r}.k {not}IN (SELECT {w}.t1id FROM «t2» AS {w} WHERE {w}.t1id IS NOT NULL AND {w}.v {} {})", self.cmp(), self.small_lit())
            }
            _ => {
                let w = self.alias("w");
                let not = if self.rng.chance(35) { "NOT " } else { "" };
                format!("{not}EXISTS (SELECT 1 FROM «t2» AS {w} WHERE {w}.t1id = {r}.k AND {w}.v {} {r}.v)", self.cmp())
            }
        }
    }

    /// A relation `(k, v, s)` as a SELECT, nested up to `depth` levels.
    pub(crate) fn relation(&mut self, depth: u32) -> String {
        if depth == 0 || self.rng.chance(20) {
            return self.base_relation();
        }
        let d = depth - 1;
        match self.rng.below(10) {
            0 | 1 => {
                let r = self.alias("r");
                let inner = self.relation(d);
                let v = match self.rng.below(7) {
                    0 => format!("{r}.v"),
                    1 => format!("({r}.v + {})", self.small_lit()),
                    2 => format!("COALESCE({r}.v, {})", self.small_lit()),
                    3 => format!("({r}.v - CASE WHEN {} THEN {r}.k ELSE {} END)", self.rcond(&r, 1), self.small_lit()),
                    4 => format!("ABS({r}.v - COALESCE({r}.k, 0))"),
                    5 => format!(
                        "CASE WHEN {r}.v IS NULL THEN NULL WHEN {r}.v {} {} THEN ({r}.v * 2) ELSE (CASE WHEN {r}.k IS NULL THEN 0 ELSE {r}.k END + {r}.v) END",
                        self.cmp(),
                        self.small_lit()
                    ),
                    _ => format!("CASE WHEN {} THEN {r}.v ELSE {r}.k END", self.rcond(&r, 1)),
                };
                let s = match self.rng.below(3) {
                    0 => format!("{r}.s"),
                    1 => format!("LOWER({r}.s)"),
                    _ => format!("COALESCE({r}.s, {})", self.str_lit()),
                };
                let wh = self.rcond(&r, 2);
                format!("SELECT {r}.k AS k, {v} AS v, {s} AS s FROM ({inner}) AS {r} WHERE {wh}")
            }
            2 | 3 => {
                let (a, b) = (self.alias("a"), self.alias("b"));
                let left = self.relation(d);
                let right = self.relation(d);
                let kind = if self.rng.chance(40) { "LEFT JOIN" } else { "INNER JOIN" };
                let extra = if self.rng.chance(30) { format!(" AND {a}.v {} {b}.v", self.cmp()) } else { String::new() };
                let v = match self.rng.below(3) {
                    0 => format!("COALESCE({b}.v, {a}.v)"),
                    1 => format!("({a}.v - COALESCE({b}.v, 0))"),
                    _ => format!("{a}.v"),
                };
                let s = if self.rng.chance(50) { format!("{b}.s") } else { format!("{a}.s") };
                let wh = if self.rng.chance(50) { format!(" WHERE {}", self.rcond(&a, 1)) } else { String::new() };
                format!("SELECT {a}.k AS k, {v} AS v, {s} AS s FROM ({left}) AS {a} {kind} ({right}) AS {b} ON {b}.k = {a}.k{extra}{wh}")
            }
            4 | 5 => {
                let r = self.alias("r");
                let inner = self.relation(d);
                let agg = match self.rng.below(4) {
                    0 => format!("SUM({r}.v)"),
                    1 => format!("COUNT({r}.v)"),
                    2 => format!("MAX({r}.v)"),
                    _ => format!("COUNT(DISTINCT {r}.s)"),
                };
                let s = self.rng.pick(&["MAX", "MIN"]).to_string();
                let having = match self.rng.below(3) {
                    0 => format!(" HAVING COUNT(*) > {}", self.rng.range(0, 3)),
                    1 => format!(" HAVING SUM({r}.v) {} {}", self.cmp(), self.small_lit()),
                    _ => String::new(),
                };
                let wh = if self.rng.chance(40) { format!(" WHERE {}", self.rcond(&r, 1)) } else { String::new() };
                format!("SELECT {r}.k AS k, {agg} AS v, {s}({r}.s) AS s FROM ({inner}) AS {r}{wh} GROUP BY {r}.k{having}")
            }
            6 => {
                let u = self.alias("u");
                let left = self.relation(d);
                let right = self.relation(d);
                let op = self.rng.pick(&["UNION", "UNION ALL", "INTERSECT", "EXCEPT"]).to_string();
                format!("SELECT {u}.k AS k, {u}.v AS v, {u}.s AS s FROM ({left} {op} {right}) AS {u}")
            }
            7 => {
                let r = self.alias("r");
                let inner = self.relation(d);
                let w = match self.rng.below(3) {
                    0 => format!("COUNT(*) OVER (PARTITION BY {r}.s)"),
                    1 => format!("MAX({r}.v) OVER (PARTITION BY {r}.k)"),
                    _ => format!("SUM({r}.v) OVER (PARTITION BY {r}.s)"),
                };
                format!("SELECT {r}.k AS k, {w} AS v, {r}.s AS s FROM ({inner}) AS {r}")
            }
            8 => {
                let (r, z) = (self.alias("r"), self.alias("z"));
                let inner = self.relation(d);
                let agg = self.rng.pick(&["COUNT(*)", "MAX(", "MIN(", "SUM("]).to_string();
                let sub = if agg == "COUNT(*)" { agg } else { format!("{agg}{z}.v)") };
                format!("SELECT {r}.k AS k, (SELECT {sub} FROM «t2» AS {z} WHERE {z}.t1id = {r}.k) AS v, {r}.s AS s FROM ({inner}) AS {r}")
            }
            _ => {
                // Correlated EXISTS against another nested relation.
                let (r, e) = (self.alias("r"), self.alias("e"));
                let inner = self.relation(d);
                let other = self.relation(d.saturating_sub(1));
                let not = if self.rng.chance(35) { "NOT " } else { "" };
                format!(
                    "SELECT {r}.k AS k, {r}.v AS v, {r}.s AS s FROM ({inner}) AS {r} WHERE {not}EXISTS (SELECT 1 FROM ({other}) AS {e} WHERE {e}.k = {r}.k AND {})",
                    self.rcond(&e, 1)
                )
            }
        }
    }

    fn base_relation(&mut self) -> String {
        if self.rng.chance(65) {
            let x = self.alias("x");
            let sc = Scope { x: x.clone(), y: None, subqueries: true, depth: 1 };
            let v = self.int_small(&sc);
            let s = self.str_expr(&sc);
            let wh = if self.rng.chance(60) { format!(" WHERE {}", self.cond(&sc)) } else { String::new() };
            format!("SELECT {x}.id AS k, {v} AS v, {s} AS s FROM «t1» AS {x}{wh}")
        } else {
            let w = self.alias("w");
            let wh = if self.rng.chance(50) { format!(" WHERE {w}.v {} {}", self.cmp(), self.small_lit()) } else { String::new() };
            format!("SELECT {w}.t1id AS k, {w}.v AS v, {w}.s AS s FROM «t2» AS {w}{wh}")
        }
    }

    /// A whole query over nested relations.
    pub fn crazy(&mut self) -> Stmt {
        self.sub_id = 0;
        let depth = self.rng.range(2, 4) as u32;
        match self.rng.below(6) {
            0 | 1 => {
                let q = self.alias("q");
                let rel = self.relation(depth);
                let wh = self.rcond(&q, 2);
                Stmt::plain(format!("SELECT {q}.k, {q}.v, {q}.s FROM ({rel}) AS {q} WHERE {wh}"), "crazy-rows")
            }
            2 => {
                let q = self.alias("q");
                let rel = self.relation(depth);
                Stmt::plain(
                    format!(
                        "SELECT COUNT(*) AS n, SUM({q}.v) AS sv, MIN({q}.s) AS ms, COUNT(DISTINCT {q}.k) AS dk, MAX({q}.k) AS mk FROM ({rel}) AS {q}"
                    ),
                    "crazy-agg",
                )
            }
            3 => {
                // A CTE chain: each step reads the one before, the last joins the first.
                let c1 = self.relation(depth - 1);
                let c2_cond = self.rcond("c1", 1);
                let c3_cond = self.rcond("c2", 1);
                Stmt::plain(
                    format!(
                        "WITH c1 AS ({c1}), c2 AS (SELECT c1.k AS k, SUM(c1.v) AS v, MAX(c1.s) AS s FROM c1 WHERE {c2_cond} GROUP BY c1.k), \
                         c3 AS (SELECT c2.k AS k, c2.v AS v, c2.s AS s FROM c2 WHERE {c3_cond}) \
                         SELECT c3.k, c3.v, c1.s, c1.v AS v1 FROM c3 INNER JOIN c1 ON c1.k = c3.k"
                    ),
                    "crazy-cte",
                )
            }
            4 => {
                let q = self.alias("q");
                let rel = self.relation(depth);
                let having = format!("HAVING COUNT(*) {} {}", self.rng.pick(&[">", ">=", "<"]), self.rng.range(0, 4));
                Stmt::plain(
                    format!("SELECT {q}.s, COUNT(*) AS n, SUM({q}.v) AS sv, COUNT({q}.k) AS ck FROM ({rel}) AS {q} GROUP BY {q}.s {having}"),
                    "crazy-group",
                )
            }
            _ => {
                // Two nested relations compared through a scalar subquery.
                let (q, p) = (self.alias("q"), self.alias("p"));
                let a = self.relation(depth - 1);
                let b = self.relation(depth - 1);
                Stmt::plain(
                    format!(
                        "SELECT {q}.k, {q}.v FROM ({a}) AS {q} WHERE {q}.v {} (SELECT MAX({p}.v) FROM ({b}) AS {p} WHERE {p}.k = {q}.k)",
                        self.cmp()
                    ),
                    "crazy-scalar",
                )
            }
        }
    }
}

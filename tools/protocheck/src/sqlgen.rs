//! A random SQL generator over a grammar every dialect reads the same way.
//!
//! Text is produced once with markers and rendered per dialect:
//! `«t1»`/`«t2»` (the target's own tables), `«len»` (character length),
//! `«begin»`/`«commit»`/`«rollback»`. A row limit is kept outside the text and
//! rendered as `LIMIT n` or `TOP n`.
//!
//! What is left out on purpose, because the dialects really differ there:
//! `/` and `%`, `||`, CONCAT over NULL, AVG, floats, NULL ordering, string
//! comparisons across case, trailing spaces, SET of two columns that read each
//! other (MySQL assigns left to right), subqueries on the table a DML writes.

use crate::conn::Dialect;

pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed ^ 0x9E37_79B9_7F4A_7C15)
    }
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    pub fn range(&mut self, lo: i64, hi: i64) -> i64 {
        lo + (self.next() % ((hi - lo + 1) as u64)) as i64
    }
    pub fn chance(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }
    pub fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.below(xs.len() as u64) as usize]
    }
}

pub const WORDS: &[&str] = &[
    "apple", "banana", "cherry", "date", "elder", "fig", "grape", "kiwi", "lemon", "mango", "app",
    "ban", "x", "", "kiwis", "zz",
];

/// One statement, before rendering.
#[derive(Clone, Debug)]
pub struct Stmt {
    /// `SELECT` or `SELECT DISTINCT` for a query that takes a limit; the rest
    /// of the text follows in `body`.
    pub head: String,
    pub body: String,
    pub limit: Option<u32>,
    /// Whether the answer's row order is defined (compare as a list).
    pub ordered: bool,
    pub kind: &'static str,
}

impl Stmt {
    pub(crate) fn plain(text: String, kind: &'static str) -> Stmt {
        Stmt { head: String::new(), body: text, limit: None, ordered: false, kind }
    }
    pub fn render(&self, d: Dialect, suffix: &str) -> String {
        let mut s = match (self.limit, d) {
            (Some(n), Dialect::Ms) => format!("{} TOP {} {}", self.head, n, self.body),
            (Some(n), _) => format!("{} {} LIMIT {}", self.head, self.body, n),
            (None, _) if self.head.is_empty() => self.body.clone(),
            (None, _) => format!("{} {}", self.head, self.body),
        };
        s = s.replace("«t1»", &format!("t1_{suffix}")).replace("«t2»", &format!("t2_{suffix}"));
        s = s.replace(
            "«len»",
            match d {
                Dialect::Pg => "LENGTH",
                Dialect::My => "CHAR_LENGTH",
                Dialect::Ms => "LEN",
            },
        );
        let (b, c, r) = match d {
            Dialect::Pg => ("BEGIN", "COMMIT", "ROLLBACK"),
            Dialect::My => ("START TRANSACTION", "COMMIT", "ROLLBACK"),
            Dialect::Ms => ("BEGIN TRANSACTION", "COMMIT TRANSACTION", "ROLLBACK TRANSACTION"),
        };
        s.replace("«begin»", b).replace("«commit»", c).replace("«rollback»", r)
    }
}

/// The names a generated expression may use.
#[derive(Clone)]
pub(crate) struct Scope {
    /// Alias of t1 (`x`, or `«t1»` itself in DML).
    pub(crate) x: String,
    /// Alias of t2 when joined.
    pub(crate) y: Option<String>,
    /// Subqueries over t2 allowed (not in DML on t2).
    pub(crate) subqueries: bool,
    /// Depth budget.
    pub(crate) depth: u32,
}

impl Scope {
    pub(crate) fn deeper(&self) -> Scope {
        let mut s = self.clone();
        s.depth = s.depth.saturating_sub(1);
        s
    }
}

pub struct Gen {
    pub rng: Rng,
    pub(crate) sub_id: u32,
    /// When set, small integer literals become `«pN»` markers whose values
    /// are kept here (`cache` mode).
    pub params: Option<Vec<i64>>,
    /// Percentage of queries drawn from the nested generator (`crazy.rs`).
    pub crazy_pct: u64,
}

impl Gen {
    pub fn new(seed: u64) -> Gen {
        Gen { rng: Rng::new(seed), sub_id: 0, params: None, crazy_pct: 0 }
    }

    // ---------- data ----------

    pub fn setup(&mut self) -> Vec<Stmt> {
        let mut v = vec![
            Stmt::plain("DROP TABLE IF EXISTS «t1»".into(), "ddl"),
            Stmt::plain("DROP TABLE IF EXISTS «t2»".into(), "ddl"),
            Stmt::plain(
                "CREATE TABLE «t1» (id INT NOT NULL PRIMARY KEY, a INT, b BIGINT, c DECIMAL(12,3), s VARCHAR(20), g INT)".into(),
                "ddl",
            ),
            Stmt::plain(
                "CREATE TABLE «t2» (id INT NOT NULL PRIMARY KEY, t1id INT, v INT, s VARCHAR(20))".into(),
                "ddl",
            ),
        ];
        let mut rows = Vec::new();
        for id in 1..=60 {
            rows.push(self.t1_row(id));
        }
        for chunk in rows.chunks(20) {
            v.push(Stmt::plain(format!("INSERT INTO «t1» (id, a, b, c, s, g) VALUES {}", chunk.join(", ")), "load"));
        }
        let mut rows = Vec::new();
        for id in 1..=80 {
            let t1id = self.null_or(15, |g| g.rng.range(1, 70).to_string());
            let v_ = self.null_or(15, |g| g.rng.range(-30, 30).to_string());
            let s = self.null_or(15, |g| g.str_lit());
            rows.push(format!("({id}, {t1id}, {v_}, {s})"));
        }
        for chunk in rows.chunks(20) {
            v.push(Stmt::plain(format!("INSERT INTO «t2» (id, t1id, v, s) VALUES {}", chunk.join(", ")), "load"));
        }
        v
    }

    pub(crate) fn t1_row(&mut self, id: i64) -> String {
        let a = self.null_or(15, |g| g.rng.range(-20, 20).to_string());
        let b = self.null_or(15, |g| {
            if g.rng.chance(30) { g.rng.range(-1_000_000_000_000, 1_000_000_000_000).to_string() } else { g.rng.range(-500, 500).to_string() }
        });
        let c = self.null_or(15, |g| g.dec_lit());
        let s = self.null_or(15, |g| g.str_lit());
        let gg = self.null_or(10, |g| g.rng.range(0, 5).to_string());
        format!("({id}, {a}, {b}, {c}, {s}, {gg})")
    }

    pub(crate) fn null_or(&mut self, pct: u64, f: impl FnOnce(&mut Gen) -> String) -> String {
        if self.rng.chance(pct) { "NULL".into() } else { f(self) }
    }

    pub(crate) fn str_lit(&mut self) -> String {
        format!("'{}'", self.rng.pick(WORDS))
    }

    pub(crate) fn dec_lit(&mut self) -> String {
        // Multiples of 1/8 between -100 and 100: exact in every decimal type.
        let eighths = self.rng.range(-800, 800);
        let v = eighths as f64 / 8.0;
        format!("{v:.3}")
    }

    pub(crate) fn small_lit(&mut self) -> String {
        let v = if self.rng.chance(85) { self.rng.range(-9, 9) } else { self.rng.range(10, 999) };
        if self.params.is_some() && self.rng.chance(60) {
            let p = self.params.as_mut().unwrap();
            p.push(v);
            return format!("«p{}»", p.len());
        }
        if v < 0 { format!("({v})") } else { v.to_string() }
    }

    // ---------- expressions ----------

    pub(crate) fn col_small(&mut self, sc: &Scope) -> String {
        let mut cols = vec![format!("{}.a", sc.x), format!("{}.g", sc.x), format!("{}.id", sc.x)];
        if let Some(y) = &sc.y {
            cols.push(format!("{y}.v"));
            cols.push(format!("{y}.id"));
            cols.push(format!("{y}.t1id"));
        }
        self.rng.pick(&cols).clone()
    }

    /// An integer expression whose magnitude stays far below 2^31.
    pub(crate) fn int_small(&mut self, sc: &Scope) -> String {
        if sc.depth == 0 {
            return if self.rng.chance(70) { self.col_small(sc) } else { self.small_lit() };
        }
        let d = sc.deeper();
        match self.rng.below(12) {
            0..=2 => self.col_small(sc),
            3 => self.small_lit(),
            4 => format!("({} + {})", self.int_small(&d), self.int_small(&d)),
            5 => format!("({} - {})", self.int_small(&d), self.int_small(&d)),
            6 => format!("ABS({})", self.int_small(&d)),
            7 => format!("COALESCE({}, {})", self.int_small(&d), self.int_small(&d)),
            8 => format!("NULLIF({}, {})", self.int_small(&d), self.int_small(&d)),
            9 => format!("CASE WHEN {} THEN {} ELSE {} END", self.cond(&d), self.int_small(&d), self.int_small(&d)),
            10 => format!("«len»({})", self.str_expr(&d)),
            _ => {
                if sc.subqueries && self.rng.chance(50) {
                    let (y2, sub) = self.sub_alias();
                    let agg = self.rng.pick(&["MAX", "MIN", "COUNT", "SUM"]).to_string();
                    format!("(SELECT {agg}({y2}.v) FROM «t2» AS {y2} WHERE {y2}.t1id = {}.id{})", sc.x, sub)
                } else {
                    format!("(-{})", self.int_small(&d))
                }
            }
        }
    }

    /// Any integer expression, including BIGINT and products (which may overflow
    /// on purpose, rarely).
    pub(crate) fn int_expr(&mut self, sc: &Scope) -> String {
        let d = sc.deeper();
        match self.rng.below(10) {
            0..=4 => self.int_small(sc),
            5 => format!("({} * {})", self.int_small(&d), self.int_small(&d)),
            6 => format!("{}.b", sc.x),
            7 => format!("({}.b + {})", sc.x, self.int_small(&d)),
            8 => format!("({}.b * {})", sc.x, self.rng.range(-5, 5)),
            _ => {
                if self.rng.chance(15) {
                    format!("({x}.b * {x}.b)", x = sc.x)
                } else {
                    format!("COALESCE({}.b, {})", sc.x, self.int_small(&d))
                }
            }
        }
    }

    pub(crate) fn dec_expr(&mut self, sc: &Scope) -> String {
        let d = sc.deeper();
        match self.rng.below(7) {
            0 | 1 => format!("{}.c", sc.x),
            2 => format!("({}.c + {})", sc.x, self.int_small(&d)),
            3 => format!("({}.c * {})", sc.x, self.rng.range(-4, 4)),
            4 => format!("ROUND({}.c, {})", sc.x, self.rng.range(0, 2)),
            5 => format!("ABS({}.c)", sc.x),
            _ => format!("({}.c - {})", sc.x, self.dec_lit()),
        }
    }

    pub(crate) fn str_col(&mut self, sc: &Scope) -> String {
        match &sc.y {
            Some(y) if self.rng.chance(40) => format!("{y}.s"),
            _ => format!("{}.s", sc.x),
        }
    }

    pub(crate) fn str_expr(&mut self, sc: &Scope) -> String {
        if sc.depth == 0 {
            return self.str_col(sc);
        }
        let d = sc.deeper();
        match self.rng.below(8) {
            0..=2 => self.str_col(sc),
            3 => self.str_lit(),
            4 => format!("LOWER({})", self.str_expr(&d)),
            5 => format!("SUBSTRING({}, {}, {})", self.str_expr(&d), self.rng.range(1, 3), self.rng.range(1, 4)),
            6 => format!("CONCAT(COALESCE({}, ''), {})", self.str_expr(&d), self.str_lit()),
            _ => format!("COALESCE({}, {})", self.str_expr(&d), self.str_lit()),
        }
    }

    pub(crate) fn cmp(&mut self) -> &'static str {
        *self.rng.pick(&["=", "<>", "<", "<=", ">", ">="])
    }

    pub(crate) fn sub_alias(&mut self) -> (String, String) {
        self.sub_id += 1;
        let y2 = format!("y{}", self.sub_id);
        let extra = if self.rng.chance(40) {
            format!(" AND {y2}.v {} {}", self.cmp(), self.small_lit())
        } else {
            String::new()
        };
        (y2, extra)
    }

    pub(crate) fn cond(&mut self, sc: &Scope) -> String {
        if sc.depth == 0 {
            return format!("{} {} {}", self.col_small(sc), self.cmp(), self.small_lit());
        }
        let d = sc.deeper();
        match self.rng.below(16) {
            0..=2 => format!("{} {} {}", self.int_small(&d), self.cmp(), self.int_small(&d)),
            3 => format!("{} {} {}", self.int_expr(&d), self.cmp(), self.int_small(&d)),
            4 => format!("{} {} {}", self.dec_expr(&d), self.cmp(), self.dec_lit()),
            5 => {
                // Lower-case only on both sides: every collation agrees.
                let s = if self.rng.chance(50) { self.str_col(&d) } else { format!("LOWER({})", self.str_col(&d)) };
                format!("{s} {} {}", self.cmp(), self.str_lit())
            }
            6 => {
                let pat = self.rng.pick(&["'a%'", "'%an%'", "'_i%'", "'%e'", "'%'", "'ki_i'"]).to_string();
                let not = if self.rng.chance(25) { "NOT " } else { "" };
                format!("{} {not}LIKE {pat}", self.str_col(&d))
            }
            7 => {
                let what = match self.rng.below(4) {
                    0 => self.str_col(&d),
                    1 => format!("{}.c", sc.x),
                    2 => format!("{}.b", sc.x),
                    _ => self.col_small(&d),
                };
                let not = if self.rng.chance(40) { "NOT " } else { "" };
                format!("{what} IS {not}NULL")
            }
            8 => {
                let lo = self.rng.range(-10, 5);
                let not = if self.rng.chance(25) { "NOT " } else { "" };
                format!("{} {not}BETWEEN {lo} AND {}", self.int_small(&d), lo + self.rng.range(0, 12))
            }
            9 => {
                let n = self.rng.range(1, 4);
                let mut items: Vec<String> = (0..n).map(|_| self.small_lit()).collect();
                if self.rng.chance(15) {
                    items.push("NULL".into());
                }
                let not = if self.rng.chance(35) { "NOT " } else { "" };
                format!("{} {not}IN ({})", self.int_small(&d), items.join(", "))
            }
            10 if sc.subqueries => {
                let (y2, extra) = self.sub_alias();
                let not = if self.rng.chance(35) { "NOT " } else { "" };
                format!("{not}EXISTS (SELECT 1 FROM «t2» AS {y2} WHERE {y2}.t1id = {}.id{extra})", sc.x)
            }
            11 if sc.subqueries => {
                let (y2, extra) = self.sub_alias();
                let not = if self.rng.chance(35) { "NOT " } else { "" };
                let col = if self.rng.chance(50) { format!("{}.id", sc.x) } else { format!("{}.a", sc.x) };
                format!("{col} {not}IN (SELECT {y2}.t1id FROM «t2» AS {y2} WHERE {y2}.v IS NOT NULL{extra})")
            }
            12 => format!("NOT ({})", self.cond(&d)),
            13 => format!("({} AND {})", self.cond(&d), self.cond(&d)),
            14 => format!("({} OR {})", self.cond(&d), self.cond(&d)),
            _ => format!("{} {} {}", self.col_small(&d), self.cmp(), self.small_lit()),
        }
    }

    pub(crate) fn item(&mut self, sc: &Scope) -> String {
        match self.rng.below(9) {
            0..=2 => self.int_small(sc),
            3 => self.int_expr(sc),
            4 => self.dec_expr(sc),
            5 | 6 => self.str_expr(sc),
            7 => format!("UPPER({})", self.str_col(sc)),
            _ => format!("CASE WHEN {} THEN 1 ELSE 0 END", self.cond(sc)),
        }
    }

    // ---------- queries ----------

    pub(crate) fn from(&mut self, join: u64) -> (String, Scope) {
        let mut sc = Scope { x: "x".into(), y: None, subqueries: true, depth: 2 };
        let f = match join {
            0 => "«t1» AS x".to_string(),
            1 => {
                sc.y = Some("y".into());
                let extra = if self.rng.chance(30) { format!(" AND y.v {} {}", self.cmp(), self.small_lit()) } else { String::new() };
                format!("«t1» AS x INNER JOIN «t2» AS y ON y.t1id = x.id{extra}")
            }
            _ => {
                sc.y = Some("y".into());
                let extra = if self.rng.chance(30) { format!(" AND y.v {} {}", self.cmp(), self.small_lit()) } else { String::new() };
                format!("«t1» AS x LEFT JOIN «t2» AS y ON y.t1id = x.id{extra}")
            }
        };
        (f, sc)
    }

    pub fn query(&mut self) -> Stmt {
        self.sub_id = 0;
        if self.crazy_pct > 0 && self.rng.chance(self.crazy_pct) {
            return self.crazy();
        }
        match self.rng.below(10) {
            0..=3 => self.q_rows(),
            4 | 5 => self.q_group(),
            6 => self.q_scalar_agg(),
            7 => self.q_union(),
            8 => self.q_derived(),
            _ => self.q_window(),
        }
    }

    pub(crate) fn items(&mut self, sc: &Scope, n: u64) -> Vec<String> {
        (0..n).map(|i| format!("{} AS c{i}", self.item(sc))).collect()
    }

    pub(crate) fn q_rows(&mut self) -> Stmt {
        let join = self.rng.below(3);
        let (from, sc) = self.from(join);
        let n = self.rng.range(1, 4) as u64;
        let items = self.items(&sc, n).join(", ");
        let wh = if self.rng.chance(80) { format!(" WHERE {}", self.cond(&sc)) } else { String::new() };
        let distinct = self.rng.chance(15);
        let head = if distinct { "SELECT DISTINCT" } else { "SELECT" }.to_string();
        // A limit only over a total order on non-NULL keys.
        if !distinct && join != 2 && self.rng.chance(35) {
            let order = if join == 1 { "x.id, y.id" } else { "x.id" };
            let desc = if self.rng.chance(30) { " DESC" } else { "" };
            let order = order.split(", ").map(|k| format!("{k}{desc}")).collect::<Vec<_>>().join(", ");
            return Stmt {
                head,
                body: format!("{items} FROM {from}{wh} ORDER BY {order}"),
                limit: Some(self.rng.range(1, 12) as u32),
                ordered: true,
                kind: "rows-limit",
            };
        }
        Stmt { head, body: format!("{items} FROM {from}{wh}"), limit: None, ordered: false, kind: "rows" }
    }

    pub(crate) fn agg_item(&mut self, sc: &Scope) -> String {
        match self.rng.below(9) {
            0 => "COUNT(*)".into(),
            1 => format!("COUNT({})", self.col_small(sc)),
            2 => format!("SUM({})", self.int_small(sc)),
            3 => format!("MIN({})", self.int_small(sc)),
            4 => format!("MAX({})", self.int_expr(sc)),
            5 => format!("SUM({}.c)", sc.x),
            6 => format!("MAX({})", self.str_col(sc)),
            7 => format!("COUNT(DISTINCT {})", self.col_small(sc)),
            _ => format!("SUM(CASE WHEN {} THEN 1 ELSE 0 END)", self.cond(sc)),
        }
    }

    pub(crate) fn q_group(&mut self) -> Stmt {
        let join = self.rng.below(3);
        let (from, sc) = self.from(join);
        let key = self.rng.pick(&["x.g", "x.s", "x.a"]).to_string();
        let mut items = vec![format!("{key} AS c0")];
        let n = self.rng.range(1, 3);
        for i in 0..n {
            items.push(format!("{} AS c{}", self.agg_item(&sc), i + 1));
        }
        let wh = if self.rng.chance(60) { format!(" WHERE {}", self.cond(&sc)) } else { String::new() };
        let having = match self.rng.below(4) {
            0 => format!(" HAVING COUNT(*) > {}", self.rng.range(0, 6)),
            1 => format!(" HAVING SUM(x.a) {} {}", self.cmp(), self.small_lit()),
            _ => String::new(),
        };
        Stmt::plain(format!("SELECT {} FROM {from}{wh} GROUP BY {key}{having}", items.join(", ")), "group")
    }

    pub(crate) fn q_scalar_agg(&mut self) -> Stmt {
        let join = self.rng.below(3);
        let (from, sc) = self.from(join);
        let n = self.rng.range(1, 4);
        let items: Vec<String> = (0..n).map(|i| format!("{} AS c{i}", self.agg_item(&sc))).collect();
        let wh = if self.rng.chance(80) { format!(" WHERE {}", self.cond(&sc)) } else { String::new() };
        Stmt::plain(format!("SELECT {} FROM {from}{wh}", items.join(", ")), "scalar-agg")
    }

    pub(crate) fn q_union(&mut self) -> Stmt {
        let sc1 = Scope { x: "x".into(), y: None, subqueries: true, depth: 2 };
        let sc2 = Scope { x: "z".into(), y: None, subqueries: false, depth: 1 };
        let a = format!("SELECT {} AS c0, {} AS c1 FROM «t1» AS x WHERE {}", self.int_small(&sc1), self.str_expr(&sc1), self.cond(&sc1));
        let w = format!("{}", self.cond(&Scope { x: "w".into(), y: None, subqueries: false, depth: 1 }));
        let w = w.replace("w.a", "w.v").replace("w.g", "w.v").replace("w.b", "w.v").replace("w.c", "w.v");
        let _ = sc2;
        let b = format!("SELECT w.v AS c0, w.s AS c1 FROM «t2» AS w WHERE {w}");
        let op = self.rng.pick(&["UNION", "UNION ALL"]).to_string();
        Stmt::plain(format!("{a} {op} {b}"), "union")
    }

    pub(crate) fn q_derived(&mut self) -> Stmt {
        let j = self.rng.below(2);
        let (from, sc) = self.from(j);
        let inner_items = vec![format!("{} AS c0", self.int_small(&sc)), format!("{} AS c1", self.str_expr(&sc)), format!("{}.id AS c2", sc.x)];
        let wh = if self.rng.chance(60) { format!(" WHERE {}", self.cond(&sc)) } else { String::new() };
        let inner = format!("SELECT {} FROM {from}{wh}", inner_items.join(", "));
        let outer_cond = format!("d.c0 {} {}", self.cmp(), self.small_lit());
        if self.rng.chance(50) {
            Stmt::plain(format!("WITH d AS ({inner}) SELECT d.c0, d.c1, COUNT(*) AS n FROM d WHERE {outer_cond} GROUP BY d.c0, d.c1"), "cte")
        } else {
            Stmt::plain(format!("SELECT d.c0, d.c1, d.c2 FROM ({inner}) AS d WHERE {outer_cond} OR d.c1 IS NULL"), "derived")
        }
    }

    pub(crate) fn q_window(&mut self) -> Stmt {
        let sc = Scope { x: "x".into(), y: None, subqueries: true, depth: 2 };
        let part = self.rng.pick(&["x.g", "x.s", "x.a"]).to_string();
        let w = match self.rng.below(4) {
            0 => format!("ROW_NUMBER() OVER (PARTITION BY {part} ORDER BY x.id)"),
            1 => format!("SUM(x.a) OVER (PARTITION BY {part} ORDER BY x.id)"),
            2 => format!("COUNT(*) OVER (PARTITION BY {part})"),
            _ => format!("MAX({}) OVER (PARTITION BY {part})", self.int_small(&sc)),
        };
        let wh = if self.rng.chance(60) { format!(" WHERE {}", self.cond(&sc)) } else { String::new() };
        Stmt::plain(format!("SELECT x.id AS c0, {w} AS c1 FROM «t1» AS x{wh}"), "window")
    }

    // ---------- writes ----------

    /// A write on t1, its text using the table name itself as the qualifier.
    pub fn dml(&mut self, safe: bool) -> Stmt {
        self.sub_id = 0;
        let sc = Scope { x: "«t1»".into(), y: None, subqueries: true, depth: 2 };
        match self.rng.below(if safe { 3 } else { 4 }) {
            0 => {
                let n = self.rng.range(1, 3);
                let rows: Vec<String> = (0..n)
                    .map(|_| {
                        let id = if safe { self.rng.range(1000, 1_000_000) } else { self.rng.range(1, 120) };
                        self.t1_row(id)
                    })
                    .collect();
                Stmt::plain(format!("INSERT INTO «t1» (id, a, b, c, s, g) VALUES {}", rows.join(", ")), "insert")
            }
            1 => {
                let wh = self.cond(&sc);
                // `safe` writes cannot fail (a failure aborts a pg transaction
                // but not a MySQL or T-SQL one): no growth, no long strings.
                let (col, val) = match (self.rng.below(4), safe) {
                    (0, _) => ("a", self.int_small(&Scope { subqueries: !safe, ..sc.clone() })),
                    (1, false) => ("s", self.str_expr(&sc)),
                    (1, true) => ("s", self.str_lit()),
                    (2, false) => ("c", self.dec_expr(&sc)),
                    _ => ("g", self.small_lit()),
                };
                Stmt::plain(format!("UPDATE «t1» SET {col} = {val} WHERE {wh}"), "update")
            }
            2 => Stmt::plain(format!("DELETE FROM «t1» WHERE {}", self.cond(&sc)), "delete"),
            _ => {
                // May fail part-way (overflow): the statement must change nothing.
                Stmt::plain(format!("UPDATE «t1» SET b = «t1».b * {} WHERE {}", self.rng.range(1000, 100000000), self.cond(&sc)), "update-maybe-overflow")
            }
        }
    }
}

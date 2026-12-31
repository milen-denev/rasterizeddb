//! A number with a fraction where SQL Server takes a whole one.
//!
//! SQL Server cuts it toward zero and the engine rounds, so it is cut in the
//! text ([`cut`]). That text is stored (a view, a default, a CHECK) and sent
//! to the peers, which may run an older release, and pg_dump writes it for
//! PostgreSQL: it holds functions all of them know, and no internal one.
//! `trunc` is one, but not of every type: of an integer it is a float, which
//! loses digits past 2^53, and of a text it is an error. So what a value is
//! gets read from what it is made of ([`Sort`]), its columns through the FROM
//! clause and the CTEs ([`Level`]). Where that does not say it, the text asks
//! `pg_typeof`: a text that holds a fraction is SQL Server's error, not a cut.

use std::cell::Cell;
use std::rc::Rc;

use super::*;

/// What a value is, as far as its cut goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Sort {
    Null,
    Whole,
    /// A whole number the engine may keep in a type with fractions (its SUM
    /// of a bigint is a numeric): what is computed of it may have one.
    Summed,
    /// A text, a time, a bit: SQL Server's conversion of one is the engine's.
    Other,
    /// A decimal or a float.
    Fraction,
    /// One that holds a parameter or a NULL: the engine may see a constant of
    /// no type there, which `trunc` refuses.
    Given,
    /// A view's column, an unknown function's result.
    Unknown,
}

use Sort::{Fraction, Given, Null, Other, Summed, Unknown, Whole};

impl Sort {
    /// Of a value made of both (operands, a CASE's results).
    pub(super) fn with(self, other: Sort) -> Sort {
        match (self, other) {
            (Null, x) | (x, Null) => x,
            // Their quotient.
            (Summed, Summed) => Given,
            (a, b) if a == b => a,
            (Unknown, _) | (_, Unknown) => Unknown,
            (Fraction | Given | Summed, Other) | (Other, Fraction | Given | Summed) => Unknown,
            (Given, _) | (_, Given) => Given,
            (Fraction, _) | (_, Fraction) => Fraction,
            (Summed, _) | (_, Summed) => Given,
            _ => Whole,
        }
    }

    /// Whether the value may have a fraction.
    pub(super) fn cuts(self) -> bool {
        matches!(self, Fraction | Given | Unknown)
    }

    /// Whether it is known to be of a type that has them.
    pub(super) fn has_fractions(self) -> bool {
        matches!(self, Fraction | Given)
    }

    fn of_oid(oid: i64) -> Sort {
        match oid {
            700 | 701 | 1700 => Fraction,
            20 | 21 | 23 => Whole,
            _ => Other,
        }
    }

    fn of_type(ty: &crate::core::db_type::DbType) -> Sort {
        use crate::core::db_type::DbType as D;
        match ty {
            D::DECIMAL | D::F32 | D::F64 => Fraction,
            D::I8 | D::I16 | D::I32 | D::I64 | D::U8 | D::U16 | D::U32 | D::U64 => Whole,
            _ => Other,
        }
    }

    /// Of a type as T-SQL writes it.
    fn declared(ty: &[Token]) -> Sort {
        match number_type(ty) {
            Some((_, oid)) => Sort::of_oid(i64::from(oid)),
            None if ty.first().is_some_and(|t| t.is_word("DOUBLE")) => Fraction,
            None => Other,
        }
    }
}

/// `value` as a whole number, cut toward zero as SQL Server converts one: the
/// engine rounds, and `SET n = @d / 2` over 5 stored 3 in an int. What is no
/// number with a fraction is left as it is.
pub(super) fn cut(value: Vec<Token>, sort: Sort) -> Vec<Token> {
    if !sort.cuts() {
        return value;
    }
    let mut open = Token::op("(");
    open.space = false;
    if sort == Fraction {
        let mut out = vec![Token::raw("trunc"), open];
        out.extend(value);
        out.push(Token::op(")"));
        return out;
    }
    if sort == Given {
        return cut_text(value);
    }
    // Both branches from the text, as a cast that the value's type has not is
    // refused in the one not taken too.
    let mut out = vec![Token::raw("CASE WHEN pg_typeof"), open.clone()];
    out.extend(value.iter().cloned());
    out.extend([Token::op(")"), Token::raw(format!("{IS_CUT} THEN CAST("))]);
    out.extend(cut_text(value.clone()));
    out.extend([Token::raw("AS bigint) ELSE CAST(CAST("), open]);
    out.extend(value);
    out.extend([Token::op(")"), Token::raw("AS text) AS bigint) END")]);
    out
}

/// Behind `pg_typeof(x)`: whether [`cut_text`] is for `x`. A bit is, whose
/// text is no number.
pub(super) const IS_CUT: &str = "IN ('numeric', 'real', 'double precision', 'boolean')";

/// `value`, a number or a bit, cut through its text, which every type has and
/// which keeps every digit; a bit's is a word.
pub(super) fn cut_text(value: Vec<Token>) -> Vec<Token> {
    let mut open = Token::op("(");
    open.space = false;
    let mut out = vec![Token::raw("trunc(CAST(replace(replace(CAST("), open];
    out.extend(value);
    out.push(Token::op(")"));
    out.push(Token::raw("AS text), 'true', '1'), 'false', '0') AS numeric))"));
    out
}

/// A `WITH`'s query.
struct Cte {
    /// In lower case.
    name: String,
    columns: Option<Vec<String>>,
    body: Vec<Token>,
}

/// The CTEs a query sees: the first `.1` of its statement's.
#[derive(Clone)]
struct Ctes(Rc<Vec<Cte>>, usize);

/// What a query's column names are read of: its FROM clause, else the query
/// around it.
pub(super) struct Level {
    from: Vec<Token>,
    /// Tables beside the FROM clause (what an UPDATE writes): label, name.
    tables: Vec<(String, String)>,
    /// Columns a CREATE or ALTER TABLE declares, which its CHECKs read.
    declared: Vec<(String, Sort)>,
    ctes: Ctes,
    outer: Option<Rc<Level>>,
}

/// Where a FROM clause ends.
const PAST_FROM: &[&str] = &["WHERE", "GROUP", "HAVING", "ORDER", "UNION", "EXCEPT", "INTERSECT", "OPTION", "FOR", "OFFSET", "WINDOW"];

fn from_of(tokens: &[Token], at: usize) -> &[Token] {
    if !kw(tokens, at, "FROM") {
        return &[];
    }
    &tokens[at + 1..find_top(tokens, at + 1, PAST_FROM).unwrap_or(tokens.len())]
}

fn lower_names(list: &[Token]) -> Vec<String> {
    pieces(list).into_iter().map(|c| c.first().and_then(|t| t.ident()).unwrap_or_default().to_lowercase()).collect()
}

impl Level {
    /// Of the FROM clause at `tokens[at]` (none there: of no relation).
    pub(super) fn of_from(tokens: &[Token], at: usize, tables: Vec<(String, String)>, outer: Option<&Rc<Level>>) -> Rc<Level> {
        Rc::new(Level {
            from: from_of(tokens, at).to_vec(),
            tables,
            declared: Vec::new(),
            ctes: outer.map_or_else(|| Ctes(Rc::default(), 0), |o| o.ctes.clone()),
            outer: outer.cloned(),
        })
    }

    /// Of a table's definitions `parts`: the columns they declare, and those
    /// `table` has already.
    pub(super) fn of_definitions(parts: &[Vec<Token>], table: Option<&str>) -> Rc<Level> {
        let column = |part: &Vec<Token>| {
            let part = &part[usize::from(part.first().is_some_and(|t| t.is_word("COLUMN")))..];
            let name = part.first()?.ident()?.to_lowercase();
            // A decimal IDENTITY is kept as a bigint.
            let sort = if part.iter().any(|t| t.is_word("IDENTITY")) { Whole } else { Sort::declared(part.get(1..)?) };
            Some((name, sort))
        };
        Rc::new(Level {
            from: Vec::new(),
            tables: table.map(|t| (t.to_lowercase(), t.to_lowercase())).into_iter().collect(),
            declared: parts.iter().filter(|p| !is_constraint_start(p)).filter_map(column).collect(),
            ctes: Ctes(Rc::default(), 0),
            outer: None,
        })
    }

    /// Of the query `tokens`, one behind its CTEs too. Of a UNION it is the
    /// first query's: each of the others is read as a query of its own.
    pub(super) fn of_query(tokens: &[Token], outer: Option<&Rc<Level>>) -> Rc<Level> {
        let Some(spans) = with_write::spans(tokens) else {
            let open = tokens.iter().take_while(|t| t.is_op("(")).count();
            let from = find_top(&tokens[open..], 0, &["FROM"]).map_or(tokens.len(), |at| open + at);
            return Level::of_from(tokens, from, Vec::new(), outer);
        };
        let ctes: Vec<Cte> = spans
            .definitions
            .iter()
            .map(|(at, columns, (open, close))| Cte {
                name: tokens[*at].ident().unwrap_or_default().to_lowercase(),
                columns: columns.map(|(open, close)| lower_names(&tokens[open + 1..close])),
                body: tokens[open + 1..*close].to_vec(),
            })
            .collect();
        let main = &tokens[spans.main..];
        // The queries of a UNION here are read as one text.
        let from = if find_top(main, 0, &["UNION", "EXCEPT", "INTERSECT"]).is_some() { None } else { find_top(main, 0, &["FROM"]) };
        let count = ctes.len();
        Rc::new(Level {
            from: from.map_or(&[][..], |at| from_of(main, at)).to_vec(),
            tables: Vec::new(),
            declared: Vec::new(),
            ctes: Ctes(Rc::new(ctes), count),
            outer: outer.cloned(),
        })
    }
}

/// `tokens` at its depth-0 commas, uncopied.
fn pieces(tokens: &[Token]) -> Vec<&[Token]> {
    let (mut out, mut depth, mut start) = (Vec::new(), 0i32, 0);
    for (k, t) in tokens.iter().enumerate() {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 0 && t.is_op(",") {
            out.push(&tokens[start..k]);
            start = k + 1;
        }
    }
    if start < tokens.len() {
        out.push(&tokens[start..]);
    }
    out
}

/// `tokens` without the parentheses around all of it.
fn unwrapped(mut tokens: &[Token]) -> &[Token] {
    while tokens.len() > 1 && tokens[0].is_op("(") && matching_paren(tokens, 0) == Some(tokens.len() - 1) {
        tokens = &tokens[1..tokens.len() - 1];
    }
    tokens
}

/// One relation of a FROM clause.
struct Source<'t> {
    label: String,
    what: What<'t>,
    columns: Option<Vec<String>>,
}

enum What<'t> {
    /// Its name in lower case.
    Table(String),
    Query(&'t [Token]),
    /// GENERATE_SERIES, by its arguments.
    Series(&'t [Token]),
    /// A catalogue view or STRING_SPLIT: nothing with a fraction.
    Plain,
    Unsure,
}

/// The relations of a FROM clause, and whether it reads one that is not told
/// here (an OPENJSON, written out already).
fn sources<'t>(from: &'t [Token], out: &mut Vec<Source<'t>>) -> bool {
    crate::core::stack_limit::must();
    let mut unsure = false;
    let mut k = 0;
    while k < from.len() {
        let t = &from[k];
        if t.is_word("ON") {
            // Its condition, to the next relation.
            let mut depth = 0i32;
            k += 1;
            while k < from.len() {
                if from[k].is_op("(") {
                    depth += 1;
                } else if from[k].is_op(")") {
                    depth -= 1;
                } else if depth == 0
                    && (from[k].is_op(",")
                        || ["JOIN", "CROSS", "OUTER", "INNER", "FULL"].iter().any(|w| from[k].is_word(w))
                        // Not the functions.
                        || (from[k].is_word("LEFT") || from[k].is_word("RIGHT")) && !from.get(k + 1).is_some_and(|p| p.is_op("(")))
                {
                    break;
                }
                k += 1;
            }
            continue;
        }
        if kw(from, k, "WITH") && from.get(k + 1).is_some_and(|p| p.is_op("(")) {
            // A table hint behind the alias.
            k = matching_paren(from, k + 1).map_or(from.len(), |c| c + 1);
            continue;
        }
        if ["JOIN", "APPLY", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "OUTER", "LATERAL"].iter().any(|w| t.is_word(w)) {
            k += 1;
            continue;
        }
        let (table, what, after) = if t.is_op("(") {
            let Some(close) = matching_paren(from, k) else { return true };
            let inner = &from[k + 1..close];
            if kw(inner, 0, "SELECT") || kw(inner, 0, "VALUES") {
                (None, What::Query(inner), close + 1)
            } else if inner.iter().find(|t| !t.is_op("(")).is_some_and(|t| t.is_word("SELECT")) {
                (None, What::Unsure, close + 1)
            } else {
                // A join in parentheses.
                unsure |= sources(inner, out);
                k = close + 1;
                continue;
            }
        } else if let Some((name, after)) = table_name_at(from, k) {
            let parts = &from[k..after];
            if from.get(after).is_some_and(|p| p.is_op("(")) {
                let Some(close) = matching_paren(from, after) else { return true };
                let what = match name.as_str() {
                    "generate_series" => What::Series(&from[after + 1..close]),
                    "string_split" => What::Plain,
                    _ => What::Unsure,
                };
                (None, what, close + 1)
            } else if parts.iter().any(|p| p.ident().is_some_and(|w| w.eq_ignore_ascii_case("sys") || w.eq_ignore_ascii_case("information_schema"))) {
                (Some(name), What::Plain, after)
            } else {
                (Some(name.clone()), What::Table(name), after)
            }
        } else {
            unsure |= matches!(t.tok, Tok::Raw(_));
            k += 1;
            continue;
        };
        k = after;
        if kw(from, k, "WITH") && from.get(k + 1).is_some_and(|p| p.is_op("(")) {
            k = matching_paren(from, k + 1).map_or(from.len(), |c| c + 1);
        }
        if kw(from, k, "AS") {
            k += 1;
        }
        let alias = from.get(k).filter(|a| !is_clause_word(a)).and_then(|a| a.ident()).map(str::to_lowercase);
        let mut columns = None;
        if alias.is_some() {
            k += 1;
            if from.get(k).is_some_and(|p| p.is_op("(")) {
                let close = matching_paren(from, k).unwrap_or(from.len() - 1);
                columns = Some(lower_names(&from[k + 1..close]));
                k = close + 1;
            }
        }
        out.push(Source { label: alias.or(table).unwrap_or_default(), what, columns });
    }
    unsure
}

/// A query's column: by its name or its place.
#[derive(Clone, Copy)]
enum Which<'n> {
    Name(&'n str),
    At(usize),
}

enum Found {
    Of(Sort),
    /// The relation has no such column.
    No,
    Unsure,
}

struct Reader<'a> {
    env: &'a dyn Env,
    /// What is left to read before it is given up as [`Unknown`]: CTEs over
    /// CTEs are read again for each column.
    steps: Cell<usize>,
}

/// What the value of `tokens` is, its columns read of `level`.
pub(super) fn sort_of(tokens: &[Token], level: Option<&Rc<Level>>, env: &dyn Env) -> Sort {
    Reader { env, steps: Cell::new(50_000) }.value(tokens, level)
}

/// Whether a number's text, a variable's typed one too (`5::numeric`), is of
/// a type with fractions.
fn text_has_fractions(n: &str) -> bool {
    [".", "::numeric", "::float8", "::real", "double precision"].iter().any(|f| n.contains(f))
}

impl Reader<'_> {
    fn spent(&self, steps: usize) -> bool {
        let left = self.steps.get();
        self.steps.set(left.saturating_sub(steps));
        left < steps
    }

    fn value(&self, tokens: &[Token], level: Option<&Rc<Level>>) -> Sort {
        crate::core::stack_limit::must();
        if self.spent(1 + tokens.len()) {
            return Unknown;
        }
        let mut all = Null;
        let mut i = 0;
        while i < tokens.len() {
            let (one, next) = match &tokens[i].tok {
                Tok::Num(n) => (if text_has_fractions(n) { Fraction } else { Whole }, i + 1),
                Tok::Str(_) => (Other, i + 1),
                Tok::Hex(_) | Tok::SysVar(_) => (Whole, i + 1),
                Tok::UserVar(name) => (self.variable(name), i + 1),
                Tok::Param(_) => (Unknown, i + 1),
                // What was written out before: as it is.
                Tok::Raw(sql) => (if sql.starts_with("NULL") { Null } else { Other }, i + 1),
                Tok::Op(o) if o == "(" => {
                    let close = matching_paren(tokens, i).unwrap_or(tokens.len());
                    let inner = &tokens[i + 1..close];
                    (if kw(inner, 0, "SELECT") { self.subquery(inner, level) } else { self.value(inner, level) }, close + 1)
                }
                Tok::Op(_) => (Null, i + 1),
                Tok::Word(_) | Tok::Quoted(_) => self.word(tokens, i, level),
            };
            all = all.with(one);
            i = next;
        }
        all
    }

    fn variable(&self, name: &str) -> Sort {
        let value = self.env.variable(name);
        let declared = self.env.declared_type(name).map(|ty| Sort::declared(&ty));
        let given = self.env.param_text(name).is_some() || matches!(value, None | Some(Value::Null));
        match (declared, value) {
            (Some(Fraction), _) if given => Given,
            (Some(sort), _) => sort,
            (None, Some(Value::Null)) => Null,
            (None, Some(Value::Int(_))) => Whole,
            (None, Some(Value::Num(n))) => if text_has_fractions(&n) { Fraction } else { Whole },
            (None, Some(_)) => Other,
            (None, None) => Unknown,
        }
    }

    /// The operand that starts with the word at `i`, and what follows it.
    fn word(&self, tokens: &[Token], i: usize, level: Option<&Rc<Level>>) -> (Sort, usize) {
        let mut last = i;
        while tokens.get(last + 1).is_some_and(|d| d.is_op(".")) && tokens.get(last + 2).is_some_and(|c| c.ident().is_some()) {
            last += 2;
        }
        let alone = last == i;
        match tokens[i].upper().filter(|_| alone).as_deref() {
            Some("NULL" | "DISTINCT" | "ALL" | "WITHIN") => return (Null, i + 1),
            Some("CASE") => return self.case(tokens, i, level),
            Some("COLLATE") => return (Null, i + 2),
            Some("DEFAULT") => return (Whole, i + 1),
            Some("CURRENT_TIMESTAMP" | "CURRENT_USER" | "SESSION_USER" | "SYSTEM_USER" | "USER") => return (Other, i + 1),
            Some("AT") if kw(tokens, i + 1, "TIME") && kw(tokens, i + 2, "ZONE") => return (Other, i + 3),
            Some("NEXT") if kw(tokens, i + 1, "VALUE") && kw(tokens, i + 2, "FOR") => {
                return (Whole, table_name_at(tokens, i + 3).map_or(tokens.len(), |(_, after)| after));
            }
            Some("OVER") if !tokens.get(i + 1).is_some_and(|p| p.is_op("(")) => return (Null, i + 2),
            _ => {}
        }
        let name = tokens[last].ident().unwrap_or_default();
        if tokens.get(last + 1).is_some_and(|p| p.is_op("(")) {
            let Some(close) = matching_paren(tokens, last + 1) else { return (Unknown, tokens.len()) };
            let sort = match name.to_ascii_uppercase().as_str() {
                "OVER" | "GROUP" if alone => Null,
                call => self.call(call, alone, &tokens[last + 2..close], level),
            };
            return (sort, close + 1);
        }
        let qualifier = if alone { None } else { tokens[last - 2].ident().map(str::to_lowercase) };
        (self.column(qualifier.as_deref(), &name.to_lowercase(), level), last + 1)
    }

    /// A CASE's results; its conditions are none.
    fn case(&self, tokens: &[Token], at: usize, level: Option<&Rc<Level>>) -> (Sort, usize) {
        let (mut all, mut depth, mut nested) = (Null, 0i32, 0u32);
        let mut result: Option<usize> = None;
        for k in at + 1..tokens.len() {
            let t = &tokens[k];
            if t.is_op("(") {
                depth += 1;
            } else if t.is_op(")") {
                depth -= 1;
            } else if depth != 0 || tokens[k - 1].is_op(".") {
                continue;
            } else if t.is_word("CASE") {
                nested += 1;
            } else if nested > 0 {
                nested -= u32::from(t.is_word("END"));
            } else if ["WHEN", "THEN", "ELSE", "END"].iter().any(|w| t.is_word(w)) {
                if let Some(from) = result.take() {
                    all = all.with(self.value(&tokens[from..k], level));
                }
                if t.is_word("END") {
                    return (all, k + 1);
                }
                result = (!t.is_word("WHEN")).then_some(k + 1);
            }
        }
        (Unknown, tokens.len())
    }

    /// A call of `name`, in upper case. `alone`: it is not `dbo.f`.
    fn call(&self, name: &str, alone: bool, inner: &[Token], level: Option<&Rc<Level>>) -> Sort {
        let args = pieces(inner);
        let arg = |k: usize| args.get(k).map_or(Unknown, |a| self.value(a, level));
        let all = |from: usize| args.iter().skip(from).fold(Null, |all, a| all.with(self.value(a, level)));
        // A number whatever it is of, and never a text.
        let number = |sort: Sort| if sort == Unknown { Given } else { sort };
        // Of whole numbers the engine may make one with a fraction.
        let averaged = |sort: Sort| if sort == Fraction { Fraction } else { Given };
        // Of whole numbers a whole one, but not of a whole type.
        let summed = |sort: Sort| if sort == Whole { Summed } else { number(sort) };
        if !alone {
            return self.function(name, args.len());
        }
        match name {
            "CAST" | "TRY_CAST" | "PARSE" | "TRY_PARSE" => {
                find_top(inner, 0, &["AS"]).map_or(Unknown, |at| Sort::declared(&inner[at + 1..]))
            }
            "CONVERT" | "TRY_CONVERT" => args.first().map_or(Unknown, |ty| Sort::declared(ty)),
            "MIN" | "MAX" | "NULLIF" | "LAG" | "LEAD" | "FIRST_VALUE" | "LAST_VALUE" => arg(0),
            "ABS" | "ROUND" => number(arg(0)),
            "SUM" | "CEILING" | "FLOOR" | "SIGN" => summed(arg(0)),
            "AVG" => averaged(arg(0)),
            "POWER" => averaged(all(0)),
            "ISNULL" | "COALESCE" | "GREATEST" | "LEAST" => all(0),
            "IIF" | "CHOOSE" => all(1),
            "RAND" | "SQRT" | "SQUARE" | "EXP" | "LOG" | "LOG10" | "PI" | "SIN" | "COS" | "TAN" | "COT" | "ASIN" | "ACOS" | "ATAN"
            | "ATN2" | "DEGREES" | "RADIANS" | "STDEV" | "STDEVP" | "VAR" | "VARP" | "PERCENT_RANK" | "CUME_DIST" => Fraction,
            "COUNT" | "COUNT_BIG" | "APPROX_COUNT_DISTINCT" | "LEN" | "DATALENGTH" | "CHARINDEX" | "PATINDEX" | "ASCII" | "UNICODE"
            | "DIFFERENCE" | "DATEDIFF" | "DATEDIFF_BIG" | "DATEPART" | "YEAR" | "MONTH" | "DAY" | "ROW_NUMBER" | "RANK" | "DENSE_RANK"
            | "NTILE" | "GROUPING" | "GROUPING_ID" | "CHECKSUM" | "BINARY_CHECKSUM" | "SCOPE_IDENTITY" | "IDENT_CURRENT"
            | "IDENT_SEED" | "IDENT_INCR" | "ROWCOUNT_BIG" | "OBJECT_ID" | "SCHEMA_ID" | "TYPE_ID" | "DB_ID" | "USER_ID" | "SUSER_ID"
            | "DATABASE_PRINCIPAL_ID" | "COL_LENGTH" | "XACT_STATE" | "ERROR_NUMBER" | "ERROR_SEVERITY" | "ERROR_STATE"
            | "ERROR_LINE" | "ISNUMERIC" | "ISDATE" | "ISJSON" | "HAS_PERMS_BY_NAME" | "IS_MEMBER" | "IS_SRVROLEMEMBER" => Whole,
            "LEFT" | "RIGHT" | "SUBSTRING" | "REPLACE" | "LTRIM" | "RTRIM" | "TRIM" | "UPPER" | "LOWER" | "CONCAT" | "CONCAT_WS"
            | "STUFF" | "REPLICATE" | "REVERSE" | "SPACE" | "STR" | "CHAR" | "NCHAR" | "FORMAT" | "TRANSLATE" | "QUOTENAME"
            | "PARSENAME" | "STRING_AGG" | "STRING_ESCAPE" | "SOUNDEX" | "JSON_VALUE" | "JSON_QUERY" | "JSON_MODIFY" | "DATENAME"
            | "DATEADD" | "DATETRUNC" | "EOMONTH" | "DATEFROMPARTS" | "DATETIMEFROMPARTS" | "DATETIME2FROMPARTS" | "GETDATE"
            | "GETUTCDATE" | "SYSDATETIME" | "SYSUTCDATETIME" | "SYSDATETIMEOFFSET" | "SWITCHOFFSET" | "TODATETIMEOFFSET" | "NEWID"
            | "NEWSEQUENTIALID" | "HASHBYTES" | "OBJECT_NAME" | "SCHEMA_NAME" | "TYPE_NAME" | "DB_NAME" | "COL_NAME" | "USER_NAME"
            | "SUSER_NAME" | "SUSER_SNAME" | "HOST_NAME" | "APP_NAME" | "ERROR_MESSAGE" | "ERROR_PROCEDURE" | "OBJECTPROPERTY"
            | "OBJECTPROPERTYEX" | "COLUMNPROPERTY" | "INDEXPROPERTY" | "DATABASEPROPERTYEX" | "SERVERPROPERTY" | "TYPEPROPERTY"
            | "CONNECTIONPROPERTY" | "SESSIONPROPERTY" | "SESSION_CONTEXT" | "CONTEXT_INFO" => Other,
            _ => self.function(name, args.len()),
        }
    }

    /// A function the database has.
    fn function(&self, name: &str, args: usize) -> Sort {
        self.env.database().functions.result_oid(&name_key(name), args).map_or(Unknown, Sort::of_oid)
    }

    /// A query's one column.
    fn subquery(&self, query: &[Token], level: Option<&Rc<Level>>) -> Sort {
        if find_top(query, 1, &["FOR"]).is_some_and(|f| kw(query, f + 1, "JSON") || kw(query, f + 1, "XML")) {
            return Other;
        }
        let ctes = level.map_or_else(|| Ctes(Rc::default(), 0), |l| l.ctes.clone());
        match self.query(query, Which::At(0), &ctes, level, false) {
            Found::Of(sort) => sort,
            _ => Unknown,
        }
    }

    fn column(&self, qualifier: Option<&str>, name: &str, level: Option<&Rc<Level>>) -> Sort {
        let mut at = level;
        while let Some(level) = at {
            match self.in_level(level, qualifier, name) {
                Found::Of(sort) => return sort,
                Found::Unsure => return Unknown,
                Found::No => at = level.outer.as_ref(),
            }
        }
        Unknown
    }

    fn in_level(&self, level: &Level, qualifier: Option<&str>, name: &str) -> Found {
        if self.spent(1 + level.from.len()) {
            return Found::Unsure;
        }
        if let Some((_, sort)) = level.declared.iter().find(|(column, _)| column == name) {
            return Found::Of(*sort);
        }
        let mut each = Vec::new();
        let mut unsure = sources(&level.from, &mut each);
        let labels: Vec<String> = each.iter().map(|s| s.label.clone()).collect();
        for (label, table) in level.tables.iter().filter(|(label, _)| !labels.contains(label)) {
            each.push(Source { label: label.clone(), what: What::Table(table.clone()), columns: None });
        }
        let mut plain = false;
        for source in each.iter().filter(|s| qualifier.is_none_or(|q| q == s.label)) {
            let which = match &source.columns {
                None => Which::Name(name),
                Some(columns) => match columns.iter().position(|c| c == name) {
                    Some(k) => Which::At(k),
                    None => continue,
                },
            };
            let found = match &source.what {
                What::Table(table) => self.table(table, which, &level.ctes),
                // Read alone: what an APPLY reads of the others is unknown.
                What::Query(query) => self.query(query, which, &level.ctes, None, false),
                What::Series(args) => Found::Of(pieces(args).into_iter().fold(Null, |all, a| all.with(self.value(a, level.outer.as_ref())))),
                What::Plain => {
                    plain = true;
                    Found::No
                }
                What::Unsure => Found::Unsure,
            };
            match found {
                Found::Of(sort) => return Found::Of(sort),
                Found::No => {}
                Found::Unsure => unsure = true,
            }
        }
        match (unsure, plain) {
            (true, _) => Found::Unsure,
            (_, true) => Found::Of(Other),
            _ => Found::No,
        }
    }

    fn table(&self, table: &str, which: Which, ctes: &Ctes) -> Found {
        if let Some(at) = ctes.0[..ctes.1].iter().rposition(|c| c.name == table) {
            let cte = &ctes.0[at];
            let which = match (&cte.columns, which) {
                (Some(columns), Which::Name(name)) => match columns.iter().position(|c| c == name) {
                    Some(k) => Which::At(k),
                    None => return Found::No,
                },
                (_, which) => which,
            };
            // One that reads itself has its first query's types.
            let anchor = reads_itself(&cte.body, &cte.name);
            return self.query(&cte.body, which, &Ctes(ctes.0.clone(), at), None, anchor);
        }
        let (Some(view), Which::Name(name)) = (self.env.database().schema_view(&name_key(table)), which) else { return Found::Unsure };
        let field = view.schema().fields.iter().find(|f| !f.is_deleted && f.name == name).map(|f| Sort::of_type(&f.db_type));
        field.map_or(Found::No, Found::Of)
    }

    /// The column `which` of `query`, of its first SELECT alone where that is
    /// the `anchor`.
    fn query(&self, query: &[Token], which: Which, ctes: &Ctes, outer: Option<&Rc<Level>>, anchor: bool) -> Found {
        crate::core::stack_limit::must();
        if self.spent(1 + query.len()) {
            return Found::Unsure;
        }
        let query = unwrapped(query);
        if kw(query, 0, "VALUES") {
            let Which::At(place) = which else { return Found::Unsure };
            return Found::Of(pieces(&query[1..]).into_iter().fold(Null, |all, row| {
                let row = if row.len() > 2 && row[0].is_op("(") { &row[1..row.len() - 1] } else { row };
                all.with(pieces(row).get(place).map_or(Unknown, |v| self.value(v, outer)))
            }));
        }
        let mut branches = Vec::new();
        let mut start = 0;
        while let Some(at) = find_top(query, start, &["UNION", "EXCEPT", "INTERSECT"]) {
            branches.push(&query[start..at]);
            start = at + 1 + usize::from(kw(query, at + 1, "ALL"));
        }
        branches.push(&query[start..]);
        if anchor {
            branches.truncate(1);
        }
        let alone = branches.len() == 1;
        let mut place = match which {
            Which::At(k) => Some(k),
            Which::Name(_) => None,
        };
        let mut all = Null;
        for branch in branches {
            let branch = unwrapped(branch);
            let Some((items, from)) = select_list(branch) else { return Found::Unsure };
            let items = pieces(items);
            let level = Rc::new(Level {
                from: from_of(branch, from).to_vec(),
                tables: Vec::new(),
                declared: Vec::new(),
                ctes: ctes.clone(),
                outer: outer.cloned(),
            });
            let star = |item: &&[Token]| item.last().is_none_or(|t| t.is_op("*"));
            if let (None, Which::Name(name)) = (place, which) {
                let named = |item: &&[Token]| {
                    let (value, alias) = item_alias(item);
                    let own = || value.last().filter(|_| is_column_reference(&value)).and_then(|t| t.ident()).map(str::to_string);
                    alias.or_else(own).is_some_and(|n| n.to_lowercase() == name)
                };
                match items.iter().position(|item| !star(item) && named(item)) {
                    Some(k) if alone => return Found::Of(self.value(&item_alias(items[k]).0, Some(&level))),
                    Some(k) => place = Some(k),
                    None if !items.iter().any(|item| star(item)) => return Found::No,
                    None if !alone => return Found::Unsure,
                    None => {
                        for item in items.iter().filter(|item| star(*item)) {
                            let of = item.len().checked_sub(3).and_then(|k| item[k].ident()).map(str::to_lowercase);
                            match self.in_level(&level, of.as_deref(), name) {
                                Found::No => {}
                                found => return found,
                            }
                        }
                        return Found::No;
                    }
                }
            }
            let Some(k) = place.filter(|k| *k < items.len() && !items[..=*k].iter().any(|item| star(item))) else { return Found::Unsure };
            all = all.with(self.value(&item_alias(items[k]).0, Some(&level)));
        }
        Found::Of(all)
    }
}

/// A SELECT's list, and where its FROM stands (or would).
fn select_list(select: &[Token]) -> Option<(&[Token], usize)> {
    if !kw(select, 0, "SELECT") {
        return None;
    }
    let mut i = 1;
    if kw(select, i, "DISTINCT") || kw(select, i, "ALL") {
        i += 1;
    }
    if kw(select, i, "TOP") {
        i = if select.get(i + 1).is_some_and(|t| t.is_op("(")) { matching_paren(select, i + 1)? + 1 } else { i + 2 };
        if kw(select, i, "PERCENT") {
            i += 1;
        }
        if kw(select, i, "WITH") && kw(select, i + 1, "TIES") {
            i += 2;
        }
    }
    let end = find_top(select, i, &["FROM", "INTO", "WHERE", "GROUP", "HAVING", "ORDER", "OPTION", "FOR", "OFFSET"]).unwrap_or(select.len());
    Some((select.get(i..end)?, end))
}

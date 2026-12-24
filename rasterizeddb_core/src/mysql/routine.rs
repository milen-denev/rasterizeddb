//! Stored procedures in MySQL's language: CREATE PROCEDURE's parts, the
//! body as statements ([`S`]), and splitting a query into statements without
//! cutting a body at the `;`s inside it.
//!
//! The engine has no procedures; the session runs them ([`super::conn`]),
//! with their definitions kept in the database (the table the SQL Server
//! front end keeps its own in, by dialect).

use super::lex::{Tok, Token};
use super::translate::{MyError, Value};
use crate::sqlcompat::{kw, matching_paren, split_commas};

pub(crate) const ROUTINE_TABLE: &str = "__rdb_routines";
pub(crate) const CREATE_ROUTINE_TABLE: &str = "CREATE TABLE IF NOT EXISTS __rdb_routines \
     (name text PRIMARY KEY, dialect text NOT NULL, definition text NOT NULL)";

/// MySQL's default max_sp_recursion_depth is 0; nesting other procedures is
/// allowed this deep.
pub(crate) const MAX_DEPTH: u32 = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ParamMode {
    In,
    Out,
    InOut,
}

#[derive(Clone, Debug)]
pub(crate) struct Param {
    pub(crate) mode: ParamMode,
    pub(crate) name: String,
    pub(crate) ty: VarType,
}

/// What a variable or parameter is declared, as far as it decides how a
/// value is kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VarType {
    /// `DECIMAL(precision, scale)`: a value takes that form.
    Decimal {
        precision: usize,
        scale: usize,
        unsigned: bool,
    },
    /// Another number type.
    Number,
    /// Anything else: a number put into it is its text.
    Other,
}

impl VarType {
    /// The type written at the start of `tokens`.
    fn of(tokens: &[Token]) -> VarType {
        match word(tokens, 0).as_str() {
            "DECIMAL" | "DEC" | "NUMERIC" | "FIXED" => {}
            "TINYINT" | "SMALLINT" | "MEDIUMINT" | "INT" | "INTEGER" | "BIGINT" | "BOOL" | "BOOLEAN" | "BIT" | "FLOAT"
            | "DOUBLE" | "REAL" | "YEAR" => return VarType::Number,
            _ => return VarType::Other,
        }
        let number = |i: usize| match tokens.get(i).map(|t| &t.tok) {
            Some(Tok::Num(n)) => n.parse::<usize>().ok(),
            _ => None,
        };
        let (mut precision, mut scale) = (10, 0);
        if tokens.get(1).is_some_and(|t| t.is_op("(")) {
            precision = number(2).filter(|p| *p > 0).unwrap_or(10).min(65);
            if tokens.get(3).is_some_and(|t| t.is_op(",")) {
                scale = number(4).unwrap_or(0).min(30).min(precision);
            }
        }
        let unsigned = tokens.iter().any(|t| t.is_word("UNSIGNED") || t.is_word("ZEROFILL"));
        VarType::Decimal { precision, scale, unsigned }
    }

    /// `value` as the variable `name` of this type keeps it. `strict` is
    /// MySQL's strict mode: a value that does not fit is an error there, and
    /// the nearest one otherwise.
    pub(crate) fn keep(self, name: &str, value: Value, strict: bool) -> Result<Value, MyError> {
        let (precision, scale, unsigned) = match self {
            VarType::Decimal { precision, scale, unsigned } => (precision, scale, unsigned),
            // A number's text is that number: `n < 30` compares it as one.
            VarType::Number => {
                return Ok(match value {
                    Value::Str(s) if read_number(s.trim()).whole => Value::number(s.trim().to_string()),
                    other => other,
                });
            }
            VarType::Other => {
                return Ok(match value {
                    Value::Num(n) => Value::Str(n),
                    other => other,
                });
            }
        };
        let Some(text) = value.text() else {
            return Ok(Value::Null);
        };
        let read = read_number(text.trim());
        if strict && !read.whole {
            return Err(MyError::new(1366, "HY000", format!("Incorrect decimal value: '{text}' for column '{name}' at row 1")));
        }
        let fitted = match fit(&read, precision, scale) {
            Some(n) if unsigned && n.starts_with('-') => None,
            other => other,
        };
        if let Some(n) = fitted {
            return Ok(Value::Num(n));
        }
        if strict {
            return Err(MyError::new(1264, "22003", format!("Out of range value for column '{name}' at row 1")));
        }
        let most = with_point(&"9".repeat(precision), scale);
        Ok(Value::Num(match (read.negative, unsigned) {
            (true, true) => with_point("", scale),
            (true, false) => format!("-{most}"),
            (false, _) => most,
        }))
    }
}

/// A number's text taken apart: `digits` without leading zeros, the point
/// after the first `point` of them.
struct ReadNumber {
    negative: bool,
    digits: Vec<u8>,
    point: i64,
    /// The text is a number and nothing else.
    whole: bool,
}

fn read_number(text: &str) -> ReadNumber {
    let bytes = text.as_bytes();
    let negative = bytes.first() == Some(&b'-');
    let mut i = usize::from(matches!(bytes.first(), Some(b'-' | b'+')));
    let mut digits = Vec::new();
    let mut point = 0i64;
    let (mut seen, mut after) = (false, false);
    while let Some(&b) = bytes.get(i) {
        match b {
            b'0'..=b'9' => {
                seen = true;
                if !after {
                    point += 1;
                }
                digits.push(b);
            }
            b'.' if !after => after = true,
            _ => break,
        }
        i += 1;
    }
    if seen && matches!(bytes.get(i), Some(b'e' | b'E')) {
        let sign = usize::from(matches!(bytes.get(i + 1), Some(b'-' | b'+')));
        let from = i + 1 + sign;
        let to = from + bytes[from..].iter().take_while(|b| b.is_ascii_digit()).count();
        if to > from {
            // Past these a number is out of range or nothing.
            let e = text[from..to].parse::<i64>().unwrap_or(i64::MAX).min(1 << 40);
            point += if bytes[i + 1] == b'-' { -e } else { e };
            i = to;
        }
    }
    let zeros = digits.iter().take_while(|b| **b == b'0').count();
    digits.drain(..zeros);
    ReadNumber { negative, digits, point: point - zeros as i64, whole: seen && i == bytes.len() }
}

/// The number rounded to `scale` decimals, half away from zero as MySQL
/// rounds a DECIMAL. `None` when it has more than `precision` digits.
fn fit(n: &ReadNumber, precision: usize, scale: usize) -> Option<String> {
    let kept = n.point + scale as i64;
    let mut digits: Vec<u8> = Vec::new();
    if !n.digits.is_empty() && kept >= 0 {
        if kept > precision as i64 {
            return None;
        }
        let kept = kept as usize;
        digits.extend(n.digits.iter().take(kept));
        digits.resize(kept, b'0');
        if n.digits.get(kept).is_some_and(|d| *d >= b'5') {
            let mut at = digits.len();
            loop {
                if at == 0 {
                    digits.insert(0, b'1');
                    break;
                }
                at -= 1;
                if digits[at] != b'9' {
                    digits[at] += 1;
                    break;
                }
                digits[at] = b'0';
            }
        }
        if digits.len() > precision {
            return None;
        }
    }
    let sign = if n.negative && digits.iter().any(|d| *d != b'0') { "-" } else { "" };
    let digits: String = digits.into_iter().map(char::from).collect();
    Some(format!("{sign}{}", with_point(&digits, scale)))
}

/// `digits` with the point before the last `scale` of them.
fn with_point(digits: &str, scale: usize) -> String {
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (whole, decimals) = digits.split_at(digits.len() - scale);
    if decimals.is_empty() { whole.to_string() } else { format!("{whole}.{decimals}") }
}

#[derive(Clone, Debug)]
pub(crate) struct ProcDef {
    pub(crate) name: String,
    pub(crate) if_not_exists: bool,
    pub(crate) params: Vec<Param>,
    pub(crate) body: Vec<Token>,
}

/// A condition a handler is for.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Condition {
    NotFound,
    Exception,
    Warning,
    State(String),
    Code(u16),
}

impl Condition {
    pub(crate) fn matches(&self, code: u16, state: &str) -> bool {
        match self {
            Condition::NotFound => state.starts_with("02"),
            Condition::Warning => state.starts_with("01"),
            Condition::Exception => {
                !state.starts_with("00") && !state.starts_with("01") && !state.starts_with("02")
            }
            Condition::State(s) => s == state,
            Condition::Code(c) => *c == code,
        }
    }
}

/// A statement of a procedure's body.
#[derive(Clone, Debug)]
pub(crate) enum S {
    Sql(Vec<Token>),
    Block {
        label: Option<String>,
        body: Vec<S>,
    },
    Declare {
        names: Vec<String>,
        ty: VarType,
        default: Option<Vec<Token>>,
    },
    Cursor {
        name: String,
        select: Vec<Token>,
    },
    Handler {
        exit: bool,
        conditions: Vec<Condition>,
        body: Box<S>,
    },
    /// SET's assignments: (target as written, value).
    Set(Vec<(Vec<Token>, Vec<Token>)>),
    If {
        branches: Vec<(Vec<Token>, Vec<S>)>,
        otherwise: Option<Vec<S>>,
    },
    Case {
        operand: Option<Vec<Token>>,
        whens: Vec<(Vec<Token>, Vec<S>)>,
        otherwise: Option<Vec<S>>,
    },
    While {
        label: Option<String>,
        condition: Vec<Token>,
        body: Vec<S>,
    },
    Repeat {
        label: Option<String>,
        body: Vec<S>,
        until: Vec<Token>,
    },
    Loop {
        label: Option<String>,
        body: Vec<S>,
    },
    Leave(String),
    Iterate(String),
    Open(String),
    Fetch {
        cursor: String,
        into: Vec<String>,
    },
    Close(String),
    Signal {
        state: String,
        message: Option<Vec<Token>>,
        code: Option<u16>,
    },
    Resignal,
}

fn word(tokens: &[Token], i: usize) -> String {
    tokens.get(i).and_then(|t| t.upper()).unwrap_or_default()
}

fn ident_lower(tokens: &[Token], i: usize) -> Result<String, MyError> {
    tokens
        .get(i)
        .and_then(|t| t.ident())
        .map(str::to_lowercase)
        .ok_or_else(|| MyError::syntax("a name was expected in the procedure"))
}

/// Whether a block-opening word at `i` opens a block (rather than being the
/// IF() or REPEAT() function, or the word after END).
fn opens_block(tokens: &[Token], i: usize) -> bool {
    let w = word(tokens, i);
    let prev = if i > 0 {
        word(tokens, i - 1)
    } else {
        String::new()
    };
    if prev == "END" {
        return false;
    }
    let call = tokens.get(i + 1).is_some_and(|t| t.is_op("("));
    match w.as_str() {
        "BEGIN" | "CASE" | "WHILE" | "LOOP" => true,
        "REPEAT" => !call,
        "IF" => {
            // A statement IF starts a statement.
            i == 0
                || tokens[i - 1].is_op(";")
                || tokens[i - 1].is_op(":")
                || matches!(
                    prev.as_str(),
                    "BEGIN" | "THEN" | "ELSE" | "DO" | "LOOP" | "REPEAT"
                )
        }
        _ => false,
    }
}

/// Splits a query into statements at `;`, keeping a CREATE PROCEDURE /
/// FUNCTION / TRIGGER / EVENT whole (its body's statements end in `;` too).
pub(crate) fn split(tokens: Vec<Token>) -> Vec<Vec<Token>> {
    let mut out = Vec::new();
    let mut current: Vec<Token> = Vec::new();
    let mut depth = 0i32;
    let mut routine = false;
    let mut body_from = usize::MAX;
    for token in tokens {
        if current.is_empty() {
            routine = false;
            depth = 0;
            body_from = usize::MAX;
        }
        if token.is_op(";") && depth <= 0 {
            if !current.is_empty() {
                out.push(std::mem::take(&mut current));
            }
            continue;
        }
        current.push(token);
        let n = current.len();
        if n >= 2 && kw(&current, 0, "CREATE") && !routine {
            let w = word(&current, n - 1);
            if matches!(w.as_str(), "PROCEDURE" | "FUNCTION" | "TRIGGER" | "EVENT") {
                routine = true;
            }
        }
        if routine && body_from == usize::MAX {
            // The body starts after the parameter list (or, for a trigger
            // or event, at its first BEGIN).
            if current[n - 1].is_op(")")
                && matching_paren(
                    &current,
                    current.iter().position(|t| t.is_op("(")).unwrap_or(0),
                ) == Some(n - 1)
            {
                body_from = n;
            } else if current[n - 1].is_word("BEGIN") {
                body_from = n - 1;
            }
        }
        if routine && n > body_from {
            // A word opens a block depending on what follows it (IF( and
            // REPEAT( are functions), so it is decided a token later; END
            // closes at once.
            let i = n - 1;
            if i >= 1 && i > body_from && opens_block(&current, i - 1) {
                depth += 1;
            }
            if current[i].is_word("END") {
                depth -= 1;
            }
        }
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

/// `CREATE [DEFINER = user] PROCEDURE [IF NOT EXISTS] name (params)
/// [characteristics] body`; `None` when the statement is something else.
pub(crate) fn parse_create(tokens: &[Token]) -> Option<Result<ProcDef, MyError>> {
    if !kw(tokens, 0, "CREATE") {
        return None;
    }
    let mut i = 1;
    if kw(tokens, i, "DEFINER") {
        // DEFINER = user[@host] | CURRENT_USER[()]
        i += 2;
        while i < tokens.len()
            && !matches!(
                word(tokens, i).as_str(),
                "PROCEDURE" | "FUNCTION" | "TRIGGER" | "EVENT" | "VIEW" | "SQL" | "ALGORITHM"
            )
        {
            i += 1;
        }
    }
    match word(tokens, i).as_str() {
        "PROCEDURE" => {}
        "FUNCTION" => {
            return Some(Err(MyError::unsupported(
                "stored functions (CREATE FUNCTION)",
            )));
        }
        "TRIGGER" => return Some(Err(MyError::unsupported("triggers"))),
        "EVENT" => return Some(Err(MyError::unsupported("events"))),
        _ => return None,
    }
    Some(parse_definition(tokens, i + 1))
}

fn parse_definition(tokens: &[Token], mut i: usize) -> Result<ProcDef, MyError> {
    let mut if_not_exists = false;
    if kw(tokens, i, "IF") && kw(tokens, i + 1, "NOT") && kw(tokens, i + 2, "EXISTS") {
        if_not_exists = true;
        i += 3;
    }
    let mut name = ident_lower(tokens, i)?;
    i += 1;
    if tokens.get(i).is_some_and(|t| t.is_op(".")) {
        name = ident_lower(tokens, i + 1)?;
        i += 2;
    }
    if !tokens.get(i).is_some_and(|t| t.is_op("(")) {
        return Err(MyError::syntax("CREATE PROCEDURE needs a parameter list"));
    }
    let close =
        matching_paren(tokens, i).ok_or_else(|| MyError::syntax("unbalanced parameter list"))?;
    let mut params = Vec::new();
    for part in split_commas(&tokens[i + 1..close]) {
        if part.is_empty() {
            continue;
        }
        let (mode, at) = match word(&part, 0).as_str() {
            "IN" => (ParamMode::In, 1),
            "OUT" => (ParamMode::Out, 1),
            "INOUT" => (ParamMode::InOut, 1),
            _ => (ParamMode::In, 0),
        };
        params.push(Param {
            mode,
            name: ident_lower(&part, at)?,
            ty: VarType::of(part.get(at + 1..).unwrap_or_default()),
        });
    }
    i = close + 1;
    // Characteristics: they change nothing here.
    loop {
        match word(tokens, i).as_str() {
            "COMMENT" => i += 2,
            "LANGUAGE" => i += 2,
            "NOT" if kw(tokens, i + 1, "DETERMINISTIC") => i += 2,
            "DETERMINISTIC" => i += 1,
            "CONTAINS" | "NO" => i += 2,
            "READS" | "MODIFIES" => i += 3,
            "SQL" if kw(tokens, i + 1, "SECURITY") => i += 3,
            _ => break,
        }
    }
    if i >= tokens.len() {
        return Err(MyError::syntax("CREATE PROCEDURE needs a body"));
    }
    let body = tokens[i..].to_vec();
    // A body that does not parse is refused now.
    parse_body(&body)?;
    Ok(ProcDef {
        name,
        if_not_exists,
        params,
        body,
    })
}

/// A procedure's body: a BEGIN … END block or one statement.
pub(crate) fn parse_body(tokens: &[Token]) -> Result<Vec<S>, MyError> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        if tokens[i].is_op(";") {
            i += 1;
            continue;
        }
        let (s, next) = parse_stmt(tokens, i)?;
        out.push(s);
        i = next;
    }
    Ok(out)
}

/// The statements from `i` until a word in `stops` (not consumed).
fn parse_list(tokens: &[Token], mut i: usize, stops: &[&str]) -> Result<(Vec<S>, usize), MyError> {
    let mut out = Vec::new();
    loop {
        while tokens.get(i).is_some_and(|t| t.is_op(";")) {
            i += 1;
        }
        if i >= tokens.len() {
            return Err(MyError::syntax(format!(
                "{} was expected in the procedure",
                stops.join(" or ")
            )));
        }
        if stops.contains(&word(tokens, i).as_str()) {
            return Ok((out, i));
        }
        let (s, next) = parse_stmt(tokens, i)?;
        out.push(s);
        i = next;
    }
}

/// From `i` to the first top-level word of `stops` (outside parentheses
/// and CASE … END).
fn until_word(tokens: &[Token], i: usize, stops: &[&str]) -> Result<usize, MyError> {
    let mut depth = 0i32;
    let mut case = 0i32;
    for (j, t) in tokens.iter().enumerate().skip(i) {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 0 {
            let w = t.upper().unwrap_or_default();
            if w == "CASE" {
                case += 1;
            } else if w == "END" && case > 0 {
                case -= 1;
            } else if case == 0 && stops.contains(&w.as_str()) {
                return Ok(j);
            }
        }
    }
    Err(MyError::syntax(format!(
        "{} was expected in the procedure",
        stops.join(" or ")
    )))
}

/// `END word [label]` at `i`; the index after it (and its `;`).
fn expect_end(tokens: &[Token], mut i: usize, what: &str) -> Result<usize, MyError> {
    if !kw(tokens, i, "END") {
        return Err(MyError::syntax(format!("END {what} was expected")));
    }
    i += 1;
    if !what.is_empty() {
        if !kw(tokens, i, what) {
            return Err(MyError::syntax(format!("END {what} was expected")));
        }
        i += 1;
    }
    // An optional closing label.
    if tokens
        .get(i)
        .is_some_and(|t| t.ident().is_some() && !t.is_op(";"))
        && !tokens
            .get(i)
            .is_some_and(|t| matches!(t.tok, Tok::Word(ref w) if is_keyword(w)))
    {
        i += 1;
    }
    if tokens.get(i).is_some_and(|t| t.is_op(";")) {
        i += 1;
    }
    Ok(i)
}

fn is_keyword(w: &str) -> bool {
    matches!(
        w.to_ascii_uppercase().as_str(),
        "END"
            | "ELSE"
            | "ELSEIF"
            | "WHEN"
            | "UNTIL"
            | "IF"
            | "CASE"
            | "WHILE"
            | "LOOP"
            | "REPEAT"
            | "BEGIN"
            | "DECLARE"
            | "SET"
            | "SELECT"
            | "INSERT"
            | "UPDATE"
            | "DELETE"
            | "OPEN"
            | "CLOSE"
            | "FETCH"
            | "LEAVE"
            | "ITERATE"
            | "CALL"
            | "SIGNAL"
            | "RESIGNAL"
            | "RETURN"
            | "REPLACE"
            | "CREATE"
            | "DROP"
            | "ALTER"
            | "COMMIT"
            | "ROLLBACK"
            | "START"
            | "TRUNCATE"
            | "WITH"
            | "DO"
    )
}

/// To the `;` that ends a simple statement (or the end).
fn to_semicolon(tokens: &[Token], i: usize) -> usize {
    let mut depth = 0i32;
    for (j, t) in tokens.iter().enumerate().skip(i) {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 0 && t.is_op(";") {
            return j;
        }
    }
    tokens.len()
}

/// The deepest a body's statements stand one inside the other.
const MAX_NESTING: u32 = 256;

/// The error of a body whose statements nest too deep.
pub(crate) fn too_deep() -> MyError {
    MyError::new(1436, "HY000", crate::core::stack_limit::MESSAGE)
}

fn parse_stmt(tokens: &[Token], i: usize) -> Result<(S, usize), MyError> {
    let _level = crate::core::stack_limit::inside(MAX_NESTING).map_err(|_| too_deep())?;
    // `label:` before BEGIN / WHILE / REPEAT / LOOP.
    let (label, i) = if tokens.get(i).is_some_and(|t| t.ident().is_some())
        && tokens.get(i + 1).is_some_and(|t| t.is_op(":"))
    {
        (Some(ident_lower(tokens, i)?), i + 2)
    } else {
        (None, i)
    };
    let head = word(tokens, i);
    match head.as_str() {
        "BEGIN" => {
            let mut j = i + 1;
            if kw(tokens, j, "NOT") && kw(tokens, j + 1, "ATOMIC") {
                j += 2;
            }
            let (body, end) = parse_list(tokens, j, &["END"])?;
            Ok((S::Block { label, body }, expect_end(tokens, end, "")?))
        }
        "IF" => {
            let mut branches = Vec::new();
            let mut otherwise = None;
            let mut j = i + 1;
            loop {
                let then = until_word(tokens, j, &["THEN"])?;
                let condition = tokens[j..then].to_vec();
                let (body, at) = parse_list(tokens, then + 1, &["ELSEIF", "ELSE", "END"])?;
                branches.push((condition, body));
                match word(tokens, at).as_str() {
                    "ELSEIF" => j = at + 1,
                    "ELSE" => {
                        let (body, end) = parse_list(tokens, at + 1, &["END"])?;
                        otherwise = Some(body);
                        j = end;
                        break;
                    }
                    _ => {
                        j = at;
                        break;
                    }
                }
            }
            Ok((
                S::If {
                    branches,
                    otherwise,
                },
                expect_end(tokens, j, "IF")?,
            ))
        }
        "CASE" => {
            let first = until_word(tokens, i + 1, &["WHEN"])?;
            let operand = (first > i + 1).then(|| tokens[i + 1..first].to_vec());
            let mut whens = Vec::new();
            let mut otherwise = None;
            let mut j = first;
            loop {
                let then = until_word(tokens, j + 1, &["THEN"])?;
                let condition = tokens[j + 1..then].to_vec();
                let (body, at) = parse_list(tokens, then + 1, &["WHEN", "ELSE", "END"])?;
                whens.push((condition, body));
                match word(tokens, at).as_str() {
                    "WHEN" => j = at,
                    "ELSE" => {
                        let (body, end) = parse_list(tokens, at + 1, &["END"])?;
                        otherwise = Some(body);
                        j = end;
                        break;
                    }
                    _ => {
                        j = at;
                        break;
                    }
                }
            }
            Ok((
                S::Case {
                    operand,
                    whens,
                    otherwise,
                },
                expect_end(tokens, j, "CASE")?,
            ))
        }
        "WHILE" => {
            let d = until_word(tokens, i + 1, &["DO"])?;
            let (body, end) = parse_list(tokens, d + 1, &["END"])?;
            Ok((
                S::While {
                    label,
                    condition: tokens[i + 1..d].to_vec(),
                    body,
                },
                expect_end(tokens, end, "WHILE")?,
            ))
        }
        "REPEAT" => {
            let (body, at) = parse_list(tokens, i + 1, &["UNTIL"])?;
            let end = until_word(tokens, at + 1, &["END"])?;
            Ok((
                S::Repeat {
                    label,
                    body,
                    until: tokens[at + 1..end].to_vec(),
                },
                expect_end(tokens, end, "REPEAT")?,
            ))
        }
        "LOOP" => {
            let (body, end) = parse_list(tokens, i + 1, &["END"])?;
            Ok((S::Loop { label, body }, expect_end(tokens, end, "LOOP")?))
        }
        _ if label.is_some() => Err(MyError::syntax(
            "a label goes before BEGIN, WHILE, REPEAT or LOOP",
        )),
        "LEAVE" | "ITERATE" => {
            let l = ident_lower(tokens, i + 1)?;
            let end = to_semicolon(tokens, i);
            Ok((
                if head == "LEAVE" {
                    S::Leave(l)
                } else {
                    S::Iterate(l)
                },
                end + 1,
            ))
        }
        "DECLARE" => {
            let end = to_semicolon(tokens, i);
            let s = parse_declare(tokens, i, end)?;
            // A handler's statement may be a block, which has its own end.
            Ok(s)
        }
        "OPEN" | "CLOSE" => {
            let name = ident_lower(tokens, i + 1)?;
            let end = to_semicolon(tokens, i);
            Ok((
                if head == "OPEN" {
                    S::Open(name)
                } else {
                    S::Close(name)
                },
                end + 1,
            ))
        }
        "FETCH" => {
            let end = to_semicolon(tokens, i);
            let mut j = i + 1;
            if kw(tokens, j, "NEXT") {
                j += 1;
            }
            if kw(tokens, j, "FROM") {
                j += 1;
            }
            let cursor = ident_lower(tokens, j)?;
            if !kw(tokens, j + 1, "INTO") {
                return Err(MyError::syntax("FETCH … INTO was expected"));
            }
            let mut into = Vec::new();
            for part in split_commas(&tokens[j + 2..end]) {
                into.push(ident_lower(&part, 0)?);
            }
            Ok((S::Fetch { cursor, into }, end + 1))
        }
        "SET" => {
            let end = to_semicolon(tokens, i);
            let mut out = Vec::new();
            for part in split_commas(&tokens[i + 1..end]) {
                let eq = part
                    .iter()
                    .position(|t| t.is_op("=") || t.is_op(":="))
                    .ok_or_else(|| MyError::syntax("SET needs '='"))?;
                out.push((part[..eq].to_vec(), part[eq + 1..].to_vec()));
            }
            Ok((S::Set(out), end + 1))
        }
        "SIGNAL" => {
            let end = to_semicolon(tokens, i);
            let mut j = i + 1;
            if !kw(tokens, j, "SQLSTATE") {
                return Err(MyError::unsupported("SIGNAL of a named condition"));
            }
            j += 1;
            if kw(tokens, j, "VALUE") {
                j += 1;
            }
            let state = match tokens.get(j).map(|t| &t.tok) {
                Some(Tok::Str(s)) => String::from_utf8_lossy(s).into_owned(),
                _ => return Err(MyError::syntax("SIGNAL SQLSTATE needs a string")),
            };
            let mut message = None;
            let mut code = None;
            if kw(tokens, j + 1, "SET") {
                for part in split_commas(&tokens[j + 2..end]) {
                    let eq = part
                        .iter()
                        .position(|t| t.is_op("="))
                        .ok_or_else(|| MyError::syntax("SIGNAL … SET needs '='"))?;
                    match word(&part, 0).as_str() {
                        "MESSAGE_TEXT" => message = Some(part[eq + 1..].to_vec()),
                        "MYSQL_ERRNO" => {
                            code = part.get(eq + 1).and_then(|t| match &t.tok {
                                Tok::Num(n) => n.parse().ok(),
                                _ => None,
                            })
                        }
                        _ => {}
                    }
                }
            }
            Ok((
                S::Signal {
                    state,
                    message,
                    code,
                },
                end + 1,
            ))
        }
        "RESIGNAL" => Ok((S::Resignal, to_semicolon(tokens, i) + 1)),
        "RETURN" => Err(MyError::syntax("RETURN is only allowed in a FUNCTION")),
        _ => {
            let end = to_semicolon(tokens, i);
            Ok((S::Sql(tokens[i..end].to_vec()), end + 1))
        }
    }
}

fn parse_declare(tokens: &[Token], i: usize, end: usize) -> Result<(S, usize), MyError> {
    let w1 = word(tokens, i + 1);
    if matches!(w1.as_str(), "CONTINUE" | "EXIT" | "UNDO") {
        if w1 == "UNDO" {
            return Err(MyError::unsupported("UNDO handlers"));
        }
        if !(kw(tokens, i + 2, "HANDLER") && kw(tokens, i + 3, "FOR")) {
            return Err(MyError::syntax("DECLARE … HANDLER FOR was expected"));
        }
        // Conditions, comma-separated, then the handler's statement.
        let mut j = i + 4;
        let mut conditions = Vec::new();
        loop {
            match word(tokens, j).as_str() {
                "NOT" if kw(tokens, j + 1, "FOUND") => {
                    conditions.push(Condition::NotFound);
                    j += 2;
                }
                "SQLEXCEPTION" => {
                    conditions.push(Condition::Exception);
                    j += 1;
                }
                "SQLWARNING" => {
                    conditions.push(Condition::Warning);
                    j += 1;
                }
                "SQLSTATE" => {
                    j += 1;
                    if kw(tokens, j, "VALUE") {
                        j += 1;
                    }
                    match tokens.get(j).map(|t| &t.tok) {
                        Some(Tok::Str(s)) => conditions
                            .push(Condition::State(String::from_utf8_lossy(s).into_owned())),
                        _ => return Err(MyError::syntax("SQLSTATE needs a string")),
                    }
                    j += 1;
                }
                _ => match tokens.get(j).map(|t| &t.tok) {
                    Some(Tok::Num(n)) => {
                        conditions.push(Condition::Code(
                            n.parse()
                                .map_err(|_| MyError::syntax("an error code was expected"))?,
                        ));
                        j += 1;
                    }
                    _ => return Err(MyError::unsupported("handlers for named conditions")),
                },
            }
            if tokens.get(j).is_some_and(|t| t.is_op(",")) {
                j += 1;
                continue;
            }
            break;
        }
        let (body, next) = parse_stmt(tokens, j)?;
        return Ok((
            S::Handler {
                exit: w1 == "EXIT",
                conditions,
                body: Box::new(body),
            },
            next,
        ));
    }
    let cursor_at = (i + 2..end).find(|&k| kw(tokens, k, "CURSOR"));
    if let Some(c) = cursor_at.filter(|&c| c == i + 2) {
        if !kw(tokens, c + 1, "FOR") {
            return Err(MyError::syntax("DECLARE … CURSOR FOR was expected"));
        }
        return Ok((
            S::Cursor {
                name: ident_lower(tokens, i + 1)?,
                select: tokens[c + 2..end].to_vec(),
            },
            end + 1,
        ));
    }
    if kw(tokens, i + 2, "CONDITION") {
        return Err(MyError::unsupported("DECLARE … CONDITION"));
    }
    // DECLARE a, b type [DEFAULT expr]
    let default_at = (i + 1..end).find(|&k| kw(tokens, k, "DEFAULT"));
    let decl_end = default_at.unwrap_or(end);
    let mut names = Vec::new();
    let mut k = i + 1;
    while k < decl_end {
        names.push(ident_lower(tokens, k)?);
        if tokens.get(k + 1).is_some_and(|t| t.is_op(",")) {
            k += 2;
        } else {
            break;
        }
    }
    let default = default_at.map(|d| tokens[d + 1..end].to_vec());
    let ty = VarType::of(tokens.get(k + 1..decl_end).unwrap_or_default());
    Ok((S::Declare { names, ty, default }, end + 1))
}

/// Each local variable's name, where it stands for its value, as its value.
pub(crate) fn substitute(tokens: &[Token], value_of: &dyn Fn(&str) -> Option<Token>) -> Vec<Token> {
    let mut out = Vec::with_capacity(tokens.len());
    for (k, t) in tokens.iter().enumerate() {
        let local = match &t.tok {
            Tok::Word(w) => Some(w.to_lowercase()),
            Tok::Quoted(q) => Some(q.to_lowercase()),
            _ => None,
        };
        if let Some(name) = local {
            let after_dot = k > 0 && tokens[k - 1].is_op(".");
            let qualifier = tokens
                .get(k + 1)
                .is_some_and(|n| n.is_op(".") || n.is_op("("));
            let alias = k > 0 && tokens[k - 1].is_word("AS");
            if !after_dot && !qualifier && !alias {
                if let Some(mut v) = value_of(&name) {
                    v.space = t.space;
                    v.span = t.span;
                    out.push(v);
                    continue;
                }
            }
        }
        out.push(t.clone());
    }
    out
}

/// The query of a `SELECT … INTO`, and its variables, a user's with its `@`.
pub(crate) type SelectInto = (Vec<Token>, Vec<String>);

/// `SELECT … INTO a, b [FROM …]`: the query without its INTO, and the
/// variables; an error when they are none.
pub(crate) fn select_into(tokens: &[Token]) -> Option<Result<SelectInto, MyError>> {
    if !kw(tokens, 0, "SELECT") && !kw(tokens, 0, "WITH") && !tokens.first()?.is_op("(") {
        return None;
    }
    let into = crate::sqlcompat::find_top(tokens, 0, &["INTO"])?;
    if kw(tokens, into + 1, "OUTFILE") || kw(tokens, into + 1, "DUMPFILE") {
        return Some(Err(MyError::unsupported("SELECT … INTO a file on the server")));
    }
    let end = crate::sqlcompat::find_top(
        tokens,
        into,
        &[
            "FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "FOR", "LOCK", "UNION", "EXCEPT", "INTERSECT",
        ],
    )
    .unwrap_or(tokens.len());
    // Of the last SELECT of a set operation alone, whatever clauses follow it.
    if crate::sqlcompat::find_top(tokens, into, &["UNION", "EXCEPT", "INTERSECT"]).is_some() {
        return Some(Err(misplaced_into()));
    }
    let names: Option<Vec<String>> = split_commas(&tokens[into + 1..end])
        .iter()
        .map(|part| match part.as_slice() {
            [Token { tok: Tok::UserVar(u), .. }] => Some(format!("@{}", u.to_lowercase())),
            [name] => name.ident().map(str::to_lowercase),
            _ => None,
        })
        .collect();
    let Some(names) = names.filter(|n| !n.is_empty()) else {
        return Some(Err(MyError::syntax("You have an error in your SQL syntax: INTO takes variables")));
    };
    let mut query = tokens[..into].to_vec();
    query.extend(tokens[end..].iter().cloned());
    Some(Ok((query, names)))
}

/// ER_MISPLACED_INTO.
pub(crate) fn misplaced_into() -> MyError {
    MyError::new(
        3954,
        "HY000",
        "Misplaced INTO clause, INTO is not allowed inside subqueries, and must be placed at end of UNION clauses.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mysql::lex::{Mode, lex};

    fn t(sql: &str) -> Vec<Token> {
        lex(sql.as_bytes(), Mode::default()).unwrap()
    }

    #[test]
    fn splits_around_bodies() {
        let sql = "DROP PROCEDURE IF EXISTS p; CREATE DEFINER=`root`@`localhost` PROCEDURE p(IN a INT, OUT b INT)
            BEGIN
              DECLARE i INT DEFAULT 0;
              IF (a > 1) THEN SET b = 1; ELSEIF a = 0 THEN SET b = 0; ELSE SET b = CASE WHEN a < 0 THEN -1 END; END IF;
              l1: WHILE i < a DO SET i = i + 1; IF i > 5 THEN LEAVE l1; END IF; END WHILE l1;
              REPEAT SET i = i - 1; UNTIL i <= 0 END REPEAT;
              SELECT IF(a > 0, 'pos', 'neg'), REPEAT('x', 2);
            END; SELECT 1";
        let parts = split(t(sql));
        assert_eq!(parts.len(), 3, "{parts:?}");
        let def = parse_create(&parts[1]).unwrap().unwrap();
        assert_eq!(def.name, "p");
        assert_eq!(def.params.len(), 2);
        assert_eq!(def.params[1].mode, ParamMode::Out);
        let body = parse_body(&def.body).unwrap();
        let S::Block { body, .. } = &body[0] else {
            panic!("{body:?}")
        };
        assert_eq!(body.len(), 5, "{body:?}");
        assert!(matches!(&body[1], S::If { branches, otherwise: Some(_) } if branches.len() == 2));
        assert!(matches!(&body[2], S::While { label: Some(l), .. } if l == "l1"));
        assert!(matches!(&body[3], S::Repeat { .. }));
        assert!(matches!(&body[4], S::Sql(_)));
    }

    #[test]
    fn a_decimal_is_kept_as_it_is_declared() {
        let of = |ty: &str| VarType::of(&t(ty));
        assert_eq!(of("DECIMAL(12,2)"), VarType::Decimal { precision: 12, scale: 2, unsigned: false });
        assert_eq!(of("numeric unsigned"), VarType::Decimal { precision: 10, scale: 0, unsigned: true });
        assert_eq!((of("INT UNSIGNED"), of("VARCHAR(20)")), (VarType::Number, VarType::Other));

        let money = of("DECIMAL(5,2)");
        let keep = |v: &str| money.keep("c", Value::Str(v.into()), true);
        for (given, kept) in [
            ("100", "100.00"),
            ("30.00", "30.00"),
            ("0.005", "0.01"),
            ("0.004", "0.00"),
            ("-0.004", "0.00"),
            ("-1.005", "-1.01"),
            (".5", "0.50"),
            ("1e2", "100.00"),
            ("1.5E-1", "0.15"),
            ("1e-999999999999999999999", "0.00"),
            ("0e99", "0.00"),
            ("0009.995", "10.00"),
            ("999.99", "999.99"),
            (" 7 ", "7.00"),
        ] {
            assert_eq!(keep(given).unwrap(), Value::Num(kept.into()), "{given}");
        }
        for past in ["1000", "999.995", "-1000", "1e400", "1e999999999999999999999"] {
            let e = keep(past).unwrap_err();
            assert_eq!((e.code, e.state), (1264, "22003"), "{past}");
        }
        for none in ["", "abc", "1x", "1.2.3", "-", "."] {
            assert_eq!(keep(none).unwrap_err().code, 1366, "{none:?}");
        }
        // Outside strict mode the nearest value is kept.
        let loose = |ty: VarType, v: &str| ty.keep("c", Value::Str(v.into()), false).unwrap();
        assert_eq!(loose(money, "1000"), Value::Num("999.99".into()));
        assert_eq!(loose(money, "-1000"), Value::Num("-999.99".into()));
        assert_eq!(loose(money, "12abc"), Value::Num("12.00".into()));
        assert_eq!(loose(of("DECIMAL(5,2) UNSIGNED"), "-3"), Value::Num("0.00".into()));

        assert_eq!(money.keep("c", Value::Int(7), true).unwrap(), Value::Num("7.00".into()));
        assert_eq!(money.keep("c", Value::Null, true).unwrap(), Value::Null);
        assert_eq!(of("INT").keep("n", Value::Num("1.5".into()), true).unwrap(), Value::Num("1.5".into()));
        let int = |v: &str| of("INT").keep("n", Value::Str(v.into()), true).unwrap();
        assert_eq!((int("100"), int("100.50")), (Value::Int(100), Value::Num("100.50".into())));
        assert_eq!(int("12x"), Value::Str("12x".into()));
        assert_eq!(of("TEXT").keep("s", Value::Num("1.5".into()), true).unwrap(), Value::Str("1.5".into()));

        // Both places a type is written.
        let def = parse_create(&t("CREATE PROCEDURE p(amt DECIMAL(12,2), OUT o INT) BEGIN DECLARE a, b DECIMAL(6,3) DEFAULT 1; END"))
            .unwrap()
            .unwrap();
        assert_eq!(def.params[0].ty, of("DECIMAL(12,2)"));
        assert_eq!(def.params[1].ty, VarType::Number);
        let body = parse_body(&def.body).unwrap();
        let S::Block { body, .. } = &body[0] else { panic!("{body:?}") };
        assert!(
            matches!(&body[0], S::Declare { names, ty, default: Some(_) } if names.len() == 2 && *ty == of("DECIMAL(6,3)")),
            "{body:?}"
        );
    }

    #[test]
    fn a_body_nested_too_deep_is_refused() {
        let run = || {
            let nested = |n: usize, open: &str, close: &str| {
                parse_body(&t(&format!("BEGIN {}SET @a = 1; {}END", open.repeat(n), close.repeat(n)))).map(|_| ())
            };
            for (open, close) in [
                ("BEGIN ", "END; "),
                ("IF 1 THEN ", "END IF; "),
                ("CASE 1 WHEN 1 THEN ", "END CASE; "),
                ("LOOP ", "END LOOP; "),
                ("WHILE 1 DO ", "END WHILE; "),
                ("BEGIN DECLARE EXIT HANDLER FOR SQLEXCEPTION ", "END; "),
            ] {
                assert!(nested(100, open, close).is_ok(), "{open}");
                assert_eq!(nested(5_000, open, close).unwrap_err().code, 1436, "{open}");
                assert!(nested(100, open, close).is_ok(), "nothing is left behind: {open}");
            }
        };
        std::thread::Builder::new().stack_size(32 << 20).spawn(run).unwrap().join().unwrap();
    }

    #[test]
    fn cursors_and_handlers() {
        let body = parse_body(&t("BEGIN
            DECLARE done INT DEFAULT FALSE;
            DECLARE v INT;
            DECLARE c CURSOR FOR SELECT id FROM t ORDER BY id;
            DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = TRUE;
            DECLARE EXIT HANDLER FOR SQLEXCEPTION, SQLSTATE '23000' BEGIN ROLLBACK; RESIGNAL; END;
            OPEN c;
            read_loop: LOOP
              FETCH c INTO v;
              IF done THEN LEAVE read_loop; END IF;
              CASE v WHEN 1 THEN SELECT 'one'; ELSE SELECT 'other'; END CASE;
            END LOOP;
            CLOSE c;
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'stop', MYSQL_ERRNO = 5001;
          END"))
        .unwrap();
        let S::Block { body, .. } = &body[0] else {
            panic!()
        };
        assert!(matches!(&body[2], S::Cursor { name, .. } if name == "c"));
        assert!(
            matches!(&body[3], S::Handler { exit: false, conditions, .. } if conditions == &[Condition::NotFound])
        );
        assert!(
            matches!(&body[4], S::Handler { exit: true, conditions, body } if conditions.len() == 2 && matches!(**body, S::Block { .. }))
        );
        assert!(matches!(&body[6], S::Loop { label: Some(_), body } if body.len() == 3));
        assert!(matches!(&body[8], S::Signal { state, code: Some(5001), .. } if state == "45000"));
        assert!(Condition::Exception.matches(1062, "23000"));
        assert!(!Condition::Exception.matches(1329, "02000"));
    }

    #[test]
    fn variables_and_select_into() {
        let v = |n: &str| (n == "p_id").then(|| Token::new(Tok::Num("7".into())));
        let out = substitute(
            &t("SELECT p_id AS p_id, t.p_id, p_id(1) FROM t WHERE id = p_id"),
            &v,
        );
        assert_eq!(
            crate::sqlcompat::render_text(&out),
            "SELECT 7 AS p_id, t.p_id, p_id(1) FROM t WHERE id = 7"
        );
        let (q, names) = select_into(&t("SELECT a, b INTO x, @y FROM t WHERE c = 1")).unwrap().unwrap();
        assert_eq!(
            crate::sqlcompat::render_text(&q),
            "SELECT a, b FROM t WHERE c = 1"
        );
        assert_eq!(names, ["x", "@y"]);

        let read = |sql: &str| {
            select_into(&t(sql)).map(|r| r.map(|(q, n)| (crate::sqlcompat::render_text(&q), n.join(","))).map_err(|e| e.code))
        };
        for (sql, query, variables) in [
            ("SELECT a FROM t WHERE c = 1 INTO @V", "SELECT a FROM t WHERE c = 1", "@v"),
            ("SELECT a INTO @v FROM t FOR UPDATE", "SELECT a FROM t FOR UPDATE", "@v"),
            ("SELECT a FROM t LIMIT 1 INTO @v LOCK IN SHARE MODE", "SELECT a FROM t LIMIT 1 LOCK IN SHARE MODE", "@v"),
            ("SELECT 1 UNION SELECT 2 INTO @v", "SELECT 1 UNION SELECT 2", "@v"),
            ("SELECT 1 UNION SELECT a INTO @v FROM t", "SELECT 1 UNION SELECT a FROM t", "@v"),
            (
                "SELECT a INTO @v FROM t WHERE c = (SELECT 1 UNION SELECT 1)",
                "SELECT a FROM t WHERE c = (SELECT 1 UNION SELECT 1)",
                "@v",
            ),
            // A column of that name.
            ("SELECT u.union INTO @v FROM u WHERE u.union = 5", "SELECT u.union FROM u WHERE u.union = 5", "@v"),
            ("WITH c AS (SELECT 1 AS n) SELECT n INTO @v FROM c", "WITH c AS (SELECT 1 AS n) SELECT n FROM c", "@v"),
        ] {
            assert_eq!(read(sql), Some(Ok((query.to_string(), variables.to_string()))), "{sql}");
        }
        for (sql, code) in [
            ("SELECT a INTO @v, FROM t", 1064),
            ("SELECT a INTO FROM t", 1064),
            ("SELECT a INTO 5 FROM t", 1064),
            ("SELECT a INTO @v UNION SELECT 2", 3954),
            ("SELECT a INTO @v FROM t UNION SELECT 2", 3954),
            ("SELECT a INTO @v FROM t WHERE c = 1 EXCEPT SELECT 2", 3954),
            ("SELECT 1 UNION SELECT a INTO @v FROM t INTERSECT SELECT 2", 3954),
            ("SELECT a INTO OUTFILE '/tmp/x' FROM t", 1235),
        ] {
            assert_eq!(read(sql), Some(Err(code)), "{sql}");
        }
        assert_eq!(read("INSERT INTO t SELECT a FROM u"), None);
        assert_eq!(read("SELECT (SELECT a INTO @v FROM t)"), None);
    }
}

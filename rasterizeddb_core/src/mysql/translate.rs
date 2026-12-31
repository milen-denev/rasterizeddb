//! MySQL statements, rewritten into the dialect the engine speaks.
//!
//! Token-level, never text substitution: a rewrite sees what the lexer saw,
//! so a keyword inside a string or a quoted name is never touched.
//!
//! **Identifiers.** MySQL's column names are case-insensitive; PostgreSQL
//! folds unquoted names to lower case and keeps quoted ones exact. Every
//! name — bare or `` `quoted` `` — is therefore sent folded to lower case, so
//! `` `UserId` ``, `userid` and `USERID` are one column, as in MySQL. What
//! MySQL shows as written is a result column's *name*, so the select list
//! keeps it: an unaliased item is named by its text as written
//! (`COUNT(*)`, `UserId`), and an alias keeps its case. The one place the
//! difference shows is `SELECT *`, whose names are the lower-cased ones the
//! table was created with.
//!
//! **Division.** MySQL's `/` never truncates (`7 / 2` is `3.5000`), where the
//! engine's integer division does. `a / b` is sent as `a * 1.0 / b`: the
//! multiplication has `/`'s precedence and associativity, so whatever `a`
//! was, it is the same operand, now exact.
//!
//! **Booleans.** MySQL's `TRUE` is the integer 1; a `BOOLEAN` column is a
//! `TINYINT(1)`. Such columns are created as `boolean` (the engine compares
//! and stores integers into them), and `TRUE`/`FALSE` in expressions are
//! sent as `1`/`0`, which is what MySQL computes with.

use std::collections::{HashMap, HashSet};

use rclite::Arc;

use super::lex::{Mode, Tok, Token, matching_paren, split_commas};
pub(crate) use crate::sqlcompat::{
    call, find_top, ident_sql, kw, literal_str, quote_ident, string_sql, wrap,
};
use crate::sqlcompat::{key_columns, key_items, key_operand};

/// Tokens back to text. Never fails today; kept fallible so a rewrite that
/// leaves something unrenderable can say so.
pub(crate) fn render(tokens: &[Token]) -> Result<String, MyError> {
    Ok(crate::sqlcompat::render_text(tokens))
}
use crate::core::database::Database;

/// A value MySQL's session holds: a system or user variable.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Value {
    Null,
    Int(i64),
    /// A number with decimals, or one past an `i64`: its exact text.
    Num(String),
    Str(String),
}

impl Value {
    /// The value of a number written as `text`: digits, with a sign, a point
    /// and an exponent or without. Any other form stays a string.
    pub(crate) fn number(text: String) -> Value {
        if let Ok(n) = text.parse::<i64>() {
            return Value::Int(n);
        }
        // `1e-07`, as the engine writes a small DOUBLE.
        let exponent = text.bytes().any(|b| matches!(b, b'e' | b'E'))
            && text.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'e' | b'E' | b'.' | b'-' | b'+'))
            && text.parse::<f64>().is_ok_and(f64::is_finite);
        if exponent {
            return Value::Num(text);
        }
        let digits = text.strip_prefix('-').unwrap_or(&text);
        let plain = digits.bytes().any(|b| b.is_ascii_digit())
            && digits.bytes().all(|b| b.is_ascii_digit() || b == b'.')
            && digits.bytes().filter(|b| *b == b'.').count() <= 1;
        if plain { Value::Num(text) } else { Value::Str(text) }
    }

    pub(crate) fn token(&self) -> Token {
        match self {
            Value::Null => Token::word("NULL"),
            Value::Int(n) => Token::new(Tok::Num(n.to_string())),
            Value::Num(n) => Token::new(Tok::Num(n.clone())),
            Value::Str(s) => Token::new(Tok::Str(s.as_bytes().to_vec())),
        }
    }

    pub(crate) fn text(&self) -> Option<String> {
        match self {
            Value::Null => None,
            Value::Int(n) => Some(n.to_string()),
            Value::Num(s) | Value::Str(s) => Some(s.clone()),
        }
    }
}

/// An error in MySQL's terms: its number, SQLSTATE and message.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct MyError {
    pub(crate) code: u16,
    pub(crate) state: &'static str,
    pub(crate) message: String,
}

impl MyError {
    pub(crate) fn new(code: u16, state: &'static str, message: impl Into<String>) -> Self {
        MyError {
            code,
            state,
            message: message.into(),
        }
    }

    /// ER_PARSE_ERROR.
    pub(crate) fn syntax(message: impl Into<String>) -> Self {
        MyError::new(1064, "42000", message)
    }

    /// ER_NOT_SUPPORTED_YET.
    pub(crate) fn unsupported(what: impl Into<String>) -> Self {
        MyError::new(
            1235,
            "42000",
            format!(
                "This version of RasterizedDB doesn't yet support '{}'",
                what.into()
            ),
        )
    }
}

/// What the translation reads from the connection.
pub(crate) trait Env {
    fn system_variable(&self, name: &str) -> Option<Value>;
    fn user_variable(&self, name: &str) -> Value;
    fn database(&self) -> &Arc<Database>;
    fn database_name(&self) -> &str;
    /// The database `DATABASE()` answers: the session's own, also while a
    /// statement over another one runs there.
    fn session_database(&self) -> &str {
        self.database_name()
    }
    fn last_insert_id(&self) -> u64;
    fn found_rows(&self) -> u64;
    fn row_count(&self) -> i64;
    fn connection_id(&self) -> u32;
    fn user(&self) -> &str;
    fn mode(&self) -> Mode;
    /// A table's `ON UPDATE CURRENT_TIMESTAMP` columns (lower case).
    fn on_update_columns(&self, _table: &str) -> Vec<String> {
        Vec::new()
    }
    /// A table's columns declared with another spelling than the engine's
    /// lower-case name ([`NAMES_TABLE`]): engine name → as declared.
    /// MySQL's `information_schema.columns` as a derived table, when the
    /// connection built it for this statement.
    fn mysql_columns_view(&self) -> Option<&str> {
        None
    }
    /// A system view the session built for this statement: by its name in
    /// lower case (`tables`, `mysql.user`).
    fn mysql_system_view(&self, _name: &str) -> Option<&super::conn::system_views::SystemView> {
        None
    }
    /// The system view a derived table's text is.
    fn mysql_system_view_of(&self, _sql: &str) -> Option<&super::conn::system_views::SystemView> {
        None
    }
    fn declared_columns(&self, _table: &str) -> Option<&std::collections::HashMap<String, String>> {
        None
    }
}

/// Where the spellings columns were declared with are recorded, for the
/// columns whose spelling is not the engine's lower-case name (`ID`,
/// `userName`): MySQL names a result's columns as declared, and `SELECT *`
/// from the engine gave `id`, which `$post->ID` (WordPress) did not find.
/// `SELECT *` and `t.*` over such a table are spelled out, each column named
/// as declared (`rewrite_select`).
pub(crate) const NAMES_TABLE: &str = "__rdb_mysql_names";

/// Where `ON UPDATE CURRENT_TIMESTAMP` columns are recorded, one row per
/// column: the engine has no such attribute, so UPDATE sets them here.
pub(crate) const ON_UPDATE_TABLE: &str = "__rdb_mysql_on_update";

/// A change DDL makes to [`ON_UPDATE_TABLE`].
#[derive(Clone, Debug)]
pub(crate) enum MetaOp {
    Set(String, String),
    Unset(String, String),
    DropTable(String),
    RenameTable(String, String),
    RenameColumn(String, String, String),
    /// A column's declared spelling (table, engine name, as declared), or
    /// `None`: none other than the engine's.
    Name(String, String, Option<String>),
    /// A column's declared type and the engine type's MySQL name (table,
    /// column, both), or `None`: the engine's says it all
    /// ([`super::declared`]).
    Type(String, String, Option<(String, String)>),
}

/// The statements that keep [`ON_UPDATE_TABLE`] in step with a DDL
/// statement, run after it.
fn meta_statements(cx: &Cx) -> Vec<String> {
    let mut out = on_update_statements(cx);
    out.extend(name_statements(cx));
    out.extend(super::declared::type_statements(cx));
    out.extend(cx.counters.iter().cloned());
    out
}

fn on_update_statements(cx: &Cx) -> Vec<String> {
    let ops: Vec<&MetaOp> = cx.meta.iter().filter(|m| !matches!(m, MetaOp::Name(..) | MetaOp::Type(..))).collect();
    if ops.is_empty() {
        return Vec::new();
    }
    let exists = cx.env.database().has_table(ON_UPDATE_TABLE);
    if !exists && !ops.iter().any(|m| matches!(m, MetaOp::Set(..))) {
        return Vec::new();
    }
    let lit = |s: &str| crate::sqlcompat::string_sql(s.as_bytes());
    let key = |t: &str, c: &str| lit(&format!("{t}.{c}"));
    let mut out = Vec::new();
    if !exists {
        out.push(format!(
            "CREATE TABLE IF NOT EXISTS {ON_UPDATE_TABLE} (id text PRIMARY KEY, tbl text NOT NULL, col text NOT NULL)"
        ));
    }
    for op in ops {
        out.push(match op {
            MetaOp::Set(t, c) => format!(
                "INSERT INTO {ON_UPDATE_TABLE} (id, tbl, col) VALUES ({}, {}, {}) ON CONFLICT (id) DO NOTHING",
                key(t, c),
                lit(t),
                lit(c)
            ),
            MetaOp::Unset(t, c) => format!("DELETE FROM {ON_UPDATE_TABLE} WHERE id = {}", key(t, c)),
            MetaOp::DropTable(t) => format!("DELETE FROM {ON_UPDATE_TABLE} WHERE tbl = {}", lit(t)),
            MetaOp::RenameTable(a, b) => format!(
                "UPDATE {ON_UPDATE_TABLE} SET tbl = {b}, id = {b} || '.' || col WHERE tbl = {a}",
                a = lit(a),
                b = lit(b)
            ),
            MetaOp::RenameColumn(t, a, b) => format!(
                "UPDATE {ON_UPDATE_TABLE} SET col = {}, id = {} WHERE id = {}",
                lit(b),
                key(t, b),
                key(t, a)
            ),
            MetaOp::Name(..) | MetaOp::Type(..) => unreachable!("filtered out"),
        });
    }
    out
}

/// The statements keeping [`NAMES_TABLE`] in step with a DDL statement: made
/// at the first column declared with capitals, then each spelling recorded,
/// dropped, and moved with its table or column.
fn name_statements(cx: &Cx) -> Vec<String> {
    let exists = cx.env.database().has_table(NAMES_TABLE);
    let records = cx.meta.iter().any(|m| matches!(m, MetaOp::Name(_, _, Some(_))));
    if !exists && !records {
        return Vec::new();
    }
    let lit = |s: &str| crate::sqlcompat::string_sql(s.as_bytes());
    let key = |t: &str, c: &str| lit(&format!("{t}.{c}"));
    let mut out = Vec::new();
    if !exists {
        out.push(format!(
            "CREATE TABLE IF NOT EXISTS {NAMES_TABLE} (id text PRIMARY KEY, tbl text NOT NULL, col text NOT NULL, shown text NOT NULL)"
        ));
    }
    for op in &cx.meta {
        match op {
            MetaOp::Name(t, c, Some(shown)) => out.push(format!(
                "INSERT INTO {NAMES_TABLE} (id, tbl, col, shown) VALUES ({}, {}, {}, {}) ON CONFLICT (id) DO UPDATE SET shown = excluded.shown",
                key(t, c),
                lit(t),
                lit(c),
                lit(shown)
            )),
            MetaOp::Name(t, c, None) | MetaOp::Unset(t, c) if exists => {
                out.push(format!("DELETE FROM {NAMES_TABLE} WHERE id = {}", key(t, c)))
            }
            MetaOp::DropTable(t) if exists => out.push(format!("DELETE FROM {NAMES_TABLE} WHERE tbl = {}", lit(t))),
            MetaOp::RenameTable(a, b) if exists => out.push(format!(
                "UPDATE {NAMES_TABLE} SET tbl = {b}, id = {b} || '.' || col WHERE tbl = {a}",
                a = lit(a),
                b = lit(b)
            )),
            _ => {}
        }
    }
    out
}

/// `, c = CASE WHEN a IS DISTINCT FROM (new a) OR … THEN CURRENT_TIMESTAMP
/// ELSE c END` for each ON UPDATE column not assigned: MySQL sets it when
/// the row changes.
fn on_update_assignments(
    cx: &Cx,
    table: &str,
    qualifier: &str,
    assigned: &[(String, String)],
) -> String {
    let columns = cx.env.on_update_columns(table);
    if columns.is_empty() || assigned.is_empty() {
        return String::new();
    }
    let q = |c: &str| {
        if qualifier.is_empty() {
            ident_sql(c)
        } else {
            format!("{}.{}", ident_sql(qualifier), ident_sql(c))
        }
    };
    let changed = assigned
        .iter()
        .map(|(c, e)| format!("{} IS DISTINCT FROM ({e})", q(c)))
        .collect::<Vec<_>>()
        .join(" OR ");
    let mut out = String::new();
    for c in columns {
        if assigned.iter().any(|(a, _)| *a == c) {
            continue;
        }
        out.push_str(&format!(
            ", {} = CASE WHEN {changed} THEN CURRENT_TIMESTAMP ELSE {} END",
            ident_sql(&c),
            q(&c)
        ));
    }
    out
}

/// What kind of answer a forwarded statement gives.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Kind {
    /// Rows.
    Query,
    /// An INSERT or REPLACE. `auto` is the auto-increment column a
    /// `RETURNING` was added for, whose first value is the insert id;
    /// `supplied` (the table and that column) when the statement may give the
    /// column a value itself (named in its column list, or no list), after
    /// which the counter moves past the column's largest value, as MySQL's
    /// AUTO_INCREMENT does, whether or not the id is reported. `changes` is the table of one that changes a
    /// row already there (`ON DUPLICATE KEY UPDATE`, REPLACE).
    Insert { auto: Option<String>, supplied: Option<(String, String)>, changes: Option<String> },
    /// An UPDATE, DELETE or anything else answered with a count.
    Write,
    /// DDL: commits an open transaction first, as MySQL does.
    Ddl,
    /// Anything else answered with OK.
    Other,
}

impl Forward {
    /// Takes back the `RETURNING` added for the insert id.
    pub(crate) fn without_id(&mut self) {
        let Kind::Insert { auto, .. } = &mut self.kind else { return };
        let Some(column) = auto.take() else { return };
        let added = format!("RETURNING {}", ident_sql(&column));
        if let Some(sql) = self.statements.last_mut()
            && let Some(rest) = sql.trim_end().strip_suffix(added.as_str())
        {
            *sql = rest.trim_end().to_string();
        }
    }
}

/// A statement in the engine's dialect, ready to run.
#[derive(Clone, Debug)]
pub(crate) struct Forward {
    /// What to run, in order; the answer is the last one's (DDL that became
    /// a table and its indexes runs them all and answers OK).
    pub(crate) statements: Vec<String>,
    pub(crate) kind: Kind,
    /// `SQL_CALC_FOUND_ROWS`: the count query `FOUND_ROWS()` then reports.
    pub(crate) found_rows: Option<String>,
    /// How many `?` the statement had.
    pub(crate) params: usize,
    /// Foreign keys held back while `foreign_key_checks` is off, to be
    /// added when it is switched on again (a dump creates its tables in an
    /// order its keys do not follow).
    pub(crate) deferred: Vec<String>,
    /// This front end's own statements on its catalogue that the DDL needs
    /// (`ON_UPDATE_TABLE`), run after `statements` succeed and announced to
    /// the session as the front end's (`PgBridge::system_query`), which is
    /// what lets them past its catalogue guard.
    pub(crate) system: Vec<String>,
}

/// The words that never start an implicit alias.
const NOT_ALIAS: &[&str] = &[
    "END", "NULL", "TRUE", "FALSE", "FROM", "AS", "AND", "OR", "NOT", "IS", "IN", "LIKE", "THEN",
    "ELSE", "WHEN", "CASE", "BETWEEN", "DESC", "ASC", "DISTINCT", "UNKNOWN", "INTERVAL", "BINARY",
    "COLLATE", "ESCAPE",
];

/// Where the select list ends.
const SELECT_LIST_END: &[&str] = &[
    "FROM",
    "INTO",
    "WHERE",
    "GROUP",
    "HAVING",
    "ORDER",
    "LIMIT",
    "FOR",
    "UNION",
    "WINDOW",
    "LOCK",
    "EXCEPT",
    "INTERSECT",
];

const SELECT_MODIFIERS: &[&str] = &[
    "SQL_NO_CACHE",
    "SQL_CACHE",
    "HIGH_PRIORITY",
    "STRAIGHT_JOIN",
    "SQL_SMALL_RESULT",
    "SQL_BIG_RESULT",
    "SQL_BUFFER_RESULT",
];

pub(crate) struct Cx<'a> {
    pub(crate) env: &'a dyn Env,
    /// `?` becomes `$n` (a prepared statement); otherwise it is refused.
    pub(crate) placeholders: bool,
    /// Inside CREATE/ALTER: `TRUE`/`FALSE` stay what they are.
    ddl: bool,
    /// Select-list aliases, as written: a later reference keeps their case.
    aliases: Vec<String>,
    /// The table a CREATE / ALTER TABLE is defining.
    table: Option<String>,
    /// What the DDL changes in the ON UPDATE record.
    pub(crate) meta: Vec<MetaOp>,
    /// `COMMENT ON` statements for the comments the DDL gives.
    comments: Vec<String>,
    /// `AUTO_INCREMENT = n` ([`super::declared::counter_statement`]).
    counters: Vec<String>,
    /// A `MATCH … AGAINST` here is read as its relevance score: a select-list
    /// item, an `ORDER BY` term, a function's argument.
    relevance: bool,
    /// A CREATE TABLE's column `COLLATE` is honoured ([`engine_collation`]);
    /// elsewhere it is dropped, as before.
    collations: bool,
    /// The CTEs in front of a write, in lower case ([`refuse_cte`]).
    ctes: Vec<String>,
}

impl<'a> Cx<'a> {
    pub(crate) fn new(env: &'a dyn Env, placeholders: bool) -> Self {
        Cx {
            env,
            placeholders,
            ddl: false,
            aliases: Vec::new(),
            table: None,
            meta: Vec::new(),
            comments: Vec::new(),
            counters: Vec::new(),
            relevance: false,
            collations: false,
            ctes: Vec::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Expressions
// ---------------------------------------------------------------------------

/// The unit of `INTERVAL n unit` in the engine's words.
fn interval_unit(word: &str) -> Option<(&'static str, i64)> {
    Some(match word.to_ascii_uppercase().as_str() {
        "MICROSECOND" => ("microseconds", 1),
        "SECOND" => ("seconds", 1),
        "MINUTE" => ("minutes", 1),
        "HOUR" => ("hours", 1),
        "DAY" => ("days", 1),
        "WEEK" => ("days", 7),
        "MONTH" => ("months", 1),
        "QUARTER" => ("months", 3),
        "YEAR" => ("years", 1),
        _ => return None,
    })
}

/// `n unit` (after `INTERVAL`) as an interval expression.
fn interval_expr(amount: Vec<Token>, unit: &Token) -> Result<Vec<Token>, MyError> {
    let word = unit.ident().unwrap_or("");
    let Some((unit, factor)) = interval_unit(word) else {
        return Err(MyError::unsupported(format!("INTERVAL unit {word}")));
    };
    // A plain literal becomes one interval literal; anything else is a
    // multiple of one unit.
    if let [
        Token {
            tok: Tok::Num(n), ..
        },
    ] = amount.as_slice()
    {
        if let Ok(v) = n.parse::<i64>() {
            return Ok(vec![Token::raw(format!(
                "interval '{} {}'",
                v * factor,
                unit
            ))]);
        }
    }
    if let [
        Token {
            tok: Tok::Str(s), ..
        },
    ] = amount.as_slice()
    {
        if let Ok(v) = String::from_utf8_lossy(s).trim().parse::<i64>() {
            return Ok(vec![Token::raw(format!(
                "interval '{} {}'",
                v * factor,
                unit
            ))]);
        }
    }
    let mut out = wrap(amount);
    out.push(Token::op("*"));
    out.push(Token::raw(format!("interval '{} {}'", factor, unit)));
    Ok(wrap(out))
}

/// Words that stand before a parenthesised operand and are no function's
/// name: `SELECT (a + 1)` is not a call of `SELECT`.
const BEFORE_AN_OPERAND: &[&str] = &[
    "AND", "OR", "NOT", "XOR", "SELECT", "DISTINCT", "ALL", "WHERE", "HAVING", "ON", "BY", "SET", "CASE", "WHEN", "THEN",
    "ELSE", "IN", "LIKE", "BETWEEN", "IS", "RETURNING", "LIMIT", "OFFSET", "AS", "FROM", "UNION", "EXCEPT", "INTERSECT",
];

/// Where the operand ending just before `i` starts.
pub(crate) fn operand_start(tokens: &[Token], i: usize) -> Option<usize> {
    if i == 0 {
        return None;
    }
    let mut j = i - 1;
    if tokens[j].is_op(")") {
        let mut depth = 0i32;
        loop {
            if tokens[j].is_op(")") {
                depth += 1;
            } else if tokens[j].is_op("(") {
                depth -= 1;
                if depth == 0 {
                    break;
                }
            }
            if j == 0 {
                return None;
            }
            j -= 1;
        }
        // A function call: its name is part of the operand.
        if j > 0
            && matches!(tokens[j - 1].tok, Tok::Word(_) | Tok::Raw(_))
            && !BEFORE_AN_OPERAND.iter().any(|w| tokens[j - 1].is_word(w))
        {
            j -= 1;
        }
    }
    // Qualified names: `a.b.c`.
    while j >= 2 && tokens[j - 1].is_op(".") {
        j -= 2;
    }
    Some(j)
}

/// Where the left side of the `DIV` at `i` starts: MySQL gives `DIV` the
/// rank of `*`, `/` and `%` and reads them from the left, so it is all of
/// `a * b` in `a * b DIV c`. Read in the statement's own tokens.
fn dividend_start(tokens: &[Token], i: usize) -> Option<usize> {
    let mut end = i;
    loop {
        let mut start = factor_start(tokens, end)?;
        // `a / -b DIV c`: the signs before it, when nothing they could
        // subtract from is there.
        while start > 0
            && ["-", "+", "~"].iter().any(|s| tokens[start - 1].is_op(s))
            && (start == 1 || !ends_an_operand(&tokens[start - 2]))
        {
            start -= 1;
        }
        let chained = start > 1
            && (["*", "/", "%", "^"].iter().any(|o| tokens[start - 1].is_op(o))
                || tokens[start - 1].is_word("DIV")
                || tokens[start - 1].is_word("MOD"))
            && ends_an_operand(&tokens[start - 2]);
        if !chained {
            return Some(start);
        }
        end = start - 1;
    }
}

/// Whether `token` can be the last of an operand.
fn ends_an_operand(token: &Token) -> bool {
    match &token.tok {
        Tok::Op(o) => o == ")",
        Tok::Word(w) => {
            !BEFORE_AN_OPERAND.iter().chain(&["DIV", "MOD", "BINARY", "REGEXP", "RLIKE", "INTERVAL"]).any(|b| w.eq_ignore_ascii_case(b))
        }
        _ => true,
    }
}

/// Where the one factor that ends just before `end` starts: a value, a call,
/// a group, a `CASE … END`, a column's JSON path.
fn factor_start(tokens: &[Token], end: usize) -> Option<usize> {
    let (mut end, mut last) = (end, end.checked_sub(1)?);
    while last >= 2 && (tokens[last - 1].is_op("->") || tokens[last - 1].is_op("->>")) {
        end = last - 1;
        last = end - 1;
    }
    if tokens[last].is_word("END") {
        let mut open = 0usize;
        for j in (0..=last).rev() {
            if tokens[j].is_word("END") {
                open += 1;
            } else if tokens[j].is_word("CASE") {
                open -= 1;
                if open == 0 {
                    return Some(j);
                }
            }
        }
        return None;
    }
    if !ends_an_operand(&tokens[last]) {
        return None;
    }
    let start = operand_start(tokens, end)?;
    // `a MOD (b) DIV c`: an operator there, where `MOD(a, b)` is a call.
    let operator = tokens[last].is_op(")")
        && (tokens[start].is_word("DIV")
            || (tokens[start].is_word("MOD") && split_commas(&tokens[start + 2..last]).len() < 2));
    Some(if operator { start + 1 } else { start })
}

/// Where the right side of a `DIV`, starting at `i`, ends (inclusive): one
/// factor, its signs, and what binds closer than `DIV` (`^`, a JSON path).
fn divisor_end(tokens: &[Token], i: usize) -> Option<usize> {
    let mut at = i;
    loop {
        while tokens.get(at).is_some_and(|t| t.is_op("-") || t.is_op("+") || t.is_op("~")) {
            at += 1;
        }
        let mut end = if tokens.get(at)?.is_word("CASE") {
            let mut open = 0usize;
            (at..tokens.len()).find(|&j| {
                open += usize::from(tokens[j].is_word("CASE"));
                open -= usize::from(tokens[j].is_word("END"));
                open == 0
            })?
        } else {
            operand_end(tokens, at)?
        };
        while tokens.get(end + 1).is_some_and(|o| o.is_op("->") || o.is_op("->>")) && end + 2 < tokens.len() {
            end += 2;
        }
        if !tokens.get(end + 1).is_some_and(|o| o.is_op("^")) {
            return Some(end);
        }
        at = end + 2;
    }
}

/// `operand` as DIV reads it: a string by itself is the number it starts
/// with, 0 when it starts with none.
fn numeric_operand(operand: Vec<Token>) -> Vec<Token> {
    let Some(text) = str_of(&operand) else { return operand };
    let text = text.trim_start();
    let sign = usize::from(text.starts_with(['-', '+']));
    let whole = sign + text[sign..].bytes().take_while(u8::is_ascii_digit).count();
    let part = text[whole..].strip_prefix('.').map_or(0, |rest| 1 + rest.bytes().take_while(u8::is_ascii_digit).count());
    let number = &text[..whole + part];
    let number = if number.bytes().any(|b| b.is_ascii_digit()) { number.trim_start_matches('+') } else { "0" };
    vec![Token::raw(format!("({number})"))]
}

/// Where the operand starting at `i` ends (inclusive).
pub(crate) fn operand_end(tokens: &[Token], i: usize) -> Option<usize> {
    let mut j = i;
    let first = tokens.get(j)?;
    if first.is_op("-") || first.is_op("+") {
        j += 1;
    }
    let t = tokens.get(j)?;
    if t.is_op("(") {
        return matching_paren(tokens, j);
    }
    if matches!(t.tok, Tok::Word(_) | Tok::Raw(_))
        && tokens.get(j + 1).is_some_and(|n| n.is_op("("))
    {
        return matching_paren(tokens, j + 1);
    }
    while tokens.get(j + 1).is_some_and(|n| n.is_op(".")) && tokens.get(j + 2).is_some() {
        j += 2;
    }
    Some(j)
}

/// A MySQL JSON path (`$.a.b[0]`) as a chain of `->` steps.
fn json_path_steps(path: &str) -> Result<Vec<String>, MyError> {
    let bad = || {
        MyError::new(
            3143,
            "42000",
            format!("Invalid JSON path expression '{path}'"),
        )
    };
    let mut rest = path.trim().strip_prefix('$').ok_or_else(bad)?;
    let mut steps = Vec::new();
    while !rest.is_empty() {
        if let Some(r) = rest.strip_prefix('.') {
            if let Some(r) = r.strip_prefix('"') {
                let end = r.find('"').ok_or_else(bad)?;
                steps.push(format!("'{}'", r[..end].replace('\'', "''")));
                rest = &r[end + 1..];
            } else {
                let end = r.find(['.', '[']).unwrap_or(r.len());
                let key = &r[..end];
                if key.is_empty() || key == "*" {
                    return Err(MyError::unsupported("JSON path wildcards"));
                }
                steps.push(format!("'{}'", key.replace('\'', "''")));
                rest = &r[end..];
            }
        } else if let Some(r) = rest.strip_prefix('[') {
            let end = r.find(']').ok_or_else(bad)?;
            let index: i64 = r[..end]
                .trim()
                .parse()
                .map_err(|_| MyError::unsupported("JSON path wildcards or ranges"))?;
            steps.push(index.to_string());
            rest = &r[end + 1..];
        } else {
            return Err(bad());
        }
    }
    Ok(steps)
}

fn json_chain(doc: Vec<Token>, path: &str, unquote: bool) -> Result<Vec<Token>, MyError> {
    let steps = json_path_steps(path)?;
    let mut out = wrap(doc);
    if steps.is_empty() {
        if unquote {
            out.push(Token::raw("#>> '{}'"));
        }
        return Ok(wrap(out));
    }
    let last = steps.len() - 1;
    for (i, step) in steps.into_iter().enumerate() {
        out.push(Token::op(if unquote && i == last { "->>" } else { "->" }));
        out.push(Token::raw(step));
    }
    Ok(wrap(out))
}

fn str_of(tokens: &[Token]) -> Option<String> {
    match tokens {
        [
            Token {
                tok: Tok::Str(s), ..
            },
        ] => Some(String::from_utf8_lossy(s).into_owned()),
        _ => None,
    }
}

/// MySQL's `DATE_FORMAT` pattern as a `to_char` one.
fn date_format_pattern(fmt: &str) -> Result<String, MyError> {
    let mut out = String::new();
    let mut literal = String::new();
    // Punctuation stands for itself in a to_char template; only text with
    // letters (which could read as a pattern) is quoted.
    let flush = |out: &mut String, literal: &mut String| {
        if literal.is_empty() {
            return;
        }
        if literal
            .chars()
            .any(|c| c.is_alphanumeric() || c == '"' || c == '\\')
        {
            out.push('"');
            out.push_str(&literal.replace('"', "\\\""));
            out.push('"');
        } else {
            out.push_str(literal);
        }
        literal.clear();
    };
    let mut chars = fmt.chars();
    while let Some(c) = chars.next() {
        if c != '%' {
            literal.push(c);
            continue;
        }
        let Some(spec) = chars.next() else {
            literal.push('%');
            break;
        };
        let pg = match spec {
            'Y' => "YYYY",
            'y' => "YY",
            'm' => "MM",
            'c' => "FMMM",
            'd' => "DD",
            'e' => "FMDD",
            'H' => "HH24",
            'k' => "FMHH24",
            'h' | 'I' => "HH12",
            'l' => "FMHH12",
            'i' => "MI",
            's' | 'S' => "SS",
            'f' => "US",
            'p' => "AM",
            'M' => "FMMonth",
            'b' => "Mon",
            'W' => "FMDay",
            'a' => "Dy",
            'j' => "DDD",
            'T' => "HH24:MI:SS",
            'r' => "HH12:MI:SS AM",
            '%' => {
                literal.push('%');
                continue;
            }
            other => {
                return Err(MyError::unsupported(format!(
                    "DATE_FORMAT specifier %{other}"
                )));
            }
        };
        flush(&mut out, &mut literal);
        out.push_str(pg);
    }
    flush(&mut out, &mut literal);
    Ok(out)
}

/// A MySQL type name (`CAST(x AS …)`, a column's type) in the engine's words.
/// `tokens` is the type as written; returns the type and whether it is an
/// unsigned or zerofill one (already accounted for).
pub(crate) fn map_type(tokens: &[Token], for_cast: bool) -> Result<String, MyError> {
    let name = tokens
        .first()
        .and_then(|t| t.ident())
        .ok_or_else(|| MyError::syntax("a type name was expected"))?
        .to_ascii_uppercase();
    // Parenthesised arguments, as text.
    let mut args: Vec<String> = Vec::new();
    let mut idx = 1;
    if tokens.get(1).is_some_and(|t| t.is_op("(")) {
        let close = matching_paren(tokens, 1)
            .ok_or_else(|| MyError::syntax("unbalanced type arguments"))?;
        for part in split_commas(&tokens[2..close]) {
            args.push(render(&part)?);
        }
        idx = close + 1;
    }
    let rest: Vec<String> = tokens[idx..].iter().filter_map(|t| t.upper()).collect();
    let unsigned = rest.iter().any(|w| w == "UNSIGNED");
    let arg = |i: usize| args.get(i).cloned();
    let precision = |default_p: &str, default_s: &str| -> String {
        match (arg(0), arg(1)) {
            (Some(p), Some(s)) => format!("numeric({p},{s})"),
            (Some(p), None) => format!("numeric({p},0)"),
            _ => format!("numeric({default_p},{default_s})"),
        }
    };
    Ok(match name.as_str() {
        // CAST targets.
        "SIGNED" | "UNSIGNED" if for_cast => "bigint".into(),
        "CHAR" | "NCHAR" | "VARCHAR" if for_cast => match arg(0) {
            Some(n) => format!("varchar({n})"),
            None => "text".into(),
        },
        "BINARY" | "VARBINARY" if for_cast => "bytea".into(),
        // Integers. Unsigned widens to the next type that holds its range;
        // BIGINT UNSIGNED stays bigint (values past 2^63 are refused).
        "TINYINT" if args.first().map(|a| a == "1").unwrap_or(false) && !unsigned => {
            "boolean".into()
        }
        "BOOL" | "BOOLEAN" => "boolean".into(),
        "TINYINT" => "smallint".into(),
        "SMALLINT" => {
            if unsigned {
                "integer".into()
            } else {
                "smallint".into()
            }
        }
        "MEDIUMINT" => "integer".into(),
        "INT" | "INTEGER" | "INT4" => {
            if unsigned {
                "bigint".into()
            } else {
                "integer".into()
            }
        }
        "BIGINT" | "INT8" => "bigint".into(),
        "SERIAL" => "bigserial".into(),
        "DECIMAL" | "NUMERIC" | "DEC" | "FIXED" => precision("10", "0"),
        "FLOAT" => match arg(0).and_then(|p| p.parse::<u32>().ok()) {
            Some(p) if p > 24 => "double precision".into(),
            _ => "real".into(),
        },
        "DOUBLE" | "REAL" | "FLOAT8" => "double precision".into(),
        "FLOAT4" => "real".into(),
        "BIT" => match arg(0).as_deref() {
            None | Some("1") => "boolean".into(),
            _ => "bigint".into(),
        },
        // Strings. CHAR is varchar: MySQL strips CHAR's padding on read,
        // where a padded type would keep it.
        "CHAR" | "NCHAR" | "CHARACTER" => match arg(0) {
            Some(n) => format!("varchar({n})"),
            None => "varchar(1)".into(),
        },
        "VARCHAR" | "NVARCHAR" | "VARCHARACTER" => match arg(0) {
            Some(n) => format!("varchar({n})"),
            None => "text".into(),
        },
        "TINYTEXT" | "TEXT" | "MEDIUMTEXT" | "LONGTEXT" | "LONG" => "text".into(),
        "BINARY" | "VARBINARY" | "TINYBLOB" | "BLOB" | "MEDIUMBLOB" | "LONGBLOB" => "bytea".into(),
        "ENUM" | "SET" => "text".into(),
        // Time.
        "DATE" => "date".into(),
        "DATETIME" => "timestamp".into(),
        "TIMESTAMP" => "timestamptz".into(),
        "TIME" => "time".into(),
        "YEAR" => "smallint".into(),
        "JSON" => "jsonb".into(),
        "UUID" => "uuid".into(),
        "DOUBLE PRECISION" => "double precision".into(),
        other => return Err(MyError::unsupported(format!("the {other} type"))),
    })
}

/// MySQL functions whose value is a string (what [`compared_with_number`]
/// reads as a number beside a numeric literal).
fn is_string_call(name: &str) -> bool {
    [
        "SUBSTRING_INDEX", "SUBSTRING", "SUBSTR", "MID", "LEFT", "RIGHT", "VERSION", "CONCAT", "CONCAT_WS", "TRIM",
        "LTRIM", "RTRIM", "REPLACE", "LPAD", "RPAD", "REVERSE", "LOWER", "UPPER", "LCASE", "UCASE",
    ]
    .iter()
    .any(|f| name.eq_ignore_ascii_case(f))
}

/// How many of the first arguments of `name` are read as text.
fn text_arguments(name: &str) -> usize {
    let is = |names: &[&str]| names.iter().any(|f| name.eq_ignore_ascii_case(f));
    if is(&[
        "LENGTH", "OCTET_LENGTH", "BIT_LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "UPPER", "UCASE", "LOWER", "LCASE",
        "LTRIM", "RTRIM", "TRIM", "REVERSE", "LPAD", "RPAD", "LEFT", "RIGHT", "MID", "SUBSTR", "SUBSTRING", "REPEAT",
    ]) {
        1
    } else if is(&["STRCMP", "INSTR", "LOCATE"]) {
        2
    } else if is(&["REPLACE"]) {
        3
    } else {
        0
    }
}

/// The number `token` is, written out or in a user variable, as its text.
fn number_as_text(token: &Token, cx: &Cx) -> Option<Token> {
    let text = match &token.tok {
        Tok::Num(n) => n.clone(),
        Tok::UserVar(name) => match cx.env.user_variable(name) {
            Value::Int(n) => n.to_string(),
            Value::Num(n) => n,
            Value::Null | Value::Str(_) => return None,
        },
        _ => return None,
    };
    let mut out = Token::new(Tok::Str(text.into_bytes()));
    out.space = token.space;
    Some(out)
}

/// The arguments `inner` of `name` with each number a text is read of as
/// that text: the engine has no `upper(numeric)`, and its `octet_length` of
/// one counts the bytes it is stored in. `None` when there is none.
fn numbers_as_text(name: &str, inner: &[Token], cx: &Cx) -> Option<Vec<Token>> {
    let texts = text_arguments(name);
    if texts == 0 {
        return None;
    }
    let mut out: Option<Vec<Token>> = None;
    let (mut depth, mut argument) = (0i32, 0usize);
    for (i, t) in inner.iter().enumerate() {
        let starts = depth == 0 && (i == 0 || inner[i - 1].is_op(","));
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 0 && t.is_op(",") {
            argument += 1;
            if argument == texts {
                break;
            }
        } else if starts
            && inner.get(i + 1).is_none_or(|n| n.is_op(",") || n.is_word("FROM"))
            && let Some(text) = number_as_text(t, cx)
        {
            out.get_or_insert_with(|| inner.to_vec())[i] = text;
        }
    }
    out
}

pub(super) const COMPARISONS: &[&str] = &["=", "<", ">", "<=", ">=", "<>", "!=", "<=>"];

/// Whether a value between `before` (already rewritten) and `after` (still
/// to come) is compared with a number literal on either side.
fn compared_with_number(before: &[Token], after: &[Token]) -> bool {
    let number = |t: Option<&Token>| t.is_some_and(|t| matches!(t.tok, Tok::Num(_)));
    let cmp = |t: Option<&Token>| t.is_some_and(|t| COMPARISONS.iter().any(|c| t.is_op(c)));
    let next = after.get(1).filter(|t| t.is_op("-")).map_or(after.get(1), |_| after.get(2));
    (cmp(after.first()) && number(next))
        || (before.len() >= 2 && cmp(before.last()) && number(before.get(before.len() - 2)))
}

/// The longest chain of `DIV`s: each is two parentheses more around the
/// last, which the engine reads so many of (`stack_limit::refuse_nesting`).
const DEEPEST_DIV: usize = 1000;

/// Rewrites one expression-level token list.
pub(crate) fn rewrite_expr(tokens: Vec<Token>, cx: &mut Cx) -> Result<Vec<Token>, MyError> {
    crate::core::stack_limit::must();
    crate::core::cancel::text_read(tokens.len() * 8);
    let mut out: Vec<Token> = Vec::with_capacity(tokens.len() + 4);
    let mut i = 0usize;
    let n = tokens.len();
    // The last DIV's quotient: the token it starts at, how many are in it,
    // and the token after it.
    let mut quotient_at = (0usize, 0usize, 0usize);
    // Where in `out` what each token became starts, for the tokens a value
    // can begin at.
    let mut placed = vec![usize::MAX; if tokens.iter().any(|t| t.is_word("DIV")) { n } else { 0 }];
    while i < n {
        let t = &tokens[i];
        if let Some(place) = placed.get_mut(i) {
            *place = out.len();
        }
        // `12.50 LIKE '12%'`: the pattern is of its text.
        let matched = i + 1 + usize::from(kw(&tokens, i + 1, "NOT"));
        if matches!(t.tok, Tok::Num(_) | Tok::UserVar(_))
            && ["LIKE", "REGEXP", "RLIKE"].iter().any(|w| kw(&tokens, matched, w))
            && !out.last().is_some_and(|p| matches!(&p.tok, Tok::Op(o) if o != "(" && o != ","))
            && let Some(text) = number_as_text(t, cx)
        {
            out.push(text);
            i += 1;
            continue;
        }
        // Function calls: a word directly followed by `(`.
        if let Tok::Word(word) = &t.tok {
            if tokens.get(i + 1).is_some_and(|p| p.is_op("("))
                && !out.last().is_some_and(|p| p.is_op("."))
                // `a DIV (b + 1)`: an operator, never a name.
                && !word.eq_ignore_ascii_case("DIV")
            {
                let close = matching_paren(&tokens, i + 1)
                    .ok_or_else(|| MyError::syntax("unbalanced parentheses"))?;
                if word.eq_ignore_ascii_case("MATCH") {
                    let (sql, end) = match_against(&tokens, i, close, &out, cx)?;
                    let mut v = Token::raw(sql);
                    v.space = t.space;
                    out.push(v);
                    i = end + 1;
                    continue;
                }
                let texts = numbers_as_text(word, &tokens[i + 2..close], cx);
                let inner = texts.as_deref().unwrap_or(&tokens[i + 2..close]);
                // A function's arguments are values: a `MATCH` among them is
                // its score.
                let condition = std::mem::replace(&mut cx.relevance, true);
                let replacement = rewrite_call(word, inner, cx);
                cx.relevance = condition;
                if let Some(replacement) = replacement? {
                    // A string compared with a number is MySQL's leading
                    // number of it (`SUBSTRING_INDEX(VERSION(), '.', 1) > 10`,
                    // xorm): it was "operator does not exist: text = integer".
                    if is_string_call(word) && compared_with_number(&out, &tokens[close + 1..]) {
                        out.push(Token::raw("rdb_mysql_number("));
                        out.extend(replacement);
                        out.push(Token::raw(")"));
                    } else {
                        out.extend(replacement);
                    }
                    i = close + 1;
                    continue;
                }
                // Not one of ours: the name stays, the arguments are
                // rewritten.
                let as_number = is_string_call(word) && compared_with_number(&out, &tokens[close + 1..]);
                if as_number {
                    out.push(Token::raw("rdb_mysql_number("));
                }
                out.push(t.clone());
                // `AND (a) DIV b`: the group is DIV's, `AND` is not.
                if let Some(place) = placed.get_mut(i + 1) {
                    *place = out.len();
                }
                let mut open = tokens[i + 1].clone();
                open.space = false;
                out.push(open);
                let condition = std::mem::replace(&mut cx.relevance, true);
                let inner = rewrite_expr(inner.to_vec(), cx);
                cx.relevance = condition;
                out.extend(inner?);
                out.push(tokens[close].clone());
                if as_number {
                    out.push(Token::raw(")"));
                }
                i = close + 1;
                continue;
            }
        }
        match &t.tok {
            Tok::Param(_) if !cx.placeholders => {
                return Err(MyError::syntax(
                    "a '?' placeholder is only allowed in a prepared statement",
                ));
            }
            Tok::SysVar(name) => {
                let value = cx.env.system_variable(name).ok_or_else(|| {
                    MyError::new(1193, "HY000", format!("Unknown system variable '{name}'"))
                })?;
                let mut v = value.token();
                v.space = t.space;
                out.push(v);
            }
            Tok::UserVar(name) => {
                if tokens.get(i + 1).is_some_and(|p| p.is_op(":=")) {
                    return Err(MyError::unsupported(
                        "assigning a user variable inside a statement",
                    ));
                }
                // One of a SELECT inside the statement: its own is taken out
                // before (`routine::select_into`), and any other made a table
                // named as the variable's value.
                if out.last().is_some_and(|p| p.is_word("INTO")) {
                    return Err(super::routine::misplaced_into());
                }
                let mut v = cx.env.user_variable(name).token();
                v.space = t.space;
                out.push(v);
            }
            Tok::Op(o) => match o.as_str() {
                "<=>" => out.push(Token::raw("IS NOT DISTINCT FROM")),
                "||" if !cx.env.mode().pipes_as_concat => {
                    if joins_text(&tokens, i) {
                        return Err(MyError::syntax(
                            "'||' is OR under this sql_mode; join strings with CONCAT(…), or SET sql_mode = 'PIPES_AS_CONCAT'",
                        ));
                    }
                    out.push(Token::word("OR"))
                }
                "&&" => out.push(Token::word("AND")),
                "!" => out.push(Token::word("NOT")),
                "/" => {
                    out.push(Token::op("*"));
                    out.push(Token::new(Tok::Num("1.0".into())));
                    out.push(Token::op("/"));
                }
                "->" | "->>" => {
                    // `col->'$.a'`: the path is a MySQL JSON path.
                    let Some(path) = tokens
                        .get(i + 1)
                        .and_then(|p| str_of(std::slice::from_ref(p)))
                    else {
                        out.push(t.clone());
                        i += 1;
                        continue;
                    };
                    let start = operand_start(&out, out.len())
                        .ok_or_else(|| MyError::syntax("'->' needs a column"))?;
                    crate::core::cancel::text_read((out.len() - start) * 8);
                    let doc: Vec<Token> = out.drain(start..).collect();
                    out.extend(json_chain(doc, &path, o == "->>")?);
                    i += 2;
                    continue;
                }
                ":=" => return Err(MyError::unsupported("':=' outside SET")),
                _ => out.push(t.clone()),
            },
            Tok::Word(w) => {
                let upper = w.to_ascii_uppercase();
                match upper.as_str() {
                    "TRUE" | "FALSE"
                        if !cx.ddl
                            && !matches!(out.last(), Some(p) if p.is_word("IS") || p.is_word("NOT")) =>
                    {
                        let mut v =
                            Token::new(Tok::Num(if upper == "TRUE" { "1" } else { "0" }.into()));
                        v.space = t.space;
                        out.push(v);
                    }
                    "DIV" => {
                        // `a DIV b DIV c` is `(a DIV b) DIV c`: the last
                        // quotient is where a walk back over it would end.
                        let from = match quotient_at {
                            (from, levels, at) if levels > 0 && at == i => from,
                            _ => dividend_start(&tokens, i).ok_or_else(|| MyError::syntax("DIV needs operands"))?,
                        };
                        let start = placed[from];
                        if start > out.len() {
                            return Err(MyError::syntax("DIV needs operands"));
                        }
                        let levels = if quotient_at.1 > 0 && placed[quotient_at.0] >= start { quotient_at.1 + 1 } else { 1 };
                        // Deeper than the engine reads.
                        if levels > DEEPEST_DIV {
                            return Err(MyError::new(1436, "HY000", crate::core::stack_limit::MESSAGE));
                        }
                        let end = divisor_end(&tokens, i + 1).ok_or_else(|| MyError::syntax("DIV needs operands"))?;
                        // A chain moves what it has at each DIV.
                        crate::core::cancel::text_read((out.len() - start) * 8);
                        let left: Vec<Token> = numeric_operand(out.drain(start..).collect());
                        let right = numeric_operand(rewrite_expr(tokens[i + 1..=end].to_vec(), cx)?);
                        // MySQL's DIV is a BIGINT whatever its operands.
                        let mut quotient = call("div", vec![left, right]);
                        quotient.push(Token::raw("::bigint"));
                        out.extend(wrap(quotient));
                        quotient_at = (from, levels, end + 1);
                        i = end + 1;
                        continue;
                    }
                    "MOD" => out.push(Token::op("%")),
                    "XOR" => return Err(MyError::unsupported("XOR")),
                    "REGEXP" | "RLIKE" => {
                        if out.last().is_some_and(|p| p.is_word("NOT")) {
                            out.pop();
                            out.push(Token::op("!~"));
                        } else {
                            out.push(Token::op("~"));
                        }
                    }
                    // `BINARY x`: x compared by its bytes, which outranks a
                    // `_ci` column's collation (`collate_rewrite`): it was
                    // dropped, and `WHERE BINARY name = 'X'` matched 'x'.
                    "BINARY"
                        if tokens
                            .get(i + 1)
                            .is_some_and(|p| !p.is_op("(") && !p.is_op(",") && !p.is_op(")")) =>
                    {
                        if let Some(end) = operand_end(&tokens, i + 1) {
                            out.extend(rewrite_expr(tokens[i + 1..=end].to_vec(), cx)?);
                            let mut c = Token::raw(format!("COLLATE {}", crate::core::rql::collation::BINARY_NAME));
                            c.space = true;
                            out.push(c);
                            i = end + 1;
                            continue;
                        }
                    }
                    // A binary or case-sensitive collation (`utf8mb4_bin`,
                    // `…_as_cs`) compares the bytes; a `_ci` one is a `_ci`
                    // column's own, and goes.
                    "COLLATE" => {
                        let name = tokens.get(i + 1).and_then(|n| n.ident().map(str::to_ascii_lowercase)).unwrap_or_default();
                        if name.ends_with("_bin") || name == "binary" || name.ends_with("_cs") {
                            let marker = if name.ends_with("_cs") {
                                crate::core::rql::collation::CASE_SENSITIVE_NAME
                            } else {
                                crate::core::rql::collation::BINARY_NAME
                            };
                            let mut c = Token::raw(format!("COLLATE {marker}"));
                            c.space = true;
                            out.push(c);
                        }
                        i += 2;
                        continue;
                    }
                    "INTERVAL" => {
                        let end = operand_end(&tokens, i + 1)
                            .ok_or_else(|| MyError::syntax("INTERVAL needs a value"))?;
                        let amount = rewrite_expr(tokens[i + 1..=end].to_vec(), cx)?;
                        let unit = tokens
                            .get(end + 1)
                            .ok_or_else(|| MyError::syntax("INTERVAL needs a unit"))?;
                        out.extend(interval_expr(amount, unit)?);
                        i = end + 2;
                        continue;
                    }
                    "CURRENT_TIME" => out.push(Token::raw("(now()::time)")),
                    "CURRENT_USER" => out.push(literal_str(&format!("{}@%", cx.env.user()))),
                    "UNKNOWN" if out.last().is_some_and(|p| p.is_word("IS")) => {
                        out.push(Token::word("NULL"))
                    }
                    "DUAL" if out.last().is_some_and(|p| p.is_word("FROM")) => {
                        out.pop();
                    }
                    "LOCK"
                        if kw(&tokens, i + 1, "IN")
                            && kw(&tokens, i + 2, "SHARE")
                            && kw(&tokens, i + 3, "MODE") =>
                    {
                        out.push(Token::raw("FOR SHARE"));
                        i += 4;
                        continue;
                    }
                    "USE" | "FORCE" | "IGNORE"
                        if (kw(&tokens, i + 1, "INDEX") || kw(&tokens, i + 1, "KEY"))
                            && matches!(
                                out.last().map(|p| &p.tok),
                                Some(Tok::Word(_) | Tok::Quoted(_))
                            ) =>
                    {
                        // An index hint: `USE INDEX [FOR JOIN] (…)`.
                        let mut j = i + 2;
                        if kw(&tokens, j, "FOR") {
                            j += 1;
                            if kw(&tokens, j, "ORDER") || kw(&tokens, j, "GROUP") {
                                j += 2;
                            } else {
                                j += 1;
                            }
                        }
                        if tokens.get(j).is_some_and(|p| p.is_op("(")) {
                            let close = matching_paren(&tokens, j)
                                .ok_or_else(|| MyError::syntax("unbalanced index hint"))?;
                            i = close + 1;
                            continue;
                        }
                        out.push(t.clone());
                    }
                    "STRAIGHT_JOIN" => out.push(Token::word("JOIN")),
                    _ => {
                        crate::core::cancel::text_read(cx.aliases.len() * 8);
                        if let Some(alias) = cx.aliases.iter().find(|a| a.eq_ignore_ascii_case(w)) {
                            if !out.last().is_some_and(|p| p.is_op("."))
                                && !tokens.get(i + 1).is_some_and(|p| p.is_op("."))
                            {
                                let mut v = Token::raw(quote_ident(alias));
                                v.space = t.space;
                                out.push(v);
                                i += 1;
                                continue;
                            }
                        }
                        out.push(t.clone());
                    }
                }
            }
            Tok::Quoted(name) => {
                crate::core::cancel::text_read(cx.aliases.len() * 8);
                if let Some(alias) = cx.aliases.iter().find(|a| a.eq_ignore_ascii_case(name)) {
                    if !out.last().is_some_and(|p| p.is_op("."))
                        && !tokens.get(i + 1).is_some_and(|p| p.is_op("."))
                    {
                        let mut v = Token::raw(quote_ident(alias));
                        v.space = t.space;
                        out.push(v);
                        i += 1;
                        continue;
                    }
                }
                out.push(t.clone());
            }
            _ => out.push(t.clone()),
        }
        i += 1;
    }
    Ok(out)
}

/// One function call, rewritten; `None` when the name is not one MySQL and
/// the engine spell differently.
/// `MATCH (columns) AGAINST (search [mode])`, the `MATCH` at `at` with its
/// column list closing at `close`: the SQL it is and the index of the
/// `AGAINST` list's `)`. A condition where it stands as one (after `WHERE`,
/// `ON`, `HAVING`, `WHEN`, `AND`, `OR`, `NOT`, or alone outside a value
/// position) so the engine can answer it from a full-text index; its score
/// everywhere else ([`super::fulltext`]).
fn match_against(
    tokens: &[Token],
    at: usize,
    close: usize,
    out: &[Token],
    cx: &mut Cx,
) -> Result<(String, usize), MyError> {
    use super::fulltext;
    if !kw(tokens, close + 1, "AGAINST") || !tokens.get(close + 2).is_some_and(|p| p.is_op("(")) {
        return Err(MyError::syntax("MATCH (…) needs AGAINST (…)"));
    }
    let end = matching_paren(tokens, close + 2).ok_or_else(|| MyError::syntax("unbalanced parentheses"))?;
    let mut columns = Vec::new();
    for part in split_commas(&tokens[at + 2..close]) {
        let reference = part.iter().enumerate().all(|(k, t)| if k % 2 == 1 { t.is_op(".") } else { t.ident().is_some() });
        if part.is_empty() || part.len() % 2 == 0 || !reference {
            return Err(MyError::syntax("MATCH lists columns"));
        }
        columns.push(render(&rewrite_expr(part, cx)?)?);
    }
    let inner = &tokens[close + 3..end];
    let mode_at = find_top(inner, 0, &["IN", "WITH"]).unwrap_or(inner.len());
    let mode = fulltext::mode_of(&inner[mode_at..])?;
    let search = match &inner[..mode_at] {
        [Token { tok: Tok::Param(_), .. }] if cx.placeholders => {
            // Bound at execute; the statement is translated again then.
            let _ = rewrite_expr(inner[..mode_at].to_vec(), cx)?;
            None
        }
        written => {
            let value = rewrite_expr(written.to_vec(), cx)?;
            Some(str_of(&value).ok_or_else(|| MyError::unsupported("an AGAINST search string that is not a literal"))?)
        }
    };
    let before = match out.last() {
        // The start of a clause or a group: a condition unless this is a
        // value position.
        None => !cx.relevance,
        Some(t) if t.is_op("(") => !cx.relevance,
        Some(t) => ["WHERE", "HAVING", "ON", "WHEN", "AND", "OR", "NOT"].iter().any(|w| t.is_word(w)),
    };
    let after = match tokens.get(end + 1) {
        None => true,
        Some(t) => {
            t.is_op(")")
                || t.is_op(";")
                || t.is_op("&&")
                || t.is_op("||")
                || ["AND", "OR", "THEN", "ORDER", "GROUP", "LIMIT", "HAVING", "UNION", "WINDOW", "FOR", "LOCK"]
                    .iter()
                    .any(|w| t.is_word(w))
        }
    };
    let relevance = !(before && after);
    Ok((fulltext::expression(&columns, search.as_deref(), mode, relevance), end))
}

fn rewrite_call(name: &str, inner: &[Token], cx: &mut Cx) -> Result<Option<Vec<Token>>, MyError> {
    let upper = name.to_ascii_uppercase();
    let raw_args = || split_commas(inner);
    let args = |cx: &mut Cx| -> Result<Vec<Vec<Token>>, MyError> {
        let mut out = Vec::new();
        for a in split_commas(inner) {
            out.push(rewrite_expr(a, cx)?);
        }
        Ok(out)
    };
    let arity = |args: &Vec<Vec<Token>>, want: &[usize]| -> Result<(), MyError> {
        if want.contains(&args.len()) {
            Ok(())
        } else {
            Err(MyError::new(
                1582,
                "42000",
                format!("Incorrect parameter count in the call to native function '{name}'"),
            ))
        }
    };
    let extract = |field: &str, args: Vec<Vec<Token>>| -> Vec<Token> {
        let mut out = vec![Token::raw(format!("(extract({field} from"))];
        out.extend(wrap(args.into_iter().next().unwrap_or_default()));
        out.push(Token::raw(")::int)"));
        out
    };
    Ok(Some(match upper.as_str() {
        "IFNULL" | "NVL" => call("coalesce", args(cx)?),
        "IF" => {
            let a = args(cx)?;
            arity(&a, &[3])?;
            let mut it = a.into_iter();
            let (c, x, y) = (it.next().unwrap(), it.next().unwrap(), it.next().unwrap());
            let mut out = vec![Token::raw("(CASE WHEN")];
            out.extend(c);
            out.push(Token::word("THEN"));
            out.extend(x);
            out.push(Token::word("ELSE"));
            out.extend(y);
            out.push(Token::raw("END)"));
            out
        }
        "ISNULL" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let mut out = wrap(a.into_iter().next().unwrap());
            out.push(Token::raw("IS NULL"));
            wrap(out)
        }
        "NOW" | "CURRENT_TIMESTAMP" | "LOCALTIME" | "LOCALTIMESTAMP" => vec![Token::raw("now()")],
        "SYSDATE" => vec![Token::raw("clock_timestamp()")],
        "CURDATE" | "CURRENT_DATE" => vec![Token::raw("current_date")],
        "CURTIME" | "CURRENT_TIME" => vec![Token::raw("(now()::time)")],
        "UTC_TIMESTAMP" => vec![Token::raw("(now() at time zone 'UTC')")],
        "UTC_DATE" => vec![Token::raw("((now() at time zone 'UTC')::date)")],
        "UTC_TIME" => vec![Token::raw("((now() at time zone 'UTC')::time)")],
        "UNIX_TIMESTAMP" => {
            let a = args(cx)?;
            arity(&a, &[0, 1])?;
            match a.into_iter().next() {
                None => vec![Token::raw("(floor(extract(epoch from now()))::bigint)")],
                Some(x) => {
                    let mut out = vec![Token::raw("(floor(extract(epoch from")];
                    out.extend(wrap(x));
                    out.push(Token::raw("))::bigint)"));
                    out
                }
            }
        }
        "FROM_UNIXTIME" => {
            let a = args(cx)?;
            arity(&a, &[1, 2])?;
            let mut it = a.into_iter();
            let mut ts = vec![Token::raw("(to_timestamp")];
            ts.extend(wrap(it.next().unwrap()));
            ts.push(Token::raw("at time zone 'UTC')"));
            match it.next() {
                None => ts,
                Some(fmt) => {
                    let pattern = str_of(&fmt).ok_or_else(|| {
                        MyError::unsupported("a FROM_UNIXTIME format that is not a literal")
                    })?;
                    call(
                        "to_char",
                        vec![ts, vec![literal_str(&date_format_pattern(&pattern)?)]],
                    )
                }
            }
        }
        "LAST_INSERT_ID" => {
            if !inner.is_empty() {
                return Err(MyError::unsupported("LAST_INSERT_ID(expr)"));
            }
            vec![Token::raw(format!(
                "({}::bigint)",
                cx.env.last_insert_id().to_string()
            ))]
        }
        "DATABASE" | "SCHEMA" => vec![literal_str(cx.env.session_database())],
        "VERSION" => vec![literal_str(super::SERVER_VERSION)],
        "CONNECTION_ID" => vec![Token::raw(format!(
            "({}::bigint)",
            cx.env.connection_id().to_string()
        ))],
        "USER" | "CURRENT_USER" | "SESSION_USER" | "SYSTEM_USER" => {
            vec![literal_str(&format!("{}@%", cx.env.user()))]
        }
        "FOUND_ROWS" => vec![Token::raw(format!(
            "({}::bigint)",
            cx.env.found_rows().to_string()
        ))],
        "ROW_COUNT" => vec![Token::raw(format!(
            "({}::bigint)",
            cx.env.row_count().to_string()
        ))],
        // `TIMESTAMP('2026-11-30 20:34:46.016215')`: the value as a
        // datetime; with a second argument, that time added. MySqlConnector
        // writes every DateTime parameter this way in the text protocol.
        "TIMESTAMP" => {
            let a = args(cx)?;
            arity(&a, &[1, 2])?;
            let mut it = a.into_iter();
            let mut out = vec![Token::raw("(CAST(")];
            out.extend(it.next().unwrap_or_default());
            out.push(Token::raw("AS timestamp)"));
            if let Some(add) = it.next() {
                out.push(Token::raw("+ CAST("));
                out.extend(add);
                out.push(Token::raw("AS interval)"));
            }
            out.push(Token::raw(")"));
            out
        }
        // `CHAR(47)`, `CHAR(65, 66 USING utf8mb4)`: each code's character,
        // joined (Grafana builds every unified-storage key path with it).
        "CHAR" => {
            let mut parts = raw_args();
            if let Some(last) = parts.last_mut() {
                if let Some(at) = last.iter().position(|t| t.is_word("USING")) {
                    last.truncate(at);
                }
            }
            if parts.is_empty() || parts.iter().any(|p| p.is_empty()) {
                return Err(MyError::syntax("CHAR() needs a character code"));
            }
            let mut out = vec![Token::raw("(")];
            for (k, part) in parts.into_iter().enumerate() {
                if k > 0 {
                    out.push(Token::raw("||"));
                }
                out.push(Token::raw("chr(("));
                out.extend(rewrite_expr(part.to_vec(), cx)?);
                out.push(Token::raw(")::int)"));
            }
            out.push(Token::raw(")"));
            out
        }
        // HEX(n) of a number is its hexadecimal digits; of a string, its
        // bytes as hex (MySQL's two meanings).
        "HEX" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let arg = a.into_iter().next().unwrap_or_default();
            let number = matches!(arg.as_slice(), [t] if matches!(t.tok, Tok::Num(_)));
            let mut out = vec![Token::raw(if number { "upper(to_hex((" } else { "upper(encode(convert_to(((" })];
            out.extend(arg);
            out.push(Token::raw(if number { ")::bigint))" } else { "))::text, 'UTF8'), 'hex'))" }));
            out
        }
        // BIN(n): the number's bits, no leading zero. Its hexadecimal digits,
        // each written out: put aside as letters first, so that a digit
        // already written is not read again.
        "BIN" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let arg = a.into_iter().next().unwrap_or_default();
            if let [Token { tok: Tok::Num(n), .. }] = arg.as_slice()
                && let Ok(n) = n.parse::<u64>()
            {
                return Ok(Some(vec![literal_str(&format!("{n:b}"))]));
            }
            let mut out = vec![Token::raw(format!("regexp_replace({}translate(to_hex((", "replace(".repeat(16)))];
            out.extend(arg);
            let digits: String = ('g'..='v').enumerate().map(|(n, letter)| format!(", '{letter}', '{n:04b}')")).collect();
            out.push(Token::raw(format!(")::bigint), '0123456789abcdef', 'ghijklmnopqrstuv'){digits}, '^0+([01])', '\\1')")));
            out
        }
        // UNHEX of what is no hexadecimal is NULL; an odd digit is a byte.
        "UNHEX" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let arg = a.into_iter().next().unwrap_or_default();
            if let Some(text) = str_of(&arg) {
                return Ok(Some(vec![Token::raw(if text.bytes().all(|b| b.is_ascii_hexdigit()) {
                    format!("decode('{}{text}', 'hex')", if text.len() % 2 == 1 { "0" } else { "" })
                } else {
                    "CAST(NULL AS bytea)".to_string()
                })]));
            }
            let text = format!("({})::text", render(&arg)?);
            vec![Token::raw(format!(
                "(CASE WHEN {text} ~ '^[0-9A-Fa-f]*$' THEN decode((CASE WHEN length({text}) % 2 = 1 THEN '0' ELSE '' END) || {text}, 'hex') END)"
            ))]
        }
        "TO_BASE64" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            vec![Token::raw(format!("encode(convert_to(({})::text, 'UTF8'), 'base64')", render(&a[0])?))]
        }
        "FROM_BASE64" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            vec![Token::raw(format!("decode(({})::text, 'base64')", render(&a[0])?))]
        }
        "SHA2" => {
            let a = args(cx)?;
            arity(&a, &[2])?;
            let bits = match a[1].as_slice() {
                [Token { tok: Tok::Num(n), .. }] => n.clone(),
                _ => return Err(MyError::unsupported("SHA2 with a length that is not written as a number")),
            };
            vec![Token::raw(match bits.as_str() {
                "224" | "256" | "384" | "512" | "0" => format!(
                    "encode(sha{}(convert_to(({})::text, 'UTF8')), 'hex')",
                    if bits == "0" { "256" } else { bits.as_str() },
                    render(&a[0])?
                ),
                // Any other length is NULL in MySQL.
                _ => "CAST(NULL AS text)".to_string(),
            })]
        }
        "FIND_IN_SET" => {
            let a = args(cx)?;
            arity(&a, &[2])?;
            let (one, list) = (render(&a[0])?, render(&a[1])?);
            vec![Token::raw(format!(
                "(CASE WHEN ({one}) IS NULL OR ({list}) IS NULL THEN NULL ELSE \
                 coalesce(array_position(string_to_array(({list})::text, ','), ({one})::text), 0) END)"
            ))]
        }
        // No role is made active by name here: SET ROLE is not MySQL's.
        "CURRENT_ROLE" => {
            vec![literal_str("NONE")]
        }
        "LCASE" => call("lower", args(cx)?),
        "UCASE" => call("upper", args(cx)?),
        "LENGTH" | "OCTET_LENGTH" => call("octet_length", args(cx)?),
        "CHARACTER_LENGTH" => call("char_length", args(cx)?),
        "MID" | "SUBSTR" => call("substr", args(cx)?),
        "SUBSTRING" if !inner.iter().any(|t| t.is_word("FROM")) => call("substr", args(cx)?),
        "LOCATE" => {
            let a = args(cx)?;
            arity(&a, &[2, 3])?;
            let mut it = a.into_iter();
            let (sub, s) = (it.next().unwrap(), it.next().unwrap());
            match it.next() {
                None => call("strpos", vec![s, sub]),
                Some(pos) => {
                    // strpos of the tail, moved back to a position in `s`.
                    let tail = call("substr", vec![s, pos.clone()]);
                    let found = call("strpos", vec![tail, sub]);
                    let mut out = vec![Token::raw("(CASE WHEN")];
                    out.extend(found.clone());
                    out.push(Token::raw("= 0 THEN 0 ELSE"));
                    out.extend(found);
                    out.push(Token::op("+"));
                    out.extend(wrap(pos));
                    out.push(Token::raw("- 1 END)"));
                    out
                }
            }
        }
        "INSTR" => {
            let a = args(cx)?;
            arity(&a, &[2])?;
            call("strpos", a)
        }
        "RAND" => {
            if !inner.is_empty() {
                return Err(MyError::unsupported("RAND(seed)"));
            }
            vec![Token::raw("random()")]
        }
        "TRUNCATE" => call("trunc", args(cx)?),
        "LOG" => {
            let a = args(cx)?;
            if a.len() == 1 {
                call("ln", a)
            } else {
                call("log", a)
            }
        }
        "LOG2" => {
            let mut a = args(cx)?;
            arity(&a, &[1])?;
            a.insert(0, vec![Token::new(Tok::Num("2".into()))]);
            call("log", a)
        }
        "LOG10" => call("log", args(cx)?),
        "POW" => call("power", args(cx)?),
        "SPACE" => {
            let mut a = args(cx)?;
            arity(&a, &[1])?;
            a.insert(0, vec![literal_str(" ")]);
            call("repeat", a)
        }
        "UUID" => vec![Token::raw("(gen_random_uuid()::text)")],
        "ANY_VALUE" => call("min", args(cx)?),
        "STRCMP" => {
            let a = args(cx)?;
            arity(&a, &[2])?;
            let (x, y) = (wrap(a[0].clone()), wrap(a[1].clone()));
            let mut out = vec![Token::raw("(CASE WHEN")];
            out.extend(x.clone());
            out.push(Token::op("<"));
            out.extend(y.clone());
            out.push(Token::raw("THEN -1 WHEN"));
            out.extend(x.clone());
            out.push(Token::op(">"));
            out.extend(y.clone());
            // Equal is 0; a NULL argument falls through to NULL, as MySQL
            // answers it (it was 0, "equal").
            out.push(Token::raw("THEN 1 WHEN"));
            out.extend(x);
            out.push(Token::op("="));
            out.extend(y);
            out.push(Token::raw("THEN 0 END)"));
            out
        }
        // MySQL's GREATEST and LEAST are NULL when any argument is; the
        // engine's (PostgreSQL's) skip a NULL.
        name @ ("GREATEST" | "LEAST") => {
            let a = args(cx)?;
            if a.is_empty() {
                return Err(MyError::syntax(format!("{name} needs arguments")));
            }
            let mut out = vec![Token::raw("(CASE WHEN")];
            for (k, arg) in a.iter().enumerate() {
                if k > 0 {
                    out.push(Token::raw("OR"));
                }
                out.extend(wrap(arg.clone()));
                out.push(Token::raw("IS NULL"));
            }
            out.push(Token::raw(&format!("THEN NULL ELSE {}(", name.to_ascii_lowercase())));
            for (k, arg) in a.into_iter().enumerate() {
                if k > 0 {
                    out.push(Token::op(","));
                }
                out.extend(arg);
            }
            out.push(Token::raw(") END)"));
            out
        }
        "GROUP_CONCAT" => {
            // GROUP_CONCAT([DISTINCT] e, … [ORDER BY …] [SEPARATOR 's'])
            let mut body: Vec<Token> = inner.to_vec();
            let mut separator = ",".to_string();
            if let Some(at) = find_top(&body, 0, &["SEPARATOR"]) {
                separator = str_of(&body[at + 1..])
                    .ok_or_else(|| MyError::syntax("SEPARATOR needs a string"))?;
                body.truncate(at);
            }
            let mut order: Vec<Token> = Vec::new();
            if let Some(at) = find_top(&body, 0, &["ORDER"]) {
                order = rewrite_expr(body[at..].to_vec(), cx)?;
                body.truncate(at);
            }
            let distinct = body.first().is_some_and(|t| t.is_word("DISTINCT"));
            if distinct {
                body.remove(0);
            }
            let mut parts = Vec::new();
            for part in split_commas(&body) {
                parts.push(rewrite_expr(part, cx)?);
            }
            let value = if parts.len() == 1 {
                parts.pop().unwrap()
            } else {
                call("concat", parts)
            };
            // `GROUP_CONCAT(DISTINCT n ORDER BY n)` keeps its ORDER BY on
            // `n` though the argument is `(n)::text`: the engine orders a
            // numeric n's distinct texts as numbers (`AggCall::numeric_text`).
            let mut arg = Vec::new();
            if distinct {
                arg.push(Token::word("DISTINCT"));
            }
            let mut cast = wrap(value);
            cast.push(Token::raw("::text"));
            arg.extend(cast);
            let mut out = vec![Token::raw("string_agg"), Token::op("(")];
            out[1].space = false;
            out.extend(arg);
            out.push(Token::op(","));
            out.push(literal_str(&separator));
            out.extend(order);
            out.push(Token::op(")"));
            out
        }
        "DATE" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let mut out = wrap(a.into_iter().next().unwrap());
            out.push(Token::raw("::date"));
            wrap(out)
        }
        "TIME" if !inner.is_empty() => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let mut out = wrap(a.into_iter().next().unwrap());
            out.push(Token::raw("::time"));
            wrap(out)
        }
        "YEAR" => extract("year", args(cx)?),
        "MONTH" => extract("month", args(cx)?),
        "DAY" | "DAYOFMONTH" => extract("day", args(cx)?),
        "HOUR" => extract("hour", args(cx)?),
        "MINUTE" => extract("minute", args(cx)?),
        "SECOND" => extract("second", args(cx)?),
        "QUARTER" => extract("quarter", args(cx)?),
        "DAYOFYEAR" => extract("doy", args(cx)?),
        "DAYOFWEEK" => {
            let mut out = extract("dow", args(cx)?);
            out.push(Token::raw("+ 1"));
            wrap(out)
        }
        "DATEDIFF" => {
            let a = args(cx)?;
            arity(&a, &[2])?;
            let mut it = a.into_iter();
            let mut out = wrap(it.next().unwrap());
            out.push(Token::raw("::date -"));
            out.extend(wrap(it.next().unwrap()));
            out.push(Token::raw("::date"));
            wrap(out)
        }
        "DATE_ADD" | "ADDDATE" | "DATE_SUB" | "SUBDATE" => {
            let raw = raw_args();
            if raw.len() != 2 {
                return Err(MyError::syntax(format!(
                    "{name} takes a date and an interval"
                )));
            }
            let date = rewrite_expr(raw[0].clone(), cx)?;
            let second = &raw[1];
            let interval = if second.first().is_some_and(|t| t.is_word("INTERVAL")) {
                rewrite_expr(second.clone(), cx)?
            } else {
                // `ADDDATE(d, n)`: n days.
                interval_expr(rewrite_expr(second.clone(), cx)?, &Token::word("DAY"))?
            };
            let mut out = wrap(date);
            out.push(Token::op(if upper.contains("SUB") { "-" } else { "+" }));
            out.extend(interval);
            wrap(out)
        }
        "TIMESTAMPDIFF" => {
            let raw = raw_args();
            if raw.len() != 3 {
                return Err(MyError::syntax("TIMESTAMPDIFF takes a unit and two times"));
            }
            let unit = raw[0].first().and_then(|t| t.upper()).unwrap_or_default();
            let divisor = match unit.as_str() {
                "MICROSECOND" => "0.000001",
                "SECOND" => "1",
                "MINUTE" => "60",
                "HOUR" => "3600",
                "DAY" => "86400",
                "WEEK" => "604800",
                other => return Err(MyError::unsupported(format!("TIMESTAMPDIFF by {other}"))),
            };
            let a = rewrite_expr(raw[1].clone(), cx)?;
            let b = rewrite_expr(raw[2].clone(), cx)?;
            let mut out = vec![Token::raw("(trunc(extract(epoch from")];
            let mut diff = wrap(b);
            diff.push(Token::raw("::timestamp -"));
            diff.extend(wrap(a));
            diff.push(Token::raw("::timestamp"));
            out.extend(wrap(diff));
            out.push(Token::raw(format!(") / {divisor})::bigint)")));
            out
        }
        "DATE_FORMAT" => {
            let a = args(cx)?;
            arity(&a, &[2])?;
            let pattern = str_of(&a[1]).ok_or_else(|| {
                MyError::unsupported("a DATE_FORMAT format that is not a literal")
            })?;
            // MySQL takes a date in a string too.
            let mut date = wrap(a[0].clone());
            date.push(Token::raw("::timestamp"));
            call(
                "to_char",
                vec![date, vec![literal_str(&date_format_pattern(&pattern)?)]],
            )
        }
        "STR_TO_DATE" => {
            let a = args(cx)?;
            arity(&a, &[2])?;
            let pattern = str_of(&a[1]).ok_or_else(|| {
                MyError::unsupported("a STR_TO_DATE format that is not a literal")
            })?;
            let mut out = call(
                "to_timestamp",
                vec![
                    a[0].clone(),
                    vec![literal_str(&date_format_pattern(&pattern)?)],
                ],
            );
            out.push(Token::raw("at time zone 'UTC'"));
            wrap(out)
        }
        "JSON_EXTRACT" => {
            let a = args(cx)?;
            arity(&a, &[2])?;
            let path = str_of(&a[1])
                .ok_or_else(|| MyError::unsupported("a JSON path that is not a literal"))?;
            json_chain(a[0].clone(), &path, false)?
        }
        "JSON_UNQUOTE" => {
            let raw = raw_args();
            if raw.len() == 1 {
                let first = &raw[0];
                if first.first().is_some_and(|t| t.is_word("JSON_EXTRACT"))
                    && first.get(1).is_some_and(|t| t.is_op("("))
                {
                    let close = matching_paren(first, 1)
                        .ok_or_else(|| MyError::syntax("unbalanced parentheses"))?;
                    let inner_args = split_commas(&first[2..close]);
                    if inner_args.len() == 2 {
                        let doc = rewrite_expr(inner_args[0].clone(), cx)?;
                        let path = str_of(&inner_args[1]).ok_or_else(|| {
                            MyError::unsupported("a JSON path that is not a literal")
                        })?;
                        return Ok(Some(json_chain(doc, &path, true)?));
                    }
                }
                let mut out = wrap(rewrite_expr(first.clone(), cx)?);
                out.push(Token::raw("#>> '{}'"));
                wrap(out)
            } else {
                return Err(MyError::syntax("JSON_UNQUOTE takes one argument"));
            }
        }
        "JSON_OBJECT" => call("jsonb_build_object", args(cx)?),
        "JSON_ARRAY" => call("jsonb_build_array", args(cx)?),
        "CAST" => {
            let at = find_top(inner, 0, &["AS"]).ok_or_else(|| MyError::syntax("CAST needs AS"))?;
            let value = rewrite_expr(inner[..at].to_vec(), cx)?;
            let target = map_type(&inner[at + 1..], true)?;
            let mut out = vec![Token::raw("CAST"), Token::op("(")];
            out[1].space = false;
            out.extend(value);
            out.push(Token::raw(format!("AS {target})")));
            out
        }
        "CONVERT" => {
            if let Some(at) = find_top(inner, 0, &["USING"]) {
                wrap(rewrite_expr(inner[..at].to_vec(), cx)?)
            } else {
                let raw = raw_args();
                if raw.len() != 2 {
                    return Err(MyError::syntax("CONVERT takes a value and a type"));
                }
                let value = rewrite_expr(raw[0].clone(), cx)?;
                let target = map_type(&raw[1], true)?;
                let mut out = vec![Token::raw("CAST"), Token::op("(")];
                out[1].space = false;
                out.extend(value);
                out.push(Token::raw(format!("AS {target})")));
                out
            }
        }
        "VALUES" => {
            // `VALUES(col)` in ON DUPLICATE KEY UPDATE.
            let a = raw_args();
            if a.len() == 1 && a[0].len() == 1 && a[0][0].ident().is_some() {
                vec![Token::raw(format!(
                    "excluded.{}",
                    ident_sql(a[0][0].ident().unwrap())
                ))]
            } else {
                return Ok(None);
            }
        }
        _ => return Ok(None),
    }))
}

// ---------------------------------------------------------------------------
// SELECT
// ---------------------------------------------------------------------------

/// Whether the `||` at `at` has a string with no number in it for a whole
/// operand (`'x' || g`): as OR it is false for every row, so what is meant is
/// PostgreSQL's concatenation. The engine reads no string as a condition, and
/// its error named a column `'x' OR g`.
fn joins_text(tokens: &[Token], at: usize) -> bool {
    let ends = |t: Option<&Token>| t.is_none_or(|t| ["(", ")", ",", "||"].iter().any(|o| t.is_op(o)));
    let text = |t: Option<&Token>| {
        matches!(t.map(|t| &t.tok), Some(Tok::Str(s))
            if !crate::core::rql::pg_functions::leading_number_text(&String::from_utf8_lossy(s)).contains(|c: char| c.is_ascii_digit()))
    };
    let before = at.checked_sub(1).and_then(|k| tokens.get(k));
    let two_before = at.checked_sub(2).and_then(|k| tokens.get(k));
    (text(before) && ends(two_before)) || (text(tokens.get(at + 1)) && ends(tokens.get(at + 2)))
}

/// `VALUES ROW(1), ROW(2)`, MySQL 8's table of rows, without its `ROW`s: the
/// engine's rows are plain parentheses.
fn plain_value_rows(tokens: Vec<Token>) -> Vec<Token> {
    let mut rows = Vec::new();
    for at in 0..tokens.len() {
        let mut k = at + 1;
        while kw(&tokens, at, "VALUES") && kw(&tokens, k, "ROW") && tokens.get(k + 1).is_some_and(|t| t.is_op("(")) {
            rows.push(k);
            let Some(close) = matching_paren(&tokens, k + 1) else { break };
            if !tokens.get(close + 1).is_some_and(|t| t.is_op(",")) {
                break;
            }
            k = close + 2;
        }
    }
    if rows.is_empty() {
        return tokens;
    }
    // A list inside another's row was read after it.
    rows.sort_unstable();
    tokens.into_iter().enumerate().filter(|(k, _)| rows.binary_search(k).is_err()).map(|(_, t)| t).collect()
}

/// The text a select-list item is named by in MySQL: as written.
pub(crate) fn written_text(sql: &[u8], item: &[Token]) -> String {
    let (Some(first), Some(last)) = (item.first(), item.last()) else {
        return String::new();
    };
    if first.span.1 == 0 || last.span.1 < first.span.0 || last.span.1 > sql.len() {
        return String::new();
    }
    String::from_utf8_lossy(&sql[first.span.0..last.span.1]).into_owned()
}

/// The words that follow a relation's name and are no alias of it.
const NOT_AN_ALIAS: &[&str] =
    &["ON", "USING", "JOIN", "STRAIGHT_JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "OUTER", "NATURAL", "USE", "FORCE", "IGNORE", "PARTITION"];

/// Rewrites a SELECT (or the SELECT of an INSERT … SELECT / UNION branch).
/// `name_items` names unaliased items as MySQL would (the outermost select).
/// The relations a SELECT's FROM names, in order: (the label a column is
/// qualified with, the table when it is one; `None` for a derived table or
/// a function).
pub(crate) fn from_relations(tokens: &[Token], at: usize) -> Vec<(String, Option<String>)> {
    if !kw(tokens, at, "FROM") {
        return Vec::new();
    }
    let end = find_top(
        tokens,
        at + 1,
        &["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "UNION", "EXCEPT", "INTERSECT", "FOR", "LOCK", "WINDOW", "INTO"],
    )
    .unwrap_or(tokens.len());
    let from = &tokens[at + 1..end];
    const JOINING: &[&str] = &["JOIN", "STRAIGHT_JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "OUTER", "NATURAL", "LATERAL"];
    let mut out = Vec::new();
    let mut k = 0usize;
    while k < from.len() {
        let t = &from[k];
        if t.is_op(",") || t.upper().is_some_and(|w| JOINING.contains(&w.as_str())) {
            k += 1;
            continue;
        }
        if t.is_word("ON") || t.is_word("USING") {
            // To the next relation: a join word or a comma at this depth.
            let mut j = k + 1;
            while j < from.len() {
                if from[j].is_op("(") {
                    j = matching_paren(from, j).map_or(from.len(), |c| c + 1);
                    continue;
                }
                // `LEFT(a, 1)` is a call.
                let called = (from[j].is_word("LEFT") || from[j].is_word("RIGHT")) && from.get(j + 1).is_some_and(|p| p.is_op("("));
                if from[j].is_op(",") || !called && from[j].upper().is_some_and(|w| JOINING.contains(&w.as_str())) {
                    break;
                }
                j += 1;
            }
            k = j;
            continue;
        }
        // Index hints: `USE INDEX (…)`, `FORCE KEY FOR JOIN (…)`.
        if t.is_word("USE") || t.is_word("FORCE") || t.is_word("IGNORE") {
            let mut j = k + 1;
            while j < from.len() && !from[j].is_op("(") {
                j += 1;
            }
            k = matching_paren(from, j).map_or(from.len(), |c| c + 1);
            continue;
        }
        let (table, after) = if t.is_op("(") {
            let Some(close) = matching_paren(from, k) else { break };
            (None, close + 1)
        } else if let Some((name, after)) = table_name_at(from, k) {
            if from.get(after).is_some_and(|p| p.is_op("(")) {
                let close = matching_paren(from, after).unwrap_or(from.len() - 1);
                (None, close + 1)
            } else {
                (Some(name), after)
            }
        } else {
            k += 1;
            continue;
        };
        let mut j = after;
        if kw(from, j, "AS") {
            j += 1;
        }
        let alias = from
            .get(j)
            .filter(|a| a.ident().is_some() && !a.upper().is_some_and(|w| NOT_AN_ALIAS.contains(&w.as_str())))
            .and_then(|a| a.ident());
        let label = alias.map(str::to_lowercase).or_else(|| table.clone()).unwrap_or_default();
        out.push((label, table));
        k = if alias.is_some() { j + 1 } else { j };
    }
    out
}

/// `*` and `q.*` over a table with columns declared in capitals
/// ([`NAMES_TABLE`]) spelled out, each column named as declared: what MySQL
/// answers, where the engine's `*` names them in lower case. Unchanged when
/// no table in the FROM has such a column, or when a `*` covers a derived
/// table (whose columns are not read here).
/// `SELECT * FROM information_schema.columns` with each column named in
/// capitals, as MySQL 8 names them: knex's columnInfo (Directus) reads
/// `DATA_TYPE` and `COLUMN_NAME` off the rows, and lower-case names left
/// them undefined (`modify `user` undefined null`).
fn information_schema_star(items: Vec<Vec<Token>>, tokens: &[Token], from: usize, env: &dyn Env) -> Vec<Vec<Token>> {
    const COLUMNS: &[&str] = &[
        "table_catalog", "table_schema", "table_name", "column_name", "ordinal_position", "column_default", "is_nullable",
        "data_type", "character_maximum_length", "character_octet_length", "numeric_precision", "numeric_scale",
        "datetime_precision", "character_set_name", "collation_name", "column_type", "column_key", "extra", "privileges", "column_comment",
        "generation_expression",
    ];
    let star = matches!(items.as_slice(), [item] if matches!(item.as_slice(), [t] if t.is_op("*")));
    // As written, or already the view's derived table (`… AS columns`).
    let reads = kw(tokens, from, "FROM")
        && ((tokens.get(from + 1).and_then(|t| t.ident()).is_some_and(|i| i.eq_ignore_ascii_case("information_schema"))
            && tokens.get(from + 2).is_some_and(|t| t.is_op("."))
            && tokens.get(from + 3).and_then(|t| t.ident()).is_some_and(|i| i.eq_ignore_ascii_case("columns")))
            || matches!(tokens.get(from + 1).map(|t| &t.tok), Some(Tok::Raw(r)) if r.trim_end().ends_with(" AS columns") && r.contains("column_type")));
    // A view the session built, alone in the FROM: named as MySQL does.
    if star
        && let Some(Tok::Raw(text)) = tokens.get(from + 1).map(|t| &t.tok)
        && let Some(view) = env.mysql_system_view_of(text)
    {
        const AFTER: &[&str] = &["WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "FOR", "INTO"];
        let clause = |t: &Token| AFTER.iter().any(|w| t.is_word(w));
        let mut at = from + 2;
        if kw(tokens, at, "AS") {
            at += 1;
        }
        if tokens.get(at).is_some_and(|t| t.ident().is_some() && !clause(t)) {
            at += 1;
        }
        if tokens.get(at).is_none_or(clause) {
            return view
                .columns
                .iter()
                .map(|(c, _)| vec![Token::new(Tok::Quoted(c.to_ascii_lowercase())), Token::word("AS"), Token::new(Tok::Quoted(c.to_string()))])
                .collect();
        }
    }
    if !star || !reads {
        return items;
    }
    COLUMNS
        .iter()
        .map(|c| vec![Token::new(Tok::Word(c.to_string())), Token::word("AS"), Token::new(Tok::Quoted(c.to_ascii_uppercase()))])
        .collect()
}

fn spell_out_stars(items: Vec<Vec<Token>>, tokens: &[Token], from: usize, cx: &Cx) -> Vec<Vec<Token>> {
    if !items.iter().any(|i| i.last().is_some_and(|t| t.is_op("*"))) {
        return items;
    }
    let relations = from_relations(tokens, from);
    if !relations.iter().any(|(_, t)| t.as_deref().is_some_and(|t| cx.env.declared_columns(t).is_some())) {
        return items;
    }
    // `x.*, x.*` in a query in another's FROM, itself read so: twice the
    // columns at each level.
    let most = crate::core::stack_limit::most_text(tokens.len() * 8);
    let mut written = 0usize;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let covered: Option<Vec<&(String, Option<String>)>> = match item.as_slice() {
            [star] if star.is_op("*") => Some(relations.iter().collect()),
            [q, dot, star] if dot.is_op(".") && star.is_op("*") => {
                let q = q.ident().map(str::to_lowercase);
                Some(relations.iter().filter(|(l, _)| Some(l) == q.as_ref()).collect())
            }
            _ => None,
        };
        let Some(covered) = covered.filter(|c| !c.is_empty() && c.iter().all(|(_, t)| t.is_some())) else {
            out.push(item);
            continue;
        };
        let mut spelled = Vec::new();
        for (label, table) in covered {
            let table = table.as_deref().expect("checked");
            let Some(view) = cx.env.database().schema_view(&stored_key(table)) else {
                spelled.clear();
                break;
            };
            let declared = cx.env.declared_columns(table);
            for f in view.schema().fields.iter().filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name)) {
                let shown = declared.and_then(|d| d.get(&f.name)).cloned().unwrap_or_else(|| f.name.clone());
                written += 5 * std::mem::size_of::<Token>() + label.len() + f.name.len() + shown.len();
                crate::core::stack_limit::must_fit_text(most, written);
                spelled.push(vec![
                    Token::new(Tok::Quoted(label.clone())),
                    Token::op("."),
                    Token::new(Tok::Quoted(f.name.clone())),
                    Token::word("AS"),
                    Token::new(Tok::Quoted(shown)),
                ]);
            }
        }
        if spelled.is_empty() {
            out.push(item);
        } else {
            out.extend(spelled);
        }
    }
    out
}

pub(crate) fn rewrite_select(
    sql: &[u8],
    tokens: Vec<Token>,
    cx: &mut Cx,
    name_items: bool,
    calc_found_rows: &mut bool,
) -> Result<Vec<Token>, MyError> {
    crate::core::stack_limit::must();
    crate::core::cancel::text_read(tokens.len() * 8);
    let mut out = Vec::new();
    let mut i = 0usize;
    // Leading `(`, then SELECT.
    while tokens.get(i).is_some_and(|t| t.is_op("(")) {
        out.push(tokens[i].clone());
        i += 1;
    }
    if !kw(&tokens, i, "SELECT") {
        return rewrite_expr(tokens, cx);
    }
    out.push(tokens[i].clone());
    i += 1;
    // Modifiers.
    loop {
        let Some(t) = tokens.get(i) else { break };
        if t.is_word("SQL_CALC_FOUND_ROWS") {
            *calc_found_rows = true;
            i += 1;
        } else if SELECT_MODIFIERS.iter().any(|m| t.is_word(m)) {
            i += 1;
        } else if t.is_word("DISTINCT") || t.is_word("ALL") || t.is_word("DISTINCTROW") {
            out.push(if t.is_word("DISTINCTROW") {
                Token::word("DISTINCT")
            } else {
                t.clone()
            });
            i += 1;
        } else {
            break;
        }
    }
    let end = find_top(&tokens, i, SELECT_LIST_END).unwrap_or(tokens.len());
    // Collect the aliases first: they may be referred to later.
    let items = spell_out_stars(split_commas(&tokens[i..end]), &tokens, end, cx);
    let items = information_schema_star(items, &tokens, end, cx.env);
    let mut prepared: Vec<(Vec<Token>, Option<String>)> = Vec::new();
    for item in items {
        let (expr, alias) = split_alias(&item);
        if let Some(a) = &alias {
            cx.aliases.push(a.clone());
        }
        prepared.push((
            expr,
            alias.or_else(|| {
                if !name_items {
                    return None;
                }
                implicit_name(sql, &item)
            }),
        ));
    }
    let saved = std::mem::take(&mut cx.aliases);
    // Each named item's rewritten text: an ORDER BY of the same expression
    // is sent as the item's name, which the engine resolves where it refuses
    // a grouped expression it does not find in the list. The first of
    // several of one text.
    let mut item_texts: HashMap<String, String> = HashMap::new();
    for (k, (expr, name)) in prepared.into_iter().enumerate() {
        if k > 0 {
            out.push(Token::op(","));
        }
        let condition = std::mem::replace(&mut cx.relevance, true);
        let rewritten = rewrite_expr(expr, cx);
        cx.relevance = condition;
        let rewritten = rewritten?;
        if let Some(n) = &name {
            item_texts.entry(render(&rewritten)?).or_insert_with(|| n.clone());
        }
        out.extend(rewritten);
        if let Some(name) = name {
            out.push(Token::word("AS"));
            out.push(Token::raw(quote_ident(&name)));
        }
    }
    cx.aliases = saved;
    let mut rest: Vec<Token> = tokens[end..].to_vec();
    if let Some(order) = find_top(&rest, 0, &["ORDER"]) {
        if kw(&rest, order + 1, "BY") && !item_texts.is_empty() {
            let stop = find_top(
                &rest,
                order + 2,
                &["LIMIT", "FOR", "LOCK", "UNION", "EXCEPT", "INTERSECT"],
            )
            .unwrap_or(rest.len());
            let mut terms = Vec::new();
            for term in split_commas(&rest[order + 2..stop]) {
                let mut body = term.clone();
                // `DESC NULLS LAST`: where NULLs go is written on every term
                // that names none.
                let mut at = body.len();
                if at >= 2 && body[at - 2].is_word("NULLS") {
                    at -= 2;
                }
                if at >= 1 && (body[at - 1].is_word("ASC") || body[at - 1].is_word("DESC")) {
                    at -= 1;
                }
                let direction = body.split_off(at);
                let mut probe = Cx::new(cx.env, cx.placeholders);
                probe.relevance = true;
                let text = render(&rewrite_expr(body, &mut probe)?)?;
                match item_texts.get(&text) {
                    Some(alias) => {
                        let mut replaced = vec![Token::raw(quote_ident(alias))];
                        replaced.extend(direction);
                        terms.push(replaced);
                    }
                    None => terms.push(term),
                }
            }
            let mut rebuilt: Vec<Token> = rest[..order + 2].to_vec();
            for (n, t) in terms.into_iter().enumerate() {
                if n > 0 {
                    rebuilt.push(Token::op(","));
                }
                rebuilt.extend(t);
            }
            rebuilt.extend(rest[stop..].iter().cloned());
            rest = rebuilt;
        }
    }
    // `LIMIT a, b` → `LIMIT b OFFSET a`, at depth 0 of this select.
    if let Some(at) = find_top(&rest, 0, &["LIMIT"]) {
        let tail = rest.split_off(at + 1);
        let parts = split_commas(&tail);
        if parts.len() == 2 {
            rest.extend(parts[1].clone());
            rest.push(Token::word("OFFSET"));
            rest.extend(parts[0].clone());
        } else {
            rest.extend(tail);
        }
    }
    // UNION branches: each is a select of its own, not named.
    if let Some(u) = find_top(&rest, 0, &["UNION", "EXCEPT", "INTERSECT"]) {
        let mut j = u + 1;
        while kw(&rest, j, "ALL") || kw(&rest, j, "DISTINCT") {
            j += 1;
        }
        let head = rewrite_expr(rest[..j].to_vec(), cx)?;
        let mut found = false;
        // Not kept while the branches after this one are read: each held a
        // copy of all that follow it.
        let branch = rest.split_off(j);
        drop((rest, tokens));
        let tail = rewrite_select(sql, branch, cx, false, &mut found)?;
        out.extend(head);
        out.extend(tail);
        cx.aliases.clear();
        return Ok(out);
    }
    let rest = rewrite_expr(rest, cx)?;
    out.extend(rest);
    cx.aliases.clear();
    Ok(out)
}

/// An item's expression and its explicit alias, if it has one.
fn split_alias(item: &[Token]) -> (Vec<Token>, Option<String>) {
    let n = item.len();
    if n >= 3 && item[n - 2].is_word("AS") {
        if let Some(name) = alias_name(&item[n - 1]) {
            return (item[..n - 2].to_vec(), Some(name));
        }
    }
    if n >= 2 {
        let last = &item[n - 1];
        let before = &item[n - 2];
        let operand_before = matches!(
            before.tok,
            Tok::Word(_)
                | Tok::Quoted(_)
                | Tok::Num(_)
                | Tok::Str(_)
                | Tok::SysVar(_)
                | Tok::UserVar(_)
                | Tok::Raw(_)
        ) || before.is_op(")");
        let implicit = match &last.tok {
            Tok::Quoted(_) | Tok::Str(_) => true,
            Tok::Word(w) => !NOT_ALIAS.iter().any(|k| k.eq_ignore_ascii_case(w)),
            _ => false,
        };
        let before_is_keyword = before.upper().is_some_and(|w| {
            NOT_ALIAS.contains(&w.as_str())
                && w != "END"
                && w != "NULL"
                && w != "TRUE"
                && w != "FALSE"
        });
        // `INTERVAL 1 DAY`: the unit names nothing.
        let unit = matches!(&last.tok, Tok::Word(w) if interval_unit(w).is_some())
            && (0..n - 2).any(|i| item[i].is_word("INTERVAL") && operand_end(item, i + 1) == Some(n - 2));
        if implicit && operand_before && !before_is_keyword && !before.is_op(".") && !unit {
            if let Some(name) = alias_name(last) {
                return (item[..n - 1].to_vec(), Some(name));
            }
        }
    }
    (item.to_vec(), None)
}

fn alias_name(t: &Token) -> Option<String> {
    match &t.tok {
        Tok::Word(w) | Tok::Quoted(w) => Some(w.clone()),
        Tok::Str(s) => Some(String::from_utf8_lossy(s).into_owned()),
        _ => None,
    }
}

/// What MySQL names an unaliased item: a column by its name as written, any
/// other expression by its text. `None` when the engine already gives the
/// same name (a lower-case column) or the item is a `*`.
fn implicit_name(sql: &[u8], item: &[Token]) -> Option<String> {
    if item.last().is_some_and(|t| t.is_op("*")) {
        return None;
    }
    // `col`, `t.col`, `` `t`.`col` ``.
    let is_column = item.iter().enumerate().all(|(k, t)| {
        if k % 2 == 1 {
            t.is_op(".")
        } else {
            matches!(t.tok, Tok::Word(_) | Tok::Quoted(_))
        }
    }) && item.len() % 2 == 1;
    if is_column {
        let name = item.last()?.ident()?.to_string();
        if name == name.to_lowercase() {
            return None;
        }
        return Some(name);
    }
    let text = written_text(sql, item);
    if text.is_empty() {
        return None;
    }
    // MySQL caps a generated name at 64 characters.
    Some(text.chars().take(64).collect())
}

// ---------------------------------------------------------------------------
// INSERT / REPLACE / UPDATE / DELETE
// ---------------------------------------------------------------------------

/// The table's auto-increment column: one whose default draws a sequence.
pub(crate) fn auto_increment_column(database: &Database, table: &str) -> Option<String> {
    let view = database.schema_view(&stored_key(table))?;
    let schema = view.schema();
    schema
        .defaults
        .iter()
        .filter(|d| !d.is_deleted)
        .find(|d| {
            d.expression
                .trim_start()
                .to_ascii_lowercase()
                .starts_with("nextval(")
        })
        .map(|d| d.column.clone())
}

pub(crate) fn table_columns(database: &Database, table: &str) -> Option<Vec<String>> {
    let view = database.schema_view(&stored_key(table))?;
    Some(
        view.schema()
            .fields
            .iter()
            .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
            .map(|f| f.name.clone())
            .collect(),
    )
}

fn primary_key(database: &Database, table: &str) -> Option<String> {
    let view = database.schema_view(&stored_key(table))?;
    view.schema().primary_key.clone()
}

/// A column's name in the engine: folded and fitted, as `ident_sql` writes it.
fn engine_column(name: &str) -> String {
    crate::sqlcompat::fit_name(name.to_lowercase())
}

/// The engine's name for a relation as a MySQL statement writes it: lower
/// case, a space and punctuation in the form the catalogue keeps.
pub(crate) fn stored_name(name: &str) -> String {
    stored_key(name).into_owned()
}

/// [`stored_name`] without a copy when the name is that already, as most
/// are: read for every relation of every statement.
pub(crate) fn stored_key(name: &str) -> std::borrow::Cow<'_, str> {
    if name.is_ascii() && !name.bytes().any(|b| b.is_ascii_uppercase()) {
        return crate::core::sql_scan::stored_identifier(name);
    }
    std::borrow::Cow::Owned(crate::core::sql_scan::stored_identifier(&name.to_lowercase()).into_owned())
}

/// The table name a statement names at `tokens[i]` (`db.t` keeps `t`), and
/// the index after it.
fn table_name_at(tokens: &[Token], i: usize) -> Option<(String, usize)> {
    let first = tokens.get(i)?.ident()?;
    if tokens.get(i + 1).is_some_and(|t| t.is_op(".")) {
        let second = tokens.get(i + 2)?.ident()?;
        return Some((second.to_lowercase(), i + 3));
    }
    Some((first.to_lowercase(), i + 1))
}

/// Whether `sql_mode` keeps a 0 given to an AUTO_INCREMENT column.
fn keeps_zero(env: &dyn Env) -> bool {
    env.system_variable("sql_mode")
        .and_then(|v| v.text())
        .is_some_and(|m| m.to_ascii_uppercase().contains("NO_AUTO_VALUE_ON_ZERO"))
}

/// Bytes as the number MySQL reads a binary string as where a number is
/// wanted: big-endian. `None` past eight bytes, and for a number's digits,
/// which stay the text they are.
pub(crate) fn number_of_bytes(bytes: &[u8]) -> Option<u64> {
    let digits = bytes.iter().all(|b| b.is_ascii_digit() || matches!(b, b'-' | b'+' | b'.' | b' '));
    if digits { None } else { big_endian(bytes) }
}

fn big_endian(bytes: &[u8]) -> Option<u64> {
    (1..=8).contains(&bytes.len()).then(|| bytes.iter().fold(0u64, |acc, b| acc << 8 | u64::from(*b)))
}

/// The values of an INSERT's rows (`(a, b), (c, d)`) that their column reads
/// another way than the engine would:
///
/// - NULL, 0 or '' for the AUTO_INCREMENT column is the next id (a 0 stays
///   one under NO_AUTO_VALUE_ON_ZERO), as every GUI and ORM sends for a new
///   row: the NULL was refused and the 0 was stored;
/// - a binary string for a number (`_binary '\x05'`, `0x05`: a dump's BIT
///   values) is that number;
/// - a string for a BLOB column (`bytea`) is its bytes, in bytea's hex form:
///   the engine reads text into bytea as PostgreSQL's escape format, so a
///   backslash (`'a\\b'`, an ICS or vCard body) was "invalid input syntax for
///   type bytea" (Nextcloud's calendars).
///
/// Returns the rows and whether every one leaves the id to the counter.
fn insert_values(rows: Vec<Token>, table: &str, columns: Option<&[String]>, cx: &Cx) -> (Vec<Token>, bool) {
    use crate::core::db_type::DbType;
    let Some(view) = cx.env.database().schema_view(&stored_key(table)) else { return (rows, false) };
    let schema = view.schema();
    let auto = schema
        .defaults
        .iter()
        .find(|d| !d.is_deleted && d.expression.trim_start().get(..8).is_some_and(|s| s.eq_ignore_ascii_case("nextval(")))
        .map(|d| d.column.as_str());
    let bytes = rows.iter().any(|t| match &t.tok {
        Tok::Hex(_) => true,
        Tok::Str(b) => t.national || b.iter().any(|c| *c == b'\\' || *c < 0x20),
        _ => false,
    });
    if auto.is_none() && !bytes {
        return (rows, false);
    }
    // Each value's column: its type, whether it is the counter's, and
    // whether it is a BIT(n), whose value a string's bytes are, digits too.
    let fields: Vec<Option<(&DbType, bool, bool)>> = {
        let visible = || {
            schema.fields.iter().filter(|f| {
                !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name) && crate::core::rql::collation::companion_of(&f.name).is_none()
            })
        };
        let of = |f: &crate::core::row::schema::SchemaField| auto.is_some_and(|a| a.eq_ignore_ascii_case(&f.name));
        let bit = |f: &crate::core::row::schema::SchemaField| {
            bytes && {
                let name = super::declared::check_name("mysql_bit__", &f.name);
                schema.checks.iter().any(|c| !c.is_deleted && c.name == name)
            }
        };
        match columns {
            Some(names) => names
                .iter()
                .map(|c| visible().find(|f| f.name.eq_ignore_ascii_case(c)).map(|f| (&f.db_type, of(f), bit(f))))
                .collect(),
            None => visible().map(|f| Some((&f.db_type, of(f), bit(f)))).collect(),
        }
    };
    let zero_kept = auto.is_some() && keeps_zero(cx.env);
    let (mut rows_seen, mut drawn) = (0usize, 0usize);
    let mut out = Vec::with_capacity(rows.len());
    let mut depth = 0i32;
    let mut item = 0usize;
    for i in 0..rows.len() {
        let t = &rows[i];
        if t.is_op("(") {
            depth += 1;
            if depth == 1 {
                item = 0;
                rows_seen += 1;
            }
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 1 && t.is_op(",") {
            item += 1;
        } else if depth == 1
            && i > 0
            && (rows[i - 1].is_op("(") || rows[i - 1].is_op(","))
            && rows.get(i + 1).is_some_and(|n| n.is_op(")") || n.is_op(","))
            && let Some(Some((ty, counter, bit))) = fields.get(item)
        {
            let written = |tok: Tok| Token { tok, ..t.clone() };
            if *counter {
                let next = match &t.tok {
                    Tok::Word(w) => {
                        if w.eq_ignore_ascii_case("DEFAULT") {
                            drawn += 1;
                        }
                        w.eq_ignore_ascii_case("NULL")
                    }
                    Tok::Num(n) => !zero_kept && n.parse::<f64>() == Ok(0.0),
                    Tok::Str(s) => !zero_kept && (s.is_empty() || s.as_slice() == b"0"),
                    _ => false,
                };
                if next {
                    drawn += 1;
                    out.push(written(Tok::Word("DEFAULT".into())));
                    continue;
                }
            }
            let number = matches!(ty, DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::BOOL | DbType::F32 | DbType::F64 | DbType::DECIMAL);
            match &t.tok {
                Tok::Str(b) if **ty == DbType::BYTEA && b.contains(&b'\\') => {
                    out.push(written(Tok::Raw(crate::sqlcompat::bytea_sql(b))));
                    continue;
                }
                Tok::Str(b) | Tok::Hex(b)
                    if number && (t.national || matches!(t.tok, Tok::Hex(_)) || b.iter().any(|c| *c < 0x20)) =>
                {
                    let value = if *bit || matches!(t.tok, Tok::Hex(_)) { big_endian(b) } else { number_of_bytes(b) };
                    if let Some(n) = value {
                        let n = if **ty == DbType::BOOL { u64::from(n != 0) } else { n };
                        out.push(written(Tok::Num(n.to_string())));
                        continue;
                    }
                }
                _ => {}
            }
        }
        out.push(t.clone());
    }
    (out, rows_seen > 0 && drawn == rows_seen)
}

/// The `?`s of an INSERT that give its AUTO_INCREMENT column a value: bound
/// to NULL or 0, the statement asks for the next id, which the statement
/// prepared on the engine cannot say.
pub(crate) fn auto_increment_parameters(tokens: &[Token], env: &dyn Env) -> Vec<usize> {
    if !(kw(tokens, 0, "INSERT") || kw(tokens, 0, "REPLACE")) {
        return Vec::new();
    }
    let mut i = 1;
    while ["LOW_PRIORITY", "DELAYED", "HIGH_PRIORITY", "IGNORE", "INTO"].iter().any(|w| kw(tokens, i, w)) {
        i += 1;
    }
    let Some((table, after)) = table_name_at(tokens, i) else { return Vec::new() };
    let Some(auto) = auto_increment_column(env.database(), &table) else { return Vec::new() };
    let named = |part: &[Token]| part.last().and_then(|t| t.ident()).is_some_and(|n| n.eq_ignore_ascii_case(&auto));
    if kw(tokens, after, "SET") {
        let end = find_top(tokens, after, &["ON"]).unwrap_or(tokens.len());
        return split_commas(&tokens[after + 1..end])
            .iter()
            .filter_map(|part| match part.iter().position(|t| t.is_op("=")) {
                Some(eq) if named(&part[..eq]) => match part.get(eq + 1).map(|t| &t.tok) {
                    Some(Tok::Param(k)) => Some(*k),
                    _ => None,
                },
                _ => None,
            })
            .collect();
    }
    let mut at = after;
    let slot = if tokens.get(at).is_some_and(|t| t.is_op("(")) {
        let Some(close) = matching_paren(tokens, at) else { return Vec::new() };
        let slot = split_commas(&tokens[at + 1..close]).iter().position(|part| named(part));
        at = close + 1;
        slot
    } else {
        table_columns(env.database(), &table).and_then(|all| all.iter().position(|c| *c == auto))
    };
    let Some(slot) = slot else { return Vec::new() };
    if !(kw(tokens, at, "VALUES") || kw(tokens, at, "VALUE")) {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut k = at + 1;
    while let Some(t) = tokens.get(k) {
        if t.is_word("ROW") || t.is_op(",") {
            k += 1;
            continue;
        }
        if !t.is_op("(") {
            break;
        }
        let Some(close) = matching_paren(tokens, k) else { break };
        if let Some([Token { tok: Tok::Param(p), .. }]) = split_commas(&tokens[k + 1..close]).get(slot).map(Vec::as_slice) {
            out.push(*p);
        }
        k = close + 1;
    }
    out
}

fn rewrite_insert(
    sql: &[u8],
    tokens: Vec<Token>,
    cx: &mut Cx,
    replace: bool,
) -> Result<Forward, MyError> {
    let mut i = 1usize;
    let mut ignore = false;
    while let Some(t) = tokens.get(i) {
        if t.is_word("LOW_PRIORITY") || t.is_word("DELAYED") || t.is_word("HIGH_PRIORITY") {
            i += 1;
        } else if t.is_word("IGNORE") {
            ignore = true;
            i += 1;
        } else {
            break;
        }
    }
    if kw(&tokens, i, "INTO") {
        i += 1;
    }
    let (table, mut j) =
        table_name_at(&tokens, i).ok_or_else(|| MyError::syntax("INSERT needs a table"))?;
    let table_tokens = tokens[i..j].to_vec();
    if kw(&tokens, j, "PARTITION") {
        return Err(MyError::unsupported("INSERT … PARTITION"));
    }
    let database = cx.env.database().clone();
    let mut columns: Option<Vec<String>> = None;
    // Every row's id comes from the counter: the id collides with nothing.
    let mut id_drawn = false;
    if tokens.get(j).is_some_and(|t| t.is_op("(")) {
        let close =
            matching_paren(&tokens, j).ok_or_else(|| MyError::syntax("unbalanced column list"))?;
        // `INSERT INTO t (SELECT …)` is a parenthesised query, not columns.
        if !kw(&tokens, j + 1, "SELECT") {
            let mut list = Vec::new();
            for part in split_commas(&tokens[j + 1..close]) {
                let name = part
                    .last()
                    .and_then(|t| t.ident())
                    .ok_or_else(|| MyError::syntax("a column name was expected"))?;
                list.push(name.to_lowercase());
            }
            columns = Some(list);
            j = close + 1;
        }
    }
    let mut out: Vec<Token> = vec![Token::word("INSERT"), Token::word("INTO")];
    out.extend(table_tokens);

    // The body: VALUES, SET, or a query; then ON DUPLICATE KEY UPDATE.
    let dup_at =
        (j..tokens.len()).find(|&k| kw(&tokens, k, "ON") && kw(&tokens, k + 1, "DUPLICATE"));
    let returning_at = find_top(&tokens, j, &["RETURNING"]);
    let body_end = dup_at.or(returning_at).unwrap_or(tokens.len());
    let mut body: Vec<Token> = tokens[j..body_end].to_vec();
    // `VALUES (…) AS new [(a, b)]`: the alias names the inserted row.
    let mut row_alias: Option<String> = None;
    if let Some(at) = find_top(&body, 0, &["AS"]) {
        if body
            .first()
            .is_some_and(|t| t.is_word("VALUES") || t.is_word("VALUE"))
        {
            row_alias = body
                .get(at + 1)
                .and_then(|t| t.ident())
                .map(|s| s.to_lowercase());
            if body.get(at + 2).is_some_and(|t| t.is_op("(")) {
                return Err(MyError::unsupported(
                    "column aliases on an INSERT row alias",
                ));
            }
            body.truncate(at);
        }
    }
    if body.first().is_some_and(|t| t.is_word("SET")) {
        // `INSERT INTO t SET a = 1, b = 2`.
        let mut names = Vec::new();
        let mut values = Vec::new();
        for part in split_commas(&body[1..]) {
            let eq = part
                .iter()
                .position(|t| t.is_op("="))
                .ok_or_else(|| MyError::syntax("SET needs col = value"))?;
            let name = part[..eq]
                .last()
                .and_then(|t| t.ident())
                .ok_or_else(|| MyError::syntax("a column name was expected"))?;
            names.push(name.to_lowercase());
            values.push(part[eq + 1..].to_vec());
        }
        out.push(Token::raw(format!(
            "({})",
            names
                .iter()
                .map(|c| ident_sql(c))
                .collect::<Vec<_>>()
                .join(", ")
        )));
        out.push(Token::word("VALUES"));
        let mut row = Vec::new();
        for (k, v) in values.into_iter().enumerate() {
            if k > 0 {
                row.push(Token::op(","));
            }
            row.extend(v);
        }
        let (row, drawn) = insert_values(wrap(row), &table, Some(&names), cx);
        id_drawn = drawn;
        out.extend(rewrite_expr(row, cx)?);
        columns = Some(names);
    } else {
        if let Some(cols) = &columns {
            out.push(Token::raw(format!(
                "({})",
                cols.iter()
                    .map(|c| ident_sql(c))
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
        if body.first().is_some_and(|t| t.is_word("VALUE")) {
            body[0] = Token::word("VALUES");
        }
        if body.first().is_some_and(|t| t.is_word("VALUES")) {
            out.push(Token::word("VALUES"));
            // `VALUES ROW(…)` is MySQL 8's row constructor.
            let rows: Vec<Token> = body[1..]
                .iter()
                .filter(|t| !t.is_word("ROW"))
                .cloned()
                .collect();
            let (rows, drawn) = insert_values(rows, &table, columns.as_deref(), cx);
            id_drawn = drawn;
            out.extend(rewrite_expr(rows, cx)?);
        } else {
            let mut found = false;
            out.extend(rewrite_select(sql, body, cx, false, &mut found)?);
        }
    }

    // What an upsert's conflict can be on: a drawn id is no value given.
    let auto_name = id_drawn.then(|| auto_increment_column(&database, &table)).flatten();
    let colliding: Option<Vec<String>> = match &auto_name {
        Some(auto) => columns
            .clone()
            .or_else(|| table_columns(&database, &table))
            .map(|c| c.into_iter().filter(|n| n != auto).collect()),
        None => columns.clone(),
    };
    if replace {
        // REPLACE: the row that collides is replaced. Every column the
        // statement gives is overwritten; one it does not give would keep
        // its old value where MySQL resets it to its default, so that form
        // is refused rather than answered differently.
        let all = table_columns(&database, &table).ok_or_else(|| no_table(&table))?;
        let given = columns.clone().unwrap_or_else(|| all.clone());
        let missing: Vec<&String> = all.iter().filter(|c| !given.contains(c)).collect();
        let auto = auto_increment_column(&database, &table);
        if missing.iter().any(|c| Some(*c) != auto.as_ref()) {
            return Err(MyError::unsupported(
                "REPLACE that leaves columns out (name every column, or use INSERT … ON DUPLICATE KEY UPDATE)",
            ));
        }
        out.push(Token::raw(format!(
            "ON CONFLICT{} DO UPDATE SET {}",
            conflict_target(&database, &table, Some(colliding.as_ref().unwrap_or(&given))),
            given
                .iter()
                .map(|c| format!("{0} = excluded.{0}", ident_sql(c)))
                .collect::<Vec<_>>()
                .join(", ")
        )));
    } else if let Some(at) = dup_at {
        // ON DUPLICATE KEY UPDATE a = VALUES(a), b = new.b, c = c + 1
        let mut k = at + 4;
        if !kw(&tokens, at + 2, "KEY") || !kw(&tokens, at + 3, "UPDATE") {
            return Err(MyError::syntax("ON DUPLICATE KEY UPDATE was expected"));
        }
        let end = returning_at.unwrap_or(tokens.len());
        let mut assignments: Vec<Token> = Vec::new();
        while k < end {
            let t = &tokens[k];
            if let (Some(alias), Some(name)) = (&row_alias, t.ident()) {
                if name.eq_ignore_ascii_case(alias)
                    && tokens.get(k + 1).is_some_and(|d| d.is_op("."))
                {
                    assignments.push(Token::raw("excluded"));
                    k += 1;
                    continue;
                }
            }
            // Another relation's qualifier (`derived.title` after `INSERT …
            // SELECT * FROM (…) AS derived`, Grafana's folder backfill): the
            // row the statement would have inserted, which is `excluded`.
            // Only the target and `excluded` are in scope in the engine's
            // DO UPDATE ("missing FROM-clause entry for table derived").
            if let Some(name) = t.ident() {
                let qualifier = tokens.get(k + 1).is_some_and(|d| d.is_op("."))
                    && !assignments.last().is_some_and(|p: &Token| p.is_op("."));
                if qualifier && !name.eq_ignore_ascii_case(&table) && !name.eq_ignore_ascii_case("excluded") {
                    assignments.push(Token::raw("excluded"));
                    k += 1;
                    continue;
                }
            }
            assignments.push(t.clone());
            k += 1;
        }
        // From left to right here too: `a = a + 1, b = a` gives `b` the new
        // `a`.
        if reads_assigned(&assignments) {
            assignments = read_as_assigned(&assignments, &table, &table, tokens.len(), cx.env)?;
        }
        // Targets are bare names in the engine's SET: `t.a = …` → `a = …`.
        let mut parts = Vec::new();
        let mut assigned = Vec::new();
        for part in split_commas(&assignments) {
            let eq = part
                .iter()
                .position(|t| t.is_op("="))
                .ok_or_else(|| MyError::syntax("UPDATE needs col = value"))?;
            let name = part[..eq]
                .last()
                .and_then(|t| t.ident())
                .ok_or_else(|| MyError::syntax("a column name was expected"))?;
            let mut p = vec![Token::raw(ident_sql(name)), Token::op("=")];
            let value = rewrite_expr(part[eq + 1..].to_vec(), cx)?;
            assigned.push((name.to_lowercase(), render(&value)?));
            p.extend(value);
            parts.push(p);
        }
        let extra = on_update_assignments(cx, &table, &table, &assigned);
        if !extra.is_empty() {
            parts.push(vec![Token::raw(extra.trim_start_matches(", ").to_string())]);
        }
        out.push(Token::raw(format!(
            "ON CONFLICT{} DO UPDATE SET",
            conflict_target(&database, &table, colliding.as_deref())
        )));
        for (n, p) in parts.into_iter().enumerate() {
            if n > 0 {
                out.push(Token::op(","));
            }
            out.extend(p);
        }
    } else if ignore {
        out.push(Token::raw("ON CONFLICT DO NOTHING"));
    }

    let mut auto = None;
    if let Some(at) = returning_at {
        out.extend(rewrite_expr(tokens[at..].to_vec(), cx)?);
    } else if let Some(column) = auto_increment_column(&database, &table) {
        out.push(Token::raw(format!("RETURNING {}", ident_sql(&column))));
        auto = Some(column);
    }
    // WordPress's installer writes its first category as term_id 1; the
    // counter stayed at 1 and the next category collided with it.
    let supplied = auto
        .as_ref()
        .filter(|a| !id_drawn && columns.as_ref().is_none_or(|c| c.iter().any(|x| x == *a)))
        .map(|a| (table.clone(), a.clone()));
    Ok(Forward {
        statements: vec![render(&out)?],
        kind: if returning_at.is_some() {
            Kind::Query
        } else {
            let changes = (replace || dup_at.is_some()).then(|| table.clone());
            Kind::Insert { auto, supplied, changes }
        },
        found_rows: None,
        params: 0,
        deferred: Vec::new(),
        system: Vec::new(),
    })
}

/// Which key an upsert's conflict is on. MySQL's ON DUPLICATE KEY UPDATE
/// fires on whichever unique key collides; the engine wants it named when a
/// table has more than one. The key named is the first (primary first) whose
/// columns the statement gives values for — a key it gives no value for can
/// only collide through its default, which for an auto-increment key never
/// happens. Empty when there is no such key, which leaves the choice to the
/// engine.
pub(crate) fn conflict_target(
    database: &Database,
    table: &str,
    given: Option<&[String]>,
) -> String {
    let Some(view) = database.schema_view(&stored_key(table)) else {
        return String::new();
    };
    let schema = view.schema();
    let given: Vec<String> = match given {
        Some(g) => g.to_vec(),
        None => schema
            .fields
            .iter()
            .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
            .map(|f| f.name.clone())
            .collect(),
    };
    let mut keys: Vec<Vec<String>> = Vec::new();
    if let Some(pk) = &schema.primary_key {
        keys.push(vec![pk.clone()]);
    }
    // A key over a `_ci` column is over its hidden companion (`__cia_name`),
    // which no statement names: the key is named by the column itself (it
    // was no key at all, and Grafana's provenance upsert failed "could not
    // tell which row conflicted").
    for key in schema
        .unique_keys
        .iter()
        .filter(|k| !k.is_deleted && k.is_whole())
    {
        keys.push(
            key.columns
                .iter()
                .map(|c| crate::core::rql::collation::companion_of(c).map_or_else(|| c.clone(), |(base, _)| base.to_string()))
                .collect(),
        );
    }
    for field in schema
        .fields
        .iter()
        .filter(|f| f.is_unique && !f.is_deleted)
    {
        keys.push(vec![field.name.clone()]);
    }
    keys.into_iter()
        .find(|cols| cols.iter().all(|c| given.contains(c)))
        .map(|cols| {
            format!(
                " ({})",
                cols.iter()
                    .map(|c| ident_sql(c))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        })
        .unwrap_or_default()
}

fn no_table(table: &str) -> MyError {
    MyError::new(1146, "42S02", format!("Table '{table}' doesn't exist"))
}

/// `… ORDER BY … LIMIT n` on an UPDATE or DELETE, which the engine has no
/// form of: the rows are chosen by primary key in a subquery. The subquery
/// calls the table what `relation` (`t AS x`) does: read without it, `x.a`
/// was the outer row's, and any row was taken for the first.
fn limited_by_key(
    tokens: &[Token],
    relation: &[Token],
    table: &str,
    where_at: Option<usize>,
    tail_at: usize,
    cx: &mut Cx,
) -> Result<Vec<Token>, MyError> {
    let database = cx.env.database().clone();
    let Some(key) = primary_key(&database, table) else {
        return Err(MyError::unsupported(
            "UPDATE or DELETE with LIMIT on a table without a primary key",
        ));
    };
    let (key, named) = match label_of(relation).filter(|label| *label != *table) {
        Some(label) => (format!("{}.{}", ident_sql(&label), ident_sql(&key)), format!(" AS {}", ident_sql(&label))),
        None => (ident_sql(&key), String::new()),
    };
    // `LIMIT 1 WHERE a = 1`
    if where_at.is_some_and(|w| w > tail_at) {
        return Err(MyError::syntax("WHERE stands before ORDER BY and LIMIT"));
    }
    let mut sub = vec![Token::raw(format!(
        "{key} IN (SELECT {key} FROM {}{named}",
        ident_sql(table)
    ))];
    // `where_at` is the condition's first token, past its WHERE: the keyword
    // is written here. Left out, the subquery read `FROM t (a = 1) ORDER BY
    // …`, a syntax error on every UPDATE/DELETE with WHERE, ORDER BY and
    // LIMIT (Grafana's alertmanager, WordPress).
    if let Some(w) = where_at {
        let start = if tokens.get(w).is_some_and(|t| t.is_word("WHERE")) { w + 1 } else { w };
        sub.push(Token::word("WHERE"));
        sub.extend(rewrite_expr(tokens[start..tail_at].to_vec(), cx)?);
    }
    let mut tail = tokens[tail_at..].to_vec();
    if let Some(l) = find_top(&tail, 0, &["LIMIT"]) {
        if split_commas(&tail[l + 1..]).len() > 1 {
            return Err(MyError::syntax(
                "UPDATE and DELETE take LIMIT n, not LIMIT offset, n",
            ));
        }
    }
    sub.extend(rewrite_expr(std::mem::take(&mut tail), cx)?);
    sub.push(Token::op(")"));
    Ok(sub)
}

/// What the columns of `relation` (`t`, `db.t AS x`) are called by, in lower
/// case.
fn label_of(relation: &[Token]) -> Option<String> {
    let (name, after) = table_name_at(relation, 0)?;
    let at = after + usize::from(kw(relation, after, "AS"));
    let alias = relation.get(at).filter(|t| !NOT_AN_ALIAS.iter().any(|w| t.is_word(w))).and_then(|t| t.ident());
    Some(alias.map_or(name, str::to_lowercase))
}

/// Where a join of `words` (LEFT, RIGHT) stands at the top of `tokens`:
/// `LEFT(a, 1)` is a call.
fn outer_join_at(tokens: &[Token], words: &[&str]) -> Option<usize> {
    let mut at = find_top(tokens, 0, words)?;
    while tokens.get(at + 1).is_some_and(|t| t.is_op("(")) {
        at = find_top(tokens, at + 1, words)?;
    }
    Some(at)
}

/// Refuses `t PARTITION (p0)` among the tables a statement writes: the engine
/// would read the word as an alias, and write every partition.
fn no_partition(relations: &[Token]) -> Result<(), MyError> {
    match find_top(relations, 0, &["PARTITION"]) {
        Some(_) => Err(MyError::unsupported("UPDATE or DELETE … PARTITION")),
        None => Ok(()),
    }
}

/// How many of a SET list's assignments are to a column of `label`, and how
/// many there are.
fn assigned_to(assignments: &[Token], label: &str) -> (usize, usize) {
    let parts = split_commas(assignments);
    let to = |part: &Vec<Token>| {
        part.iter()
            .position(|t| t.is_op("="))
            .is_some_and(|eq| eq >= 3 && part[eq - 2].is_op(".") && part[eq - 3].ident().is_some_and(|q| q.eq_ignore_ascii_case(label)))
    };
    (parts.iter().filter(|part| to(part)).count(), parts.len())
}

/// Error 1288 where `relation`, which the statement writes, is a CTE: the
/// engine would write the table of that name, which the CTE hides.
fn refuse_cte(relation: &[Token], verb: &str, cx: &Cx) -> Result<(), MyError> {
    match table_name_at(relation, 0) {
        Some((name, 1)) if cx.ctes.contains(&name) => {
            let label = label_of(relation).unwrap_or(name);
            Err(MyError::new(1288, "HY000", format!("The target table {label} of the {verb} is not updatable")))
        }
        _ => Ok(()),
    }
}

/// `UPDATE t SET x = x + 1, y = x`: MySQL assigns a single table's columns
/// from left to right, and `y` is the new `x`; the engine reads every value
/// off the old row. A column assigned before is written as what it was
/// assigned, cut to its type. Refused where that cannot be said: a value that
/// differs each time it is read, a DEFAULT, a read inside a subquery that has
/// no column of that name. The order of an UPDATE over joined tables is not
/// defined.
fn assigned_in_order(tokens: Vec<Token>, env: &dyn Env) -> Result<Vec<Token>, MyError> {
    let at = match kw(&tokens, 0, "UPDATE") {
        true => 0,
        false => match write_behind_with(&tokens) {
            Some(at) if tokens[at].is_word("UPDATE") => at,
            _ => return Ok(tokens),
        },
    };
    let mut i = at + 1;
    while kw(&tokens, i, "LOW_PRIORITY") || kw(&tokens, i, "IGNORE") {
        i += 1;
    }
    let Some(set_at) = find_top(&tokens, i, &["SET"]) else { return Ok(tokens) };
    let end = find_top(&tokens, set_at, &["WHERE", "ORDER", "LIMIT"]).unwrap_or(tokens.len());
    if !reads_assigned(&tokens[set_at + 1..end]) {
        return Ok(tokens);
    }
    let target = &tokens[i..set_at];
    if split_commas(target).len() > 1 || find_top(target, 0, &["JOIN", "STRAIGHT_JOIN"]).is_some() {
        return Ok(tokens);
    }
    let (Some((table, _)), Some(label)) = (table_name_at(target, 0), label_of(target)) else { return Ok(tokens) };
    let mut out = tokens[..=set_at].to_vec();
    out.extend(read_as_assigned(&tokens[set_at + 1..end], &table, &label, tokens.len(), env)?);
    out.extend(tokens[end..].iter().cloned());
    Ok(out)
}

/// What a column was given earlier in a SET list ([`assigned_in_order`]).
struct Assigned {
    held: Vec<Token>,
    /// Whether the column is a boolean here: the value given is a number as
    /// a rule, which is no condition by itself.
    truth: bool,
    /// Whether the value given is a condition already ([`compares`]).
    condition: bool,
}

/// The SET list `assignments` of `table`, called `label`, with each column
/// assigned before as what it was assigned ([`assigned_in_order`]); `length`
/// is the statement's, in tokens.
fn read_as_assigned(assignments: &[Token], table: &str, label: &str, length: usize, env: &dyn Env) -> Result<Vec<Token>, MyError> {
    // `a = a + a, b = a + a, c = b + b`: twice the text at each.
    let most = crate::core::stack_limit::most_text(length * 8);
    let mut written = 0usize;
    let mut out = Vec::with_capacity(assignments.len());
    let mut earlier: HashMap<String, Assigned> = HashMap::new();
    for (n, part) in split_commas(assignments).into_iter().enumerate() {
        if n > 0 {
            out.push(Token::op(","));
        }
        let named = part.iter().position(|t| t.is_op("=")).filter(|&eq| eq > 0);
        // Not an assignment: refused where it is read.
        let Some((eq, name)) = named.and_then(|eq| Some((eq, part[eq - 1].ident()?.to_lowercase()))) else {
            out.extend(part);
            continue;
        };
        let value = with_assigned(&part[eq + 1..], label, &earlier, env, &mut |tokens| {
            written += tokens * 8;
            crate::core::stack_limit::must_fit_text(most, written);
        })?;
        out.extend(part[..=eq].iter().cloned());
        out.extend(value.iter().cloned());
        let default = matches!(value.as_slice(), [d] if d.is_word("DEFAULT"));
        let truth = is_boolean(env.database(), table, &name);
        let condition = truth && compares(&value, env.mode().pipes_as_concat);
        let held = match column_cast(env.database(), table, &name) {
            _ if default => value,
            Some(ty) => {
                let mut cast = wrap(value);
                cast.push(Token::raw(format!("::{ty}")));
                wrap(cast)
            }
            None => wrap(value),
        };
        earlier.insert(name, Assigned { held, truth, condition });
    }
    Ok(out)
}

/// Whether a SET list's value may name a column assigned before it.
fn reads_assigned(assignments: &[Token]) -> bool {
    let same = |a: &str, b: &str| a.eq_ignore_ascii_case(b) || !a.is_ascii() && a.to_lowercase() == b.to_lowercase();
    let mut assigned: Vec<&str> = Vec::new();
    let mut own = None;
    let mut value = false;
    let mut depth = 0i32;
    for (k, t) in assignments.iter().enumerate() {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 0 && t.is_op(",") {
            assigned.extend(own.take());
            value = false;
        } else if !value {
            if t.is_op("=") {
                value = true;
                own = k.checked_sub(1).and_then(|k| assignments[k].ident());
            }
        } else if t.ident().is_some_and(|w| assigned.iter().any(|a| same(a, w))) {
            return true;
        }
    }
    false
}

/// The type a value of `column` is cut to, by its name for a cast. `None` for
/// a column that is not known, and for a TINYINT(1): it is a boolean here and
/// a number in MySQL's expressions.
fn column_cast(database: &Database, table: &str, column: &str) -> Option<String> {
    let view = database.schema_view(&stored_key(table))?;
    let schema = view.schema();
    let field = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))?;
    (field.db_type != crate::core::db_type::DbType::BOOL).then(|| crate::core::introspect::declared_type(field, schema))
}

/// Whether `column` is a TINYINT(1), a boolean here.
fn is_boolean(database: &Database, table: &str, column: &str) -> bool {
    database.schema_view(&table.to_lowercase()).is_some_and(|view| {
        let mut fields = view.schema().fields.iter();
        fields.any(|f| !f.is_deleted && f.db_type == crate::core::db_type::DbType::BOOL && f.name.eq_ignore_ascii_case(column))
    })
}

/// Whether `value` is itself a condition, `NOT a`, `n > 5`, `(a AND b)`: its
/// outermost operator, within the parentheses around the whole of it, is a
/// comparison or joins conditions. Not `IF(n > 5, 1, 0)`, a query, nor `1`.
fn compares(value: &[Token], pipes_as_concat: bool) -> bool {
    const WORDS: &[&str] = &["NOT", "AND", "OR", "XOR", "IS", "IN", "LIKE", "REGEXP", "RLIKE", "BETWEEN", "EXISTS"];
    let mut depth = 0usize;
    let mut cases = 0usize;
    let mut outermost = usize::MAX;
    let mut found = false;
    let mut query = false;
    for t in value {
        if t.is_op("(") {
            depth += 1;
            continue;
        }
        if t.is_op(")") {
            depth = depth.saturating_sub(1);
            continue;
        }
        if depth < outermost {
            outermost = depth;
            found = false;
            query = t.is_word("SELECT") || t.is_word("WITH");
        }
        if t.is_word("CASE") {
            cases += 1;
        } else if cases > 0 {
            cases -= usize::from(t.is_word("END"));
        } else if depth == outermost {
            found |= COMPARISONS.iter().chain(&["!", "&&"]).any(|o| t.is_op(o))
                || !pipes_as_concat && t.is_op("||")
                || WORDS.iter().any(|w| t.is_word(w));
        }
    }
    found && !query
}

/// The places in `value` of each AND that joins the bounds of a BETWEEN: the
/// first after it, within the same parentheses and the same CASE.
fn bounds_joined(value: &[Token]) -> HashSet<usize> {
    let mut found = HashSet::new();
    // The BETWEENs still without their AND, for each parenthesis and CASE.
    let mut open = vec![0usize];
    for (k, t) in value.iter().enumerate() {
        if t.is_op("(") || t.is_word("CASE") {
            open.push(0);
        } else if (t.is_op(")") || t.is_word("END")) && open.len() > 1 {
            open.pop();
        } else if let Some(waiting) = open.last_mut() {
            if t.is_word("BETWEEN") {
                *waiting += 1;
            } else if *waiting > 0 && t.is_word("AND") {
                *waiting -= 1;
                found.insert(k);
            }
        }
    }
    found
}

/// Whether the operand `value[at..end]` stands where a condition does: `IF`'s
/// first argument, a searched `CASE`'s `WHEN`, beside `NOT`, `AND` or `OR`,
/// before `IS TRUE`. Not where it is compared or computed with, nor beside an
/// AND of `bounds` ([`bounds_joined`]).
fn is_condition(value: &[Token], at: usize, end: usize, bounds: &HashSet<usize>, pipes_as_concat: bool) -> bool {
    let (mut at, mut end) = (at, end);
    let op = |k: usize, o: &str| value.get(k).is_some_and(|t| t.is_op(o));
    let word = |k: usize, w: &str| value.get(k).is_some_and(|t| t.is_word(w));
    // The words an expression stands after; before any other a `(` is a
    // call's.
    let grouping = |k: usize| {
        value[k].ident().is_none()
            || ["NOT", "AND", "OR", "XOR", "WHEN", "THEN", "ELSE", "CASE"].iter().any(|w| value[k].is_word(w))
    };
    // `NOT (a)`: the parentheses are the operand's.
    while at > 0 && op(at - 1, "(") && op(end, ")") && (at == 1 || grouping(at - 2)) {
        at -= 1;
        end += 1;
    }
    if at > 0 && op(at - 1, "!") {
        return true;
    }
    if word(end, "IS") {
        let asked = end + 1 + usize::from(word(end + 1, "NOT"));
        return ["TRUE", "FALSE", "UNKNOWN"].iter().any(|w| word(asked, w));
    }
    let joins = |k: usize| {
        word(k, "AND") && !bounds.contains(&k) || op(k, "&&") || word(k, "OR") || !pipes_as_concat && op(k, "||")
    };
    let closes = end >= value.len()
        || op(end, ")")
        || op(end, ",")
        || ["THEN", "WHEN", "ELSE", "END"].iter().any(|w| word(end, w));
    if !closes && !joins(end) {
        return false;
    }
    let Some(before) = at.checked_sub(1) else { return joins(end) };
    if joins(before) || word(before, "NOT") && !(before > 0 && word(before - 1, "IS")) {
        return true;
    }
    if word(before, "WHEN") {
        // `CASE x WHEN v`: `v` is compared with `x`.
        let mut depth = 0usize;
        for k in (0..before).rev() {
            if word(k, "END") {
                depth += 1;
            } else if word(k, "CASE") {
                if depth == 0 {
                    return word(k + 1, "WHEN");
                }
                depth -= 1;
            }
        }
        return false;
    }
    if op(before, "(") && before > 0 && word(before - 1, "IF") {
        return true;
    }
    joins(end) && (op(before, "(") || op(before, ",") || ["THEN", "ELSE"].iter().any(|w| word(before, w)))
}

/// `value` with each column of `earlier` (the table is called `label`) as the
/// value it was given ([`assigned_in_order`]). `writes` is told how many
/// tokens stand for a column before they are written.
fn with_assigned(
    value: &[Token],
    label: &str,
    earlier: &HashMap<String, Assigned>,
    env: &dyn Env,
    writes: &mut dyn FnMut(usize),
) -> Result<Vec<Token>, MyError> {
    const UNITS: &[&str] = &[
        "MICROSECOND", "SECOND", "MINUTE", "HOUR", "DAY", "WEEK", "MONTH", "QUARTER", "YEAR", "DATE", "TIME", "DATETIME",
    ];
    // Another value each time it is asked.
    const VOLATILE: &[&str] = &["RAND", "UUID", "UUID_SHORT", "RANDOM_BYTES", "SYSDATE"];
    // Reserved: without quotes, a word of the syntax.
    const RESERVED: &[&str] = &[
        "AND", "OR", "XOR", "NOT", "NULL", "IN", "IS", "LIKE", "BETWEEN", "DIV", "MOD", "REGEXP", "RLIKE", "CASE", "WHEN", "THEN", "ELSE",
        "TRUE", "FALSE", "INTERVAL", "DEFAULT", "BINARY", "DISTINCT", "SELECT", "FROM", "WHERE", "GROUP", "ORDER", "BY", "LIMIT", "AS",
    ];
    let case = value.iter().any(|t| t.is_word("CASE"));
    /// What a parenthesis is of.
    struct Open {
        function: String,
        argument: usize,
        /// The relations of the SELECT in it.
        query: Option<Vec<(String, Option<String>)>>,
    }
    let mut open: Vec<Open> = Vec::new();
    let mut unit = None;
    let mut bounds = None;
    let mut out = Vec::with_capacity(value.len());
    let mut j = 0;
    while j < value.len() {
        let t = &value[j];
        let before = j.checked_sub(1).map(|k| &value[k]);
        if t.is_op("(") {
            let query = (kw(value, j + 1, "SELECT") || kw(value, j + 1, "WITH")).then(|| {
                let query = &value[j + 1..matching_paren(value, j).unwrap_or(value.len())];
                find_top(query, 0, &["FROM"]).map(|f| from_relations(query, f)).unwrap_or_default()
            });
            open.push(Open { function: before.and_then(|b| b.upper()).unwrap_or_default(), argument: 0, query });
        } else if t.is_op(")") {
            open.pop();
        } else if t.is_op(",") {
            if let Some(o) = open.last_mut() {
                o.argument += 1;
            }
        } else if t.is_word("INTERVAL") {
            // `INTERVAL day DAY`: the second is the unit.
            let mut depth = 0i32;
            unit = (j + 1..value.len())
                .take_while(|&k| {
                    if value[k].is_op("(") {
                        depth += 1;
                    } else if value[k].is_op(")") {
                        depth -= 1;
                    }
                    depth >= 0
                })
                .find(|&k| {
                    let operand = matches!(&value[k - 1].tok, Tok::Op(o) if o != ")");
                    k > j + 1 && !operand && value[k].upper().is_some_and(|w| UNITS.contains(&w.as_str()))
                });
        }
        let Some(name) = t.ident().filter(|_| !before.is_some_and(|b| b.is_op("."))) else {
            out.push(t.clone());
            j += 1;
            continue;
        };
        let dotted = names_column_of(value, j, label);
        let column = if dotted { value[j + 2].ident().unwrap_or(name) } else { name };
        let follows = |op: &str| value.get(j + 1).is_some_and(|n| n.is_op(op));
        // A word of the syntax: a type, a unit, a function.
        let within = open.last();
        let syntax = !dotted
            && (follows("(")
                || follows(".")
                || matches!(t.tok, Tok::Word(_))
                    && (unit == Some(j)
                        || t.upper().is_some_and(|w| RESERVED.contains(&w.as_str()) || case && w == "END")
                        || matches!(value.get(j + 1).map(|n| &n.tok), Some(Tok::Str(_)))
                        || before.is_some_and(|b| ["AS", "USING", "COLLATE", "IS", "SET"].iter().any(|w| b.is_word(w)))
                        || within.is_some_and(|o| match o.function.as_str() {
                            "EXTRACT" | "TIMESTAMPDIFF" | "TIMESTAMPADD" | "GET_FORMAT" => o.argument == 0,
                            "CONVERT" => o.argument == 1,
                            _ => false,
                        })))
            // `VALUES(a)` is the row proposed, not the one being written.
            || within.is_some_and(|o| matches!(o.function.as_str(), "DEFAULT" | "VALUES"));
        let Some(Assigned { held, truth, condition }) = earlier.get(&column.to_lowercase()).filter(|_| !syntax) else {
            out.push(t.clone());
            j += 1;
            continue;
        };
        if open.iter().any(|o| o.query.is_some()) {
            // The subquery's own column: of a table it reads, or of a relation
            // whose columns are not known here.
            let mut read = open.iter().filter_map(|o| o.query.as_ref()).flatten();
            let own = match dotted {
                true => read.any(|(l, _)| l == label),
                false => read.any(|(_, table)| {
                    let view = table.as_ref().and_then(|table| env.database().schema_view(&stored_key(table)));
                    view.is_none_or(|view| view.schema().fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column)))
                }),
            };
            if !own {
                return Err(MyError::unsupported("an UPDATE with a subquery that reads a column assigned before it"));
            }
            out.push(t.clone());
            j += 1;
            continue;
        }
        let volatile = (0..held.len()).any(|k| {
            held[k].upper().is_some_and(|w| VOLATILE.contains(&w.as_str())) && held.get(k + 1).is_some_and(|p| p.is_op("("))
        });
        if volatile || matches!(held.as_slice(), [d] if d.is_word("DEFAULT")) {
            return Err(MyError::unsupported("an UPDATE that reads a column it has just given a DEFAULT or a random value"));
        }
        writes(held.len());
        let past = j + if dotted { 3 } else { 1 };
        if *truth
            && !*condition
            && is_condition(value, j, past, bounds.get_or_insert_with(|| bounds_joined(value)), env.mode().pipes_as_concat)
        {
            // A number, a parameter or a truth, as the boolean the column
            // holds: `CASE WHEN (1)` is no condition.
            let mut cast = held.clone();
            cast.push(Token::raw("::BOOLEAN"));
            let mut cast = wrap(cast);
            cast[0].space = true;
            out.extend(cast);
        } else {
            out.extend(held.iter().cloned());
        }
        j = past;
    }
    Ok(out)
}

/// Whether the session has `sql_safe_updates` on.
pub(crate) fn safe_updates(env: &dyn Env) -> bool {
    env.system_variable("sql_safe_updates").and_then(|v| v.text()).is_some_and(|v| v == "1")
}

/// What `sql_safe_updates` refuses a [`keyless_write`] with.
pub(crate) fn unsafe_update() -> MyError {
    MyError::new(
        1175,
        "HY000",
        "You are using safe update mode and you tried to update a table without a WHERE that uses a KEY column.",
    )
}

/// Whether `tokens` are an UPDATE or a DELETE with no LIMIT whose conditions
/// name no column a key of its tables starts with. MySQL asks its plan
/// whether the key is used; here its name is enough.
pub(crate) fn keyless_write(tokens: &[Token], env: &dyn Env) -> bool {
    let at = match kw(tokens, 0, "UPDATE") || kw(tokens, 0, "DELETE") {
        true => 0,
        false => match write_behind_with(tokens) {
            Some(at) => at,
            None => return false,
        },
    };
    let main = &tokens[at..];
    if find_top(main, 1, &["LIMIT"]).is_some() {
        return false;
    }
    let where_at = find_top(main, 1, &["WHERE"]);
    let relations = &main[1..find_top(main, 1, &["SET"]).or(where_at).unwrap_or(main.len())];
    if find_top(relations, 0, &["NATURAL"]).is_some() {
        return false;
    }
    let on = find_top(relations, 0, &["ON", "USING"]);
    if where_at.is_none() && on.is_none() {
        return true;
    }
    let mut keys: Vec<String> = Vec::new();
    let mut known = false;
    for name in relations.iter().filter_map(|t| t.ident()) {
        let Some(view) = env.database().schema_view(&stored_key(name)) else { continue };
        let schema = view.schema();
        known = true;
        keys.extend(schema.primary_key.clone());
        keys.extend(schema.fields.iter().filter(|f| f.is_unique && !f.is_deleted).map(|f| f.name.clone()));
        keys.extend(schema.unique_keys.iter().filter(|k| !k.is_deleted).filter_map(|k| k.columns.first().cloned()));
        // MySQL makes an index for a foreign key.
        keys.extend(schema.foreign_keys.iter().filter_map(|k| k.columns.first().cloned()));
        let first = |order: u32| schema.fields.iter().find(|f| f.write_order as u32 == order && !f.is_deleted);
        let indexes = schema.secondary_indexes.iter().filter(|x| !x.is_deleted);
        keys.extend(indexes.filter_map(|x| first(*x.columns.first()?)).map(|f| f.name.clone()));
    }
    // A case-insensitive column's key is kept on its companion.
    let is_key = |name: &str| {
        keys.iter().any(|k| crate::core::rql::collation::companion_of(k).map_or(k.as_str(), |(base, _)| base).eq_ignore_ascii_case(name))
    };
    let conditions = relations[on.unwrap_or(relations.len())..].iter().chain(&main[where_at.unwrap_or(main.len())..]);
    // A table that is not there is the engine's to report.
    known && !conditions.filter_map(|t| t.ident()).any(is_key)
}

fn rewrite_update(tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, MyError> {
    let mut i = 1usize;
    while tokens
        .get(i)
        .is_some_and(|t| t.is_word("LOW_PRIORITY") || t.is_word("IGNORE"))
    {
        i += 1;
    }
    let set_at =
        find_top(&tokens, i, &["SET"]).ok_or_else(|| MyError::syntax("UPDATE needs SET"))?;
    let target = &tokens[i..set_at];
    let where_at = find_top(&tokens, set_at, &["WHERE"]);
    let tail_at = find_top(&tokens, set_at, &["ORDER", "LIMIT"]);
    let assign_end = where_at.or(tail_at).unwrap_or(tokens.len());

    // `UPDATE a LEFT JOIN b ON c SET … WHERE w` (Grafana's star migration):
    // the rows with a match as the inner join updates them, and those
    // without, with b's columns NULL. `LEFT` was read as a's alias.
    if let Some(left) = outer_join_at(target, &["LEFT"]) {
        return update_left_join(&tokens, i, set_at, left, cx);
    }
    no_partition(target)?;
    // Each would be read as an alias, or not at all.
    if split_commas(target).len() > 1
        || find_top(target, 0, &["STRAIGHT_JOIN", "NATURAL"]).is_some()
        || outer_join_at(target, &["RIGHT"]).is_some()
    {
        return Err(MyError::unsupported("this form of multi-table UPDATE"));
    }

    // `UPDATE a JOIN b ON c SET …`: the engine's `UPDATE a SET … FROM b
    // WHERE c`.
    let join_at = find_top(target, 0, &["JOIN", "INNER", "CROSS"]);
    let mut out = vec![Token::word("UPDATE")];
    let (table, mut from_clause, mut join_condition) = if let Some(jat) = join_at {
        let main = target[..jat].to_vec();
        let (table, _) =
            table_name_at(&main, 0).ok_or_else(|| MyError::syntax("UPDATE needs a table"))?;
        let mut k = jat;
        if target[k].is_word("INNER") || target[k].is_word("CROSS") {
            k += 1;
        }
        if !target.get(k).is_some_and(|t| t.is_word("JOIN")) {
            return Err(MyError::unsupported("this form of multi-table UPDATE"));
        }
        let on_at = find_top(target, k, &["ON"])
            .ok_or_else(|| MyError::unsupported("a multi-table UPDATE without ON"))?;
        if find_top(target, k + 1, &["JOIN"]).is_some_and(|x| x < on_at)
            || find_top(target, on_at, &["JOIN"]).is_some()
        {
            return Err(MyError::unsupported("UPDATE across more than two tables"));
        }
        // `UPDATE a JOIN b ON c SET b.x = …` writes b: the same join from
        // its side. The name alone was kept, and a's column was written.
        let other = &target[k + 1..on_at];
        if let Some(other_label) = label_of(other).filter(|l| label_of(&main).as_ref() != Some(l)) {
            let (others, all) = assigned_to(&tokens[set_at + 1..assign_end], &other_label);
            if others > 0 && others < all {
                return Err(MyError::unsupported("an UPDATE that assigns columns of two tables"));
            }
            if others > 0 {
                let mut turned = tokens[..i].to_vec();
                turned.extend(other.iter().cloned());
                turned.push(Token::word("JOIN"));
                turned.extend(main);
                turned.extend(target[on_at..].iter().cloned());
                turned.extend(tokens[set_at..].iter().cloned());
                return rewrite_update(turned, cx);
            }
        }
        refuse_cte(&main, "UPDATE", cx)?;
        out.extend(rewrite_expr(main, cx)?);
        (
            table,
            Some(rewrite_expr(target[k + 1..on_at].to_vec(), cx)?),
            Some(rewrite_expr(target[on_at + 1..].to_vec(), cx)?),
        )
    } else {
        let (table, _) =
            table_name_at(target, 0).ok_or_else(|| MyError::syntax("UPDATE needs a table"))?;
        refuse_cte(target, "UPDATE", cx)?;
        out.extend(rewrite_expr(target.to_vec(), cx)?);
        (table, None, None)
    };
    out.push(Token::word("SET"));
    // Of joined tables this one is written, and no other.
    let written = join_at.and_then(|jat| label_of(&target[..jat]));
    let mut assigned = Vec::new();
    for (n, part) in split_commas(&tokens[set_at + 1..assign_end])
        .into_iter()
        .enumerate()
    {
        let eq = part
            .iter()
            .position(|t| t.is_op("="))
            .ok_or_else(|| MyError::syntax("SET needs col = value"))?;
        let name = part[..eq]
            .last()
            .and_then(|t| t.ident())
            .ok_or_else(|| MyError::syntax("a column name was expected"))?;
        let of = (eq >= 3 && part[eq - 2].is_op(".")).then(|| part[eq - 3].ident()).flatten();
        if let (Some(of), Some(label)) = (of, &written)
            && of.to_lowercase() != *label
        {
            return Err(MyError::unsupported("a multi-table UPDATE that assigns a column of another table than it writes"));
        }
        if n > 0 {
            out.push(Token::op(","));
        }
        out.push(Token::raw(ident_sql(name)));
        out.push(Token::op("="));
        let value = rewrite_expr(part[eq + 1..].to_vec(), cx)?;
        assigned.push((name.to_lowercase(), render(&value)?));
        out.extend(value);
    }
    // ON UPDATE CURRENT_TIMESTAMP columns: qualified by the target's alias
    // when other tables are in the statement.
    let qualifier = if from_clause.is_some() { written.unwrap_or_else(|| table.clone()) } else { String::new() };
    let extra = on_update_assignments(cx, &table, &qualifier, &assigned);
    if !extra.is_empty() {
        out.push(Token::raw(extra));
    }
    if let Some(from) = from_clause.take() {
        out.push(Token::word("FROM"));
        out.extend(from);
    }
    let mut conditions: Vec<Vec<Token>> = Vec::new();
    if let Some(c) = join_condition.take() {
        conditions.push(c);
    }
    if let Some(t) = tail_at {
        if join_at.is_some() {
            return Err(MyError::unsupported(
                "ORDER BY or LIMIT on a multi-table UPDATE",
            ));
        }
        conditions.push(limited_by_key(
            &tokens,
            target,
            &table,
            where_at.map(|w| w + 1),
            t,
            cx,
        )?);
    } else if let Some(w) = where_at {
        conditions.push(rewrite_expr(tokens[w + 1..].to_vec(), cx)?);
    }
    if !conditions.is_empty() {
        out.push(Token::word("WHERE"));
        for (n, c) in conditions.into_iter().enumerate() {
            if n > 0 {
                out.push(Token::word("AND"));
            }
            out.extend(wrap(c));
        }
    }
    Ok(Forward {
        statements: vec![render(&out)?],
        kind: Kind::Write,
        found_rows: None,
        params: 0,
        deferred: Vec::new(),
        system: Vec::new(),
    })
}

/// Where the UPDATE or DELETE behind a statement's `WITH` starts; `None`
/// when there is no `WITH`, or a SELECT is behind it.
pub(crate) fn write_behind_with(tokens: &[Token]) -> Option<usize> {
    if !kw(tokens, 0, "WITH") {
        return None;
    }
    find_top(tokens, 1, &["SELECT", "UPDATE", "DELETE"]).filter(|&at| !tokens[at].is_word("SELECT"))
}

/// `WITH … UPDATE | DELETE …`, translated as the statement alone is, with
/// its CTEs in front. As a query its joins, LIMIT and ON UPDATE columns went
/// to the engine as written, and it was answered with no count.
fn rewrite_with_write(tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, MyError> {
    let at = write_behind_with(&tokens).ok_or_else(|| MyError::syntax("a WITH needs a statement"))?;
    let main = tokens[at..].to_vec();
    // Their names, for the relation the statement is found to write.
    let open = |k: usize| tokens.get(k).is_some_and(|t| t.is_op("("));
    let mut depth = 0usize;
    for k in 1..at {
        if tokens[k].is_op("(") {
            depth += 1;
        } else if tokens[k].is_op(")") {
            depth = depth.saturating_sub(1);
        }
        let starts = tokens[k - 1].is_op(",") || tokens[k - 1].is_word("WITH") || tokens[k - 1].is_word("RECURSIVE");
        let Some(name) = tokens[k].ident().filter(|_| depth == 0 && starts) else { continue };
        let defined = match open(k + 1).then(|| matching_paren(&tokens, k + 1)).flatten() {
            Some(close) => kw(&tokens, close + 1, "AS") && open(close + 2),
            None => kw(&tokens, k + 1, "AS") && open(k + 2),
        };
        if defined {
            cx.ctes.push(name.to_lowercase());
        }
    }
    let update = main[0].is_word("UPDATE");
    let before = render(&rewrite_expr(tokens[..at].to_vec(), cx)?)?;
    let mut forward = if update { rewrite_update(main, cx)? } else { rewrite_delete(main, cx)? };
    // Each would read the CTEs again, over what the one before it wrote.
    let [statement] = &mut forward.statements[..] else {
        return Err(MyError::unsupported("a WITH before an UPDATE or DELETE that runs as several statements"));
    };
    *statement = format!("{before} {statement}");
    Ok(forward)
}

/// `UPDATE a LEFT [OUTER] JOIN b ON c SET … [WHERE w]` as two updates: the
/// inner join's (`UPDATE a SET … FROM b WHERE c AND w`) and the rows without
/// a match (`UPDATE a SET …[b.x := NULL] WHERE NOT EXISTS (SELECT 1 FROM b
/// WHERE c) AND w[b.x := NULL]`). An assignment that changes what `c` reads
/// would move a row between the two, and is refused.
///
/// One that sets b's columns alone is the first of the two: a row without a
/// match has no row of b to write.
fn update_left_join(tokens: &[Token], i: usize, set_at: usize, left: usize, cx: &mut Cx) -> Result<Forward, MyError> {
    let target = &tokens[i..set_at];
    no_partition(target)?;
    let mut k = left + 1;
    if target.get(k).is_some_and(|t| t.is_word("OUTER")) {
        k += 1;
    }
    if !target.get(k).is_some_and(|t| t.is_word("JOIN")) {
        return Err(MyError::unsupported("this form of multi-table UPDATE"));
    }
    let on_at = find_top(target, k, &["ON"]).ok_or_else(|| MyError::unsupported("a multi-table UPDATE without ON"))?;
    if find_top(target, k + 1, &["JOIN"]).is_some() {
        return Err(MyError::unsupported("UPDATE across more than two tables"));
    }
    let main = &target[..left];
    let joined = &target[k + 1..on_at];
    let condition = &target[on_at + 1..];
    let label = label_of(joined).ok_or_else(|| MyError::syntax("JOIN needs a table"))?;
    let where_at = find_top(tokens, set_at, &["WHERE"]);
    if find_top(tokens, set_at, &["ORDER", "LIMIT"]).is_some() {
        return Err(MyError::unsupported("ORDER BY or LIMIT on a multi-table UPDATE"));
    }
    let assignments = &tokens[set_at + 1..where_at.unwrap_or(tokens.len())];
    let (others, all) = match label_of(main) {
        Some(own) if own.eq_ignore_ascii_case(&label) => (0, 0),
        _ => assigned_to(assignments, &label),
    };
    if others > 0 && others < all {
        return Err(MyError::unsupported("an UPDATE that assigns columns of two tables"));
    }
    // The rows with a match: the same statement as an inner join.
    let mut inner: Vec<Token> = tokens[..i + left].to_vec();
    inner.push(Token::word("JOIN"));
    inner.extend(tokens[i + k + 1..].iter().cloned());
    if others > 0 {
        return rewrite_update(inner, cx);
    }
    for part in split_commas(assignments) {
        let assigned = part.iter().position(|t| t.is_op("=")).and_then(|eq| part[..eq].last()).and_then(|t| t.ident());
        if assigned.is_some_and(|name| condition.iter().any(|t| t.ident().is_some_and(|w| w.eq_ignore_ascii_case(name)))) {
            return Err(MyError::unsupported("a LEFT JOIN UPDATE that assigns a column its ON condition reads"));
        }
    }
    let matched = rewrite_update(inner, cx)?;
    // The rows without one.
    let mut alone: Vec<Token> = tokens[..i].to_vec();
    alone.extend(main.iter().cloned());
    alone.push(Token::word("SET"));
    alone.extend(without_its_row(assignments, &label)?);
    alone.push(Token::word("WHERE"));
    alone.push(Token::word("NOT"));
    alone.push(Token::word("EXISTS"));
    alone.push(Token::op("("));
    alone.push(Token::word("SELECT"));
    alone.push(Token::new(Tok::Num("1".into())));
    alone.push(Token::word("FROM"));
    alone.extend(joined.iter().cloned());
    alone.push(Token::word("WHERE"));
    alone.extend(condition.iter().cloned());
    alone.push(Token::op(")"));
    if let Some(w) = where_at {
        alone.push(Token::word("AND"));
        alone.push(Token::op("("));
        alone.extend(without_its_row(&tokens[w + 1..], &label)?);
        alone.push(Token::op(")"));
    }
    let unmatched = rewrite_update(alone, cx)?;
    let mut forward = matched;
    forward.statements.extend(unmatched.statements);
    Ok(forward)
}

/// `part` with every column of the joined relation called `label` as NULL. A
/// subquery that reads a relation of that name reads its own.
fn without_its_row(part: &[Token], label: &str) -> Result<Vec<Token>, MyError> {
    crate::core::stack_limit::must();
    let mut out = Vec::with_capacity(part.len());
    let mut j = 0;
    while j < part.len() {
        if part[j].is_op("(")
            && (kw(part, j + 1, "SELECT") || kw(part, j + 1, "WITH"))
            && let Some(close) = matching_paren(part, j)
        {
            out.push(part[j].clone());
            // Each SELECT of a UNION has a FROM of its own.
            let query = &part[j + 1..close];
            let mut start = 0;
            while start < query.len() {
                let end = find_top(query, start + 1, &["UNION", "EXCEPT", "INTERSECT"]).unwrap_or(query.len());
                let select = &query[start..end];
                let relations = find_top(select, 0, &["FROM"]).map(|f| from_relations(select, f)).unwrap_or_default();
                if relations.iter().any(|(l, _)| l == label) {
                    out.extend(select.iter().cloned());
                } else if relations.iter().any(|(l, _)| l.is_empty()) && names_columns_of(select, label) {
                    return Err(MyError::unsupported("a LEFT JOIN UPDATE with a subquery over a join in parentheses"));
                } else {
                    out.extend(without_its_row(select, label)?);
                }
                start = end;
            }
            out.push(part[close].clone());
            j = close + 1;
            continue;
        }
        if names_column_of(part, j, label) {
            let mut null = Token::word("NULL");
            null.space = part[j].space;
            out.push(null);
            j += 3;
            continue;
        }
        out.push(part[j].clone());
        j += 1;
    }
    Ok(out)
}

/// Whether `label.c` stands at `j`.
fn names_column_of(tokens: &[Token], j: usize, label: &str) -> bool {
    tokens.get(j).and_then(|t| t.ident()).is_some_and(|w| w.to_lowercase() == label)
        && tokens.get(j + 1).is_some_and(|d| d.is_op("."))
        && tokens.get(j + 2).is_some_and(|c| c.ident().is_some())
}

fn names_columns_of(tokens: &[Token], label: &str) -> bool {
    (0..tokens.len()).any(|j| names_column_of(tokens, j, label))
}

/// The label a multi-table DELETE names a target by (`a`, `db.a`, `a.*`).
fn target_label(target: &[Token]) -> String {
    let name = match target {
        [name @ .., dot, star] if dot.is_op(".") && star.is_op("*") => name,
        name => name,
    };
    name.last().and_then(|t| t.ident()).map(str::to_lowercase).unwrap_or_default()
}

/// Which of a DELETE's `relations` ([`from_relations`]) `target` names: the
/// one called so. Of `c x JOIN c`, `c` is the second, and of `c x JOIN b`
/// none, as in MySQL.
fn target_of(relations: &[(String, Option<String>)], target: &[Token]) -> Result<usize, MyError> {
    let name = target_label(target);
    if name.is_empty() {
        return Err(MyError::syntax("DELETE needs a table"));
    }
    let at: Vec<usize> = (0..relations.len()).filter(|&k| relations[k].0 == name).collect();
    match at[..] {
        [k] => Ok(k),
        [] if relations.iter().any(|(label, _)| label.is_empty()) => {
            Err(MyError::unsupported("a multi-table DELETE over a join in parentheses"))
        }
        [] => Err(MyError::new(1109, "42S02", format!("Unknown table '{name}' in MULTI DELETE"))),
        _ => Err(MyError::unsupported("a multi-table DELETE whose target is the name of two of its tables")),
    }
}

/// `DELETE a FROM t a LEFT JOIN u b ON … WHERE …`: the rows of `own` (what
/// the FROM clause at `from_at` calls it, and its table) whose key is among
/// those the join answers, in one statement.
fn delete_by_key(tokens: &[Token], own: &(String, Option<String>), from_at: usize, cx: &mut Cx) -> Result<Forward, MyError> {
    let (label, table) = own;
    let Some(table) = table.as_ref().filter(|t| !cx.ctes.contains(t)) else {
        return Err(MyError::new(1288, "HY000", format!("The target table {label} of the DELETE is not updatable")));
    };
    let view = cx.env.database().schema_view(&stored_key(table));
    let keys = view
        .and_then(|view| key_columns(view.schema(), |_| false))
        .ok_or_else(|| MyError::unsupported("a multi-table DELETE of a table without a key"))?;
    let mut select = vec![Token::word("SELECT")];
    select.extend(key_items(label, &keys));
    select.extend(tokens[from_at..].iter().cloned());
    let mut found = false;
    let rows = render(&rewrite_select(b"", select, cx, false, &mut found)?)?;
    Ok(Forward {
        statements: vec![format!("DELETE FROM {} WHERE {} IN ({rows})", ident_sql(table), key_operand(&keys))],
        kind: Kind::Write,
        found_rows: None,
        params: 0,
        deferred: Vec::new(),
        system: Vec::new(),
    })
}

/// Numbers the key tables of [`delete_several`], unique in the process.
static MULTI_DELETE_KEYS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// `DELETE a, b FROM t a, t b WHERE …` (WordPress's sweep of expired
/// transients, a row and its `_timeout_` row): MySQL picks every target row
/// from the join before it deletes any, so deleting the targets one after
/// another would read a join the first DELETE had already changed. The
/// targets' primary keys are kept in a temporary table, then each target
/// loses the rows its keys name. The session runs the statements as one
/// transaction (`Session::forward`).
fn delete_several(tokens: &[Token], targets: &[Vec<Token>], from_at: usize, cx: &mut Cx) -> Result<Forward, MyError> {
    if find_top(tokens, from_at, &["ORDER", "LIMIT"]).is_some() {
        return Err(MyError::syntax("Incorrect usage of DELETE and ORDER BY or LIMIT"));
    }
    // A bound statement runs as one engine statement; these are several.
    if tokens.iter().any(|t| matches!(t.tok, Tok::Param(_))) {
        return Err(MyError::unsupported("a prepared DELETE from more than one table"));
    }
    let relations = from_relations(tokens, from_at);
    let database = cx.env.database().clone();
    let mut picked: Vec<(String, String, String)> = Vec::new();
    for target in targets {
        let label = target_label(target);
        let Some((label, Some(table))) = relations.iter().find(|(l, _)| *l == label).cloned() else {
            return Err(MyError::new(1109, "42S02", format!("Unknown table '{label}' in MULTI DELETE")));
        };
        let Some(key) = primary_key(&database, &table) else {
            return Err(MyError::unsupported("a multi-table DELETE of a table without a primary key"));
        };
        picked.push((table, label, key));
    }
    let keys = format!("rdb_multi_delete_{}", MULTI_DELETE_KEYS.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    let mut select = vec![Token::word("SELECT")];
    for (k, (_, label, key)) in picked.iter().enumerate() {
        if k > 0 {
            select.push(Token::op(","));
        }
        select.push(Token::new(Tok::Quoted(label.clone())));
        select.push(Token::op("."));
        select.push(Token::new(Tok::Quoted(key.clone())));
        select.push(Token::word("AS"));
        select.push(Token::word(&format!("k{k}")));
    }
    select.push(Token::word("FROM"));
    select.extend(tokens[from_at + 1..].iter().cloned());
    let mut found = false;
    let select = rewrite_select(b"", select, cx, false, &mut found)?;
    let mut statements = vec![format!("CREATE TEMP TABLE {} AS {}", ident_sql(&keys), render(&select)?)];
    for (k, (table, _, key)) in picked.iter().enumerate() {
        statements.push(format!(
            "DELETE FROM {} WHERE {} IN (SELECT k{k} FROM {})",
            ident_sql(table),
            ident_sql(key),
            ident_sql(&keys)
        ));
    }
    statements.push(format!("DROP TABLE {}", ident_sql(&keys)));
    Ok(Forward {
        statements,
        kind: Kind::Write,
        found_rows: None,
        params: 0,
        deferred: Vec::new(),
        system: Vec::new(),
    })
}

fn rewrite_delete(tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, MyError> {
    let mut i = 1usize;
    while tokens
        .get(i)
        .is_some_and(|t| t.is_word("LOW_PRIORITY") || t.is_word("QUICK") || t.is_word("IGNORE"))
    {
        i += 1;
    }
    // `DELETE FROM a USING t a JOIN u …` is `DELETE a FROM t a JOIN u …`. As
    // written it is the engine's own form, which joins the target once more.
    if kw(&tokens, i, "FROM")
        && let Some(using) = find_top(&tokens, i + 1, &["USING", "WHERE", "JOIN", "ORDER", "LIMIT"]).filter(|&u| tokens[u].is_word("USING"))
    {
        let mut turned = tokens[..i].to_vec();
        turned.extend(tokens[i + 1..using].iter().cloned());
        turned.push(Token::word("FROM"));
        turned.extend(tokens[using + 1..].iter().cloned());
        return rewrite_delete(turned, cx);
    }
    let mut out = vec![Token::word("DELETE")];
    if !kw(&tokens, i, "FROM") {
        // `DELETE t1 FROM t1 JOIN t2 ON c WHERE w` →
        // `DELETE FROM t1 USING t2 WHERE c AND w`.
        let from_at =
            find_top(&tokens, i, &["FROM"]).ok_or_else(|| MyError::syntax("DELETE needs FROM"))?;
        let targets = split_commas(&tokens[i..from_at]);
        let where_at = find_top(&tokens, from_at, &["WHERE"]);
        let sources = &tokens[from_at + 1..where_at.unwrap_or(tokens.len())];
        no_partition(sources)?;
        if targets.len() > 1 {
            return delete_several(&tokens, &targets, from_at, cx);
        }
        let relations = from_relations(&tokens, from_at);
        let own = target_of(&relations, &tokens[i..from_at])?;
        // `DELETE a FROM t a WHERE …` (and `DELETE t FROM t WHERE …`): one
        // table under the multi-table syntax, Hibernate 6's form for every
        // bulk delete on MySQL (Keycloak's user update and delete). The plain
        // DELETE of that table.
        if relations.len() == 1 && find_top(sources, 0, &["JOIN", "INNER"]).is_none() && split_commas(sources).len() == 1 {
            let mut plain = vec![tokens[0].clone(), Token::word("FROM")];
            plain.extend(sources.iter().cloned());
            if let Some(w) = where_at {
                plain.extend(tokens[w..].iter().cloned());
            }
            return rewrite_delete(plain, cx);
        }
        if find_top(&tokens, from_at, &["ORDER", "LIMIT"]).is_some() {
            return Err(MyError::syntax("Incorrect usage of DELETE and ORDER BY or LIMIT"));
        }
        // An outer or a NATURAL join, a USING: no condition of the DELETE
        // says what they join. Nor is a table after the first one the
        // engine's target. The rows by the keys the join answers. A list
        // with commas goes so too, unless its table has no key.
        let inner = own == 0
            && relations.iter().all(|(label, _)| !label.is_empty())
            && outer_join_at(sources, &["LEFT", "RIGHT"]).is_none()
            && find_top(sources, 0, &["NATURAL", "USING", "STRAIGHT_JOIN", "LATERAL"]).is_none();
        let listed = split_commas(sources);
        let keyed = || {
            let table = relations[own].1.as_ref()?;
            key_columns(cx.env.database().schema_view(&stored_key(table))?.schema(), |_| false)
        };
        if !inner || listed.len() > 1 && keyed().is_some() {
            return delete_by_key(&tokens, &relations[own], from_at, cx);
        }
        // Each inner or CROSS join after the first table: its relation and its
        // ON (a JOIN without ON is a cross join, its condition in the WHERE:
        // Hibernate 6's form, `delete cc from a cc join b uc join c u where
        // …`, Keycloak's realm delete). `DELETE FROM first USING the others
        // WHERE every ON AND the WHERE`.
        let mut joined: Vec<Vec<Token>> = Vec::new();
        let mut conditions: Vec<Vec<Token>> = Vec::new();
        for item in &listed {
            const JOINS: &[&str] = &["JOIN", "INNER", "CROSS"];
            let mut next = find_top(item, 0, JOINS);
            joined.push(item[..next.unwrap_or(item.len())].to_vec());
            while let Some(at) = next {
                let k = at + usize::from(!item[at].is_word("JOIN"));
                if !item.get(k).is_some_and(|t| t.is_word("JOIN")) {
                    return Err(MyError::unsupported("this form of multi-table DELETE"));
                }
                next = find_top(item, k + 1, JOINS);
                let end = next.unwrap_or(item.len());
                let on_at = find_top(&item[..end], k + 1, &["ON"]);
                joined.push(item[k + 1..on_at.unwrap_or(end)].to_vec());
                if let Some(on) = on_at {
                    conditions.push(item[on + 1..end].to_vec());
                }
            }
        }
        let main = joined.remove(0);
        refuse_cte(&main, "DELETE", cx)?;
        out.push(Token::word("FROM"));
        out.extend(rewrite_expr(main, cx)?);
        out.push(Token::word("USING"));
        for (n, relation) in joined.into_iter().enumerate() {
            if n > 0 {
                out.push(Token::op(","));
            }
            out.extend(rewrite_expr(relation, cx)?);
        }
        let mut terms = Vec::new();
        for condition in conditions {
            terms.push(wrap(rewrite_expr(condition, cx)?));
        }
        if let Some(w) = where_at {
            terms.push(wrap(rewrite_expr(tokens[w + 1..].to_vec(), cx)?));
        }
        out.push(Token::word("WHERE"));
        if terms.is_empty() {
            out.push(Token::raw("TRUE"));
        }
        for (n, term) in terms.into_iter().enumerate() {
            if n > 0 {
                out.push(Token::word("AND"));
            }
            out.extend(term);
        }
        return Ok(Forward {
            statements: vec![render(&out)?],
            kind: Kind::Write,
            found_rows: None,
            params: 0,
            deferred: Vec::new(),
            system: Vec::new(),
        });
    }
    let (table, after) =
        table_name_at(&tokens, i + 1).ok_or_else(|| MyError::syntax("DELETE needs a table"))?;
    let where_at = find_top(&tokens, after, &["WHERE"]);
    let tail_at = find_top(&tokens, after, &["ORDER", "LIMIT"]);
    let head_end = where_at.or(tail_at).unwrap_or(tokens.len());
    no_partition(&tokens[i + 1..head_end])?;
    refuse_cte(&tokens[i + 1..head_end], "DELETE", cx)?;
    out.extend(rewrite_expr(tokens[i..head_end].to_vec(), cx)?);
    if let Some(t) = tail_at {
        out.push(Token::word("WHERE"));
        out.extend(limited_by_key(
            &tokens,
            &tokens[i + 1..head_end],
            &table,
            where_at.map(|w| w + 1),
            t,
            cx,
        )?);
    } else if let Some(w) = where_at {
        out.extend(rewrite_expr(tokens[w..].to_vec(), cx)?);
    }
    Ok(Forward {
        statements: vec![render(&out)?],
        kind: Kind::Write,
        found_rows: None,
        params: 0,
        deferred: Vec::new(),
        system: Vec::new(),
    })
}

// ---------------------------------------------------------------------------
// DDL
// ---------------------------------------------------------------------------

pub(crate) use crate::sqlcompat::{index_name, plain_index_name};

/// A column list for an index, prefix lengths (`name(10)`) and ASC/DESC
/// stripped of what the engine does not take.
fn index_columns(tokens: &[Token]) -> Result<Vec<String>, MyError> {
    let mut out = Vec::new();
    for part in split_commas(tokens) {
        let name = part
            .first()
            .and_then(|t| t.ident())
            .ok_or_else(|| MyError::unsupported("an index on an expression"))?;
        let mut column = ident_sql(name);
        if part.last().is_some_and(|t| t.is_word("DESC")) {
            column.push_str(" DESC");
        }
        out.push(column);
    }
    Ok(out)
}

/// The engine collation a MySQL collation means, `None` for the bytes:
/// `…_bin`, `…_cs` and `binary` compare by them; `…_as_ci` ignores case;
/// every other `…_ci` (`utf8mb4_0900_ai_ci`, `utf8mb4_general_ci`,
/// `utf8mb4_unicode_ci`) ignores case and accents.
pub(crate) fn engine_collation(name: &str) -> Option<&'static str> {
    let n = name.to_ascii_lowercase();
    if n.ends_with("_as_ci") {
        Some(crate::core::rql::collation::CI_NAME)
    } else if n.ends_with("_ci") {
        Some(crate::core::rql::collation::CIA_NAME)
    } else {
        None
    }
}

/// One column definition: name, then type, then attributes. Returns the
/// engine's definition and any CHECK an ENUM adds.
fn column_definition(def: &[Token], cx: &mut Cx) -> Result<(String, Vec<String>), MyError> {
    let name = def
        .first()
        .and_then(|t| t.ident())
        .ok_or_else(|| MyError::syntax("a column name was expected"))?;
    let column = ident_sql(name);
    // A spelling other than the engine's is recorded (`NAMES_TABLE`).
    if name.bytes().any(|b| b.is_ascii_uppercase()) {
        if let Some(table) = cx.table.clone() {
            cx.meta.push(MetaOp::Name(table, engine_column(name), Some(name.to_string())));
        }
    }
    // The type runs to the first attribute keyword.
    const ATTRS: &[&str] = &[
        "NOT",
        "NULL",
        "DEFAULT",
        "AUTO_INCREMENT",
        "PRIMARY",
        "UNIQUE",
        "KEY",
        "COMMENT",
        "CHARACTER",
        "CHARSET",
        "COLLATE",
        "ON",
        "REFERENCES",
        "CHECK",
        "CONSTRAINT",
        "GENERATED",
        "AS",
        "VISIBLE",
        "INVISIBLE",
        "COLUMN_FORMAT",
        "STORAGE",
        "SRID",
    ];
    let mut k = 1usize;
    let mut type_end = def.len();
    while k < def.len() {
        if def[k].is_op("(") {
            k = matching_paren(def, k).ok_or_else(|| MyError::syntax("unbalanced type"))? + 1;
            continue;
        }
        if ATTRS.iter().any(|a| def[k].is_word(a)) {
            type_end = k;
            break;
        }
        k += 1;
    }
    let type_tokens = &def[1..type_end];
    let type_name = type_tokens
        .first()
        .and_then(|t| t.upper())
        .unwrap_or_default();
    let checks = super::declared::type_checks(type_tokens, name);
    let mut pg_type = map_type(type_tokens, false)?;
    if type_name == "ENUM" {
        if let Some(close) = matching_paren(type_tokens, 1) {
            let longest = split_commas(&type_tokens[2..close])
                .iter()
                .filter_map(|v| str_of(v))
                .map(|s| s.chars().count())
                .max()
                .unwrap_or(1);
            pg_type = format!("varchar({})", longest.max(1));
        }
    }
    let mut attrs: Vec<String> = Vec::new();
    let mut auto_increment = false;
    let mut k = type_end;
    while k < def.len() {
        let t = &def[k];
        let upper = t.upper().unwrap_or_default();
        match upper.as_str() {
            "NOT" if kw(def, k + 1, "NULL") => {
                attrs.push("NOT NULL".into());
                k += 2;
            }
            "NULL" => {
                attrs.push("NULL".into());
                k += 1;
            }
            "DEFAULT" => {
                // The default runs to the next attribute.
                let mut e = k + 1;
                if def.get(e).is_some_and(|t| t.is_op("(")) {
                    e = matching_paren(def, e)
                        .ok_or_else(|| MyError::syntax("unbalanced DEFAULT"))?
                        + 1;
                } else {
                    e += 1;
                    if def.get(e).is_some_and(|t| t.is_op("(")) {
                        e = matching_paren(def, e)
                            .ok_or_else(|| MyError::syntax("unbalanced DEFAULT"))?
                            + 1;
                    }
                }
                let value = &def[k + 1..e];
                let rendered = match value {
                    [v, open, ..]
                        if (v.is_word("CURRENT_TIMESTAMP")
                            || v.is_word("NOW")
                            || v.is_word("LOCALTIMESTAMP"))
                            && open.is_op("(") =>
                    {
                        "CURRENT_TIMESTAMP".to_string()
                    }
                    [v] if v.is_word("CURRENT_TIMESTAMP")
                        || v.is_word("LOCALTIMESTAMP")
                        || v.is_word("NOW") =>
                    {
                        "CURRENT_TIMESTAMP".to_string()
                    }
                    _ => {
                        let previous = std::mem::replace(&mut cx.ddl, true);
                        let r = render(&rewrite_expr(value.to_vec(), cx)?);
                        cx.ddl = previous;
                        r?
                    }
                };
                attrs.push(format!("DEFAULT {rendered}"));
                k = e;
            }
            "AUTO_INCREMENT" => {
                auto_increment = true;
                k += 1;
            }
            "PRIMARY" => {
                attrs.push("PRIMARY KEY".into());
                k += if kw(def, k + 1, "KEY") { 2 } else { 1 };
            }
            "UNIQUE" => {
                attrs.push("UNIQUE".into());
                k += if kw(def, k + 1, "KEY") { 2 } else { 1 };
            }
            "KEY" => {
                attrs.push("PRIMARY KEY".into());
                k += 1;
            }
            "COMMENT" => {
                if let (Some(text), Some(table)) = (def.get(k + 1..k + 2).and_then(str_of), &cx.table) {
                    cx.comments.push(super::declared::comment_statement(&format!("COLUMN {}.{column}", ident_sql(table)), &text));
                }
                k += 2;
            }
            "COLUMN_FORMAT" | "STORAGE" | "SRID" => k += 2,
            "CHARACTER" => k += 3,
            "COLLATE" => {
                // A case-insensitive collation is the engine's own (the
                // column gets its key companion); a binary or case-sensitive
                // one is the bytes, which is what a column compares by.
                if cx.collations
                    && let Some(engine) = def.get(k + 1).and_then(|t| t.ident()).and_then(engine_collation)
                {
                    attrs.push(format!("COLLATE {engine}"));
                }
                k += 2;
            }
            "CHARSET" => k += 2,
            "VISIBLE" | "INVISIBLE" => k += 1,
            "ON" if kw(def, k + 1, "UPDATE") => {
                // ON UPDATE CURRENT_TIMESTAMP[(n)]: recorded, and set by
                // UPDATE when the row changes.
                let now = def.get(k + 2).and_then(|t| t.upper()).unwrap_or_default();
                if !matches!(
                    now.as_str(),
                    "CURRENT_TIMESTAMP" | "NOW" | "LOCALTIMESTAMP" | "LOCALTIME"
                ) {
                    return Err(MyError::unsupported(format!("ON UPDATE {now}")));
                }
                k += 3;
                if def.get(k).is_some_and(|t| t.is_op("(")) {
                    k = matching_paren(def, k)
                        .ok_or_else(|| MyError::syntax("unbalanced ON UPDATE"))?
                        + 1;
                }
                let table = cx
                    .table
                    .clone()
                    .ok_or_else(|| MyError::unsupported("ON UPDATE CURRENT_TIMESTAMP here"))?;
                cx.meta.push(MetaOp::Set(table, name.to_lowercase()));
            }
            "REFERENCES" | "CHECK" | "CONSTRAINT" => {
                // `CONSTRAINT u UNIQUE DEFERRABLE`: refused as without the
                // name. After REFERENCES it is a foreign key's, until the
                // next key or check.
                let mut from = k;
                loop {
                    let foreign = find_top(def, from, &["REFERENCES"]).unwrap_or(def.len());
                    no_deferral(&def[from..foreign])?;
                    match find_top(def, foreign, &["PRIMARY", "UNIQUE", "CHECK"]) {
                        Some(next) => from = next,
                        None => break,
                    }
                }
                let previous = std::mem::replace(&mut cx.ddl, true);
                let r = render(&rewrite_expr(def[k..].to_vec(), cx)?);
                cx.ddl = previous;
                attrs.push(r?);
                k = def.len();
            }
            "GENERATED" | "AS" => {
                return Err(MyError::unsupported("generated columns in MySQL's syntax"));
            }
            _ => {
                return Err(MyError::syntax(format!(
                    "unexpected '{}' in the definition of column {name}",
                    render(std::slice::from_ref(t))?
                )));
            }
        }
    }
    if auto_increment {
        pg_type = match pg_type.as_str() {
            "smallint" => "smallserial".into(),
            "integer" => "serial".into(),
            "bigint" | "bigserial" => "bigserial".into(),
            other => {
                return Err(MyError::unsupported(format!(
                    "AUTO_INCREMENT on a {other} column"
                )));
            }
        };
        attrs.retain(|a| !a.starts_with("DEFAULT"));
    }
    // A temporary table's record would outlive it.
    if let Some(table) = cx.table.clone().filter(|t| !t.starts_with(crate::sqlcompat::TEMP_PREFIX)) {
        super::declared::record(cx, &table, &engine_column(name), type_tokens, &pg_type);
    }
    let mut out = format!("{column} {pg_type}");
    for a in attrs {
        out.push(' ');
        out.push_str(&a);
    }
    Ok((out, checks))
}

/// Table options after the column list: dropped, they describe storage the
/// engine chooses for itself.
fn check_table_options(tokens: &[Token]) -> Result<(), MyError> {
    if find_top(tokens, 0, &["PARTITION"]).is_some() {
        return Err(MyError::unsupported(
            "MySQL's PARTITION BY (use the PostgreSQL form)",
        ));
    }
    if tokens.iter().any(|t| t.is_word("SELECT")) {
        return Err(MyError::unsupported("CREATE TABLE … SELECT"));
    }
    Ok(())
}

/// Refuses `[NOT] DEFERRABLE` and `INITIALLY …` among `tokens`, what stands
/// after a key's columns: MySQL has no such clause (1064), and a key made
/// without it is checked at once, not when the client asked.
fn no_deferral(tokens: &[Token]) -> Result<(), MyError> {
    match find_top(tokens, 0, &["DEFERRABLE", "INITIALLY"]) {
        Some(at) => Err(MyError::syntax(format!(
            "unexpected '{}': a key is checked by each statement, never deferred",
            render(&tokens[at..=at])?
        ))),
        None => Ok(()),
    }
}

fn rewrite_create_table(tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, MyError> {
    cx.ddl = true;
    cx.collations = true;
    let mut i = 1usize;
    let temporary = kw(&tokens, i, "TEMPORARY");
    if temporary {
        i += 1;
    }
    i += 1; // TABLE
    let mut if_not_exists = false;
    if kw(&tokens, i, "IF") && kw(&tokens, i + 1, "NOT") && kw(&tokens, i + 2, "EXISTS") {
        if_not_exists = true;
        i += 3;
    }
    let (table, after) =
        table_name_at(&tokens, i).ok_or_else(|| MyError::syntax("CREATE TABLE needs a name"))?;
    cx.table = Some(table.clone());
    // IF NOT EXISTS over a table that is there makes nothing, so records
    // nothing.
    let records = !(if_not_exists && cx.env.database().has_table(&table));
    if kw(&tokens, after, "LIKE") {
        return Err(MyError::unsupported("CREATE TABLE … LIKE"));
    }
    // `CREATE TABLE t [AS] SELECT …`: the table the query makes, its query
    // translated as a SELECT is. It was 1064 "needs a column list".
    let query_at = if kw(&tokens, after, "AS") { after + 1 } else { after };
    if kw(&tokens, query_at, "SELECT") || (kw(&tokens, query_at, "WITH")) {
        let query: Vec<Token> = tokens[query_at..].to_vec();
        let select = select_forward(b"", query, cx)?;
        let Some(body) = select.statements.into_iter().next() else {
            return Err(MyError::syntax("CREATE TABLE … SELECT needs a query"));
        };
        let head = format!(
            "CREATE {}TABLE {}{} AS ",
            if temporary { "TEMPORARY " } else { "" },
            if if_not_exists { "IF NOT EXISTS " } else { "" },
            ident_sql(&table)
        );
        return Ok(Forward {
            statements: vec![format!("{head}{body}")],
            kind: Kind::Ddl,
            found_rows: None,
            params: 0,
            deferred: Vec::new(),
            system: Vec::new(),
        });
    }
    if !tokens.get(after).is_some_and(|t| t.is_op("(")) {
        return Err(MyError::syntax("CREATE TABLE needs a column list"));
    }
    let close =
        matching_paren(&tokens, after).ok_or_else(|| MyError::syntax("unbalanced column list"))?;
    check_table_options(&tokens[close + 1..])?;

    let mut defs: Vec<String> = Vec::new();
    let mut after_statements: Vec<String> = Vec::new();
    let mut deferred: Vec<String> = Vec::new();
    for part in split_commas(&tokens[after + 1..close]) {
        let Some(first) = part.first() else { continue };
        let upper = first.upper().unwrap_or_default();
        let mut p = 0usize;
        let mut constraint_name: Option<String> = None;
        if upper == "CONSTRAINT" {
            if let Some(n) = part.get(1).and_then(|t| t.ident()) {
                if !["PRIMARY", "UNIQUE", "FOREIGN", "CHECK"]
                    .iter()
                    .any(|k| n.eq_ignore_ascii_case(k))
                    || matches!(part[1].tok, Tok::Quoted(_))
                {
                    constraint_name = Some(n.to_lowercase());
                    p = 2;
                } else {
                    p = 1;
                }
            }
        }
        let head = part.get(p).and_then(|t| t.upper()).unwrap_or_default();
        let is_column = p == 0
            && !matches!(
                head.as_str(),
                "PRIMARY"
                    | "UNIQUE"
                    | "KEY"
                    | "INDEX"
                    | "FOREIGN"
                    | "FULLTEXT"
                    | "SPATIAL"
                    | "CHECK"
            )
            || (p == 0 && matches!(first.tok, Tok::Quoted(_)));
        if is_column {
            let (def, checks) = column_definition(&part, cx)?;
            defs.push(def);
            defs.extend(checks);
            continue;
        }
        let paren = part
            .iter()
            .position(|t| t.is_op("("))
            .ok_or_else(|| MyError::syntax("a key needs a column list"))?;
        let pclose =
            matching_paren(&part, paren).ok_or_else(|| MyError::syntax("unbalanced key"))?;
        // A foreign key's is the engine's to read, with its REFERENCES.
        if matches!(head.as_str(), "PRIMARY" | "UNIQUE" | "KEY" | "INDEX") {
            no_deferral(&part[pclose + 1..])?;
        }
        match head.as_str() {
            "PRIMARY" => {
                defs.push(format!(
                    "PRIMARY KEY ({})",
                    index_columns(&part[paren + 1..pclose])?.join(", ")
                ));
            }
            "UNIQUE" => {
                // UNIQUE [KEY|INDEX] [name] (cols)
                let mut q = p + 1;
                if kw(&part, q, "KEY") || kw(&part, q, "INDEX") {
                    q += 1;
                }
                let name = if q < paren {
                    part[q].ident().map(|s| s.to_lowercase())
                } else {
                    None
                }
                .or(constraint_name);
                let cols = index_columns(&part[paren + 1..pclose])?;
                match name {
                    Some(n) => defs.push(format!(
                        "CONSTRAINT {} UNIQUE ({})",
                        ident_sql(&index_name(&table, &n)),
                        cols.join(", ")
                    )),
                    None => defs.push(format!("UNIQUE ({})", cols.join(", "))),
                }
            }
            "KEY" | "INDEX" => {
                let name = if p + 1 < paren {
                    part[p + 1].ident().map(|s| s.to_lowercase())
                } else {
                    None
                };
                let cols = index_columns(&part[paren + 1..pclose])?;
                let name = name.unwrap_or_else(|| {
                    cols[0]
                        .trim_matches('"')
                        .split(' ')
                        .next()
                        .unwrap_or("idx")
                        .to_string()
                });
                after_statements.push(format!(
                    "CREATE INDEX {}{} ON {} ({})",
                    if if_not_exists { "IF NOT EXISTS " } else { "" },
                    ident_sql(&index_name(&table, &name)),
                    ident_sql(&table),
                    cols.join(", ")
                ));
            }
            "FULLTEXT" => {
                // FULLTEXT [INDEX|KEY] [name] (cols) [WITH PARSER …]
                let mut q = p + 1;
                if kw(&part, q, "KEY") || kw(&part, q, "INDEX") {
                    q += 1;
                }
                let cols = super::fulltext::key_columns(&part[paren + 1..pclose])?;
                super::fulltext::check_key_options(&part[pclose + 1..])?;
                let name = if q < paren { part[q].ident().map(|s| s.to_lowercase()) } else { None }
                    .unwrap_or_else(|| cols[0].to_lowercase());
                after_statements.push(super::fulltext::index_statement(
                    &index_name(&table, &name),
                    &table,
                    &cols,
                    if_not_exists,
                ));
            }
            "SPATIAL" => {
                return Err(MyError::unsupported(format!("{head} indexes")));
            }
            "FOREIGN" => {
                // FOREIGN KEY [index name] (cols) REFERENCES …
                let cols = index_columns(&part[paren + 1..pclose])?;
                let rest = render(&rewrite_expr(part[pclose + 1..].to_vec(), cx)?)?;
                let named = constraint_name
                    .map(|n| format!("CONSTRAINT {} ", ident_sql(&n)))
                    .unwrap_or_default();
                if cx.env.system_variable("foreign_key_checks") == Some(Value::Int(0)) {
                    deferred.push(format!(
                        "ALTER TABLE {} ADD {named}FOREIGN KEY ({}) {rest}",
                        ident_sql(&table),
                        cols.join(", ")
                    ));
                } else {
                    defs.push(format!("{named}FOREIGN KEY ({}) {rest}", cols.join(", ")));
                }
            }
            "CHECK" => {
                let named = constraint_name
                    .map(|n| format!("CONSTRAINT {} ", ident_sql(&n)))
                    .unwrap_or_default();
                defs.push(format!(
                    "{named}{}",
                    render(&rewrite_expr(part[p..].to_vec(), cx)?)?
                ));
            }
            _ => {
                return Err(MyError::syntax(format!(
                    "unexpected '{head}' in CREATE TABLE"
                )));
            }
        }
    }
    let mut statements = vec![format!(
        "CREATE {}TABLE {}{} ({})",
        if temporary { "TEMPORARY " } else { "" },
        if if_not_exists { "IF NOT EXISTS " } else { "" },
        ident_sql(&table),
        defs.join(", ")
    )];
    statements.extend(after_statements);
    let options = &tokens[close + 1..];
    if let Some(text) = super::declared::comment_option(options) {
        cx.comments.push(super::declared::comment_statement(&format!("TABLE {}", ident_sql(&table)), &text));
    }
    if let Some(next) = super::declared::counter_option(options).filter(|n| *n > 1) {
        cx.counters.push(super::declared::counter_statement(&table, next));
    }
    if !records {
        cx.meta.clear();
        cx.comments.clear();
        cx.counters.clear();
    }
    if !table.starts_with(crate::sqlcompat::TEMP_PREFIX) {
        statements.append(&mut cx.comments);
    }
    Ok(Forward {
        statements,
        kind: Kind::Ddl,
        found_rows: None,
        params: 0,
        deferred,
        system: Vec::new(),
    })
}

fn rewrite_alter_table(tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, MyError> {
    cx.ddl = true;
    let mut i = 1usize;
    if kw(&tokens, i, "IGNORE") || kw(&tokens, i, "ONLINE") {
        i += 1;
    }
    i += 1; // TABLE
    let (table, after) =
        table_name_at(&tokens, i).ok_or_else(|| MyError::syntax("ALTER TABLE needs a name"))?;
    cx.table = Some(table.clone());
    let t = ident_sql(&table);
    let database = cx.env.database().clone();
    let mut statements = Vec::new();
    for spec in split_commas(&tokens[after..]) {
        let Some(first) = spec.first() else { continue };
        let head = first.upper().unwrap_or_default();
        match head.as_str() {
            "ADD" => {
                let mut k = 1usize;
                let mut constraint_name: Option<String> = None;
                if kw(&spec, k, "CONSTRAINT") {
                    if let Some(n) = spec.get(k + 1).and_then(|t| t.ident()) {
                        if !["PRIMARY", "UNIQUE", "FOREIGN", "CHECK"]
                            .iter()
                            .any(|w| n.eq_ignore_ascii_case(w))
                        {
                            constraint_name = Some(n.to_lowercase());
                            k += 2;
                        } else {
                            k += 1;
                        }
                    }
                }
                let what = spec.get(k).and_then(|t| t.upper()).unwrap_or_default();
                match what.as_str() {
                    "INDEX" | "KEY" | "UNIQUE" | "PRIMARY" | "FULLTEXT" | "SPATIAL" | "FOREIGN"
                    | "CHECK" => {
                        let paren = spec
                            .iter()
                            .position(|t| t.is_op("("))
                            .ok_or_else(|| MyError::syntax("a key needs a column list"))?;
                        let pclose = matching_paren(&spec, paren)
                            .ok_or_else(|| MyError::syntax("unbalanced key"))?;
                        if matches!(what.as_str(), "PRIMARY" | "UNIQUE" | "KEY" | "INDEX") {
                            no_deferral(&spec[pclose + 1..])?;
                        }
                        match what.as_str() {
                            "FULLTEXT" => {
                                let mut q = k + 1;
                                if kw(&spec, q, "KEY") || kw(&spec, q, "INDEX") {
                                    q += 1;
                                }
                                let cols = super::fulltext::key_columns(&spec[paren + 1..pclose])?;
                                super::fulltext::check_key_options(&spec[pclose + 1..])?;
                                let name = if q < paren { spec[q].ident().map(|s| s.to_lowercase()) } else { None }
                                    .unwrap_or_else(|| cols[0].to_lowercase());
                                statements.push(super::fulltext::index_statement(
                                    &index_name(&table, &name),
                                    &table,
                                    &cols,
                                    false,
                                ));
                            }
                            "INDEX" | "KEY" => {
                                let name = if k + 1 < paren {
                                    spec[k + 1].ident().map(|s| s.to_lowercase())
                                } else {
                                    None
                                };
                                let cols = index_columns(&spec[paren + 1..pclose])?;
                                let name = name.unwrap_or_else(|| {
                                    cols[0]
                                        .trim_matches('"')
                                        .split(' ')
                                        .next()
                                        .unwrap_or("idx")
                                        .to_string()
                                });
                                statements.push(format!(
                                    "CREATE INDEX {} ON {t} ({})",
                                    ident_sql(&index_name(&table, &name)),
                                    cols.join(", ")
                                ));
                            }
                            "UNIQUE" => {
                                let mut q = k + 1;
                                if kw(&spec, q, "KEY") || kw(&spec, q, "INDEX") {
                                    q += 1;
                                }
                                let name = if q < paren {
                                    spec[q].ident().map(|s| s.to_lowercase())
                                } else {
                                    None
                                }
                                .or(constraint_name);
                                let cols = index_columns(&spec[paren + 1..pclose])?;
                                let name =
                                    name.unwrap_or_else(|| cols[0].trim_matches('"').to_string());
                                statements.push(format!(
                                    "ALTER TABLE {t} ADD CONSTRAINT {} UNIQUE ({})",
                                    ident_sql(&index_name(&table, &name)),
                                    cols.join(", ")
                                ));
                            }
                            "PRIMARY" => {
                                statements.push(format!(
                                    "ALTER TABLE {t} ADD PRIMARY KEY ({})",
                                    index_columns(&spec[paren + 1..pclose])?.join(", ")
                                ));
                            }
                            "FOREIGN" => {
                                let cols = index_columns(&spec[paren + 1..pclose])?;
                                let rest = render(&rewrite_expr(spec[pclose + 1..].to_vec(), cx)?)?;
                                let named = constraint_name
                                    .map(|n| format!("CONSTRAINT {} ", ident_sql(&n)))
                                    .unwrap_or_default();
                                statements.push(format!(
                                    "ALTER TABLE {t} ADD {named}FOREIGN KEY ({}) {rest}",
                                    cols.join(", ")
                                ));
                            }
                            "CHECK" => {
                                let named = constraint_name
                                    .map(|n| format!("CONSTRAINT {} ", ident_sql(&n)))
                                    .unwrap_or_default();
                                statements.push(format!(
                                    "ALTER TABLE {t} ADD {named}{}",
                                    render(&rewrite_expr(spec[k..].to_vec(), cx)?)?
                                ));
                            }
                            other => return Err(MyError::unsupported(format!("{other} indexes"))),
                        }
                    }
                    _ => {
                        // ADD [COLUMN] def [FIRST | AFTER x], or ADD (def, …)
                        let mut k = 1usize;
                        if kw(&spec, k, "COLUMN") {
                            k += 1;
                        }
                        let mut defs: Vec<Vec<Token>> = Vec::new();
                        if spec.get(k).is_some_and(|t| t.is_op("(")) {
                            let close = matching_paren(&spec, k)
                                .ok_or_else(|| MyError::syntax("unbalanced column list"))?;
                            defs.extend(split_commas(&spec[k + 1..close]));
                        } else {
                            let mut def = spec[k..].to_vec();
                            strip_position(&mut def);
                            defs.push(def);
                        }
                        for def in defs {
                            let (column, checks) = column_definition(&def, cx)?;
                            statements.push(format!("ALTER TABLE {t} ADD COLUMN {column}"));
                            for c in checks {
                                statements.push(format!("ALTER TABLE {t} ADD {c}"));
                            }
                        }
                    }
                }
            }
            "DROP" => {
                let what = spec.get(1).and_then(|t| t.upper()).unwrap_or_default();
                match what.as_str() {
                    "INDEX" | "KEY" => {
                        let name = spec
                            .get(2)
                            .and_then(|t| t.ident())
                            .ok_or_else(|| MyError::syntax("DROP INDEX needs a name"))?
                            .to_lowercase();
                        statements.push(drop_index_statement(&database, &table, &name));
                    }
                    "FOREIGN" | "CONSTRAINT" | "CHECK" => {
                        let at = if what == "FOREIGN" { 3 } else { 2 };
                        let name = spec
                            .get(at)
                            .and_then(|t| t.ident())
                            .ok_or_else(|| MyError::syntax("a constraint name was expected"))?;
                        statements.push(format!(
                            "ALTER TABLE {t} DROP CONSTRAINT {}",
                            ident_sql(name)
                        ));
                    }
                    // The key by its constraint's name (Liquibase's
                    // dropPrimaryKey, re-keying a table: Keycloak 1.3.0).
                    "PRIMARY" => {
                        let name = database
                            .schema_view(&stored_key(&table))
                            .and_then(|v| crate::core::rql::executor::primary_key_name(v.schema(), &table))
                            .ok_or_else(|| MyError::new(1091, "42000", "Can't DROP 'PRIMARY'; check that column/key exists"))?;
                        statements.push(format!("ALTER TABLE {t} DROP CONSTRAINT {}", ident_sql(&name)));
                    }
                    _ => {
                        let at = if what == "COLUMN" { 2 } else { 1 };
                        let name = spec
                            .get(at)
                            .and_then(|t| t.ident())
                            .ok_or_else(|| MyError::syntax("a column name was expected"))?;
                        statements.push(format!("ALTER TABLE {t} DROP COLUMN {}", ident_sql(name)));
                        cx.meta
                            .push(MetaOp::Unset(table.clone(), name.to_lowercase()));
                    }
                }
            }
            "MODIFY" | "CHANGE" => {
                let mut k = 1usize;
                if kw(&spec, k, "COLUMN") {
                    k += 1;
                }
                let old = spec
                    .get(k)
                    .and_then(|t| t.ident())
                    .ok_or_else(|| MyError::syntax("a column name was expected"))?
                    .to_lowercase();
                if head == "CHANGE" {
                    k += 1;
                }
                let mut def = spec[k..].to_vec();
                strip_position(&mut def);
                let new = def
                    .first()
                    .and_then(|t| t.ident())
                    .unwrap_or(&old)
                    .to_lowercase();
                if new != old {
                    statements.push(format!(
                        "ALTER TABLE {t} RENAME COLUMN {} TO {}",
                        ident_sql(&old),
                        ident_sql(&new)
                    ));
                }
                // MODIFY/CHANGE replace the definition: ON UPDATE goes
                // unless the new one says it again, and so does a declared
                // spelling (the definition records its own).
                cx.meta.push(MetaOp::Unset(table.clone(), old.clone()));
                // The old type's own checks go with it.
                let own: Vec<String> = super::declared::type_checks_of(&old).collect();
                if let Some(view) = database.schema_view(&stored_key(&table)) {
                    // An ENUM's check had the engine's name before.
                    let unnamed = format!("{table}_{old}_check");
                    let retyped_enum = def.get(1).is_some_and(|t| t.is_word("ENUM"));
                    for check in view.schema().checks.iter().filter(|c| !c.is_deleted) {
                        let enum_check = retyped_enum
                            && check.name == unnamed
                            && check.expression.to_ascii_uppercase().contains(" IN (");
                        if own.contains(&check.name) || enum_check {
                            statements.push(format!("ALTER TABLE {t} DROP CONSTRAINT {}", ident_sql(&check.name)));
                        }
                    }
                }
                // No COMMENT in the new definition: the column has none.
                if !def.iter().any(|t| t.is_word("COMMENT")) && database.has_table(crate::core::rql::comments::COMMENT_TABLE) {
                    cx.comments.push(super::declared::comment_statement(&format!("COLUMN {t}.{}", ident_sql(&new)), ""));
                }
                let (column, checks) = column_definition(&def, cx)?;
                // `name type attrs…` → TYPE, then NULL-ness and default.
                let without_name = column.splitn(2, ' ').nth(1).unwrap_or("").to_string();
                let (pg_type, attrs) = split_type_attrs(&without_name);
                // `MODIFY id INT NOT NULL AUTO_INCREMENT`, as phpMyAdmin ends
                // a dump: the integer type, and an identity of its own.
                let counted = crate::core::rql::sequence::serial_type(&pg_type).is_some();
                let pg_type = match pg_type.as_str() {
                    "smallserial" => "smallint".to_string(),
                    "serial" => "integer".into(),
                    "bigserial" => "bigint".into(),
                    _ => pg_type,
                };
                // Outside a default's quotes.
                let says = |words: &str| attrs.split('\'').step_by(2).any(|part| part.contains(words));
                // The default there is, and whether it is an identity's.
                let had = database.schema_view(&stored_key(&table)).and_then(|v| {
                    let defaults = &v.schema().defaults;
                    crate::core::rql::column_default::expression_for(&old, defaults)
                        .filter(|e| !e.is_empty())
                        .map(|e| (e.to_string(), crate::core::rql::column_default::identity_of(&old, defaults).is_some()))
                });
                let numbered = had.as_ref().is_some_and(|(e, identity)| *identity || crate::core::rql::sequence::parse_nextval(e).is_some());
                // The new definition replaces the old one's default too.
                match had {
                    Some((_, true)) if !counted => {
                        statements.push(format!("ALTER TABLE {t} ALTER COLUMN {} DROP IDENTITY", ident_sql(&new)));
                    }
                    Some((_, false)) if !says("DEFAULT ") && !(counted && numbered) => {
                        statements.push(format!("ALTER TABLE {t} ALTER COLUMN {} DROP DEFAULT", ident_sql(&new)));
                    }
                    _ => {}
                }
                // MySQL converts the stored values implicitly; across text
                // and a non-text type the engine wants the cast written
                // (Keycloak 21.1.0: `MODIFY DECISION_STRATEGY TINYINT` over
                // a VARCHAR was "cannot be cast automatically").
                let old_type = database.schema_view(&stored_key(&table)).and_then(|v| {
                    v.schema().fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(&old)).map(|f| f.db_type.clone())
                });
                let text = |t: &crate::core::db_type::DbType| {
                    matches!(t, crate::core::db_type::DbType::STRING | crate::core::db_type::DbType::CHAR | crate::core::db_type::DbType::BPCHAR(_))
                };
                let new_text = {
                    let l = pg_type.to_ascii_lowercase();
                    l.starts_with("text") || l.starts_with("varchar") || l.starts_with("character") || l.starts_with("char") || l.starts_with("bpchar")
                };
                let crosses = old_type.as_ref().is_some_and(|t| text(t) != new_text && !matches!(t, crate::core::db_type::DbType::BYTEA));
                let using = if crosses { format!(" USING {}::{pg_type}", ident_sql(&new)) } else { String::new() };
                statements.push(format!(
                    "ALTER TABLE {t} ALTER COLUMN {} TYPE {pg_type}{using}",
                    ident_sql(&new)
                ));
                if says("NOT NULL") || counted {
                    statements.push(format!(
                        "ALTER TABLE {t} ALTER COLUMN {} SET NOT NULL",
                        ident_sql(&new)
                    ));
                } else {
                    statements.push(format!(
                        "ALTER TABLE {t} ALTER COLUMN {} DROP NOT NULL",
                        ident_sql(&new)
                    ));
                }
                if let Some(value) = default_value(&attrs) {
                    statements.push(format!(
                        "ALTER TABLE {t} ALTER COLUMN {} SET DEFAULT {}",
                        ident_sql(&new),
                        value.trim()
                    ));
                }
                for c in checks {
                    statements.push(format!("ALTER TABLE {t} ADD {c}"));
                }
                for key in ["PRIMARY KEY", "UNIQUE"] {
                    if says(key) {
                        statements.push(format!("ALTER TABLE {t} ADD {key} ({})", ident_sql(&new)));
                    }
                }
                if counted && !numbered {
                    // Not `SET DEFAULT nextval(…)`: that sequence is not
                    // there yet, and the statement was refused for it.
                    statements.push(format!(
                        "ALTER TABLE {t} ALTER COLUMN {} ADD GENERATED BY DEFAULT AS IDENTITY",
                        ident_sql(&new)
                    ));
                    // Past the largest id there is; an `AUTO_INCREMENT = n`
                    // beside it comes after.
                    cx.counters.insert(0, super::declared::counter_statement(&table, 1));
                }
            }
            "ALTER" => {
                let mut k = 1usize;
                if kw(&spec, k, "COLUMN") {
                    k += 1;
                }
                let name = spec
                    .get(k)
                    .and_then(|t| t.ident())
                    .ok_or_else(|| MyError::syntax("a column name was expected"))?;
                let rest = render(&rewrite_expr(spec[k + 1..].to_vec(), cx)?)?;
                statements.push(format!(
                    "ALTER TABLE {t} ALTER COLUMN {} {rest}",
                    ident_sql(name)
                ));
            }
            "RENAME" => {
                if kw(&spec, 1, "COLUMN") {
                    let a = spec
                        .get(2)
                        .and_then(|t| t.ident())
                        .ok_or_else(|| MyError::syntax("a column name was expected"))?;
                    let b = spec
                        .get(4)
                        .and_then(|t| t.ident())
                        .ok_or_else(|| MyError::syntax("a column name was expected"))?;
                    statements.push(format!(
                        "ALTER TABLE {t} RENAME COLUMN {} TO {}",
                        ident_sql(a),
                        ident_sql(b)
                    ));
                    // The type checks follow, as their names carry the
                    // column's.
                    if let Some(view) = database.schema_view(&stored_key(&table)) {
                        for (from, to) in super::declared::type_checks_of(a).zip(super::declared::type_checks_of(b)) {
                            if view.schema().checks.iter().any(|c| !c.is_deleted && c.name == from) {
                                statements.push(format!(
                                    "ALTER TABLE {t} RENAME CONSTRAINT {} TO {}",
                                    ident_sql(&from),
                                    ident_sql(&to)
                                ));
                            }
                        }
                    }
                    cx.meta.push(MetaOp::RenameColumn(
                        table.clone(),
                        a.to_lowercase(),
                        b.to_lowercase(),
                    ));
                    cx.meta.push(MetaOp::Name(table.clone(), engine_column(a), None));
                    if b.bytes().any(|c| c.is_ascii_uppercase()) {
                        cx.meta.push(MetaOp::Name(table.clone(), engine_column(b), Some(b.to_string())));
                    }
                } else if kw(&spec, 1, "INDEX") || kw(&spec, 1, "KEY") {
                    let name_at = |i: usize| spec.get(i).and_then(|t| t.ident()).map(str::to_string);
                    let (Some(a), Some(b), true) = (name_at(2), name_at(4), kw(&spec, 3, "TO")) else {
                        return Err(MyError::syntax("RENAME INDEX takes a name, TO and a name"));
                    };
                    let from = existing_index(&database, &table, &a.to_lowercase())
                        .ok_or_else(|| MyError::new(1176, "42000", format!("Key '{a}' doesn't exist in table '{table}'")))?;
                    let lower = b.to_lowercase();
                    statements.push(format!(
                        "ALTER TABLE {t} RENAME INDEX {} TO {}",
                        ident_sql(&from),
                        ident_sql(&index_name(&table, &lower))
                    ));
                    cx.meta.push(MetaOp::Name(table.clone(), index_name_key(&a), None));
                    if b != lower {
                        cx.meta.push(MetaOp::Name(table.clone(), index_name_key(&b), Some(b)));
                    }
                } else {
                    let mut k = 1;
                    if kw(&spec, k, "TO") || kw(&spec, k, "AS") {
                        k += 1;
                    }
                    let (new, _) = table_name_at(&spec, k)
                        .ok_or_else(|| MyError::syntax("a table name was expected"))?;
                    statements.push(format!("ALTER TABLE {t} RENAME TO {}", ident_sql(&new)));
                    cx.meta
                        .push(MetaOp::RenameTable(table.clone(), new.clone()));
                }
            }
            // Storage options: the engine chooses its own. DISABLE/ENABLE
            // KEYS (mysqldump) defers index maintenance in MySQL; indexes
            // here are always maintained.
            // They may stand in one list with the two that do count.
            "DISABLE" | "ENABLE" | "ENGINE" | "DEFAULT" | "CHARACTER" | "CHARSET" | "COLLATE"
            | "CONVERT" | "AUTO_INCREMENT" | "COMMENT" | "ROW_FORMAT" | "ALGORITHM" | "LOCK"
            | "FORCE" | "KEY_BLOCK_SIZE" | "STATS_PERSISTENT" => {
                if let Some(text) = super::declared::comment_option(&spec) {
                    cx.comments.push(super::declared::comment_statement(&format!("TABLE {t}"), &text));
                }
                if let Some(next) = super::declared::counter_option(&spec) {
                    cx.counters.push(super::declared::counter_statement(&table, next));
                }
            }
            other => return Err(MyError::unsupported(format!("ALTER TABLE … {other}"))),
        }
    }
    statements.append(&mut cx.comments);
    if statements.is_empty() {
        // Only storage options: nothing to change.
        statements.push(String::new());
    }
    Ok(Forward {
        statements,
        kind: Kind::Ddl,
        found_rows: None,
        params: 0,
        deferred: Vec::new(),
        system: Vec::new(),
    })
}

/// `FIRST` / `AFTER col` at the end of a column definition: column order is
/// the engine's, so the position is dropped.
fn strip_position(def: &mut Vec<Token>) {
    if def.last().is_some_and(|t| t.is_word("FIRST")) {
        def.pop();
    } else if def.len() >= 2 && def[def.len() - 2].is_word("AFTER") {
        def.truncate(def.len() - 2);
    }
}

/// The value after `DEFAULT` in a column's attributes: to the next attribute
/// outside its quotes.
fn default_value(attrs: &str) -> Option<&str> {
    let value = &attrs[attrs.find("DEFAULT ")? + "DEFAULT ".len()..];
    let mut quoted = false;
    let end = value.char_indices().find(|&(at, ch)| {
        quoted ^= ch == '\'';
        !quoted && [" NOT NULL", " NULL", " PRIMARY KEY", " UNIQUE", " CHECK", " REFERENCES", " CONSTRAINT"].iter().any(|a| value[at..].starts_with(a))
    });
    Some(value[..end.map_or(value.len(), |(at, _)| at)].trim())
}

fn split_type_attrs(text: &str) -> (String, String) {
    for marker in [
        " NOT NULL",
        " NULL",
        " DEFAULT ",
        " PRIMARY KEY",
        " UNIQUE",
        " CHECK",
        " REFERENCES",
    ] {
        if let Some(at) = text.find(marker) {
            let (ty, attrs) = text.split_at(at);
            let mut first = ty.to_string();
            let mut rest = attrs.to_string();
            // The earliest marker wins.
            for m in [
                " NOT NULL",
                " NULL",
                " DEFAULT ",
                " PRIMARY KEY",
                " UNIQUE",
                " CHECK",
                " REFERENCES",
            ] {
                if let Some(a) = text.find(m) {
                    if a < first.len() {
                        first = text[..a].to_string();
                        rest = text[a..].to_string();
                    }
                }
            }
            return (first.trim().to_string(), rest);
        }
    }
    (text.trim().to_string(), String::new())
}

/// The statement that drops index `name` of `table`: its prefixed name if it
/// was made here, a unique constraint if that is what it is. A unique key
/// PostgreSQL's `CREATE UNIQUE INDEX` made is an index, which `DROP
/// CONSTRAINT` does not know (`UniqueKey::from_index`).
fn drop_index_statement(database: &Database, table: &str, name: &str) -> String {
    let mangled = index_name(table, name);
    if let Some(view) = database.schema_view(&stored_key(table)) {
        let schema = view.schema();
        for key in schema.unique_keys.iter().filter(|k| !k.is_deleted) {
            if (key.name == mangled || key.name == name) && key.is_index() {
                return format!("DROP INDEX {}", ident_sql(&key.name));
            }
            if key.name == mangled || key.name == name {
                return format!(
                    "ALTER TABLE {} DROP CONSTRAINT {}",
                    ident_sql(table),
                    ident_sql(&key.name)
                );
            }
        }
        for index in schema.secondary_indexes.iter().filter(|x| !x.is_deleted) {
            if index.name == mangled {
                return format!("DROP INDEX {}", ident_sql(&mangled));
            }
        }
    }
    format!("DROP INDEX {}", ident_sql(name))
}

/// The engine's name of `table`'s index called `name` in MySQL.
fn existing_index(database: &Database, table: &str, name: &str) -> Option<String> {
    let mangled = index_name(table, name);
    let view = database.schema_view(&stored_key(table))?;
    let schema = view.schema();
    let keys = schema.unique_keys.iter().filter(|k| !k.is_deleted).map(|k| &k.name);
    let indexes = schema.secondary_indexes.iter().filter(|x| !x.is_deleted).map(|x| &x.name);
    let names: Vec<&String> = keys.chain(indexes).collect();
    names.iter().find(|n| ***n == mangled).or_else(|| names.iter().find(|n| **n == name)).map(|n| n.to_string())
}

/// The key an index's declared name is recorded under in [`NAMES_TABLE`],
/// beside its table's columns: no column can be named with the leading
/// control character.
pub(crate) fn index_name_key(index: &str) -> String {
    format!("\u{1}index {}", index.to_lowercase())
}

fn rewrite_create_index(tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, MyError> {
    // CREATE [UNIQUE|FULLTEXT|SPATIAL] INDEX name [USING x] ON t (cols) [USING x] [options]
    let mut i = 1usize;
    let unique = kw(&tokens, i, "UNIQUE");
    if unique {
        i += 1;
    }
    let fulltext = kw(&tokens, i, "FULLTEXT");
    if fulltext {
        i += 1;
    }
    if kw(&tokens, i, "SPATIAL") {
        return Err(MyError::unsupported("SPATIAL indexes"));
    }
    i += 1; // INDEX
    let mut if_not_exists = false;
    if kw(&tokens, i, "IF") && kw(&tokens, i + 1, "NOT") && kw(&tokens, i + 2, "EXISTS") {
        if_not_exists = true;
        i += 3;
    }
    let declared = tokens
        .get(i)
        .and_then(|t| t.ident())
        .ok_or_else(|| MyError::syntax("CREATE INDEX needs a name"))?
        .to_string();
    let name = declared.to_lowercase();
    let on =
        find_top(&tokens, i, &["ON"]).ok_or_else(|| MyError::syntax("CREATE INDEX needs ON"))?;
    let (table, after) = table_name_at(&tokens, on + 1)
        .ok_or_else(|| MyError::syntax("CREATE INDEX needs a table"))?;
    // The name as created (`IDX_permission_role_id_scope`), which Grafana
    // compares with STATISTICS.INDEX_NAME exactly.
    if declared != name {
        cx.meta.push(MetaOp::Name(table.clone(), index_name_key(&name), Some(declared.clone())));
    }
    let paren = (after..tokens.len())
        .find(|&k| tokens[k].is_op("("))
        .ok_or_else(|| MyError::syntax("CREATE INDEX needs columns"))?;
    let close =
        matching_paren(&tokens, paren).ok_or_else(|| MyError::syntax("unbalanced column list"))?;
    let _ = cx;
    if fulltext {
        let cols = super::fulltext::key_columns(&tokens[paren + 1..close])?;
        super::fulltext::check_key_options(&tokens[close + 1..])?;
        return Ok(Forward {
            statements: vec![super::fulltext::index_statement(
                &index_name(&table, &name),
                &table,
                &cols,
                if_not_exists,
            )],
            kind: Kind::Ddl,
            found_rows: None,
            params: 0,
            deferred: Vec::new(),
            system: Vec::new(),
        });
    }
    no_deferral(&tokens[close + 1..])?;
    let cols = index_columns(&tokens[paren + 1..close])?;
    let statement = if unique {
        format!(
            "ALTER TABLE {} ADD CONSTRAINT {} UNIQUE ({})",
            ident_sql(&table),
            ident_sql(&index_name(&table, &name)),
            cols.join(", ")
        )
    } else {
        format!(
            "CREATE INDEX {}{} ON {} ({})",
            if if_not_exists { "IF NOT EXISTS " } else { "" },
            ident_sql(&index_name(&table, &name)),
            ident_sql(&table),
            cols.join(", ")
        )
    };
    Ok(Forward {
        statements: vec![statement],
        kind: Kind::Ddl,
        found_rows: None,
        params: 0,
        deferred: Vec::new(),
        system: Vec::new(),
    })
}

fn rewrite_drop(tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, MyError> {
    let what = tokens.get(1).and_then(|t| t.upper()).unwrap_or_default();
    let database = cx.env.database().clone();
    let statements = match what.as_str() {
        "TABLE" | "TEMPORARY" => {
            let mut i = if what == "TEMPORARY" { 3 } else { 2 };
            let mut if_exists = false;
            if kw(&tokens, i, "IF") && kw(&tokens, i + 1, "EXISTS") {
                if_exists = true;
                i += 2;
            }
            let mut end = tokens.len();
            if tokens
                .last()
                .is_some_and(|t| t.is_word("CASCADE") || t.is_word("RESTRICT"))
            {
                end -= 1;
            }
            let mut names = Vec::new();
            for part in split_commas(&tokens[i..end]) {
                let (name, _) = table_name_at(&part, 0)
                    .ok_or_else(|| MyError::syntax("a table name was expected"))?;
                cx.meta.push(MetaOp::DropTable(name.clone()));
                names.push(ident_sql(&name));
            }
            names
                .into_iter()
                .map(|n| {
                    format!(
                        "DROP TABLE {}{n}",
                        if if_exists { "IF EXISTS " } else { "" }
                    )
                })
                .collect()
        }
        "INDEX" => {
            // DROP INDEX name ON t
            let name = tokens
                .get(2)
                .and_then(|t| t.ident())
                .ok_or_else(|| MyError::syntax("DROP INDEX needs a name"))?
                .to_lowercase();
            let on = find_top(&tokens, 3, &["ON"])
                .ok_or_else(|| MyError::syntax("DROP INDEX needs ON table"))?;
            let (table, _) = table_name_at(&tokens, on + 1)
                .ok_or_else(|| MyError::syntax("a table name was expected"))?;
            vec![drop_index_statement(&database, &table, &name)]
        }
        "DATABASE" | "SCHEMA" => {
            let mut i = 2;
            let mut if_exists = false;
            if kw(&tokens, i, "IF") && kw(&tokens, i + 1, "EXISTS") {
                if_exists = true;
                i += 2;
            }
            let name = tokens
                .get(i)
                .and_then(|t| t.ident())
                .ok_or_else(|| MyError::syntax("a database name was expected"))?;
            vec![format!(
                "DROP DATABASE {}{}",
                if if_exists { "IF EXISTS " } else { "" },
                ident_sql(name)
            )]
        }
        "VIEW" => vec![render(&rewrite_expr(tokens, cx)?)?],
        other => return Err(MyError::unsupported(format!("DROP {other}"))),
    };
    Ok(Forward {
        statements,
        kind: Kind::Ddl,
        found_rows: None,
        params: 0,
        deferred: Vec::new(),
        system: Vec::new(),
    })
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

/// Translates one statement (already split) for the engine. Session
/// statements (SET, SHOW, USE, transaction control) are not handled here.
/// MySQL's zero date (`0000-00-00`, `0000-00-00 00:00:00[.000000]`), which
/// it accepts where NO_ZERO_DATE is off (WordPress's mode: a draft's
/// `post_date_gmt`), as the value the engine keeps for it: the first moment
/// of year 1, below MySQL's own range (1000-01-01 on), so never a real
/// MySQL date. Results show it back as the zero date (`results`).
pub(crate) fn zero_date_stand_in(text: &[u8]) -> Option<&'static str> {
    match text {
        b"0000-00-00" => Some(ZERO_DATE_STAND_IN_DATE),
        b"0000-00-00 00:00:00" | b"0000-00-00 00:00:00.000000" | b"0000-00-00T00:00:00" => Some(ZERO_DATE_STAND_IN),
        _ => None,
    }
}

pub(crate) const ZERO_DATE_STAND_IN: &str = "0001-01-01 00:00:00";
pub(crate) const ZERO_DATE_STAND_IN_DATE: &str = "0001-01-01";

/// `SELECT … FROM … HAVING cond` with no GROUP BY and no aggregate: in MySQL a
/// filter on the rows the select list makes, which may name its aliases
/// (Connector/J's getTables: `… AS TABLE_TYPE … HAVING TABLE_TYPE IN
/// ('TABLE', …)`, where the alias hides a base column of the same name). As
/// `SELECT * FROM (the query, its ORDER BY and LIMIT kept) AS __having WHERE
/// cond`, so the condition reads the output. It was "HAVING term … tests no
/// aggregate, and the query has no GROUP BY" (Keycloak on MySQL).
fn having_as_filter(tokens: Vec<Token>) -> Vec<Token> {
    if !tokens.first().is_some_and(|t| t.is_word("SELECT")) {
        return tokens;
    }
    let top = |word: &str| {
        let mut depth = 0i32;
        tokens.iter().position(|t| {
            if t.is_op("(") {
                depth += 1;
            } else if t.is_op(")") {
                depth -= 1;
            }
            depth == 0 && t.is_word(word)
        })
    };
    let (Some(having), None, Some(from)) = (top("HAVING"), top("GROUP"), top("FROM")) else {
        return tokens;
    };
    if top("UNION").is_some() {
        return tokens;
    }
    const AGGREGATES: [&str; 9] = ["COUNT", "SUM", "MIN", "MAX", "AVG", "GROUP_CONCAT", "STDDEV", "VARIANCE", "BIT_OR"];
    if tokens[..from]
        .windows(2)
        .any(|w| w[1].is_op("(") && AGGREGATES.iter().any(|a| w[0].is_word(a)))
        || tokens[having..]
            .windows(2)
            .any(|w| w[1].is_op("(") && AGGREGATES.iter().any(|a| w[0].is_word(a)))
    {
        return tokens;
    }
    let mut depth = 0i32;
    let end = tokens[having + 1..]
        .iter()
        .position(|t| {
            if t.is_op("(") {
                depth += 1;
            } else if t.is_op(")") {
                depth -= 1;
            }
            depth == 0 && (t.is_word("ORDER") || t.is_word("LIMIT"))
        })
        .map_or(tokens.len(), |p| having + 1 + p);
    let mut inner: Vec<Token> = tokens[..having].to_vec();
    inner.extend(tokens[end..].iter().cloned());
    let mut out = vec![Token::word("SELECT"), Token::op("*"), Token::word("FROM"), Token::op("(")];
    out.extend(inner);
    out.push(Token::op(")"));
    out.push(Token::word("AS"));
    out.push(Token::word("__having"));
    out.push(Token::word("WHERE"));
    out.extend(tokens[having + 1..end].iter().cloned());
    out
}

/// The tables a statement names (`FROM`, `JOIN`, `UPDATE`), each under the
/// label its columns are qualified with.
pub(super) fn statement_relations(tokens: &[Token], env: &dyn Env) -> Vec<(String, String)> {
    // label -> table, from every FROM / JOIN / UPDATE item.
    //
    // A comma starts a relation only inside a FROM (or UPDATE) list, tracked
    // per parenthesis depth. Every name looked up that is not a table costs
    // a case-folding scan of the whole table map (`Database::folded_key`),
    // and the select list's commas (`SELECT id, name, qty FROM t`) made that
    // three scans a statement: +35% server instructions on a text-protocol
    // point SELECT.
    let mut relations: Vec<(String, String)> = Vec::new();
    let mut in_list: Vec<bool> = vec![false];
    for (i, t) in tokens.iter().enumerate() {
        if t.is_op("(") {
            in_list.push(false);
            continue;
        }
        if t.is_op(")") {
            if in_list.len() > 1 {
                in_list.pop();
            }
            continue;
        }
        let starts = t.is_word("FROM") || t.is_word("JOIN") || t.is_word("UPDATE");
        if starts {
            *in_list.last_mut().expect("never empty") = true;
        } else if ["SELECT", "WHERE", "ON", "USING", "SET", "GROUP", "ORDER", "HAVING", "LIMIT", "UNION", "FOR", "WINDOW", "INTO", "VALUES"]
            .iter()
            .any(|k| t.is_word(k))
        {
            *in_list.last_mut().expect("never empty") = false;
        }
        let comma = t.is_op(",") && *in_list.last().expect("never empty");
        if !(starts || comma) {
            continue;
        }
        let Some((table, after)) = table_name_at(tokens, i + 1) else { continue };
        if env.database().schema_view(&stored_key(&table)).is_none() {
            continue;
        }
        let mut a = after;
        if tokens.get(a).is_some_and(|t| t.is_word("AS")) {
            a += 1;
        }
        let label = tokens
            .get(a)
            .and_then(|t| t.ident())
            .filter(|w| !["WHERE", "ON", "JOIN", "LEFT", "RIGHT", "INNER", "CROSS", "SET", "GROUP", "ORDER", "LIMIT", "USING", "STRAIGHT_JOIN", "NATURAL", "HAVING", "UNION", "FOR"].iter().any(|k| w.eq_ignore_ascii_case(k)))
            .map(str::to_lowercase)
            .unwrap_or_else(|| table.clone());
        relations.push((label, table));
    }
    relations
}

/// A string column compared with a number, or with a numeric column, as
/// MySQL compares them: as numbers, the string read as its leading number
/// (`rdb_mysql_number`). Nextcloud's systemtag cleanup joins
/// `t1.objectid = t2.fileid` (varchar and bigint) and other statements
/// compare `objectid = 1`; both were "operator does not exist: character
/// varying = bigint". The columns are found by the relations the statement
/// names (`FROM`, `JOIN`, `UPDATE`), by qualifier or, unqualified, in the one
/// relation that has the name.
fn string_number_comparisons(tokens: Vec<Token>, env: &dyn Env) -> Vec<Token> {
    use crate::core::db_type::DbType;
    const COMPARE: [&str; 7] = ["=", "<>", "!=", "<", ">", "<=", ">="];
    // Arithmetic reads a string operand as its leading number too
    // (WooCommerce's `meta_value = meta_value + 2.0`, a longtext column),
    // and so do SUM and AVG (`SUM(postmeta.meta_value)`): both were refused
    // ("'+' needs numeric operands", "function sum(text) does not exist").
    // `*` counts only after a value (`SELECT *`, `COUNT(*)`, `t.*` are not
    // products), or every such statement would pay the relation lookups.
    let arithmetic_at = |k: usize| -> bool {
        let t = &tokens[k];
        if ["+", "-", "/", "%"].iter().any(|o| t.is_op(o)) {
            return true;
        }
        t.is_op("*")
            && k > 0
            && match &tokens[k - 1].tok {
                Tok::Num(_) | Tok::Quoted(_) => true,
                Tok::Op(o) => o == ")",
                Tok::Word(w) => !["SELECT", "DISTINCT", "ALL"].iter().any(|kw| w.eq_ignore_ascii_case(kw)),
                _ => false,
            }
    };
    let aggregate_at = |k: usize| -> bool {
        (tokens[k].is_word("SUM") || tokens[k].is_word("AVG")) && tokens.get(k + 1).is_some_and(|p| p.is_op("("))
    };
    if !tokens.iter().enumerate().any(|(k, t)| COMPARE.iter().any(|c| t.is_op(c)) || arithmetic_at(k) || aggregate_at(k)) {
        return tokens;
    }
    let relations = statement_relations(&tokens, env);
    if relations.is_empty() {
        return tokens;
    }
    let type_in = |table: &str, column: &str| -> Option<DbType> {
        let view = env.database().schema_view(&stored_key(table))?;
        let schema = view.schema();
        schema
            .fields
            .iter()
            .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))
            .map(|f| f.db_type.clone())
    };
    // The column a reference at `i` names, its type, and its token span.
    let column_at = |i: usize| -> Option<(DbType, usize, usize)> {
        let first = tokens.get(i)?.ident()?;
        if tokens.get(i + 1).is_some_and(|d| d.is_op(".")) {
            let column = tokens.get(i + 2)?.ident()?;
            let table = relations.iter().find(|(l, _)| l.eq_ignore_ascii_case(first)).map(|(_, t)| t)?;
            return Some((type_in(table, column)?, i, i + 3));
        }
        if i > 0 && tokens[i - 1].is_op(".") {
            return None;
        }
        let mut found = relations.iter().filter_map(|(_, t)| type_in(t, first));
        let ty = found.next()?;
        found.next().is_none().then_some((ty, i, i + 1))
    };
    let is_text = |t: &DbType| matches!(t, DbType::STRING | DbType::CHAR | DbType::BPCHAR(_));
    let is_number = |t: &DbType| {
        matches!(t, DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64 | DbType::F32 | DbType::F64 | DbType::DECIMAL)
    };
    // Spans of text columns to wrap.
    let mut wrap_spans: Vec<(usize, usize)> = Vec::new();
    for k in 0..tokens.len() {
        // `SUM(col)` / `AVG(col)` over a text column.
        if aggregate_at(k)
            && let Some((ty, s, e)) = column_at(k + 2)
            && is_text(&ty)
            && tokens.get(e).is_some_and(|c| c.is_op(")"))
        {
            wrap_spans.push((s, e));
            continue;
        }
        // A text column on either side of an arithmetic operator (not date
        // arithmetic: `col - INTERVAL 1 DAY` reads the text as a date).
        if k > 0 && arithmetic_at(k) && !tokens.get(k + 1).is_some_and(|n| n.is_word("INTERVAL")) {
            let left = (k.saturating_sub(3)..k).rev().find_map(|start| column_at(start).filter(|(_, _, end)| *end == k));
            if let Some((ty, s, e)) = left
                && is_text(&ty)
            {
                wrap_spans.push((s, e));
            }
            if let Some((ty, s, e)) = column_at(k + 1)
                && is_text(&ty)
                && !tokens.get(e).is_some_and(|n| n.is_op("(") || n.is_op("."))
            {
                wrap_spans.push((s, e));
            }
            continue;
        }
    }
    for (k, t) in tokens.iter().enumerate() {
        if !COMPARE.iter().any(|c| t.is_op(c)) || k == 0 {
            continue;
        }
        // The operand on the left: a column ending at k.
        let left = (k.saturating_sub(3)..k).rev().find_map(|start| column_at(start).filter(|(_, _, end)| *end == k));
        let right_number = tokens.get(k + 1).is_some_and(|n| matches!(n.tok, Tok::Num(_)))
            && !tokens.get(k + 2).is_some_and(|n| n.is_op(".") || n.is_op("("));
        let right = column_at(k + 1);
        let left_number = matches!(tokens[k - 1].tok, Tok::Num(_)) && !(k >= 2 && tokens[k - 2].is_op("."));
        match (&left, &right) {
            (Some((lt, ls, le)), _) if is_text(lt) && right_number => wrap_spans.push((*ls, *le)),
            (Some((lt, ls, le)), Some((rt, _, _))) if is_text(lt) && is_number(rt) => wrap_spans.push((*ls, *le)),
            (Some((lt, _, _)), Some((rt, rs, re))) if is_number(lt) && is_text(rt) => wrap_spans.push((*rs, *re)),
            (None, Some((rt, rs, re))) if is_text(rt) && left_number => wrap_spans.push((*rs, *re)),
            _ => {}
        }
    }
    if wrap_spans.is_empty() {
        return tokens;
    }
    let mut out = Vec::with_capacity(tokens.len() + wrap_spans.len() * 2);
    for (i, t) in tokens.into_iter().enumerate() {
        if wrap_spans.iter().any(|(s, _)| *s == i) {
            let mut open = Token::raw("rdb_mysql_number(");
            open.space = t.space;
            out.push(open);
            let mut t = t;
            t.space = false;
            out.push(t);
        } else {
            out.push(t);
        }
        if wrap_spans.iter().any(|(_, e)| *e == i + 1) {
            out.push(Token::raw(")"));
        }
    }
    out
}

/// `SELECT COUNT(*) FROM … ORDER BY …` with no GROUP BY: one row in MySQL,
/// whose ORDER BY sorts nothing and may name any column (WordPress's
/// `wp comment list --format=count`). The ORDER BY is dropped; it was "ORDER
/// BY term … is not in the SELECT list".
fn aggregate_order_dropped(tokens: Vec<Token>) -> Vec<Token> {
    if !tokens.first().is_some_and(|t| t.is_word("SELECT")) {
        return tokens;
    }
    let mut depth = 0i32;
    let mut at_top = Vec::with_capacity(tokens.len());
    for t in &tokens {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        }
        at_top.push(depth == 0 || (depth == 1 && t.is_op("(")));
    }
    let top = |word: &str| (0..tokens.len()).find(|&i| at_top[i] && tokens[i].is_word(word));
    let (Some(from), Some(order), None) = (top("FROM"), top("ORDER"), top("GROUP")) else {
        return tokens;
    };
    if top("UNION").is_some() || tokens.iter().any(|t| t.is_word("OVER")) || order < from {
        return tokens;
    }
    const AGGREGATES: [&str; 9] = ["COUNT", "SUM", "MIN", "MAX", "AVG", "GROUP_CONCAT", "STDDEV", "VARIANCE", "BIT_OR"];
    let aggregate = (1..from).any(|i| {
        at_top[i] && AGGREGATES.iter().any(|a| tokens[i].is_word(a)) && tokens.get(i + 1).is_some_and(|p| p.is_op("("))
    });
    if !aggregate {
        return tokens;
    }
    let end = (order + 1..tokens.len())
        .find(|&i| at_top[i] && (tokens[i].is_word("LIMIT") || tokens[i].is_word("FOR") || tokens[i].is_word("LOCK")))
        .unwrap_or(tokens.len());
    let mut out = tokens[..order].to_vec();
    out.extend(tokens[end..].iter().cloned());
    out
}

/// `db.table` and `db.table.column` naming the current database, as the
/// names without it: Liquibase qualifies every statement on MySQL, and
/// `UPDATE keycloak_my.t` / `DELETE FROM keycloak_my.t` were "Table not
/// found" (the engine knows its tables by name alone). Another database's
/// name is left as written.
fn current_database_unqualified(tokens: Vec<Token>, database: &str) -> Vec<Token> {
    if database.is_empty()
        || !tokens.windows(3).any(|w| {
            w[0].ident().is_some_and(|d| d.eq_ignore_ascii_case(database)) && w[1].is_op(".") && w[2].ident().is_some()
        })
    {
        return tokens;
    }
    let mut out = Vec::with_capacity(tokens.len());
    let mut i = 0;
    while i < tokens.len() {
        let qualifier = tokens[i].ident().is_some_and(|d| d.eq_ignore_ascii_case(database))
            && tokens.get(i + 1).is_some_and(|t| t.is_op("."))
            && tokens.get(i + 2).is_some_and(|t| t.ident().is_some())
            && !out.last().is_some_and(|p: &Token| p.is_op("."));
        if qualifier {
            // The table keeps the qualifier's spacing: `FROM db.t`.
            let mut table = tokens[i + 2].clone();
            table.space = tokens[i].space;
            out.push(table);
            i += 3;
            continue;
        }
        out.push(tokens[i].clone());
        i += 1;
    }
    out
}

/// A unary minus on a number, as one literal: `VALUES (8,-1)` was sent as
/// `(8, - 1)`, and the engine's VALUES reader took `- 1` as one value
/// ("invalid input syntax for type bigint: \"- 1\""; Grafana's first insert
/// on MySQL). A minus is unary after an operator, an opening parenthesis, a
/// comma, a keyword, or at the start.
fn signed_numbers(tokens: Vec<Token>) -> Vec<Token> {
    if !tokens.windows(2).any(|w| w[0].is_op("-") && matches!(w[1].tok, Tok::Num(_))) {
        return tokens;
    }
    let mut out: Vec<Token> = Vec::with_capacity(tokens.len());
    let mut i = 0;
    while i < tokens.len() {
        let t = &tokens[i];
        if t.is_op("-") {
            if let Some(Token { tok: Tok::Num(n), span: number_span, .. }) = tokens.get(i + 1) {
                let unary = match out.last().map(|p| &p.tok) {
                    None => true,
                    Some(Tok::Op(o)) => o != ")",
                    Some(Tok::Word(w)) => {
                        // A keyword, not a column: `SELECT -1`, `THEN -1`,
                        // `LIMIT`… but `a -1` is a subtraction.
                        matches!(
                            w.to_ascii_uppercase().as_str(),
                            "SELECT" | "VALUES" | "VALUE" | "WHERE" | "AND" | "OR" | "NOT" | "THEN" | "ELSE" | "WHEN"
                                | "CASE" | "SET" | "ON" | "HAVING" | "BY" | "IN" | "IS" | "RETURN" | "DEFAULT"
                                | "BETWEEN" | "LIKE" | "INTERVAL" | "ROW"
                        )
                    }
                    _ => false,
                };
                if unary && !n.starts_with('-') {
                    // Its source bytes run through the number, so a result
                    // column named as written reads `-1`.
                    out.push(Token { tok: Tok::Num(format!("-{n}")), span: (t.span.0, number_span.1), ..t.clone() });
                    i += 2;
                    continue;
                }
            }
        }
        out.push(t.clone());
        i += 1;
    }
    out
}

/// `INDEX_NAME = 'x'` (and the other name columns) over MySQL's
/// `information_schema`, as `lower(INDEX_NAME) = lower('x')`: those columns
/// are `utf8mb3_general_ci` there, and Liquibase's indexExists looks an
/// index created as `IDX_…` up as `idx_…` (Keycloak 26.8.0 then re-created
/// it: "relation … already exists").
fn names_compared_without_case(tokens: Vec<Token>) -> Vec<Token> {
    const NAMES: &[&str] = &[
        "index_name", "table_name", "column_name", "constraint_name", "referenced_table_name", "referenced_column_name",
    ];
    let is_name = |t: &Token| t.ident().is_some_and(|w| NAMES.iter().any(|n| w.eq_ignore_ascii_case(n)));
    let is_value = |t: &Token| matches!(t.tok, Tok::Str(_) | Tok::Param(_));
    let mut out: Vec<Token> = Vec::with_capacity(tokens.len() + 8);
    let mut i = 0usize;
    while i < tokens.len() {
        if is_name(&tokens[i]) && tokens.get(i + 1).is_some_and(|t| t.is_op("=")) && tokens.get(i + 2).is_some_and(is_value) {
            // A qualifier before it (`s.INDEX_NAME`) goes inside too.
            let mut column = vec![tokens[i].clone()];
            if out.len() >= 2 && out[out.len() - 1].is_op(".") && out[out.len() - 2].ident().is_some() {
                let dot = out.pop().expect("checked");
                let qualifier = out.pop().expect("checked");
                column = vec![qualifier, dot, tokens[i].clone()];
            }
            let mut open = Token::raw("lower(");
            open.space = column[0].space;
            out.push(open);
            for mut t in column {
                t.space = false;
                out.push(t);
            }
            out.push(Token::raw(")"));
            out.push(tokens[i + 1].clone());
            let mut value_open = Token::raw("lower(");
            value_open.space = true;
            out.push(value_open);
            let mut value = tokens[i + 2].clone();
            value.space = false;
            out.push(value);
            out.push(Token::raw(")"));
            i += 3;
            continue;
        }
        out.push(tokens[i].clone());
        i += 1;
    }
    out
}

/// MySQL's NULL order on each `ORDER BY` term that names none: NULLs first
/// ascending and last descending, where the engine (PostgreSQL's rule) puts
/// them last ascending. Every page of a nullable sort column held other rows
/// than MySQL's. A statement's, a subquery's and a window's `ORDER BY`;
/// one inside a function call (`GROUP_CONCAT(… ORDER BY …)`) is left.
fn mysql_null_order(tokens: Vec<Token>) -> Vec<Token> {
    if !tokens.iter().any(|t| t.is_word("ORDER")) {
        return tokens;
    }
    const ENDS: &[&str] = &["LIMIT", "OFFSET", "FOR", "LOCK", "UNION", "INTERSECT", "EXCEPT", "INTO", "SEPARATOR", "ROWS", "RANGE", "GROUPS", "FETCH"];
    let mut out: Vec<Token> = Vec::with_capacity(tokens.len() + 8);
    // For each open parenthesis: whether an ORDER BY in it is one this
    // rewrites (a subquery's or a window's).
    let mut opens: Vec<bool> = Vec::new();
    let mut i = 0usize;
    while i < tokens.len() {
        let t = &tokens[i];
        if t.is_op("(") {
            let prev_word = out.last().and_then(|p| p.upper());
            let next_select = tokens.get(i + 1).is_some_and(|n| n.is_word("SELECT"));
            let function = prev_word.as_deref().is_some_and(|w| w != "OVER" && w != "IN" && w != "FROM" && w != "JOIN" && w != "AS" && w != "EXISTS");
            // An ordered aggregate's ORDER BY sorts its NULLs as MySQL does too.
            let ordered_aggregate = prev_word.as_deref().is_some_and(|w| w == "GROUP_CONCAT" || w == "JSON_ARRAYAGG");
            opens.push(next_select || prev_word.as_deref() == Some("OVER") || ordered_aggregate || !function);
        } else if t.is_op(")") {
            opens.pop();
        }
        let applies = opens.last().copied().unwrap_or(true);
        if applies && t.is_word("ORDER") && tokens.get(i + 1).is_some_and(|n| n.is_word("BY")) {
            out.push(t.clone());
            out.push(tokens[i + 1].clone());
            i += 2;
            // The terms, to the clause's end at this depth.
            let mut depth = 0i32;
            let mut term: Vec<Token> = Vec::new();
            let flush = |term: &mut Vec<Token>, out: &mut Vec<Token>| {
                if term.is_empty() {
                    return;
                }
                let named = term.iter().any(|x| x.is_word("NULLS"));
                let descending = term.last().is_some_and(|x| x.is_word("DESC"));
                out.append(term);
                if !named {
                    let mut n = Token::word("NULLS");
                    n.space = true;
                    let mut w = Token::word(if descending { "LAST" } else { "FIRST" });
                    w.space = true;
                    out.push(n);
                    out.push(w);
                }
            };
            while i < tokens.len() {
                let x = &tokens[i];
                if depth == 0 && (x.is_op(")") || x.is_op(";") || ENDS.iter().any(|e| x.is_word(e))) {
                    break;
                }
                if x.is_op("(") {
                    depth += 1;
                } else if x.is_op(")") {
                    depth -= 1;
                }
                if depth == 0 && x.is_op(",") {
                    flush(&mut term, &mut out);
                    out.push(x.clone());
                } else {
                    term.push(x.clone());
                }
                i += 1;
            }
            flush(&mut term, &mut out);
            continue;
        }
        out.push(t.clone());
        i += 1;
    }
    out
}

/// MySQL's `information_schema` views the engine has none of, built here
/// from the database: `STATISTICS` (one row per index column, as SHOW INDEX
/// lists them: Grafana checks each index's existence by it, Prisma and
/// Doctrine read it), `SCHEMATA` (Liquibase reads the database's character
/// set) and `KEYWORDS` (Connector/J's getSQLKeywords). Each is a derived
/// table under the view's name, or the statement's alias. A view's schema
/// column is `table_catalog`, as `translate` renames `TABLE_SCHEMA`.
fn with_mysql_catalog_views(tokens: Vec<Token>, env: &dyn Env) -> Vec<Token> {
    let named = |t: &Token, view: &str| t.ident().is_some_and(|w| w.eq_ignore_ascii_case(view));
    // The key of a view the session built: `tables`, `mysql.user`.
    let built = |schema: &Token, view: &Token| -> Option<&super::conn::system_views::SystemView> {
        let view = view.ident()?.to_ascii_lowercase();
        if named(schema, "information_schema") {
            env.mysql_system_view(&view)
        } else if named(schema, "mysql") {
            env.mysql_system_view(&format!("mysql.{view}"))
        } else {
            None
        }
    };
    if !tokens.windows(3).any(|w| {
        w[1].is_op(".")
            && (built(&w[0], &w[2]).is_some()
                || named(&w[0], "information_schema")
            && ["statistics", "schemata", "keywords", "table_constraints", "key_column_usage", "referential_constraints", "columns",
                "collation_character_set_applicability"]
                .iter()
                .any(|v| named(&w[2], v)))
    }) {
        return tokens;
    }
    let tokens = names_compared_without_case(tokens);
    // `User` is a column of these, where the engine reads the session's user.
    let user_column = tokens.windows(3).any(|w| {
        w[1].is_op(".") && ((named(&w[0], "mysql") && w[2].ident().is_some()) || (named(&w[0], "information_schema") && named(&w[2], "processlist")))
    });
    let tokens: Vec<Token> = if user_column {
        let bare: Vec<bool> = (0..tokens.len())
            .map(|i| tokens[i].is_word("user") && !tokens.get(i + 1).is_some_and(|p| p.is_op("(")) && !(i > 0 && tokens[i - 1].is_op(".") && i > 1 && named(&tokens[i - 2], "mysql")))
            .collect();
        tokens
            .into_iter()
            .zip(bare)
            .map(|(t, column)| if column { Token { tok: Tok::Quoted("user".into()), ..t } } else { t })
            .collect()
    } else {
        tokens
    };
    let lit = |s: &str| format!("'{}'", s.replace('\'', "''"));
    let database = env.database();
    let db = env.database_name().to_string();
    let derived = |view: &str| -> Option<String> {
        match view {
            "statistics" => {
                let mut rows: Vec<String> = Vec::new();
                let mut tables: Vec<String> = database
                    .table_names()
                    .into_iter()
                    .filter(|n| !n.starts_with("__") && n != crate::auth::ROLE_TABLE)
                    .collect();
                tables.sort();
                for t in &tables {
                    let declared = env.declared_columns(&crate::core::sql_scan::shown_spaces(t));
                    for r in super::conn::index_rows_of(database, t).unwrap_or_default() {
                        let get = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
                        let index = get(2);
                        let index = declared.and_then(|d| d.get(&index_name_key(&index))).cloned().unwrap_or(index);
                        rows.push(format!(
                            "({}, {}, {}, {}, {}, {}, {}, 'A', 0, NULL, NULL, 'YES', {}, '', '', 'YES', NULL)",
                            lit(&db),
                            lit(&get(0)),
                            get(1).parse::<i64>().unwrap_or(0),
                            lit(&db),
                            lit(&index),
                            get(3).parse::<i64>().unwrap_or(1),
                            lit(&get(4)),
                            lit(&get(10)),
                        ));
                    }
                }
                let cols = "table_catalog, table_name, non_unique, index_schema, index_name, seq_in_index, column_name, \
                            collation, cardinality, sub_part, packed, nullable, index_type, comment, index_comment, \
                            is_visible, expression";
                Some(if rows.is_empty() {
                    format!(
                        "(SELECT CAST(NULL AS TEXT) AS table_catalog, CAST(NULL AS TEXT) AS table_name, CAST(NULL AS BIGINT) AS non_unique, \
                         CAST(NULL AS TEXT) AS index_schema, CAST(NULL AS TEXT) AS index_name, CAST(NULL AS BIGINT) AS seq_in_index, \
                         CAST(NULL AS TEXT) AS column_name, CAST(NULL AS TEXT) AS collation, CAST(NULL AS BIGINT) AS cardinality, \
                         CAST(NULL AS BIGINT) AS sub_part, CAST(NULL AS TEXT) AS packed, CAST(NULL AS TEXT) AS nullable, \
                         CAST(NULL AS TEXT) AS index_type, CAST(NULL AS TEXT) AS comment, CAST(NULL AS TEXT) AS index_comment, \
                         CAST(NULL AS TEXT) AS is_visible, CAST(NULL AS TEXT) AS expression WHERE 1 = 0)"
                    )
                } else {
                    format!("(SELECT * FROM (VALUES {}) AS v({cols}))", rows.join(", "))
                })
            }
            "schemata" => {
                let rows: Vec<String> = [db.as_str(), "information_schema"]
                    .iter()
                    .map(|n| format!("('def', {}, 'utf8mb4', 'utf8mb4_bin', CAST(NULL AS TEXT), 'NO')", lit(n)))
                    .collect();
                Some(format!(
                    "(SELECT * FROM (VALUES {}) AS v(catalog_name, schema_name, default_character_set_name, \
                     default_collation_name, sql_path, default_encryption))",
                    rows.join(", ")
                ))
            }
            // A primary key is PRIMARY in MySQL, whatever it was declared
            // as; the engine names it `<table>_pkey`. Connector/J and
            // Liquibase look it up by that name.
            "table_constraints" => Some(
                "(SELECT constraint_catalog, table_catalog AS constraint_schema, \
                 CASE WHEN constraint_type = 'PRIMARY KEY' THEN 'PRIMARY' ELSE constraint_name END AS constraint_name, \
                 table_catalog, table_schema, table_name, constraint_type, is_deferrable, initially_deferred, enforced, \
                 nulls_distinct FROM information_schema.table_constraints WHERE NOT (constraint_type = 'CHECK' AND \
                 (substring(constraint_name, 1, 12) IN ('mysql_enum__', 'mysql_range_') OR substring(constraint_name, 1, 11) IN ('mysql_set__', 'mysql_bit__') \
                 OR constraint_name IN (SELECT conname FROM pg_constraint WHERE contype = 'n'))))"
                    .to_string(),
            ),
            // Every key's columns, a foreign key's with what it references
            // (REFERENCED_TABLE_NAME / _COLUMN_NAME, which Doctrine's foreign
            // key reader asks for), and REFERENTIAL_CONSTRAINTS with MySQL's
            // TABLE_NAME and REFERENCED_TABLE_NAME. Built from the schemas.
            "key_column_usage" | "referential_constraints" => {
                use crate::core::rql::foreign_key::ReferentialAction as A;
                let rule = |a: &A| match a {
                    A::NoAction => "NO ACTION",
                    A::Restrict => "RESTRICT",
                    A::Cascade => "CASCADE",
                    A::SetNull => "SET NULL",
                    A::SetDefault => "SET DEFAULT",
                };
                let mut tables: Vec<String> = database
                    .table_names()
                    .into_iter()
                    .filter(|n| !n.starts_with("__") && n != crate::auth::ROLE_TABLE)
                    .collect();
                tables.sort();
                let shown_table = |t: &str| {
                    let t = crate::core::sql_scan::shown_spaces(t).into_owned();
                    env.declared_columns(&t).and_then(|d| d.get("")).cloned().unwrap_or(t)
                };
                let shown_column = |t: &str, c: &str| {
                    let c = crate::core::sql_scan::shown_spaces(c).into_owned();
                    env.declared_columns(&crate::core::sql_scan::shown_spaces(t)).and_then(|d| d.get(&c)).cloned().unwrap_or(c)
                };
                let mut usage: Vec<String> = Vec::new();
                let mut referential: Vec<String> = Vec::new();
                let d = lit(&db);
                for t in &tables {
                    let Some(view) = database.schema_view(t) else { continue };
                    let schema = view.schema();
                    // The primary key, then the unique keys, as SHOW INDEX
                    // names them.
                    for r in super::conn::index_rows_of(database, t).unwrap_or_default() {
                        let get = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
                        if get(1) != "0" {
                            continue;
                        }
                        usage.push(format!(
                            "('def', {d}, {}, {d}, {d}, {}, {}, {}, CAST(NULL AS BIGINT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT))",
                            lit(&get(2)),
                            lit(&shown_table(t)),
                            lit(&shown_column(t, &get(4))),
                            get(3).parse::<i64>().unwrap_or(1)
                        ));
                    }
                    for fk in schema.foreign_keys.iter().filter(|k| !k.is_deleted) {
                        for (k, (column, parent_column)) in fk.columns.iter().zip(fk.parent_columns.iter()).enumerate() {
                            usage.push(format!(
                                "('def', {d}, {}, {d}, {d}, {}, {}, {}, {}, {d}, {}, {})",
                                lit(&fk.name),
                                lit(&shown_table(t)),
                                lit(&shown_column(t, column)),
                                k + 1,
                                k + 1,
                                lit(&shown_table(&fk.parent_table)),
                                lit(&shown_column(&fk.parent_table, parent_column))
                            ));
                        }
                        referential.push(format!(
                            "('def', {d}, {}, {d}, {d}, 'PRIMARY', 'NONE', '{}', '{}', {}, {})",
                            lit(&fk.name),
                            rule(&fk.on_update),
                            rule(&fk.on_delete),
                            lit(&shown_table(t)),
                            lit(&shown_table(&fk.parent_table))
                        ));
                    }
                }
                Some(if view == "key_column_usage" {
                    let cols = "constraint_catalog, constraint_schema, constraint_name, table_catalog, table_schema, \
                                table_name, column_name, ordinal_position, position_in_unique_constraint, \
                                referenced_table_schema, referenced_table_name, referenced_column_name";
                    if usage.is_empty() {
                        usage.push("(CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS BIGINT), CAST(NULL AS BIGINT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT))".to_string());
                        format!("(SELECT * FROM (VALUES {}) AS v({cols}) WHERE 1 = 0)", usage.join(", "))
                    } else {
                        format!("(SELECT * FROM (VALUES {}) AS v({cols}))", usage.join(", "))
                    }
                } else {
                    let cols = "constraint_catalog, constraint_schema, constraint_name, unique_constraint_catalog, \
                                unique_constraint_schema, unique_constraint_name, match_option, update_rule, delete_rule, \
                                table_name, referenced_table_name";
                    if referential.is_empty() {
                        referential.push("(CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT), CAST(NULL AS TEXT))".to_string());
                        format!("(SELECT * FROM (VALUES {}) AS v({cols}) WHERE 1 = 0)", referential.join(", "))
                    } else {
                        format!("(SELECT * FROM (VALUES {}) AS v({cols}))", referential.join(", "))
                    }
                })
            }
            "columns" => env.mysql_columns_view().map(str::to_string),
            // Every collation this front end reports a table or column in
            // (Doctrine joins TABLES.TABLE_COLLATION to it; an inner join
            // over a missing one dropped every table).
            "collation_character_set_applicability" => Some(
                "(SELECT * FROM (VALUES ('utf8mb4_bin', 'utf8mb4', 'utf8mb4_bin', 46, ''), \
                 ('utf8mb4_0900_ai_ci', 'utf8mb4', 'utf8mb4_0900_ai_ci', 255, 'Yes'), \
                 ('utf8mb4_0900_as_ci', 'utf8mb4', 'utf8mb4_0900_as_ci', 305, ''), \
                 ('utf8mb4_0900_as_cs', 'utf8mb4', 'utf8mb4_0900_as_cs', 278, ''), \
                 ('utf8mb4_general_ci', 'utf8mb4', 'utf8mb4_general_ci', 45, ''), \
                 ('utf8mb4_unicode_ci', 'utf8mb4', 'utf8mb4_unicode_ci', 224, ''), \
                 ('utf8mb3_general_ci', 'utf8mb3', 'utf8mb3_general_ci', 33, 'Yes'), \
                 ('latin1_swedish_ci', 'latin1', 'latin1_swedish_ci', 8, 'Yes'), \
                 ('binary', 'binary', 'binary', 63, 'Yes')) \
                 AS v(collation_name, character_set_name, full_collation_name, id, is_default))"
                    .to_string(),
            ),
            "keywords" => {
                let rows: Vec<String> = crate::core::sql_scan::RESERVED_WORDS.iter().map(|w| format!("({}, 1)", lit(w))).collect();
                Some(format!("(SELECT * FROM (VALUES {}) AS v(word, reserved))", rows.join(", ")))
            }
            _ => None,
        }
    };
    const FOLLOWS: [&str; 17] = [
        "WHERE", "JOIN", "LEFT", "RIGHT", "INNER", "CROSS", "OUTER", "NATURAL", "STRAIGHT_JOIN",
        "ON", "USING", "GROUP", "ORDER", "LIMIT", "UNION", "HAVING", "WINDOW",
    ];
    let mut out = Vec::with_capacity(tokens.len());
    let mut i = 0;
    while i < tokens.len() {
        let ours = tokens.get(i + 1).is_some_and(|t| t.is_op(".")) && !tokens.get(i + 3).is_some_and(|t| t.is_op("."));
        let session = if ours { tokens.get(i + 2).and_then(|v| built(&tokens[i], v)) } else { None };
        let view = ((session.is_some() || named(&tokens[i], "information_schema"))
            && tokens.get(i + 1).is_some_and(|t| t.is_op("."))
            && !tokens.get(i + 3).is_some_and(|t| t.is_op(".")))
        .then(|| tokens.get(i + 2).and_then(|t| t.ident()).map(str::to_ascii_lowercase))
        .flatten();
        let Some(text) = session.map(|v| v.sql.clone()).or_else(|| view.as_deref().and_then(&derived)) else {
            out.push(tokens[i].clone());
            i += 1;
            continue;
        };
        let aliased = match tokens.get(i + 3).map(|t| &t.tok) {
            Some(Tok::Word(w)) => !FOLLOWS.iter().any(|k| k.eq_ignore_ascii_case(w)),
            Some(Tok::Quoted(_)) => true,
            _ => false,
        };
        let text = if aliased { text } else { format!("{text} AS {}", ident_sql(&view.unwrap_or_default())) };
        out.push(Token { tok: Tok::Raw(text), ..tokens[i].clone() });
        i += 3;
    }
    out
}

/// The columns MySQL's `information_schema.tables` has that the engine's view
/// leaves out, with the answers `SHOW TABLE STATUS` already gives here.
const MYSQL_TABLE_COLUMNS: [&str; 17] = [
    "engine",
    "version",
    "row_format",
    "table_rows",
    "avg_row_length",
    "data_length",
    "max_data_length",
    "index_length",
    "data_free",
    "auto_increment",
    "create_time",
    "update_time",
    "check_time",
    "table_collation",
    "checksum",
    "create_options",
    "table_comment",
];

/// `information_schema.tables` read for one of [`MYSQL_TABLE_COLUMNS`]
/// (WordPress, Gitea and Directus all ask for `ENGINE` or `TABLE_COLLATION`)
/// becomes a derived table that adds them: the engine's view keeps the
/// standard's columns only, which PostgreSQL clients read, so MySQL's are made
/// here. A table is InnoDB with `utf8mb4_bin`, as `SHOW TABLE STATUS` and
/// `SHOW CREATE TABLE` say; a view has neither, as in MySQL. What the engine
/// does not track (row counts, times, the next AUTO_INCREMENT) is NULL, which
/// MySQL also answers when its statistics are not cached; the sizes and row
/// count of a table are 0 rather than NULL (xorm, under Grafana and Gitea,
/// scans TABLE_ROWS into a string and fails on NULL).
fn with_mysql_table_columns(tokens: Vec<Token>) -> Vec<Token> {
    let wanted = tokens.iter().any(|t| {
        t.ident()
            .is_some_and(|i| MYSQL_TABLE_COLUMNS.iter().any(|c| c.eq_ignore_ascii_case(i)))
    });
    if !wanted {
        return tokens;
    }
    const DERIVED: &str = "(SELECT table_catalog, table_schema, table_name, table_type, \
        CASE WHEN table_type = 'VIEW' THEN NULL ELSE 'InnoDB' END AS engine, \
        CASE WHEN table_type = 'VIEW' THEN NULL ELSE 10 END AS version, \
        CASE WHEN table_type = 'VIEW' THEN NULL ELSE 'Dynamic' END AS row_format, \
        CASE WHEN table_type = 'VIEW' THEN CAST(NULL AS BIGINT) ELSE 0 END AS table_rows, \
        CASE WHEN table_type = 'VIEW' THEN CAST(NULL AS BIGINT) ELSE 0 END AS avg_row_length, \
        CASE WHEN table_type = 'VIEW' THEN CAST(NULL AS BIGINT) ELSE 0 END AS data_length, \
        CASE WHEN table_type = 'VIEW' THEN CAST(NULL AS BIGINT) ELSE 0 END AS max_data_length, \
        CASE WHEN table_type = 'VIEW' THEN CAST(NULL AS BIGINT) ELSE 0 END AS index_length, \
        CASE WHEN table_type = 'VIEW' THEN CAST(NULL AS BIGINT) ELSE 0 END AS data_free, \
        CAST(NULL AS BIGINT) AS auto_increment, \
        CAST(NULL AS TIMESTAMP) AS create_time, \
        CAST(NULL AS TIMESTAMP) AS update_time, \
        CAST(NULL AS TIMESTAMP) AS check_time, \
        CASE WHEN table_type = 'VIEW' THEN NULL ELSE 'utf8mb4_bin' END AS table_collation, \
        CAST(NULL AS BIGINT) AS checksum, \
        CASE WHEN table_type = 'VIEW' THEN NULL ELSE '' END AS create_options, \
        CASE WHEN table_type = 'VIEW' THEN 'VIEW' ELSE '' END AS table_comment \
        FROM information_schema.tables)";
    // Words that end a FROM item: after one of these (or punctuation, or the
    // end) the relation had no alias, and a derived table must have one.
    const FOLLOWS: [&str; 17] = [
        "WHERE", "JOIN", "LEFT", "RIGHT", "INNER", "CROSS", "OUTER", "NATURAL", "STRAIGHT_JOIN",
        "ON", "USING", "GROUP", "ORDER", "LIMIT", "UNION", "HAVING", "WINDOW",
    ];
    let mut out = Vec::with_capacity(tokens.len());
    let mut i = 0;
    while i < tokens.len() {
        let hit = tokens[i]
            .ident()
            .is_some_and(|w| w.eq_ignore_ascii_case("information_schema"))
            && tokens.get(i + 1).is_some_and(|t| t.is_op("."))
            && tokens
                .get(i + 2)
                .and_then(|t| t.ident())
                .is_some_and(|w| w.eq_ignore_ascii_case("tables"))
            // `information_schema.tables.table_name`: a column, not the relation.
            && !tokens.get(i + 3).is_some_and(|t| t.is_op("."));
        if !hit {
            out.push(tokens[i].clone());
            i += 1;
            continue;
        }
        let aliased = match tokens.get(i + 3) {
            None => false,
            Some(t) => match &t.tok {
                Tok::Word(w) => !FOLLOWS.iter().any(|k| k.eq_ignore_ascii_case(w)),
                Tok::Quoted(_) => true,
                _ => false,
            },
        };
        let text = if aliased {
            DERIVED.to_string()
        } else {
            format!("{DERIVED} AS tables")
        };
        out.push(Token {
            tok: Tok::Raw(text),
            ..tokens[i].clone()
        });
        i += 3;
    }
    out
}

pub(crate) fn translate(
    sql: &[u8],
    tokens: Vec<Token>,
    env: &dyn Env,
    placeholders: bool,
) -> Result<Forward, MyError> {
    let mut cx = Cx::new(env, placeholders);
    // The zero date, written as a literal: the engine's stand-in for it.
    let tokens: Vec<Token> = tokens
        .into_iter()
        .map(|t| match &t.tok {
            Tok::Str(b) => match zero_date_stand_in(b) {
                Some(v) => Token { tok: Tok::Str(v.as_bytes().to_vec()), ..t },
                None => t,
            },
            _ => t,
        })
        .collect();
    // MySQL's information_schema calls a database a schema: TABLE_SCHEMA
    // holds the database's name, which the engine's views keep in
    // table_catalog (their table_schema is the namespace, `public`).
    let tokens = if tokens.iter().any(|t| {
        t.ident()
            .is_some_and(|i| i.eq_ignore_ascii_case("information_schema"))
    }) {
        tokens
            .into_iter()
            .map(|t| match t.ident() {
                Some(i) if i.eq_ignore_ascii_case("table_schema") => Token {
                    tok: Tok::Word("table_catalog".into()),
                    ..t
                },
                _ => t,
            })
            .collect()
    } else {
        tokens
    };
    let tokens = current_database_unqualified(tokens, env.database_name());
    if !placeholders && safe_updates(env) && keyless_write(&tokens, env) {
        return Err(unsafe_update());
    }
    // A `?` written twice is still one parameter.
    let placeholders_in = |tokens: &[Token]| tokens.iter().filter(|t| matches!(t.tok, Tok::Param(_))).count();
    let given = placeholders_in(&tokens);
    let tokens = assigned_in_order(tokens, env)?;
    let repeated = placeholders_in(&tokens) - given;
    let tokens = plain_value_rows(tokens);
    let tokens = having_as_filter(tokens);
    let tokens = aggregate_order_dropped(tokens);
    let tokens = if env.mysql_system_view("tables").is_some() { tokens } else { with_mysql_table_columns(tokens) };
    let tokens = with_mysql_catalog_views(tokens, env);
    let tokens = super::typed::strings_as_numbers(tokens, env);
    let tokens = super::typed::typed_expressions(tokens, env);
    let tokens = string_number_comparisons(tokens, env);
    let tokens = signed_numbers(tokens);
    let tokens = mysql_null_order(tokens);
    let params = placeholders_in(&tokens) - repeated;
    let head = tokens.first().and_then(|t| t.upper()).unwrap_or_default();
    // `sql_select_limit`: a cap on a top-level SELECT with no LIMIT (or FOR
    // UPDATE / INTO, after which a LIMIT may not follow) of its own.
    // Text-protocol statements only: a prepared one's translation is cached
    // and outlives the setting (MySqlConnector sets it around a text-protocol
    // SingleRow read).
    let select_cap: Option<u64> = (head == "SELECT" && !placeholders)
        .then(|| env.system_variable("sql_select_limit"))
        .flatten()
        .and_then(|v| v.text())
        .and_then(|t| t.trim().parse::<u64>().ok())
        .filter(|n| *n < u64::MAX)
        .filter(|_| {
            let mut depth = 0i32;
            !tokens.iter().any(|t| {
                if t.is_op("(") {
                    depth += 1;
                } else if t.is_op(")") {
                    depth -= 1;
                }
                depth == 0 && (t.is_word("LIMIT") || t.is_word("FOR") || t.is_word("INTO") || t.is_word("UNION"))
            })
        });
    let mut forward = match head.as_str() {
        _ if tokens.first().is_some_and(|t| t.is_op("(")) => select_forward(sql, tokens, &mut cx)?,
        "SELECT" => select_forward(sql, tokens, &mut cx)?,
        "WITH" if write_behind_with(&tokens).is_some() => rewrite_with_write(tokens, &mut cx)?,
        "WITH" => Forward {
            statements: vec![render(&rewrite_expr(tokens, &mut cx)?)?],
            kind: Kind::Query,
            found_rows: None,
            params: 0,
            deferred: Vec::new(),
            system: Vec::new(),
        },
        "INSERT" => rewrite_insert(sql, tokens, &mut cx, false)?,
        "REPLACE" => rewrite_insert(sql, tokens, &mut cx, true)?,
        "UPDATE" => rewrite_update(tokens, &mut cx)?,
        "DELETE" => rewrite_delete(tokens, &mut cx)?,
        "CREATE" => {
            let second = tokens.get(1).and_then(|t| t.upper()).unwrap_or_default();
            match second.as_str() {
                "TABLE" | "TEMPORARY" => rewrite_create_table(tokens, &mut cx)?,
                "INDEX" | "UNIQUE" | "FULLTEXT" | "SPATIAL" => {
                    rewrite_create_index(tokens, &mut cx)?
                }
                "DATABASE" | "SCHEMA" => {
                    let mut i = 2;
                    let mut if_not_exists = false;
                    if kw(&tokens, i, "IF")
                        && kw(&tokens, i + 1, "NOT")
                        && kw(&tokens, i + 2, "EXISTS")
                    {
                        if_not_exists = true;
                        i += 3;
                    }
                    let name = tokens
                        .get(i)
                        .and_then(|t| t.ident())
                        .ok_or_else(|| MyError::syntax("a database name was expected"))?;
                    Forward {
                        statements: vec![format!(
                            "CREATE DATABASE {}{}",
                            if if_not_exists { "IF NOT EXISTS " } else { "" },
                            ident_sql(name)
                        )],
                        kind: Kind::Ddl,
                        found_rows: None,
                        params: 0,
                        deferred: Vec::new(),
                        system: Vec::new(),
                    }
                }
                "VIEW" | "OR" => {
                    cx.ddl = true;
                    let at = find_top(&tokens, 2, &["AS"])
                        .ok_or_else(|| MyError::syntax("CREATE VIEW needs AS"))?;
                    let mut out = rewrite_expr(tokens[..=at].to_vec(), &mut cx)?;
                    cx.ddl = false;
                    let mut found = false;
                    out.extend(rewrite_select(
                        sql,
                        tokens[at + 1..].to_vec(),
                        &mut cx,
                        false,
                        &mut found,
                    )?);
                    Forward {
                        statements: vec![render(&out)?],
                        kind: Kind::Ddl,
                        found_rows: None,
                        params: 0,
                        deferred: Vec::new(),
                        system: Vec::new(),
                    }
                }
                other => return Err(MyError::unsupported(format!("CREATE {other}"))),
            }
        }
        "ALTER" => {
            let second = tokens.get(1).and_then(|t| t.upper()).unwrap_or_default();
            if second == "TABLE" || second == "IGNORE" || second == "ONLINE" {
                rewrite_alter_table(tokens, &mut cx)?
            } else {
                return Err(MyError::unsupported(format!("ALTER {second}")));
            }
        }
        "DROP" => rewrite_drop(tokens, &mut cx)?,
        "TRUNCATE" => {
            let i = if kw(&tokens, 1, "TABLE") { 2 } else { 1 };
            let (table, end) = table_name_at(&tokens, i)
                .ok_or_else(|| MyError::syntax("TRUNCATE needs a table"))?;
            if end < tokens.len() {
                return Err(MyError::syntax("TRUNCATE takes one table and nothing after it"));
            }
            Forward {
                statements: vec![format!("TRUNCATE TABLE {}", ident_sql(&table))],
                kind: Kind::Ddl,
                found_rows: None,
                params: 0,
                deferred: Vec::new(),
                system: Vec::new(),
            }
        }
        "RENAME" => {
            // RENAME TABLE a TO b, c TO d
            let mut statements = Vec::new();
            for part in split_commas(&tokens[2..]) {
                let to = part
                    .iter()
                    .position(|t| t.is_word("TO"))
                    .ok_or_else(|| MyError::syntax("RENAME TABLE needs TO"))?;
                let (a, _) = table_name_at(&part, 0)
                    .ok_or_else(|| MyError::syntax("a table name was expected"))?;
                let (b, _) = table_name_at(&part, to + 1)
                    .ok_or_else(|| MyError::syntax("a table name was expected"))?;
                cx.meta.push(MetaOp::RenameTable(a.clone(), b.clone()));
                statements.push(format!(
                    "ALTER TABLE {} RENAME TO {}",
                    ident_sql(&a),
                    ident_sql(&b)
                ));
            }
            Forward {
                statements,
                kind: Kind::Ddl,
                found_rows: None,
                params: 0,
                deferred: Vec::new(),
                system: Vec::new(),
            }
        }
        "EXPLAIN" | "DESCRIBE" | "DESC" => {
            let mut out = vec![Token::word("EXPLAIN")];
            let mut rest = tokens[1..].to_vec();
            while rest.first().is_some_and(|t| {
                t.is_word("FORMAT") || t.is_word("EXTENDED") || t.is_word("PARTITIONS")
            }) {
                if rest.first().is_some_and(|t| t.is_word("FORMAT")) {
                    rest.drain(..3.min(rest.len()));
                } else {
                    rest.remove(0);
                }
            }
            let mut found = false;
            if rest.first().is_some_and(|t| t.is_word("SELECT")) {
                out.extend(rewrite_select(sql, rest, &mut cx, false, &mut found)?);
            } else {
                out.extend(rewrite_expr(rest, &mut cx)?);
            }
            Forward {
                statements: vec![render(&out)?],
                kind: Kind::Query,
                found_rows: None,
                params: 0,
                deferred: Vec::new(),
                system: Vec::new(),
            }
        }
        _ => Forward {
            statements: vec![render(&rewrite_expr(tokens, &mut cx)?)?],
            kind: Kind::Other,
            found_rows: None,
            params: 0,
            deferred: Vec::new(),
            system: Vec::new(),
        },
    };
    forward.system = meta_statements(&cx);
    forward.params = params;
    if let (Some(cap), [only]) = (select_cap, forward.statements.as_mut_slice()) {
        if matches!(forward.kind, Kind::Query) {
            only.push_str(&format!(" LIMIT {cap}"));
        }
    }
    Ok(forward)
}

fn select_forward(sql: &[u8], tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, MyError> {
    let mut calc = false;
    let original = tokens.clone();
    let out = rewrite_select(sql, tokens, cx, true, &mut calc)?;
    let found_rows = if calc {
        // The same select without its LIMIT and ORDER BY, counted.
        let mut stripped = original;
        let cut = find_top(&stripped, 0, &["ORDER", "LIMIT"]);
        if let Some(c) = cut {
            stripped.truncate(c);
        }
        stripped.retain(|t| !t.is_word("SQL_CALC_FOUND_ROWS"));
        let mut ignored = false;
        let inner = rewrite_select(sql, stripped, cx, false, &mut ignored)?;
        Some(format!(
            "SELECT count(*) FROM ({}) AS found_rows",
            render(&inner)?
        ))
    } else {
        None
    };
    Ok(Forward {
        statements: vec![render(&out)?],
        kind: Kind::Query,
        found_rows,
        params: 0,
        deferred: Vec::new(),
        system: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mysql::lex::lex;

    struct TestEnv {
        database: Arc<Database>,
        /// `sql_safe_updates`.
        safe: bool,
        /// [`Env::declared_columns`], by table.
        names: std::collections::HashMap<String, std::collections::HashMap<String, String>>,
    }

    impl Env for TestEnv {
        fn system_variable(&self, name: &str) -> Option<Value> {
            match name {
                "version_comment" => Some(Value::Str("RasterizedDB".into())),
                "autocommit" => Some(Value::Int(1)),
                "sql_safe_updates" => Some(Value::Int(i64::from(self.safe))),
                _ => None,
            }
        }
        fn user_variable(&self, name: &str) -> Value {
            match name {
                "text_100_5" => Value::Str("100.5".into()),
                "number_100_5" => Value::Num("100.5".into()),
                _ => Value::Null,
            }
        }
        fn database(&self) -> &Arc<Database> {
            &self.database
        }
        fn database_name(&self) -> &str {
            "app"
        }
        fn last_insert_id(&self) -> u64 {
            42
        }
        fn found_rows(&self) -> u64 {
            0
        }
        fn row_count(&self) -> i64 {
            0
        }
        fn connection_id(&self) -> u32 {
            7
        }
        fn user(&self) -> &str {
            "root"
        }
        fn mode(&self) -> Mode {
            Mode::default()
        }
        fn declared_columns(&self, table: &str) -> Option<&std::collections::HashMap<String, String>> {
            self.names.get(table)
        }
    }

    fn env() -> TestEnv {
        let catalog = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(crate::core::database::catalog::DatabaseCatalog::open(
                None, "app",
            ))
            .unwrap();
        TestEnv {
            database: catalog.get("app").unwrap(),
            safe: false,
            names: Default::default(),
        }
    }

    /// `*, *, …` over a table under a long name is refused before what it
    /// writes takes the memory, and an ordinary one is spelled out.
    #[test]
    fn stars_that_write_too_much_are_refused() {
        let mut e = env();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let purpose = crate::core::rql::lexer_s1::recognize_query_purpose("CREATE TABLE st (id INT PRIMARY KEY, a INT, b INT)").unwrap();
        let reply = rt.block_on(crate::core::rql::executor::execute(purpose, e.database.clone()));
        assert_ne!(reply.first(), Some(&3), "{}", String::from_utf8_lossy(&reply));
        e.names.insert("st".into(), std::iter::once(("id".to_string(), "ID".to_string())).collect());
        let spelled = |stars: usize| {
            let sql = format!("SELECT {} FROM st AS `{}`", vec!["*"; stars].join(","), "x".repeat(10_000));
            let tokens = lex(sql.as_bytes(), Mode::default()).unwrap();
            let from = tokens.iter().position(|t| t.is_word("FROM")).unwrap();
            let items = split_commas(&tokens[1..from]);
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| spell_out_stars(items, &tokens, from, &Cx::new(&e, false)).len()))
        };
        assert_eq!(spelled(3).ok(), Some(9));
        let ended = spelled(4000).unwrap_err();
        assert!(crate::core::stack_limit::said(&*ended).is_some_and(|m| m.starts_with("54000")));
    }

    fn tr(env: &TestEnv, sql: &str) -> String {
        let tokens = lex(sql.as_bytes(), Mode::default()).unwrap();
        let forward = translate(sql.as_bytes(), tokens, env, true).unwrap();
        // The catalogue statements a DDL needs run after it, as the front
        // end's own.
        forward.statements.iter().chain(&forward.system).cloned().collect::<Vec<_>>().join("; ")
    }

    fn err(env: &TestEnv, sql: &str) -> MyError {
        let tokens = lex(sql.as_bytes(), Mode::default()).unwrap();
        translate(sql.as_bytes(), tokens, env, true).unwrap_err()
    }

    /// DIV takes its own operand and leaves the rest of the list to be read
    /// once: each took all that follows it, and a long list of them all the
    /// memory there is.
    #[test]
    fn div_takes_one_operand() {
        let e = env();
        let where_of = |sql: &str| {
            let sql = tr(&e, &format!("SELECT 1 FROM t WHERE {sql}"));
            sql.split_once("WHERE ").unwrap().1.replace(' ', "")
        };
        for (sql, want) in [
            ("a DIV 2 = 3", "(div(a,2)::bigint)=3"),
            ("a DIV b DIV c > 1", "(div((div(a,b)::bigint),c)::bigint)>1"),
            ("a DIV -2 = b / 2", "(div(a,-2)::bigint)=b*1.0/2"),
            ("a DIV (b + 1) = 1", "(div(a,(b+1))::bigint)=1"),
            ("(a) DIV b = 1", "(div((a),b)::bigint)=1"),
            ("NOT (a + 1) DIV (b) = 1", "NOT(div((a+1),(b))::bigint)=1"),
            // `*`, `/`, `%` and DIV are read from the left; `+` waits.
            ("a * b DIV 2 = 1", "(div(a*b,2)::bigint)=1"),
            ("a + (b) DIV 2 * c = 1", "a+(div((b),2)::bigint)*c=1"),
            ("c - a * -b DIV 2 DIV x = 1", "c-(div((div(a*-b,2)::bigint),x)::bigint)=1"),
            ("CASE WHEN a > 0 THEN 9 ELSE 4 END DIV 2 = 1", "(div(CASEWHENa>0THEN9ELSE4END,2)::bigint)=1"),
            ("'9x' DIV '2' = 4", "(div((9),(2))::bigint)=4"),
            ("x.a DIV y.b IN (1 DIV 1, 2 DIV 1)", "(div(x.a,y.b)::bigint)IN((div(1,1)::bigint),(div(2,1)::bigint))"),
        ] {
            assert_eq!(where_of(sql), want, "{sql}");
        }
        // The path is the operand's, not the quotient's.
        let got = where_of("a DIV j->'$.n' = 1");
        assert!(got.ends_with("::bigint)=1"), "{got}");
        let list = "1 DIV 1,".repeat(5_000);
        assert_eq!(where_of(&format!("a IN ({list}1)")).matches("div(").count(), 5_000);
        let chain = format!("SELECT 1{}", " DIV 1".repeat(DEEPEST_DIV + 1));
        assert_eq!(err(&e, &chain).code, 1436);
    }

    /// Catches a number (a procedure's DECIMAL is written as one) given to a
    /// function of text as a number: `UPPER` is refused, `LENGTH` counts the
    /// bytes it is stored in, `TRIM` loses its zeros.
    #[test]
    fn a_number_is_text_to_a_function_of_text() {
        let e = env();
        for (sql, want) in [
            ("LENGTH(12.50)", "octet_length('12.50')"),
            ("UPPER(12.50)", "UPPER('12.50')"),
            ("TRIM(12.50)", "TRIM('12.50')"),
            ("SUBSTRING(12.50 FROM 2)", "SUBSTRING('12.50'FROM2)"),
            ("LEFT(12.50, 3)", "LEFT('12.50',3)"),
            ("REPLACE(12.50, 2, 3)", "REPLACE('12.50','2','3')"),
            ("LENGTH(12.50 + 1)", "octet_length(12.50+1)"),
            ("ROUND(12.50, 1)", "ROUND(12.50,1)"),
            ("12.50 NOT LIKE a AND 1", "'12.50'NOTLIKEaAND1"),
            ("LENGTH(COALESCE(a, 12.50))", "octet_length(COALESCE(a,12.50))"),
        ] {
            let got = tr(&e, &format!("SELECT 1 FROM t WHERE {sql} = a")).split_once("WHERE ").unwrap().1.replace(' ', "");
            assert_eq!(got, format!("{want}=a"), "{sql}");
        }
    }

    /// An ORDER BY of an item's own text is its name, the first of two; and
    /// many of each are matched in one look a term.
    #[test]
    fn order_by_finds_its_item_by_text() {
        let e = env();
        let got = tr(&e, "SELECT a + 1 AS x, a + 1 AS y FROM t ORDER BY a + 1 DESC, b");
        let order = got.split_once("ORDER BY ").unwrap().1;
        assert!(order.contains('x') && order.contains('b') && !order.contains('y') && !order.contains('+'), "{got}");
        assert!(order.contains("DESC NULLS LAST"), "{got}");
        let got = tr(&e, "SELECT 1 AS a UNION SELECT 2 UNION ALL SELECT 3 ORDER BY 1");
        assert_eq!(got.matches("SELECT").count(), 3, "{got}");
        assert!(got.contains("UNION ALL SELECT 3"), "{got}");
    }

    /// A comma starts a relation in a FROM list only: a comma-joined
    /// relation's string column is still compared as a number, and the
    /// select list's commas are not taken for relations (each such name
    /// looked up cost a scan of every table name).
    #[test]
    fn comma_joined_relations_are_found_and_select_list_commas_are_not_relations() {
        let e = env();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for sql in ["CREATE TABLE sn_s (objectid TEXT, kind TEXT)", "CREATE TABLE sn_n (fileid BIGINT, qty BIGINT)"] {
            let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap();
            let reply = rt.block_on(crate::core::rql::executor::execute(purpose, e.database.clone()));
            assert_ne!(reply.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&reply));
        }
        // Comma-joined, with the string column on either side.
        let got = tr(&e, "SELECT s.kind, n.qty FROM sn_n n, sn_s s WHERE s.objectid = n.fileid");
        assert!(got.contains("rdb_mysql_number( s.objectid )"), "{got}");
        let got = tr(&e, "SELECT kind FROM sn_n AS n , sn_s WHERE objectid = 1");
        assert!(got.contains("rdb_mysql_number( objectid )"), "{got}");
        // A derived table before the comma: the list continues after it.
        let got = tr(&e, "SELECT kind FROM (SELECT fileid, qty FROM sn_n) d, sn_s WHERE objectid = 1");
        assert!(got.contains("rdb_mysql_number( objectid )"), "{got}");
        // Select-list and WHERE commas name no relation: a column named like
        // a table there does not make one.
        let got = tr(&e, "SELECT kind, sn_n FROM sn_s WHERE objectid IN (1, 2) AND kind = 'x'");
        assert!(!got.contains("rdb_mysql_number( kind"), "{got}");
        // Numbers compared with numbers are left alone.
        let got = tr(&e, "SELECT fileid, qty FROM sn_n WHERE fileid = 5");
        assert!(!got.contains("rdb_mysql_number"), "{got}");
    }

    /// A string, written or in a user variable, compared with a number is
    /// its leading number, as the engine reads the string by the column's
    /// type: `id > '100.5'` was "invalid input syntax for type integer".
    #[test]
    fn a_string_compared_with_a_number_is_its_leading_number() {
        let e = env();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let sql = "CREATE TABLE nstr (id INT PRIMARY KEY, d NUMERIC, s TEXT)";
        let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap();
        let reply = rt.block_on(crate::core::rql::executor::execute(purpose, e.database.clone()));
        assert_ne!(reply.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&reply));
        for (written, read) in [
            ("id > @text_100_5", "id > 100.5"),
            ("@text_100_5 > nstr.id", "100.5 > nstr.id"),
            ("id = '100.5'", "id = 100.5"),
            ("id = 'abc'", "id = 0"),
            ("id >= ' 12abc'", "id >= 12"),
            ("id < '99999999999'", "id < 99999999999"),
            ("d > '6abc'", "d > 6"),
            ("5 > '3.5'", "5 > 3.5"),
            ("'3.5' > -5", "3.5 > -5"),
            ("id IN (@text_100_5, '100', 7)", "id IN (100.5, '100', 7)"),
            ("id NOT IN ('x')", "id NOT IN (0)"),
            ("id BETWEEN '0' AND @text_100_5", "id BETWEEN '0' AND 100.5"),
            ("id NOT BETWEEN '0.5' AND 7", "id NOT BETWEEN 0.5 AND 7"),
        ] {
            let of = |condition: &str| tr(&e, &format!("SELECT id FROM nstr WHERE {condition}"));
            assert_eq!(of(written), of(read), "{written}");
        }
        assert!(tr(&e, "SELECT id FROM nstr WHERE id < '-.5x'").ends_with("-0.5"));
        // Read as it is: the column's own numbers, other columns, a text.
        for condition in ["id = '100'", "id = ' 7 '", "d = '100.5'", "s = '100.5'", "id IN ('1', '2')", "'5' = 5"] {
            let got = tr(&e, &format!("SELECT id FROM nstr WHERE {condition}"));
            assert!(got.contains('\''), "{got}");
        }
        assert!(tr(&e, "SELECT id FROM nstr WHERE s = @text_100_5").contains("'100.5'"));
        assert!(tr(&e, "SELECT id FROM nstr WHERE s = @number_100_5").contains("rdb_mysql_number( s )"));
        // An assignment is held to the column's type; its WHERE is not.
        let got = tr(&e, "UPDATE nstr SET id = '5abc', d = 'x' WHERE id = '5abc'");
        assert!(got.contains("'5abc'") && got.contains("'x'") && got.matches("5abc").count() == 1, "{got}");
        for (sql, kept) in [
            ("WITH c AS (SELECT 1 AS a) UPDATE nstr SET id = '5abc' WHERE id IN (SELECT a FROM c)", 1),
            ("INSERT INTO nstr (id) SELECT id FROM nstr WHERE id = '5abc' ON DUPLICATE KEY UPDATE id = '5abc'", 1),
            // A text column of a relation that is not known, or another's.
            ("SELECT * FROM (SELECT s AS id FROM nstr) x WHERE id = '5abc'", 1),
            ("SELECT * FROM nosuch WHERE d = '5abc' AND x IN (SELECT id FROM nstr)", 1),
            ("SELECT s AS d, COUNT(*) FROM nstr GROUP BY s HAVING d = '5abc'", 1),
            ("SELECT id FROM nstr WHERE id IN (SELECT id FROM nstr WHERE s IN ('5abc'))", 1),
            // Not the string alone is compared with the number.
            ("SELECT id FROM nstr WHERE s = '5abc' = 0", 1),
            ("SELECT id FROM nstr WHERE s BETWEEN 'a' AND '5abc' = 0", 1),
        ] {
            let got = tr(&e, sql);
            assert_eq!(got.matches("5abc").count(), kept, "{got}");
        }
    }

    #[test]
    fn a_string_call_compared_with_a_number_is_its_leading_number() {
        let e = env();
        let got = tr(&e, "SELECT (INSTR(VERSION(), 'maria') > 0 && (SUBSTRING_INDEX(VERSION(), '.', 1) > 10 || SUBSTRING_INDEX(SUBSTRING_INDEX(VERSION(), '.', 2), '.', -1) = 2)) AS q FROM t");
        assert!(got.contains("rdb_mysql_number( SUBSTRING_INDEX('"), "{got}");
        assert!(got.contains("rdb_mysql_number( SUBSTRING_INDEX(SUBSTRING_INDEX("), "{got}");
    }

    #[test]
    fn select_names_and_dialect() {
        let e = env();
        assert_eq!(
            tr(&e, "SELECT `UserId`, name FROM `Users`"),
            r#"SELECT userid AS "UserId", name FROM users"#
        );
        assert_eq!(
            tr(&e, "SELECT COUNT(*) FROM t"),
            r#"SELECT COUNT(*) AS "COUNT(*)" FROM t"#
        );
        assert_eq!(
            tr(&e, "SELECT a AS Total FROM t ORDER BY total"),
            // MySQL's NULL order, spelled out (`mysql_null_order`).
            r#"SELECT a AS "Total" FROM t ORDER BY "Total" NULLS FIRST"#
        );
        assert_eq!(
            tr(&e, "SELECT * FROM t LIMIT 5, 10"),
            "SELECT * FROM t LIMIT 10 OFFSET 5"
        );
        assert_eq!(
            tr(&e, "SELECT IFNULL(a, 'x') v FROM t"),
            r#"SELECT coalesce(a, 'x') AS "v" FROM t"#
        );
        assert_eq!(
            tr(&e, "SELECT @@version_comment LIMIT 1"),
            r#"SELECT 'RasterizedDB' AS "@@version_comment" LIMIT 1"#
        );
        assert_eq!(tr(&e, "SELECT 7 / 2 AS q"), r#"SELECT 7 * 1.0 / 2 AS "q""#);
        assert_eq!(
            tr(&e, "SELECT a FROM t WHERE b <=> NULL && c"),
            "SELECT a FROM t WHERE b IS NOT DISTINCT FROM NULL AND c"
        );
        assert_eq!(
            tr(&e, "SELECT a FROM t WHERE ok = TRUE"),
            "SELECT a FROM t WHERE ok = 1"
        );
        assert_eq!(
            tr(&e, "SELECT a FROM t WHERE x = ? AND y = ?"),
            "SELECT a FROM t WHERE x = $1 AND y = $2"
        );
        assert_eq!(
            tr(&e, "SELECT LAST_INSERT_ID() AS id"),
            r#"SELECT (42::bigint) AS "id""#
        );
        assert_eq!(tr(&e, "SELECT 1 FROM DUAL"), r#"SELECT 1 AS "1""#);
        assert_eq!(
            tr(&e, "SELECT IF(a > 1, 'y', 'n') AS r FROM t"),
            r#"SELECT (CASE WHEN a > 1 THEN 'y' ELSE 'n' END) AS "r" FROM t"#
        );
        assert_eq!(
            tr(
                &e,
                "SELECT GROUP_CONCAT(DISTINCT name ORDER BY name SEPARATOR '; ') AS g FROM t"
            ),
            r#"SELECT string_agg(DISTINCT (name)::text, '; ' ORDER BY name NULLS FIRST) AS "g" FROM t"#
        );
        assert_eq!(
            tr(&e, "SELECT * FROM t WHERE d > NOW() - INTERVAL 1 DAY"),
            "SELECT * FROM t WHERE d > now() - interval '1 days'"
        );
        assert_eq!(
            tr(&e, "SELECT doc->>'$.a.b' AS v FROM t"),
            r#"SELECT ((doc) -> 'a' ->> 'b') AS "v" FROM t"#
        );
        assert_eq!(
            tr(&e, "SELECT 7 DIV 2 AS q"),
            r#"SELECT (div(7, 2)::bigint) AS "q""#
        );
        assert_eq!(
            tr(&e, "SELECT CAST(a AS SIGNED) x FROM t"),
            r#"SELECT CAST(a AS bigint) AS "x" FROM t"#
        );
        assert_eq!(
            tr(&e, "SELECT DATE_FORMAT(d, '%Y-%m-%d %H:%i') f FROM t"),
            r#"SELECT to_char((d)::timestamp, 'YYYY-MM-DD HH24:MI') AS "f" FROM t"#
        );
        assert_eq!(
            tr(&e, "SELECT * FROM t USE INDEX (i) WHERE a = 1"),
            "SELECT * FROM t WHERE a = 1"
        );
        assert_eq!(
            tr(&e, "SELECT * FROM t LOCK IN SHARE MODE"),
            "SELECT * FROM t FOR SHARE"
        );
        assert_eq!(
            tr(
                &e,
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'app'"
            ),
            "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'app'"
        );
        assert!(tr(&e, "SELECT CONCAT('a', CHAR(47), 'b')").contains("chr(( 47 )::int)"), "{}", tr(&e, "SELECT CONCAT('a', CHAR(47), 'b')"));
        assert!(tr(&e, "SELECT CAST(x AS CHAR) FROM t").contains("AS text") || !tr(&e, "SELECT CAST(x AS CHAR) FROM t").contains("chr("));
        // A negative number is one literal.
        assert_eq!(tr(&e, "INSERT INTO t (a, b) VALUES (8,-1)"), "INSERT INTO t (a, b) VALUES (8, -1)");
        assert!(tr(&e, "SELECT a -1 FROM t").starts_with("SELECT a - 1 "));
        assert!(tr(&e, "SELECT 3 - -1").starts_with("SELECT 3 - -1 AS \"3 - -1\""), "{}", tr(&e, "SELECT 3 - -1"));
        // MySQL's own columns: the relation becomes a derived table that has them.
        let got = tr(
            &e,
            "SELECT TABLE_NAME, ENGINE FROM information_schema.tables WHERE TABLE_SCHEMA = 'app'",
        );
        assert!(got.contains("'InnoDB' END AS engine"), "{got}");
        assert!(got.ends_with("FROM information_schema.tables) AS tables WHERE table_catalog = 'app'"), "{got}");
        let got = tr(&e, "SELECT t.engine FROM information_schema.tables t WHERE t.table_name = 'x'");
        assert!(got.ends_with("FROM information_schema.tables) t WHERE t.table_name = 'x'"), "{got}");
    }

    #[test]
    fn found_rows_query() {
        let e = env();
        let tokens = lex(
            b"SELECT SQL_CALC_FOUND_ROWS * FROM t WHERE a = 1 ORDER BY a LIMIT 10",
            Mode::default(),
        )
        .unwrap();
        let f = translate(b"", tokens, &e, false).unwrap();
        assert_eq!(
            f.statements[0],
            "SELECT * FROM t WHERE a = 1 ORDER BY a NULLS FIRST LIMIT 10"
        );
        assert_eq!(
            f.found_rows.as_deref(),
            Some("SELECT count(*) FROM (SELECT * FROM t WHERE a = 1) AS found_rows")
        );
    }

    #[test]
    fn the_returning_of_an_insert_id_is_taken_back() {
        let mut f = Forward {
            statements: vec![format!("INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET a = 1 RETURNING {}", ident_sql("Id"))],
            kind: Kind::Insert { auto: Some("Id".into()), supplied: Some(("t".into(), "Id".into())), changes: Some("t".into()) },
            found_rows: None,
            params: 0,
            deferred: Vec::new(),
            system: Vec::new(),
        };
        for _ in 0..2 {
            f.without_id();
            assert_eq!(f.statements, ["INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET a = 1"]);
            assert!(matches!(&f.kind, Kind::Insert { auto: None, supplied: Some((_, column)), .. } if column == "Id"));
        }
    }

    #[test]
    fn inserts() {
        let e = env();
        assert_eq!(
            tr(&e, "INSERT INTO t (a, b) VALUES (1, 'x'), (2, 'y')"),
            "INSERT INTO t (a, b) VALUES (1, 'x'), (2, 'y')"
        );
        assert_eq!(
            tr(&e, "INSERT t SET a = 1, b = 'x'"),
            "INSERT INTO t (a, b) VALUES (1, 'x')"
        );
        assert_eq!(
            tr(&e, "INSERT IGNORE INTO t (a) VALUES (1)"),
            "INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING"
        );
        assert_eq!(
            tr(
                &e,
                "INSERT INTO t (a, b) VALUES (1, 2) ON DUPLICATE KEY UPDATE b = VALUES(b), c = c + 1"
            ),
            "INSERT INTO t (a, b) VALUES (1, 2) ON CONFLICT DO UPDATE SET b = excluded.b, c = c + 1"
        );
        assert_eq!(
            tr(
                &e,
                "INSERT INTO t (a, b) VALUES (1, 2) AS new ON DUPLICATE KEY UPDATE b = new.b"
            ),
            "INSERT INTO t (a, b) VALUES (1, 2) ON CONFLICT DO UPDATE SET b = excluded.b"
        );
        assert_eq!(
            tr(&e, "INSERT INTO t (a) VALUES (x'00ff')"),
            r"INSERT INTO t (a) VALUES ('\x00ff'::bytea)"
        );
    }

    #[test]
    fn updates_and_deletes() {
        let e = env();
        assert_eq!(
            tr(&e, "UPDATE t SET a = 1 WHERE b = 2"),
            "UPDATE t SET a = 1 WHERE (b = 2)"
        );
        assert_eq!(
            tr(
                &e,
                "UPDATE a JOIN b ON a.id = b.id SET a.x = b.y WHERE b.z = 1"
            ),
            "UPDATE a SET x = b.y FROM b WHERE (a.id = b.id) AND (b.z = 1)"
        );
        assert_eq!(
            tr(&e, "DELETE FROM t WHERE a = 1"),
            "DELETE FROM t WHERE a = 1"
        );
        assert_eq!(
            tr(&e, "DELETE a FROM a JOIN b ON a.id = b.id WHERE b.z = 1"),
            "DELETE FROM a USING b WHERE (a.id = b.id) AND (b.z = 1)"
        );
    }

    /// Mutation: sent as a query, the join and the LIMIT went to the engine
    /// as MySQL writes them.
    #[test]
    fn a_write_behind_a_with_is_the_write_with_its_ctes() {
        let e = env();
        let with = "WITH n AS (SELECT 1 AS id)";
        let kind = |sql: &str| translate(sql.as_bytes(), lex(sql.as_bytes(), Mode::default()).unwrap(), &e, true).unwrap().kind;
        for (sql, end) in [
            ("UPDATE t JOIN n ON t.id = n.id SET t.v = 2", " UPDATE t SET v = 2 FROM n WHERE (t.id = n.id)"),
            ("UPDATE n JOIN t ON t.id = n.id SET t.v = 2", " UPDATE t SET v = 2 FROM n WHERE (t.id = n.id)"),
            ("UPDATE n LEFT JOIN t AS x ON x.id = n.id SET x.v = 2", " UPDATE t AS x SET v = 2 FROM n WHERE (x.id = n.id)"),
            ("DELETE t FROM t JOIN n ON t.id = n.id", " DELETE FROM t USING n WHERE (t.id = n.id)"),
            ("DELETE FROM x USING t AS x JOIN n ON x.id = n.id", " DELETE FROM t AS x USING n WHERE (x.id = n.id)"),
            ("DELETE FROM t WHERE id IN (SELECT id FROM n)", " DELETE FROM t WHERE id IN (SELECT id FROM n)"),
        ] {
            let sql = format!("{with} {sql}");
            let got = tr(&e, &sql);
            assert!(got.starts_with("WITH n AS (SELECT ") && got.ends_with(end), "{got}");
            assert_eq!(kind(&sql), Kind::Write, "{sql}");
        }
        assert_eq!(kind(&format!("{with} SELECT id FROM n")), Kind::Query);
        // Mutation: judged by the statement's first name, the table a CTE
        // hides was written through an alias or as the joined side.
        for sql in [
            "UPDATE n SET id = 2",
            "UPDATE n AS x SET x.id = 2",
            "UPDATE t JOIN n ON t.id = n.id SET n.id = 5",
            "UPDATE t LEFT JOIN n x ON t.id = x.id SET x.id = 5",
            "UPDATE n JOIN t ON t.id = n.id SET n.id = 5",
            "DELETE FROM n",
            "DELETE x FROM n AS x WHERE x.id = 1",
            "DELETE x FROM n AS x JOIN t ON t.id = x.id",
            "DELETE FROM x USING n AS x WHERE x.id = 1",
        ] {
            assert_eq!(err(&e, &format!("{with} {sql}")).code, 1288, "{sql}");
        }
        // Two statements, the second over what the first wrote.
        assert_eq!(err(&e, &format!("{with} UPDATE t LEFT JOIN n ON t.id = n.id SET t.v = n.id")).code, 1235);
        for join in ["JOIN", "LEFT JOIN"] {
            assert_eq!(err(&e, &format!("UPDATE a {join} b ON a.id = b.id SET a.x = 1, b.x = 2")).code, 1235, "{join}");
        }
        // Mutation: the rows without a match were written a's column.
        assert_eq!(tr(&e, "UPDATE a LEFT JOIN b ON a.id = b.id SET b.x = 5"), "UPDATE b SET x = 5 FROM a WHERE (a.id = b.id)");
        assert_eq!(err(&e, "DELETE a FROM a JOIN b USING (id)").code, 1235);
    }

    fn env_with_tables() -> TestEnv {
        let e = env();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for sql in [
            "CREATE TABLE a (id INT PRIMARY KEY, x INT)",
            "CREATE TABLE b (id INT PRIMARY KEY, x INT)",
            "CREATE TABLE line (o INT, n INT, PRIMARY KEY (o, n))",
            "CREATE TABLE uni (k INT NOT NULL, x INT, UNIQUE (k))",
            "CREATE TABLE heap (id INT, x INT)",
        ] {
            let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap();
            let reply = rt.block_on(crate::core::rql::executor::execute(purpose, e.database.clone()));
            assert_ne!(reply.first(), Some(&3), "{}", String::from_utf8_lossy(&reply));
        }
        e
    }

    /// Mutation: a subquery that calls the table by its name alone reads
    /// `x.a` off the row outside it, and takes whichever row comes first.
    #[test]
    fn a_limited_write_keeps_its_alias() {
        let e = env_with_tables();
        for (sql, expected) in [
            (
                "UPDATE a AS z SET z.x = 9 WHERE z.x = 1 ORDER BY z.id DESC LIMIT 1",
                "UPDATE a AS z SET x = 9 WHERE (z.id IN (SELECT z.id FROM a AS z WHERE z.x = 1 ORDER BY z.id DESC",
            ),
            ("UPDATE a z SET x = 9 LIMIT 2", "UPDATE a z SET x = 9 WHERE (z.id IN (SELECT z.id FROM a AS z LIMIT 2"),
            ("DELETE FROM a AS z ORDER BY z.id DESC LIMIT 1", "DELETE FROM a AS z WHERE z.id IN (SELECT z.id FROM a AS z ORDER BY z.id DESC"),
            ("DELETE z FROM a z WHERE z.x = 1 LIMIT 1", "DELETE FROM a z WHERE z.id IN (SELECT z.id FROM a AS z WHERE z.x = 1 LIMIT 1"),
            ("DELETE FROM a WHERE a.x = 1 LIMIT 1", "DELETE FROM a WHERE id IN (SELECT id FROM a WHERE a.x = 1 LIMIT 1"),
        ] {
            let got = tr(&e, sql);
            assert!(got.starts_with(expected), "{sql}: {got}");
        }
    }

    /// Mutation: every `b.` of a subquery over its own `b` as NULL, which
    /// passed over the rows without a match.
    #[test]
    fn the_rows_without_a_match_keep_their_subqueries() {
        let e = env();
        let second = |rest: &str| {
            let all = tr(&e, &format!("UPDATE a LEFT JOIN b ON a.id = b.aid SET {rest}"));
            all.split_once("; ").unwrap().1.to_string()
        };
        for (rest, kept) in [
            ("a.x = 1 WHERE EXISTS (SELECT 1 FROM b WHERE b.flag = 1)", "b.flag = 1"),
            ("a.x = 1 WHERE a.id < (SELECT MAX(b.aid) FROM b)", "MAX(b.aid)"),
            ("a.x = (SELECT MAX(b.id) FROM b)", "MAX(b.id)"),
            ("a.x = 1 WHERE a.id IN (SELECT c.id FROM c UNION SELECT b.id FROM b)", "SELECT b.id"),
        ] {
            let got = second(rest);
            assert!(got.contains(kept) && !got.contains("NULL"), "{rest}: {got}");
        }
        for (rest, gone) in [
            ("a.x = b.v WHERE b.flag IS NULL", "b.v"),
            ("a.x = 1 WHERE EXISTS (SELECT 1 FROM c WHERE c.id = b.id)", "b.id"),
            ("a.x = 1 WHERE a.id IN (SELECT b.id FROM b UNION SELECT c.id FROM c WHERE c.v = b.v)", "b.v"),
        ] {
            let got = second(rest);
            assert!(!got.contains(gone) && got.contains("NULL"), "{rest}: {got}");
        }
        let hidden = "UPDATE a LEFT JOIN b ON a.id = b.aid SET a.x = 1 WHERE EXISTS (SELECT 1 FROM (b JOIN c ON b.id = c.id) WHERE b.v = 1)";
        assert_eq!(err(&e, hidden).code, 1235);
    }

    /// Mutation: each value sent on as written, which the engine reads off
    /// the old row.
    #[test]
    fn a_set_list_is_assigned_from_left_to_right() {
        let e = env_with_tables();
        for (sql, expected) in [
            ("UPDATE uni SET x = x + 1, k = x", "UPDATE uni SET x = x + 1, k = ((x + 1)::INTEGER)"),
            ("UPDATE uni AS u SET u.x = ?, k = u.x * 2", "UPDATE uni AS u SET x = $1, k = (($1)::INTEGER) * 2"),
            // No such table: its type is not known.
            ("UPDATE t SET p = p + 1, q = p, r = q", "UPDATE t SET p = p + 1, q = (p + 1), r = ((p + 1))"),
            // Read before it is assigned, by another name, as a word.
            ("UPDATE t SET p = q, q = 1", "UPDATE t SET p = q, q = 1"),
            ("UPDATE t SET p = 1, q = p(2)", "UPDATE t SET p = 1, q = p(2)"),
        ] {
            assert_eq!(tr(&e, sql), expected, "{sql}");
        }
        let params = |sql: &str| translate(sql.as_bytes(), lex(sql.as_bytes(), Mode::default()).unwrap(), &e, true).unwrap().params;
        assert_eq!(params("UPDATE uni SET x = ?, k = x WHERE k = ?"), 2);
        // A boolean column is one where it is a condition, and the number it
        // was given elsewhere.
        let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(
            "CREATE TABLE flags (id INT PRIMARY KEY, a BOOLEAN, b BOOLEAN, n INT, label VARCHAR(9))",
        )
        .unwrap();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let reply = rt.block_on(crate::core::rql::executor::execute(purpose, e.database.clone()));
        assert_ne!(reply.first(), Some(&3), "{}", String::from_utf8_lossy(&reply));
        let read = |list: &str| {
            let sql = format!("UPDATE flags SET {list}");
            let tokens = assigned_in_order(lex(sql.as_bytes(), Mode::default()).unwrap(), &e).unwrap();
            render(&tokens).unwrap().split_once(", ").unwrap().1.replace(' ', "")
        };
        const TRUTH: &str = "((1)::BOOLEAN)";
        for (rest, expected) in [
            ("label = IF(a, 'on', 'off')", format!("label=IF({TRUTH},'on','off')")),
            ("label = IF((flags.a), 'on', 'off')", format!("label=IF(({TRUTH}),'on','off')")),
            ("b = NOT a", format!("b=NOT{TRUTH}")),
            ("b = NOT (a)", format!("b=NOT({TRUTH})")),
            ("b = !a", format!("b=!{TRUTH}")),
            ("b = a AND n > 1", format!("b={TRUTH}ANDn>1")),
            ("b = n > 1 OR a", format!("b=n>1OR{TRUTH}")),
            ("b = a IS NOT TRUE", format!("b={TRUTH}ISNOTTRUE")),
            ("n = CASE WHEN a THEN 1 ELSE 2 END", format!("n=CASEWHEN{TRUTH}THEN1ELSE2END")),
            ("n = CASE b WHEN a THEN 1 END", "n=CASEbWHEN(1)THEN1END".to_string()),
            ("b = a", "b=(1)".to_string()),
            ("n = a + 1", "n=(1)+1".to_string()),
            ("label = IF(a = 1, 'on', 'off')", "label=IF((1)=1,'on','off')".to_string()),
            ("b = NOT a = 1", "b=NOT(1)=1".to_string()),
            ("b = 1 = a AND n > 1", "b=1=(1)ANDn>1".to_string()),
            ("b = n BETWEEN 0 AND a", "b=nBETWEEN0AND(1)".to_string()),
            ("b = n BETWEEN a AND 5", "b=nBETWEEN(1)AND5".to_string()),
            ("b = a AND n BETWEEN 1 AND 5", format!("b={TRUTH}ANDnBETWEEN1AND5")),
            ("b = n BETWEEN 1 AND 5 AND a", format!("b=nBETWEEN1AND5AND{TRUTH}")),
            ("b = n BETWEEN 1 AND 5 && a", format!("b=nBETWEEN1AND5&&{TRUTH}")),
            ("b = (n BETWEEN 1 AND 5) AND a", format!("b=(nBETWEEN1AND5)AND{TRUTH}")),
            ("label = IF(a AND n BETWEEN 1 AND 5, 'on', 'off')", format!("label=IF({TRUTH}ANDnBETWEEN1AND5,'on','off')")),
        ] {
            assert_eq!(read(&format!("a = 1, {rest}")), expected, "{rest}");
        }
        // One given a condition is that condition where it is read as one.
        for (given, cast) in [
            ("NOT (n > 5)", false),
            ("!(n > 5)", false),
            ("(n > 5)", false),
            ("(n > 5) AND (id < 3)", false),
            ("n BETWEEN 1 AND 5", false),
            ("label LIKE ('x%')", false),
            ("IF(n > 5, 1, 0)", true),
            ("CASE WHEN n > 5 THEN 1 ELSE 0 END", true),
            ("n + (id > 1)", true),
            ("(((0)))", true),
            ("(SELECT 1 FROM b WHERE x = 1)", true),
            ("(SELECT 1 FROM b WHERE x = 1) = 1", false),
        ] {
            let got = read(&format!("a = {given}, label = IF(a, 'on', 'off')"));
            let held = format!("({given})").replace(' ', "");
            let held = if cast { format!("({held}::BOOLEAN)") } else { held };
            assert!(got.ends_with(&format!("label=IF({held},'on','off')")), "{given}: {got}");
        }
        assert!(read("a = 0, b = NOT a, label = IF(b, 'on', 'off')").ends_with("label=IF((NOT((0)::BOOLEAN)),'on','off')"));
        assert!(tr(&e, "UPDATE flags SET a = ?, label = IF(a, 'on', 'off')").replace(' ', "").contains("(CASEWHEN(($1)::BOOLEAN)THEN"));
        // ON DUPLICATE KEY UPDATE is assigned so too; the row proposed is
        // read as it was written.
        for (list, expected) in [
            ("x = x + 1, k = x", "x = x + 1, k = ((x + 1)::INTEGER)"),
            ("uni.x = VALUES(x), k = uni.x + 1", "x = excluded.x, k = ((excluded.x)::INTEGER) + 1"),
            ("x = 7, k = VALUES(x)", "x = 7, k = excluded.x"),
            ("k = x, x = 7", "k = x, x = 7"),
        ] {
            let got = tr(&e, &format!("INSERT INTO uni (k, x) VALUES (1, 5) ON DUPLICATE KEY UPDATE {list}"));
            assert_eq!(got.split_once(" DO UPDATE SET ").unwrap().1, expected, "{list}");
        }
        let proposed = tr(&e, "INSERT INTO uni (k, x) VALUES (1, 5) AS new ON DUPLICATE KEY UPDATE x = 7, k = new.x");
        assert!(proposed.ends_with(" DO UPDATE SET x = 7, k = excluded.x"), "{proposed}");
        assert_eq!(params("INSERT INTO uni (k, x) VALUES (?, ?) ON DUPLICATE KEY UPDATE x = ?, k = x"), 3);
        assert_eq!(err(&e, "INSERT INTO uni (k, x) VALUES (1, 5) ON DUPLICATE KEY UPDATE x = RAND(), k = x").code, 1235);
        let read = |sql: &str| {
            let tokens = lex(sql.as_bytes(), Mode::default()).unwrap();
            assigned_in_order(tokens, &e).map(|t| render(&t).unwrap())
        };
        for sql in [
            "UPDATE t SET day = 5, d = DATE_ADD(d, INTERVAL 1 DAY)",
            "UPDATE t SET date = d, n = CAST(d AS DATE), m = CONVERT(d, DATE)",
            "UPDATE t SET year = 1, n = EXTRACT(YEAR FROM d), m = TIMESTAMPDIFF(YEAR, d, d)",
            // The subquery's own column; a joined UPDATE has no order.
            "UPDATE t SET x = 1, y = (SELECT MAX(x) FROM b)",
            "UPDATE a JOIN b ON a.id = b.id SET a.x = 1, a.id = a.x",
            "UPDATE t SET x = 1, y = (SELECT MAX(x) FROM (SELECT id AS x FROM b) q)",
            // Words, not columns.
            "UPDATE t SET end = 1, n = CASE WHEN d THEN 1 END",
            "UPDATE t SET `and` = 1, n = d AND m",
        ] {
            assert_eq!(read(sql).unwrap(), render(&lex(sql.as_bytes(), Mode::default()).unwrap()).unwrap(), "{sql}");
        }
        assert!(read("UPDATE t SET day = 5, d = DATE_ADD(d, INTERVAL day DAY)").unwrap().contains("INTERVAL (5) DAY"));
        for sql in [
            "UPDATE t SET p = RAND(), q = p",
            "UPDATE t SET p = DEFAULT, q = p",
            "UPDATE t SET p = 1, q = (SELECT MAX(x) FROM b WHERE b.id = t.p)",
        ] {
            assert_eq!(err(&e, sql).code, 1235, "{sql}");
        }
    }

    /// Mutation: the setting kept and shown, and no write refused.
    #[test]
    fn safe_updates_want_a_key() {
        let e = TestEnv { safe: true, ..env_with_tables() };
        let code = |sql: &str, prepared: bool| {
            let tokens = lex(sql.as_bytes(), Mode::default()).unwrap();
            translate(sql.as_bytes(), tokens, &e, prepared).err().map(|e| e.code)
        };
        for sql in [
            "UPDATE a SET x = 1",
            "UPDATE a SET x = 1 WHERE x = 2",
            "DELETE FROM a",
            "DELETE FROM a WHERE 1 = 1",
            "DELETE FROM line WHERE n = 1",
            "UPDATE heap SET x = 1 WHERE id = 1",
        ] {
            assert_eq!(code(sql, false), Some(1175), "{sql}");
            // Asked as it is executed (`Prepared::keyless`).
            assert_eq!(code(sql, true), None, "{sql}");
        }
        for sql in [
            "UPDATE a SET x = 1 WHERE id = 2",
            "UPDATE a SET x = 1 LIMIT 5",
            "DELETE FROM line WHERE o = 1",
            "DELETE FROM uni WHERE k IN (1, 2)",
            "DELETE a FROM a JOIN b ON a.id = b.id",
            "SELECT x FROM a",
            "INSERT INTO a VALUES (1, 2)",
        ] {
            assert_eq!(code(sql, false), None, "{sql}");
        }
        let off = TestEnv { safe: false, ..e };
        assert_eq!(tr(&off, "DELETE FROM a"), "DELETE FROM a");
    }

    /// Mutation: `rewrite_delete` finds its target by any identifier of the
    /// FROM, and joins by USING where no ON stands: other rows, or all.
    #[test]
    fn a_joined_write_keeps_its_conditions() {
        let e = env_with_tables();
        for from in [
            "a LEFT JOIN b ON a.id = b.id WHERE b.id IS NULL",
            "a RIGHT JOIN b ON a.id = b.id",
            "a LEFT JOIN b ON a.id = b.id WHERE b.x = ?",
            "a NATURAL JOIN b",
            "a JOIN b USING (id)",
            "a, b JOIN heap ON b.id = heap.id WHERE a.id = b.id",
        ] {
            for sql in [format!("DELETE a FROM {from}"), format!("DELETE FROM a USING {from}")] {
                // One statement: its reads and its write are of one moment.
                let got = tr(&e, &sql);
                assert!(got.starts_with("DELETE FROM a WHERE id IN (SELECT a.id FROM a") && !got.contains("; "), "{sql}: {got}");
                assert_eq!(got.contains("$1"), sql.contains('?'), "{sql}: {got}");
            }
        }
        for (sql, start) in [
            (
                "DELETE l FROM line l LEFT JOIN b ON l.o = b.id WHERE b.x = 1",
                "DELETE FROM line WHERE (o, n) IN (SELECT l.o, l.n FROM line l LEFT JOIN ",
            ),
            ("DELETE uni FROM uni LEFT JOIN b ON uni.k = b.id", "DELETE FROM uni WHERE k IN (SELECT uni.k FROM uni LEFT JOIN "),
            // The one called `a`, not the table `a` that is called `z`.
            ("DELETE a FROM a z JOIN a ON z.x = a.x AND z.id < a.id", "DELETE FROM a WHERE id IN (SELECT a.id FROM a z JOIN a ON "),
            ("DELETE FROM a USING a z JOIN a ON z.x = a.x AND z.id < a.id", "DELETE FROM a WHERE id IN (SELECT a.id FROM a z JOIN a ON "),
            ("DELETE b FROM a JOIN b ON a.id = b.id", "DELETE FROM b WHERE id IN (SELECT b.id FROM a JOIN b ON "),
        ] {
            let got = tr(&e, sql);
            assert!(got.starts_with(start), "{sql}: {got}");
        }
        for (sql, expected) in [
            ("DELETE FROM a USING a JOIN b ON a.id = b.id", "DELETE FROM a USING b WHERE (a.id = b.id)"),
            ("DELETE a FROM a CROSS JOIN b WHERE a.id = b.id", "DELETE FROM a USING b WHERE (a.id = b.id)"),
            ("DELETE z FROM a z CROSS JOIN b WHERE z.id = b.id AND b.x = ?", "DELETE FROM a z USING b WHERE (z.id = b.id AND b.x = $1)"),
            ("DELETE z FROM a z JOIN a ON z.x = a.x AND z.id > a.id", "DELETE FROM a z USING a WHERE (z.x = a.x AND z.id > a.id)"),
            // No key: the list as the engine's own form.
            (
                "DELETE h FROM heap h JOIN b, a WHERE h.id = b.id AND b.id = a.id",
                "DELETE FROM heap h USING b, a WHERE (h.id = b.id AND b.id = a.id)",
            ),
            (
                "DELETE heap FROM heap, b JOIN a ON a.id = b.id WHERE heap.id = b.id",
                "DELETE FROM heap USING b, a WHERE (a.id = b.id) AND (heap.id = b.id)",
            ),
            ("UPDATE a z JOIN b ON z.id = b.id SET z.x = b.x", "UPDATE a z SET x = b.x FROM b WHERE (z.id = b.id)"),
            ("UPDATE a JOIN b ON a.id = b.id SET b.x = 1", "UPDATE b SET x = 1 FROM a WHERE (a.id = b.id)"),
        ] {
            assert_eq!(tr(&e, sql), expected, "{sql}");
        }
        for (sql, code) in [
            ("UPDATE a JOIN b ON a.id = b.id SET a.x = 1, b.x = 1", 1235),
            ("UPDATE a STRAIGHT_JOIN b ON a.id = b.id SET a.x = 1", 1235),
            ("UPDATE a NATURAL JOIN b SET a.x = 1", 1235),
            ("UPDATE a RIGHT JOIN b ON a.id = b.id SET a.x = 1", 1235),
            ("UPDATE a, b SET a.x = 1 WHERE a.id = b.id", 1235),
            ("UPDATE a PARTITION (p0) SET x = 1", 1235),
            ("DELETE FROM a PARTITION (p0) WHERE id = 1", 1235),
            ("DELETE a FROM a PARTITION (p0) JOIN b ON a.id = b.id", 1235),
            // A table with an alias is called by it alone.
            ("DELETE a FROM a y JOIN a z ON y.x = z.x AND y.id < z.id", 1109),
            ("DELETE FROM a USING a z JOIN b ON z.id = b.id", 1109),
            ("DELETE a FROM a z WHERE z.id = 1", 1109),
            ("DELETE a FROM a z JOIN b ON z.id = b.id", 1109),
            // The USING list names the target too.
            ("DELETE FROM a USING b WHERE a.id = b.id", 1109),
            ("DELETE b FROM b z JOIN (a JOIN b ON a.id = b.id) ON z.id = a.id", 1235),
            ("DELETE b FROM heap JOIN (a JOIN b ON a.id = b.id) ON heap.id = a.id", 1235),
            ("DELETE heap FROM heap LEFT JOIN b ON heap.id = b.id", 1235),
            ("DELETE nosuch FROM a JOIN b ON a.id = b.id", 1109),
            ("DELETE x FROM a JOIN b ON a.id = b.id AND b.x = 1", 1109),
            ("DELETE a FROM a JOIN b ON a.id = b.id LIMIT 1", 1064),
            ("DELETE FROM a LIMIT 1 WHERE id = 1", 1064),
            ("TRUNCATE TABLE a, b", 1064),
        ] {
            assert_eq!(err(&e, sql).code, code, "{sql}");
        }
    }

    /// A key's DEFERRABLE is refused in every place a key is declared, never
    /// dropped. Mutation: without `no_deferral` the table forms made a key
    /// checked at once.
    #[test]
    fn a_deferred_key_is_refused() {
        let e = env();
        for sql in [
            "CREATE TABLE k (a INT, CONSTRAINT u UNIQUE (a) DEFERRABLE INITIALLY DEFERRED)",
            "CREATE TABLE k (a INT, UNIQUE KEY u (a) INITIALLY DEFERRED)",
            "CREATE TABLE k (a INT, CONSTRAINT u UNIQUE (a) NOT DEFERRABLE)",
            "CREATE TABLE k (a INT, PRIMARY KEY (a) DEFERRABLE)",
            "CREATE TABLE k (a INT UNIQUE DEFERRABLE)",
            "CREATE TABLE k (a INT CONSTRAINT u UNIQUE DEFERRABLE)",
            "CREATE TABLE k (a INT CHECK (a > 0) CONSTRAINT u UNIQUE DEFERRABLE)",
            "CREATE TABLE k (a INT REFERENCES p (id) UNIQUE DEFERRABLE)",
            "ALTER TABLE k ADD CONSTRAINT u UNIQUE (a) DEFERRABLE",
            "ALTER TABLE k ADD PRIMARY KEY (a) DEFERRABLE INITIALLY DEFERRED",
            "ALTER TABLE k ADD COLUMN b INT UNIQUE DEFERRABLE",
            "CREATE UNIQUE INDEX u ON k (a) DEFERRABLE",
        ] {
            assert_eq!(err(&e, sql).code, 1064, "{sql}");
        }
        // MySQL's own key options, a column of that name and a foreign key's.
        for sql in [
            "CREATE TABLE k (a INT, UNIQUE KEY u (a) USING BTREE COMMENT 'deferrable')",
            "CREATE TABLE k (`deferrable` INT, UNIQUE KEY u (`deferrable`))",
        ] {
            assert!(tr(&e, sql).contains("UNIQUE ("), "{sql}");
        }
        let sql = tr(&e, "CREATE TABLE k (a INT, CONSTRAINT f FOREIGN KEY (a) REFERENCES p (id) DEFERRABLE)");
        assert!(sql.contains("DEFERRABLE"), "{sql}");
    }

    /// `||` is OR: with a string for an operand it was sent as `'x' OR g`,
    /// which the engine reported as a missing column.
    #[test]
    fn pipes_beside_a_string_are_explained() {
        let e = env();
        for sql in ["SELECT 'x' || g FROM t", "INSERT INTO t SELECT g, 'x' || g FROM generate_series(1, 3) g", "SELECT a || '-' || b FROM t"] {
            let refused = err(&e, sql);
            assert_eq!(refused.code, 1064, "{sql}");
            assert!(refused.message.contains("CONCAT"), "{}", refused.message);
        }
        for sql in ["SELECT id FROM t WHERE a = 'x' || b = 'y'", "SELECT id FROM t WHERE a = 1 || b LIKE 'y'"] {
            assert!(tr(&e, sql).contains(" OR "), "{sql}");
        }
    }

    /// Mutation: the derived table's ROWs sent on, which the engine reads no
    /// tuple in.
    #[test]
    fn the_rows_of_a_values_table_are_plain() {
        let e = env();
        let sql = tr(&e, "INSERT INTO t SELECT x FROM (VALUES ROW(1), ROW(2)) v(x)");
        assert!(!sql.contains("ROW"), "{sql}");
        assert!(tr(&e, "SELECT ROW(1, 2)").contains("ROW"), "only a VALUES list's");
    }

    /// Expressions read by their column's type (`typed`). Mutations: BETWEEN's
    /// AND taken for a condition's, the function's text kept over a BLOB, a
    /// TINYINT(1) left a boolean among values.
    #[test]
    fn expressions_follow_their_columns_types() {
        let e = env();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let sql = "CREATE TABLE ty (id INT PRIMARY KEY, n INT, b BYTEA, ok BOOLEAN, s TEXT, d DATE, dt TIMESTAMP, tz TIMESTAMPTZ, amt NUMERIC(8,2))";
        let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap();
        let reply = rt.block_on(crate::core::rql::executor::execute(purpose, e.database.clone()));
        assert_ne!(reply.first(), Some(&3), "{}", String::from_utf8_lossy(&reply));
        for (sql, part) in [
            ("SELECT id FROM ty WHERE TRUE", "WHERE (1 = 1)"),
            ("SELECT id FROM ty WHERE 1", "WHERE (1 = 1)"),
            ("SELECT id FROM ty WHERE (0) OR id = 1", "WHERE ((1 = 0)) OR id = 1"),
            ("SELECT id FROM ty WHERE id BETWEEN 1 AND 5", "BETWEEN 1 AND 5"),
            ("SELECT id FROM ty WHERE id BETWEEN 1 AND 5 AND 1", "BETWEEN 1 AND 5 AND (1 = 1)"),
            ("SELECT id FROM ty WHERE id IN (1)", "id IN (1)"),
            ("SELECT id FROM ty WHERE n AND ok", "WHERE (n <> 0) AND ok"),
            ("SELECT id FROM ty WHERE ok = TRUE", "WHERE ok = 1"),
            ("SELECT id FROM ty WHERE ok IS NOT TRUE", "ok IS NOT TRUE"),
            ("SELECT CASE n WHEN 1 THEN 'a' END x FROM ty", "WHEN 1 THEN"),
            ("DELETE FROM ty WHERE 1", "WHERE (1 = 1)"),
            ("SELECT HEX(b) FROM ty", "upper(encode(b, 'hex')) AS \"HEX(b)\""),
            ("SELECT HEX(t.n) x FROM ty t", "upper(to_hex(t.n::bigint)) AS \"x\""),
            // Mutation: the hexadecimal of a cut BLOB's text form.
            ("SELECT HEX(LEFT(b, 2)) x FROM ty", "upper(encode( substr(b, 1,  2 ) , 'hex'))"),
            ("SELECT HEX(LEFT(s, 2)) x FROM ty", "convert_to("),
            ("SELECT LEFT(b, 2) x FROM ty", "substr(b, 1,  2 )"),
            ("SELECT CONCAT(ok, 'x') y FROM ty", "CONCAT((ok::int), 'x')"),
            ("SELECT IFNULL(ok, 5) y FROM ty", "coalesce((ok::int), 5)"),
            ("SELECT IF(ok, 1, 2) y FROM ty", "WHEN ok THEN 1"),
            ("SELECT id FROM ty WHERE d LIKE '2026%'", "(d::text) LIKE"),
            ("SELECT id FROM ty WHERE ty.amt NOT LIKE '1%'", "(ty.amt::text) NOT LIKE"),
            ("SELECT id FROM ty WHERE dt LIKE '2026%'", "(dt::text) LIKE"),
            ("SELECT id FROM ty WHERE tz LIKE '2026%'", "to_char(tz, 'YYYY-MM-DD HH24:MI:SS') LIKE"),
            ("SELECT id FROM ty WHERE s LIKE 'a%'", "WHERE s LIKE 'a%'"),
            // Mutations: the text `\x…` of a BLOB encoded, SHA2's 0 read as
            // no length, an odd digit dropped.
            ("SELECT TO_BASE64(b) x FROM ty", "encode(b, 'base64') AS \"x\""),
            ("SELECT TO_BASE64(s) x FROM ty", "encode(convert_to((s)::text, 'UTF8'), 'base64')"),
            ("SELECT SHA2(b, 0) x FROM ty", "encode(sha256(b), 'hex')"),
            ("SELECT SHA2('a', 512) x", "encode(sha512(convert_to(('a')::text, 'UTF8')), 'hex')"),
            ("SELECT SHA2('a', 7) x", "CAST(NULL AS text)"),
            ("SELECT BIN(5) x", "'101'"),
            ("SELECT BIN(n) x FROM ty", "'v', '1111')"),
            ("SELECT UNHEX('141') x", "decode('0141', 'hex')"),
            ("SELECT UNHEX('4g') x", "CAST(NULL AS bytea)"),
            ("SELECT FIND_IN_SET('b', 'a,b') x", "array_position(string_to_array(('a,b')::text, ','), ('b')::text)"),
            ("SELECT CURRENT_ROLE() x", "'NONE'"),
        ] {
            let got = tr(&e, sql);
            assert!(got.contains(part), "{sql}: {got}");
        }
    }

    /// The next id for NULL and 0 in the AUTO_INCREMENT column, a dump's BIT
    /// bytes as their number. Mutations: comparing the slot with the wrong
    /// item, reading `_binary '5'` in a BIT column as the digit.
    #[test]
    fn insert_values_are_read_as_their_column_reads_them() {
        let e = env();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for sql in [
            "CREATE TABLE iv_a (id SERIAL PRIMARY KEY, v INT)",
            "CREATE TABLE iv_b (id INT PRIMARY KEY, bits BIGINT, ok BOOLEAN, CONSTRAINT mysql_bit__bits CHECK (bits >= 0 AND bits <= 255))",
        ] {
            let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap();
            let reply = rt.block_on(crate::core::rql::executor::execute(purpose, e.database.clone()));
            assert_ne!(reply.first(), Some(&3), "{sql}: {}", String::from_utf8_lossy(&reply));
        }
        let got = tr(&e, "INSERT INTO iv_a (id, v) VALUES (NULL, 0), (0, NULL), (7, 1)");
        assert!(got.contains("(DEFAULT, 0), (DEFAULT, NULL), (7, 1)"), "{got}");
        let got = tr(&e, "INSERT INTO iv_a VALUES (NULL, 1)");
        assert!(got.contains("(DEFAULT, 1)"), "{got}");
        let got = tr(&e, "INSERT INTO iv_a SET v = 0, id = 0");
        assert!(got.contains("(0, DEFAULT)"), "{got}");
        let got = tr(&e, "INSERT INTO iv_b VALUES (1, _binary '5', _binary '\\0'), (2, 0x0102, 1)");
        assert!(got.contains("(1, 53, 0), (2, 258, 1)"), "{got}");
        let slots = |sql: &str| auto_increment_parameters(&lex(sql.as_bytes(), Mode::default()).unwrap(), &e);
        assert_eq!(slots("INSERT INTO iv_a (v, id) VALUES (?, ?), (?, ?)"), [1, 3]);
        assert_eq!(slots("INSERT INTO iv_a VALUES (?, ?)"), [0]);
        assert_eq!(slots("INSERT INTO iv_a (v) VALUES (?)"), Vec::<usize>::new());
        assert_eq!(slots("INSERT INTO iv_a SET v = ?, id = ?"), [1]);
        assert_eq!(slots("SELECT ?"), Vec::<usize>::new());
    }

    #[test]
    fn create_table() {
        let e = env();
        let sql = "CREATE TABLE IF NOT EXISTS `Users` (
            `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
            `Email` VARCHAR(255) NOT NULL COMMENT 'login',
            `active` TINYINT(1) NOT NULL DEFAULT 1,
            `role` ENUM('admin','user') DEFAULT 'user',
            `created_at` TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
            `bio` LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci,
            PRIMARY KEY (`id`),
            UNIQUE KEY `users_email_unique` (`email`),
            KEY `idx_created` (`created_at`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci";
        // A column's own `_ci` collation is the engine's case- and
        // accent-insensitive one; the table's `COLLATE=` default is not
        // applied (mysqldump writes it on every table).
        let out = tr(&e, sql);
        assert_eq!(
            out,
            "CREATE TABLE IF NOT EXISTS users (id bigserial NOT NULL, CONSTRAINT mysql_range__id CHECK (id >= 0), email varchar(255) NOT NULL, \
             active boolean NOT NULL DEFAULT 1, role varchar(5) DEFAULT 'user', CONSTRAINT mysql_enum__role CHECK (role IN ('admin', 'user')), \
             created_at timestamptz NULL DEFAULT CURRENT_TIMESTAMP, bio text COLLATE rdb_ci_ai, PRIMARY KEY (id), \
             CONSTRAINT users__users_email_unique UNIQUE (email)); \
             CREATE INDEX IF NOT EXISTS users__idx_created ON users (created_at); \
             COMMENT ON COLUMN users.email IS 'login'; \
             CREATE TABLE IF NOT EXISTS __rdb_mysql_names (id text PRIMARY KEY, tbl text NOT NULL, col text NOT NULL, shown text NOT NULL); \
             INSERT INTO __rdb_mysql_names (id, tbl, col, shown) VALUES ('users.email', 'users', 'email', 'Email') \
             ON CONFLICT (id) DO UPDATE SET shown = excluded.shown; \
             CREATE TABLE IF NOT EXISTS __rdb_mysql_types (id text PRIMARY KEY, tbl text NOT NULL, col text NOT NULL, decl text NOT NULL, engine text NOT NULL); \
             INSERT INTO __rdb_mysql_types (id, tbl, col, decl, engine) VALUES ('users.id', 'users', 'id', 'bigint unsigned', 'bigint'), \
             ('users.role', 'users', 'role', 'enum(''admin'',''user'')', 'varchar(5)'), \
             ('users.bio', 'users', 'bio', 'longtext', 'text') \
             ON CONFLICT (id) DO UPDATE SET decl = excluded.decl, engine = excluded.engine",
            "`Email`'s spelling is recorded for SELECT *"
        );
        // A FULLTEXT key is the engine's full-text index (`fulltext`); a
        // parser plugin is refused.
        assert_eq!(
            tr(&e, "CREATE TABLE t (a TEXT, FULLTEXT KEY f (a))"),
            "CREATE TABLE t (a text); \
             CREATE INDEX t__f ON t USING gin (to_tsvector('simple', coalesce(a, '')))"
        );
        assert_eq!(
            err(&e, "CREATE TABLE t (a TEXT, FULLTEXT KEY f (a) WITH PARSER ngram)").code,
            1235
        );
        // ON UPDATE CURRENT_TIMESTAMP: the column, and its record.
        let created = tr(
            &e,
            "CREATE TABLE t (a INT, b TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP(6))",
        );
        assert!(
            created
                .starts_with("CREATE TABLE t (a integer, b timestamptz DEFAULT CURRENT_TIMESTAMP)"),
            "{created}"
        );
        assert!(
            created.contains("CREATE TABLE IF NOT EXISTS __rdb_mysql_on_update"),
            "{created}"
        );
        assert!(created.contains("VALUES ('t.b', 't', 'b')"), "{created}");
        assert_eq!(
            err(&e, "CREATE TABLE t (a TIMESTAMP ON UPDATE NULL)").code,
            1235
        );
    }

    #[test]
    fn alter_table() {
        let e = env();
        assert_eq!(
            tr(
                &e,
                "ALTER TABLE t ADD COLUMN c INT NOT NULL DEFAULT 0 AFTER b, ADD INDEX ic (c), ENGINE=InnoDB"
            ),
            "ALTER TABLE t ADD COLUMN c integer NOT NULL DEFAULT 0; CREATE INDEX t__ic ON t (c)"
        );
        assert_eq!(
            tr(&e, "ALTER TABLE t MODIFY c BIGINT NULL"),
            "ALTER TABLE t ALTER COLUMN c TYPE bigint; ALTER TABLE t ALTER COLUMN c DROP NOT NULL"
        );
        // The end of a phpMyAdmin dump. Mutation: `TYPE serial`, which makes
        // the column no sequence.
        let numbered = tr(&e, "ALTER TABLE t MODIFY id INT NOT NULL AUTO_INCREMENT");
        assert!(
            numbered.starts_with(
                "ALTER TABLE t ALTER COLUMN id TYPE integer; ALTER TABLE t ALTER COLUMN id SET NOT NULL; \
                 ALTER TABLE t ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY"
            ),
            "{numbered}"
        );
        // A key in the definition is made; a default's text is no key.
        assert_eq!(
            tr(&e, "ALTER TABLE t MODIFY c INT NOT NULL UNIQUE"),
            "ALTER TABLE t ALTER COLUMN c TYPE integer; ALTER TABLE t ALTER COLUMN c SET NOT NULL; ALTER TABLE t ADD UNIQUE (c)"
        );
        assert!(!tr(&e, "ALTER TABLE t MODIFY c VARCHAR(20) DEFAULT 'a UNIQUE b'").contains("ADD UNIQUE"));
        // Mutation: a default cut at a word inside its quotes.
        assert_eq!(default_value(" DEFAULT 'it''s NOT NULL' NOT NULL"), Some("'it''s NOT NULL'"));
        assert_eq!(default_value(" NOT NULL DEFAULT 5 UNIQUE"), Some("5"));
        assert_eq!(default_value(" NOT NULL"), None);
        assert_eq!(tr(&e, "RENAME TABLE a TO b"), "ALTER TABLE a RENAME TO b");
        assert_eq!(
            tr(&e, "DROP TABLE IF EXISTS a, `b`"),
            "DROP TABLE IF EXISTS a; DROP TABLE IF EXISTS b"
        );
    }
}

//! T-SQL, rewritten into the dialect the engine speaks.
//!
//! **Batches.** A T-SQL batch is statements one after another, with `;`
//! optional. [`parse_batch`] finds where each ends by where the next one
//! starts, and builds the control flow (IF/ELSE, BEGIN…END, TRY…CATCH,
//! WHILE) the session runs.
//!
//! **Names.** SQL Server's default collation compares names
//! case-insensitively; names are folded to lower case as for MySQL, and
//! `dbo.` is the engine's one schema. A column is named in a result as it was
//! written in the select list.
//!
//! **`+`.** T-SQL's `+` concatenates strings and adds numbers, by the
//! operands' types. It is sent as `||` when one side is plainly a string (a
//! literal, a string function, a string parameter or variable); two string
//! columns added together are refused by the engine rather than guessed at.

use std::collections::HashMap;
use std::rc::Rc;

use rclite::Arc;

mod whole;
pub(crate) mod with_write;

use super::catalog::{self, Extras};
use super::lex::{Tok, Token, matching_paren, split_commas};
use crate::core::database::Database;
use crate::sqlcompat::{
    Given, call, find_top, ident_sql, is_keyword_before_paren, key_items, key_operand, kw, literal_str, quote_ident, render_text, wrap,
};

/// A local variable's, or a function's, value.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Value {
    Null,
    Int(i64),
    /// A decimal, as text.
    Num(String),
    Str(String),
    Bytes(Vec<u8>),
}

impl Value {
    pub(crate) fn token(&self) -> Token {
        match self {
            Value::Null => Token::word("NULL"),
            Value::Int(n) => Token::new(Tok::Num(n.to_string())),
            Value::Num(n) => Token::new(Tok::Num(n.clone())),
            Value::Str(s) => Token::new(Tok::Str(s.as_bytes().to_vec())),
            Value::Bytes(b) => Token::new(Tok::Hex(b.clone())),
        }
    }

    pub(crate) fn text(&self) -> Option<String> {
        match self {
            Value::Null => None,
            Value::Int(n) => Some(n.to_string()),
            Value::Num(n) | Value::Str(n) => Some(n.clone()),
            Value::Bytes(b) => Some(String::from_utf8_lossy(b).into_owned()),
        }
    }

    fn is_string(&self) -> bool {
        matches!(self, Value::Str(_))
    }
}

/// An error in SQL Server's terms.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct TsqlError {
    pub(crate) number: i32,
    pub(crate) class: u8,
    pub(crate) state: u8,
    pub(crate) message: String,
    /// The line of its batch or procedure the failing statement starts on;
    /// 0 until it is known (`conn::Session::run`).
    pub(crate) line: i32,
}

impl TsqlError {
    pub(crate) fn new(number: i32, message: impl Into<String>) -> Self {
        TsqlError {
            number,
            class: 16,
            state: 1,
            message: message.into(),
            line: 0,
        }
    }

    pub(crate) fn syntax(message: impl Into<String>) -> Self {
        TsqlError::new(102, message)
    }

    /// SQL Server's 191 for a statement nested too deep.
    pub(crate) fn too_deep() -> Self {
        TsqlError::new(191, crate::core::stack_limit::MESSAGE)
    }

    pub(crate) fn unsupported(what: impl Into<String>) -> Self {
        TsqlError::new(
            40000,
            format!(
                "'{}' is not supported by RasterizedDB's SQL Server protocol",
                what.into()
            ),
        )
    }
}

/// A parameter of the statement being translated (sp_executesql, sp_prepare).
#[derive(Clone, Debug)]
pub(crate) struct ParamSlot {
    pub(crate) index: usize,
    pub(crate) string: bool,
    /// Declared varchar (sent as BIGVARCHAR), not nvarchar.
    pub(crate) ansi: bool,
}

/// What the translation reads from the session.
pub(crate) trait Env {
    fn database(&self) -> &Arc<Database>;
    fn database_name(&self) -> &str;
    fn user(&self) -> &str;
    fn databases(&self) -> Vec<String> {
        vec![self.database_name().to_string()]
    }
    /// `uniqueidentifier` columns made here order as SQL Server's
    /// (`MsConfig::guid_order`).
    fn guid_order(&self) -> bool {
        false
    }
    /// The catalogue's default database: SQL Server's `master` here.
    fn default_database(&self) -> Option<String> {
        None
    }
    fn variable(&self, name: &str) -> Option<Value>;
    /// Whether variable `name` was declared varchar/char/text.
    fn variable_is_ansi(&self, _name: &str) -> bool {
        false
    }
    fn param(&self, name: &str) -> Option<ParamSlot>;
    /// The type parameter or variable `name` was declared with
    /// ([`type_tokens`]).
    fn declared_type(&self, _name: &str) -> Option<std::sync::Arc<[Token]>> {
        None
    }
    fn system(&self, name: &str) -> Option<Value>;
    fn function(&self, name: &str) -> Option<Value>;
    /// The database's stored procedures: (name, definition).
    fn routines(&self) -> Vec<(String, String)> {
        Vec::new()
    }
    /// The table a `#table` of this connection is kept in.
    fn temp_name(&self, name: &str) -> String {
        name.to_lowercase()
    }
    /// A parameter's value as text, where the statement is translated with
    /// its values in hand (`sp_executesql`): `Some(None)` for NULL.
    fn param_text(&self, _name: &str) -> Option<Option<String>> {
        None
    }
    /// Whether a text column declared with no `COLLATE` compares without
    /// case (`MsConfig::case_insensitive`).
    fn case_insensitive(&self) -> bool {
        false
    }
    /// The spelling a relation (`column` None) or its column was declared
    /// with over this protocol (`NAMES_TABLE`); `None` when unknown.
    fn shown(&self, _relation: &str, _column: Option<&str>) -> Option<String> {
        None
    }
    /// A constraint's or index's name as it was declared, by the name the
    /// engine holds it under.
    fn shown_object(&self, _name: &str) -> Option<String> {
        None
    }
    /// The views, roles, sessions and comments the statement asks about, as
    /// far as the session's login may see them.
    fn extras(&self) -> std::borrow::Cow<'_, Extras> {
        std::borrow::Cow::Owned(Extras::default())
    }
    /// CONNECTIONPROPERTY's answer.
    fn connection_property(&self, _name: &str) -> Value {
        Value::Null
    }
}

/// What a statement answers with.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Kind {
    Query,
    /// An INSERT; `identity` is the column whose generated value is
    /// captured (a RETURNING the client does not see).
    Insert {
        identity: Option<String>,
        /// `(table, column)` when the statement writes the identity column
        /// itself (`SET IDENTITY_INSERT … ON`, EF Core's seeding): the
        /// counter then moves past the values written, as SQL Server's does.
        written: Option<(String, String)>,
    },
    /// UPDATE / DELETE, and an INSERT whose OUTPUT returns rows (`Query`
    /// then).
    Write,
    Ddl,
    Other,
}

#[derive(Clone, Debug)]
pub(crate) struct Forward {
    pub(crate) statements: Vec<String>,
    pub(crate) kind: Kind,
    /// A column added after the engine's, row by row (a MERGE's source
    /// position, which an INSERT's RETURNING cannot name): its name and
    /// each row's value.
    pub(crate) extra_column: Option<(String, Vec<String>)>,
    /// The top-level select list's explicit aliases, exactly as written:
    /// shown as typed, where a column read as it is shows its declared
    /// spelling (`[n] AS [n]` over a column `[N]` is `n`).
    pub(crate) aliases: Vec<String>,
    /// A CREATE (`true`) or DROP DATABASE's name as written: its spelling
    /// is kept, as SQL Server shows it (`DB_NAME()`, sys.databases).
    pub(crate) database: Option<(String, bool)>,
    /// Result columns that are a time with its 100 ns digit, as text
    /// (`__rdb_t7_text`): their names and SQL Server types (`datetime2`,
    /// `datetimeoffset`, `time`), sent as those at scale 7.
    pub(crate) ticks: Vec<(String, &'static str)>,
    /// Result columns that are a binary of a known length (`CAST(x AS
    /// varbinary(8))`, HASHBYTES' 8000): their names and lengths, sent as
    /// `varbinary(n)` rather than max (`tds::ColType::VarBinary`).
    pub(crate) binary_lengths: Vec<(String, super::tds::ColType)>,
    /// This front end's own statements on its catalogue (`NAMES_TABLE`:
    /// the declared names a DDL records), run after `statements` succeed
    /// and announced to the session as the front end's
    /// (`PgBridge::system_query`), which is what lets them past its
    /// catalogue guard. Never a client's text.
    pub(crate) system: Vec<String>,
}

/// A statement of a batch, with T-SQL's control flow.
#[derive(Clone, Debug)]
pub(crate) enum Stmt {
    Simple(Vec<Token>),
    Block(Vec<Stmt>),
    If {
        condition: Vec<Token>,
        then: Box<Stmt>,
        otherwise: Option<Box<Stmt>>,
    },
    While {
        condition: Vec<Token>,
        body: Box<Stmt>,
    },
    Try {
        body: Vec<Stmt>,
        catch: Vec<Stmt>,
    },
}

// ---------------------------------------------------------------------------
// The batch parser
// ---------------------------------------------------------------------------

const STARTS: &[&str] = &[
    "SELECT",
    "INSERT",
    "UPDATE",
    "DELETE",
    "SET",
    "DECLARE",
    "PRINT",
    "EXEC",
    "EXECUTE",
    "CREATE",
    "ALTER",
    "DROP",
    "TRUNCATE",
    "BEGIN",
    "COMMIT",
    "ROLLBACK",
    "SAVE",
    "RETURN",
    "RAISERROR",
    "THROW",
    "IF",
    "WHILE",
    "USE",
    "MERGE",
    "WITH",
    "GRANT",
    "DENY",
    "REVOKE",
    "BREAK",
    "CONTINUE",
    "END",
    "ELSE",
    "GOTO",
    "WAITFOR",
    "OPEN",
    "CLOSE",
    "FETCH",
    "DEALLOCATE",
    "CHECKPOINT",
    "DBCC",
    "KILL",
    "BACKUP",
    "RESTORE",
];

/// Where the simple statement starting at `start` ends (exclusive).
fn statement_end(tokens: &[Token], start: usize) -> usize {
    let mut head = tokens[start].upper().unwrap_or_default();
    // A statement that opens with a parenthesis (a set operation's first
    // branch, `(SELECT 1 UNION SELECT 2) INTERSECT SELECT 2`) is inside it
    // from its first token: counted from zero, the branch's SELECT read as
    // the next statement and the batch was "(" and the rest.
    let mut depth = i32::from(tokens[start].is_op("("));
    let mut case_depth = 0i32;
    let mut seen_set = false;
    // The query or the VALUES of an INSERT was passed.
    let mut insert_body = false;
    let defines = matches!(head.as_str(), "CREATE" | "ALTER");
    // An `AS WITH` of a CREATE or ALTER was passed.
    let mut as_with = false;
    let mut j = start + 1;
    while j < tokens.len() {
        let t = &tokens[j];
        as_with |= defines && t.is_word("WITH") && tokens[j - 1].is_word("AS");
        if t.is_op("(") {
            // `INSERT INTO t (SELECT …)`.
            insert_body |= depth == 0
                && head == "INSERT"
                && tokens[j..].iter().find(|n| !n.is_op("(")).is_some_and(|n| n.is_word("SELECT"));
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 0 {
            if t.is_op(";") {
                return j;
            }
            if let Some(w) = t.upper() {
                let prev = tokens[j - 1].upper().unwrap_or_default();
                let prev_op = tokens[j - 1].is_op(")") || tokens[j - 1].is_op(",");
                let in_case = case_depth > 0;
                match w.as_str() {
                    "CASE" => case_depth += 1,
                    "END" if in_case => case_depth -= 1,
                    _ => {}
                }
                if !STARTS.contains(&w.as_str()) {
                    if w == "VALUES" || w == "DEFAULT" {
                        insert_body = true;
                    }
                    j += 1;
                    continue;
                }
                // The statement behind the CTEs: from here on it ends where
                // it would alone. `WITH n AS (…) INSERT INTO t SELECT …`
                // was cut in two before its SELECT.
                if head == "WITH" && matches!(w.as_str(), "SELECT" | "INSERT" | "UPDATE" | "DELETE" | "MERGE") {
                    head = w;
                    insert_body = false;
                    j += 1;
                    continue;
                }
                // A vault or ledger statement (`ledger_hooks`) is one
                // statement to its `;`: its `SET` (`VAULT v SET SECRET …`,
                // `ALTER LEDGER TABLE t SET …`) is no T-SQL SET.
                if head == "VAULT" || (head == "ALTER" && kw(tokens, start + 1, "LEDGER")) {
                    j += 1;
                    continue;
                }
                // The permissions of a GRANT, DENY or REVOKE are statement
                // words themselves (`GRANT SELECT, INSERT ON t TO u`,
                // `REVOKE GRANT OPTION FOR UPDATE ON t FROM u`): until its
                // ON, TO or FROM, and the GRANT of `WITH GRANT OPTION`.
                if matches!(head.as_str(), "GRANT" | "DENY" | "REVOKE")
                    && ((w == "GRANT" && prev == "WITH") || find_top(&tokens[start..j], 1, &["ON", "TO", "FROM"]).is_none())
                {
                    j += 1;
                    continue;
                }
                let continues = match w.as_str() {
                    "SELECT" => {
                        matches!(
                            prev.as_str(),
                            "UNION" | "ALL" | "EXCEPT" | "INTERSECT" | "AS" | "FOR"
                        ) || (head == "INSERT" && !insert_body)
                            || (head == "CREATE" && prev == "AS")
                            // `CREATE VIEW v AS WITH c AS (…) SELECT …`: the
                            // view's query after its CTEs.
                            || (prev_op && as_with)
                    }
                    "SET" => {
                        (!seen_set && head == "UPDATE")
                            || prev == "UPDATE"
                            // `ON DELETE SET NULL` / `SET DEFAULT`.
                            || (prev == "DELETE" && matches!(head.as_str(), "ALTER" | "CREATE"))
                            || (head == "ALTER" && kw(tokens, start + 1, "DATABASE"))
                    }
                    "INSERT" | "UPDATE" | "DELETE" => {
                        matches!(prev.as_str(), "ON" | "FOR" | "OF" | "THEN" | "INSTEAD")
                            || prev_op && head == "CREATE"
                    }
                    // `CREATE OR ALTER VIEW v AS …`.
                    "ALTER" if head == "CREATE" => prev == "OR",
                    "DROP" | "ALTER" => head == "ALTER",
                    // `INSERT INTO @t [(…)] EXEC sp_fkeys …`: the rows the
                    // procedure answers go into the table.
                    "EXEC" | "EXECUTE" => head == "INSERT" && !insert_body,
                    "IF" => matches!(
                        prev.as_str(),
                        "TABLE"
                            | "VIEW"
                            | "INDEX"
                            | "DATABASE"
                            | "SCHEMA"
                            | "PROCEDURE"
                            | "FUNCTION"
                            | "TRIGGER"
                            | "COLUMN"
                            | "CONSTRAINT"
                    ),
                    "WITH" => {
                        // A table hint or options, not a CTE. A full-text
                        // index's options may go unparenthesised
                        // (`WITH CHANGE_TRACKING AUTO`).
                        (matches!(head.as_str(), "CREATE" | "ALTER") && kw(tokens, start + 1, "FULLTEXT"))
                            || tokens.get(j + 1).is_some_and(|n| n.is_op("("))
                            || matches!(prev.as_str(), "ROLLUP" | "CUBE")
                            // `CREATE LOGIN l WITH PASSWORD = 'p'`, `ALTER
                            // USER u WITH DEFAULT_SCHEMA = dbo`.
                            || (matches!(head.as_str(), "CREATE" | "ALTER")
                                && (kw(tokens, start + 1, "LOGIN") || kw(tokens, start + 1, "USER")))
                            // `CREATE VIEW v WITH SCHEMABINDING AS SELECT …`.
                            || (matches!(head.as_str(), "CREATE" | "ALTER")
                                && (kw(tokens, start + 1, "VIEW") || (kw(tokens, start + 1, "OR") && kw(tokens, start + 3, "VIEW")))
                                && find_top(&tokens[start..j], 1, &["AS"]).is_none())
                            // `CREATE VIEW v AS WITH c AS (…) SELECT …`: the
                            // view's query. Split there, the view had no query
                            // (42601) and its CTE ran as a batch of its own,
                            // whose rows after the error left ODBC clients
                            // in "Invalid cursor state" for the session.
                            || (prev == "AS" && matches!(head.as_str(), "CREATE" | "ALTER"))
                            // `ADD c int DEFAULT 0 WITH VALUES` (Keycloak
                            // 25.0.0): split there, the column was added and
                            // `WITH VALUES` failed alone, a half-applied ALTER.
                            || tokens.get(j + 1).is_some_and(|n| {
                                n.is_word("CHECK")
                                    || n.is_word("NOCHECK")
                                    || n.is_word("TIES")
                                    || n.is_word("GRANT")
                                    || (n.is_word("VALUES") && head == "ALTER")
                            })
                            // `ALTER DATABASE d SET SINGLE_USER WITH ROLLBACK
                            // IMMEDIATE` / `WITH NO_WAIT`.
                            || (head == "ALTER"
                                && kw(tokens, start + 1, "DATABASE")
                                && tokens.get(j + 1).is_some_and(|n| {
                                    n.is_word("ROLLBACK") || n.is_word("NO_WAIT")
                                }))
                    }
                    "END" | "ELSE" => in_case,
                    // `OFFSET 5 ROWS FETCH NEXT …`: part of a query.
                    "FETCH" => matches!(prev.as_str(), "ROWS" | "ROW"),
                    // A cursor statement names a cursor; otherwise the word
                    // is a column (`SET close = 1`, `SELECT open, close`).
                    "OPEN" | "CLOSE" | "DEALLOCATE" => {
                        let names_cursor =
                            tokens.get(j + 1).is_some_and(|n| {
                                (n.ident().is_some() && !n.is_op(",")) || n.is_word("GLOBAL")
                            }) && !tokens.get(j + 1).and_then(|n| n.upper()).is_some_and(|w| {
                                matches!(
                                    w.as_str(),
                                    "FROM"
                                        | "AS"
                                        | "AND"
                                        | "OR"
                                        | "IS"
                                        | "IN"
                                        | "WHERE"
                                        | "ORDER"
                                        | "GROUP"
                                        | "THEN"
                                        | "END"
                                        | "ELSE"
                                        | "WHEN"
                                )
                            });
                        let after_expr_start = matches!(&tokens[j - 1].tok, Tok::Op(o) if o != ")")
                            || matches!(
                                prev.as_str(),
                                "SELECT"
                                    | "BY"
                                    | "SET"
                                    | "AS"
                                    | "AND"
                                    | "OR"
                                    | "ON"
                                    | "WHERE"
                                    | "THEN"
                                    | "ELSE"
                                    | "WHEN"
                                    | "DISTINCT"
                                    | "TOP"
                            );
                        !names_cursor || after_expr_start
                    }
                    "BEGIN" => false,
                    "ROLLBACK" | "COMMIT" => prev == "ON" || (prev == "WITH" && head == "ALTER"),
                    _ => false,
                };
                if w == "SET" && continues {
                    seen_set = true;
                }
                // An INSERT has one body: the next SELECT, unless a UNION
                // joins it, is the next statement's.
                if head == "INSERT" && matches!(w.as_str(), "SELECT" | "EXEC" | "EXECUTE") {
                    insert_body = true;
                }
                if !continues {
                    return j;
                }
            }
        }
        j += 1;
    }
    tokens.len()
}

/// The deepest a batch's statements stand one inside the other. An `ELSE IF`
/// is inside the `IF` before it, and generated scripts have long lists of
/// those.
const MAX_NESTING: u32 = 1000;

/// Parses a batch into statements.
pub(crate) fn parse_batch(tokens: &[Token]) -> Result<Vec<Stmt>, TsqlError> {
    let mut i = 0usize;
    let mut out = Vec::new();
    while i < tokens.len() {
        if tokens[i].is_op(";") {
            i += 1;
            continue;
        }
        let (stmt, next) = parse_stmt(tokens, i)?;
        out.push(stmt);
        i = next;
    }
    Ok(out)
}

fn parse_stmt(tokens: &[Token], i: usize) -> Result<(Stmt, usize), TsqlError> {
    let _level = crate::core::stack_limit::inside(MAX_NESTING).map_err(|_| TsqlError::too_deep())?;
    let Some(first) = tokens.get(i) else {
        return Err(TsqlError::syntax("a statement was expected"));
    };
    let head = first.upper().unwrap_or_default();
    let next = tokens
        .get(i + 1)
        .and_then(|t| t.upper())
        .unwrap_or_default();
    match head.as_str() {
        "BEGIN" if next == "TRY" => {
            let (body, j) = parse_until(tokens, i + 2, "TRY")?;
            if !(kw(tokens, j, "BEGIN") && kw(tokens, j + 1, "CATCH")) {
                return Err(TsqlError::syntax(
                    "BEGIN TRY needs a BEGIN CATCH after END TRY",
                ));
            }
            let (catch, k) = parse_until(tokens, j + 2, "CATCH")?;
            Ok((Stmt::Try { body, catch }, k))
        }
        "BEGIN"
            if !matches!(
                next.as_str(),
                "TRAN" | "TRANSACTION" | "DISTRIBUTED" | "DIALOG" | "CONVERSATION"
            ) =>
        {
            let (body, j) = parse_until(tokens, i + 1, "")?;
            Ok((Stmt::Block(body), j))
        }
        "IF" => {
            let cond_end = condition_end(tokens, i + 1);
            let condition = tokens[i + 1..cond_end].to_vec();
            if condition.is_empty() || cond_end >= tokens.len() {
                return Err(TsqlError::syntax("IF needs a condition and a statement"));
            }
            let (then, mut j) = parse_stmt(tokens, cond_end)?;
            while tokens.get(j).is_some_and(|t| t.is_op(";")) {
                j += 1;
            }
            let mut otherwise = None;
            if kw(tokens, j, "ELSE") {
                let (e, k) = parse_stmt(tokens, j + 1)?;
                otherwise = Some(Box::new(e));
                j = k;
            }
            Ok((
                Stmt::If {
                    condition,
                    then: Box::new(then),
                    otherwise,
                },
                j,
            ))
        }
        "WHILE" => {
            let cond_end = condition_end(tokens, i + 1);
            let condition = tokens[i + 1..cond_end].to_vec();
            let (body, j) = parse_stmt(tokens, cond_end)?;
            Ok((
                Stmt::While {
                    condition,
                    body: Box::new(body),
                },
                j,
            ))
        }
        "END" | "ELSE" => Err(TsqlError::syntax(format!(
            "Incorrect syntax near the keyword '{head}'."
        ))),
        _ => {
            let end = statement_end(tokens, i);
            Ok((Stmt::Simple(tokens[i..end].to_vec()), end))
        }
    }
}

/// Statements up to the END [suffix] that closes a block; returns them and
/// the index after it.
fn parse_until(
    tokens: &[Token],
    mut i: usize,
    suffix: &str,
) -> Result<(Vec<Stmt>, usize), TsqlError> {
    let mut out = Vec::new();
    loop {
        while tokens.get(i).is_some_and(|t| t.is_op(";")) {
            i += 1;
        }
        if i >= tokens.len() {
            return Err(TsqlError::syntax("BEGIN without END"));
        }
        if tokens[i].is_word("END") {
            let mut j = i + 1;
            if !suffix.is_empty() {
                if !kw(tokens, j, suffix) {
                    return Err(TsqlError::syntax(format!("END {suffix} was expected")));
                }
                j += 1;
            }
            return Ok((out, j));
        }
        let (s, j) = parse_stmt(tokens, i)?;
        out.push(s);
        i = j;
    }
}

/// Where an IF/WHILE condition ends: at the first statement keyword at
/// depth 0 after it began.
fn condition_end(tokens: &[Token], start: usize) -> usize {
    let mut depth = 0i32;
    let mut case_depth = 0i32;
    for (j, t) in tokens.iter().enumerate().skip(start) {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 0 && j > start {
            if let Some(w) = t.upper() {
                match w.as_str() {
                    "CASE" => case_depth += 1,
                    "END" if case_depth > 0 => {
                        case_depth -= 1;
                        continue;
                    }
                    _ => {}
                }
                if case_depth == 0 && STARTS.contains(&w.as_str()) && w != "END" && w != "ELSE" {
                    return j;
                }
            }
        }
    }
    tokens.len()
}

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/// A T-SQL type (`tokens` from its name on) in the engine's words.
pub(crate) fn map_type(tokens: &[Token]) -> Result<String, TsqlError> {
    let name = tokens
        .first()
        .and_then(|t| t.ident())
        .ok_or_else(|| TsqlError::syntax("a type name was expected"))?
        .to_ascii_uppercase();
    let mut args: Vec<String> = Vec::new();
    if tokens.get(1).is_some_and(|t| t.is_op("(")) {
        let close = matching_paren(tokens, 1)
            .ok_or_else(|| TsqlError::syntax("unbalanced type arguments"))?;
        for part in split_commas(&tokens[2..close]) {
            args.push(render_text(&part));
        }
    }
    let arg = |i: usize| args.get(i).cloned();
    let max = arg(0).is_some_and(|a| a.eq_ignore_ascii_case("max"));
    Ok(match name.as_str() {
        "BIT" => "boolean".into(),
        // 0..=255, as SQL Server's: the engine's unsigned byte, which
        // the front end sends back as a TDS tinyint (`tds::column_type`).
        "TINYINT" => "utinyint".into(),
        "SMALLINT" => "smallint".into(),
        "INT" | "INTEGER" => "integer".into(),
        "BIGINT" => "bigint".into(),
        "DECIMAL" | "NUMERIC" | "DEC" => match (arg(0), arg(1)) {
            (Some(p), Some(s)) => format!("numeric({p},{s})"),
            (Some(p), None) => format!("numeric({p},0)"),
            _ => "numeric(18,0)".into(),
        },
        "MONEY" => "numeric(19,4)".into(),
        "SMALLMONEY" => "numeric(10,4)".into(),
        "FLOAT" => match arg(0).and_then(|p| p.parse::<u32>().ok()) {
            Some(p) if p <= 24 => "real".into(),
            _ => "double precision".into(),
        },
        "REAL" => "real".into(),
        "DATE" => "date".into(),
        // A declared precision rounds as SQL Server's does: `datetime2(3)`
        // keeps three digits (half away from zero), where every precision
        // kept six. Seven is SQL Server's default; the engine keeps six.
        "DATETIME2" | "DATETIMEOFFSET" | "TIME" => {
            let base = match name.as_str() {
                "DATETIME2" => "timestamp",
                "DATETIMEOFFSET" => "timestamptz",
                _ => "time",
            };
            match arg(0).and_then(|p| p.parse::<u32>().ok()) {
                Some(p) if p < 6 => format!("{base}({p})"),
                _ => base.into(),
            }
        }
        // `datetime` keeps 1/300 s ticks, shown as whole milliseconds
        // (`.138` is `.137`); `smalldatetime` the minute. Each rounds as SQL
        // Server rounds a value assigned (`type_modifier::SQLSERVER_DATETIME`).
        "DATETIME" => "timestamp(datetime)".into(),
        "SMALLDATETIME" => "timestamp(smalldatetime)".into(),
        "CHAR" | "NCHAR" | "VARCHAR" | "NVARCHAR" | "CHARACTER" => {
            if max || arg(0).is_none() && matches!(name.as_str(), "VARCHAR" | "NVARCHAR") {
                "text".into()
            } else {
                format!("varchar({})", arg(0).unwrap_or_else(|| "1".into()))
            }
        }
        "TEXT" | "NTEXT" | "XML" | "SYSNAME" => "text".into(),
        "BINARY" | "VARBINARY" | "IMAGE" => "bytea".into(),
        "UNIQUEIDENTIFIER" => "uuid".into(),
        "TIMESTAMP" | "ROWVERSION" => return Err(TsqlError::unsupported("rowversion columns")),
        other => return Err(TsqlError::unsupported(format!("the {other} type"))),
    })
}

/// The engine's type for a number declared `ty`: its name and its oid. The
/// engine has no parameter type of a tinyint's width: a smallint, as its
/// arithmetic over a tinyint column gives.
pub(crate) fn number_type(ty: &[Token]) -> Option<(&'static str, u32)> {
    Some(match ty.first()?.upper()?.as_str() {
        "TINYINT" | "SMALLINT" => ("smallint", 21),
        "INT" | "INTEGER" => ("integer", 23),
        "BIGINT" => ("bigint", 20),
        "DECIMAL" | "NUMERIC" | "DEC" | "MONEY" | "SMALLMONEY" => ("numeric", 1700),
        "REAL" => ("real", 700),
        "FLOAT" if map_type(ty).is_ok_and(|t| t == "real") => ("real", 700),
        "FLOAT" => ("float8", 701),
        _ => return None,
    })
}

/// The values a whole-number type holds.
pub(crate) fn whole_range(ty: &[Token]) -> Option<std::ops::RangeInclusive<i64>> {
    Some(match ty.first()?.upper()?.as_str() {
        "TINYINT" => 0..=i64::from(u8::MAX),
        "SMALLINT" => i64::from(i16::MIN)..=i64::from(i16::MAX),
        "INT" | "INTEGER" => i64::from(i32::MIN)..=i64::from(i32::MAX),
        "BIGINT" => i64::MIN..=i64::MAX,
        _ => return None,
    })
}

/// `value` as a variable declared `ty`, a number, holds it: a whole type cuts
/// a fraction, a decimal rounds to its places, and what does not fit is SQL
/// Server's error. `None` where `ty` is no number.
pub(crate) fn held_as(value: &Value, ty: &[Token]) -> Option<Result<Value, TsqlError>> {
    let (_, oid) = number_type(ty)?;
    let (text, string) = match value {
        Value::Int(n) => (n.to_string(), false),
        Value::Num(n) => (n.clone(), false),
        Value::Str(s) => (s.trim().to_string(), true),
        Value::Null | Value::Bytes(_) => return None,
    };
    let name = ty.first().and_then(|t| t.upper()).unwrap_or_default().to_ascii_lowercase();
    let unread = || {
        if whole_range(ty).is_some() {
            TsqlError::new(245, format!("Conversion failed when converting the varchar value '{text}' to data type {name}."))
        } else {
            TsqlError::new(8114, format!("Error converting data type varchar to {name}."))
        }
    };
    let overflow = || TsqlError::new(8115, format!("Arithmetic overflow error converting expression to data type {name}."));
    // A blank string is 0, but for a decimal.
    if string && text.is_empty() {
        return Some(if matches!(name.as_str(), "decimal" | "numeric" | "dec") { Err(unread()) } else { Ok(Value::Int(0)) });
    }
    if matches!(oid, 700 | 701) {
        return Some(match text.parse::<f64>() {
            Ok(v) if v.is_finite() && (oid == 701 || (v as f32).is_finite()) => Ok(Value::Num(text.clone())),
            Ok(_) => Err(overflow()),
            Err(_) => Err(unread()),
        });
    }
    // Every number an `f64` reads has digits, a point and an exponent alone,
    // but for its words.
    let number = text.parse::<f64>().ok().filter(|v| v.is_finite()).and_then(|_| crate::core::rql::wide_numeric::parse_text(&text));
    let Some(number) = number else { return Some(Err(unread())) };
    if let Some(range) = whole_range(ty) {
        if string && text.contains(['.', 'e', 'E']) {
            return Some(Err(unread()));
        }
        let whole = number.trunc_places(0).ok().and_then(|n| n.to_text().parse::<i64>().ok());
        return Some(whole.filter(|n| range.contains(n)).map(Value::Int).ok_or_else(overflow));
    }
    let (precision, scale) = declared_decimal(ty)?;
    let mut held = number.round_to(scale).to_text();
    // Money is shown with two places, and with more only where it has them.
    if matches!(name.as_str(), "money" | "smallmoney") {
        held.truncate(held.trim_end_matches('0').len().max(held.len() - 2));
    }
    let digits = held.trim_start_matches('-').split('.').next().unwrap_or_default().trim_start_matches('0').len();
    Some(if digits as u32 > precision.saturating_sub(scale) { Err(overflow()) } else { Ok(Value::Num(held)) })
}

/// A variable's value as a constant of the type it is declared (`5::bigint`,
/// `'5'::float8`): bare it was typed by its digits, and `@f / 2` over a float
/// 5 was the integer 2. `beside`: it stands where a column gives the type (a
/// comparison, a value stored), and the bare number says the same.
pub(super) fn variable_token(value: &Value, declared: Option<&[Token]>, beside: bool) -> Token {
    let number = declared.and_then(number_type).filter(|(_, oid)| matches!(oid, 20 | 1700 | 700 | 701));
    let Some((cast, oid)) = number else { return value.token() };
    let text = match value {
        Value::Null if beside => return value.token(),
        Value::Null => return Token::raw(format!("NULL::{cast}")),
        Value::Int(n) => n.to_string(),
        Value::Num(n) => n.clone(),
        Value::Str(_) | Value::Bytes(_) => return value.token(),
    };
    if matches!(oid, 700 | 701) {
        let typed = format!("'{text}'::{cast}");
        return match crate::pg_params::float_as_its_number(&typed) {
            Some(_) if beside => value.token(),
            _ => Token::new(Tok::Num(typed)),
        };
    }
    // Past an int's digits, or with a point, the bare number has the type.
    if beside || !(text.parse::<i32>().is_ok() || oid == 1700 && !text.contains('.')) {
        return value.token();
    }
    Token::new(Tok::Num(if text.starts_with('-') { format!("({text})::{cast}") } else { format!("{text}::{cast}") }))
}

/// The digits of a number [`variable_token`] wrote.
fn written_number(text: &str) -> &str {
    text.split("::").next().unwrap_or(text).trim_matches(['(', ')', '\''])
}

/// `tokens`, when they are one variable, as the constant a column or a row
/// count takes.
fn variable_alone(tokens: &[Token], cx: &Cx) -> Option<Token> {
    let [t] = tokens else { return None };
    let Tok::UserVar(name) = &t.tok else { return None };
    if cx.env.param_text(name).is_some() {
        return None;
    }
    let mut out = variable_token(&cx.env.variable(name)?, cx.env.declared_type(name).as_deref(), true);
    out.space = t.space;
    Some(out)
}

/// A value stored in a column, which gives a variable alone its type. `whole`:
/// the column's is a whole-number type ([`whole::cut`]).
fn stored_value(tokens: Vec<Token>, whole: bool, cx: &mut Cx) -> Result<Vec<Token>, TsqlError> {
    let value = match variable_alone(&tokens, cx) {
        Some(value) => vec![value],
        None => tokens,
    };
    rewrite_expr(if whole { whole_value(value, cx.level.as_ref(), cx.env) } else { value }, cx)
}

/// `value`, its columns read of `level`, as a whole-number column takes it.
fn whole_value(value: Vec<Token>, level: Option<&Rc<whole::Level>>, env: &dyn Env) -> Vec<Token> {
    let sort = whole::sort_of(&value, level, env);
    whole::cut(value, sort)
}

/// Whether each of the `count` columns an INSERT into `table` writes, those
/// `named` or else the table's, is of a whole-number type.
fn whole_columns(table: &str, named: &[String], count: usize, env: &dyn Env) -> Vec<bool> {
    use crate::core::db_type::DbType as D;
    let Some(view) = env.database().schema_view(&name_key(table)) else { return Vec::new() };
    let whole = |t: &D| matches!(t, D::I8 | D::I16 | D::I32 | D::I64 | D::U8 | D::U16 | D::U32 | D::U64);
    let fields = &view.schema().fields;
    if !named.is_empty() {
        return named
            .iter()
            .map(|n| {
                let n = n.trim_matches('"');
                fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(n) && whole(&f.db_type))
            })
            .collect();
    }
    // The identity column goes without a value.
    let mut own: Vec<(&str, bool)> = fields
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .map(|f| (f.name.as_str(), whole(&f.db_type)))
        .collect();
    if own.len() != count {
        let identity = identity_column(env.database(), &name_key(table));
        own.retain(|(n, _)| identity.as_deref() != Some(*n));
    }
    if own.len() == count { own.into_iter().map(|(_, w)| w).collect() } else { Vec::new() }
}

/// The rows of an INSERT's VALUES, each value a whole-number column takes cut
/// to one ([`whole::cut`]).
fn cut_rows(rows: Vec<Token>, table: &str, named: &[String], env: &dyn Env) -> Vec<Token> {
    let mut whole: Option<(usize, Vec<bool>)> = None;
    let mut out = Vec::with_capacity(rows.len());
    for (n, row) in split_commas(&rows).into_iter().enumerate() {
        if n > 0 {
            out.push(Token::op(","));
        }
        if row.len() < 3 || matching_paren(&row, 0) != Some(row.len() - 1) {
            out.extend(row);
            continue;
        }
        let values = split_commas(&row[1..row.len() - 1]);
        if whole.as_ref().is_none_or(|(count, _)| *count != values.len()) {
            whole = Some((values.len(), whole_columns(table, named, values.len(), env)));
        }
        let whole = whole.as_ref().map_or(&[][..], |(_, w)| &w[..]);
        out.push(row[0].clone());
        for (k, value) in values.into_iter().enumerate() {
            if k > 0 {
                out.push(Token::op(","));
            }
            out.extend(if whole.get(k) == Some(&true) { whole_value(value, None, env) } else { value });
        }
        out.push(row[row.len() - 1].clone());
    }
    out
}

/// The query of an INSERT … SELECT, each value a whole-number column takes cut
/// to one ([`whole::cut`]): in its list, or over its rows where the list's values
/// decide which rows there are (DISTINCT, GROUP BY, UNION).
///
/// As it is with a `*`, and where such rows are read with a subquery, which
/// the engine may answer otherwise inside a derived table.
fn cut_selected(select: Vec<Token>, table: &str, named: &[String], cx: &Cx) -> Vec<Token> {
    if select.len() > 2 && select[0].is_op("(") && matching_paren(&select, 0) == Some(select.len() - 1) {
        return wrap(cut_selected(select[1..select.len() - 1].to_vec(), table, named, cx));
    }
    let Some(at) = find_top(&select, 0, &["SELECT"]).filter(|at| *at == 0 || kw(&select, 0, "WITH")) else { return select };
    let mut by_rows = find_top(&select, at, &["GROUP"]).is_some();
    let mut first: Option<(usize, usize)> = None;
    let mut cuts: Vec<whole::Sort> = Vec::new();
    let behind = (at > 0).then(|| whole::Level::of_query(&select, cx.level.as_ref()));
    let around = behind.as_ref().or(cx.level.as_ref());
    let mut from = at;
    loop {
        if !kw(&select, from, "SELECT") {
            return select;
        }
        let mut i = from + 1;
        if kw(&select, i, "DISTINCT") || kw(&select, i, "ALL") {
            by_rows |= kw(&select, i, "DISTINCT");
            i += 1;
        }
        if kw(&select, i, "TOP") {
            let close = select.get(i + 1).filter(|t| t.is_op("(")).and_then(|_| matching_paren(&select, i + 1));
            i = close.unwrap_or(i + 1) + 1;
        }
        let end = find_top(&select, i, &["FROM", "WHERE", "GROUP", "HAVING", "ORDER", "UNION", "EXCEPT", "INTERSECT", "OPTION", "FOR", "OFFSET"])
            .unwrap_or(select.len());
        if i > end {
            return select;
        }
        let items = split_commas(&select[i..end]);
        if items.iter().any(|item| item.last().is_none_or(|t| t.is_op("*"))) {
            return select;
        }
        let whole = whole_columns(table, named, items.len(), cx.env);
        let level = whole::Level::of_from(&select, end, Vec::new(), around);
        cuts.resize(cuts.len().max(items.len()), whole::Sort::Null);
        for (k, item) in items.iter().enumerate() {
            if whole.get(k) == Some(&true) {
                cuts[k] = cuts[k].with(whole::sort_of(&item_alias(item).0, Some(&level), cx.env));
            }
        }
        first.get_or_insert((i, end));
        match find_top(&select, end, &["UNION", "EXCEPT", "INTERSECT"]) {
            Some(set) => {
                by_rows = true;
                from = if kw(&select, set + 1, "ALL") { set + 2 } else { set + 1 };
            }
            None => break,
        }
    }
    let Some((i, end)) = first.filter(|_| cuts.iter().any(|c| c.cuts())) else { return select };
    if !by_rows {
        let mut out = select[..i].to_vec();
        for (k, item) in split_commas(&select[i..end]).into_iter().enumerate() {
            if k > 0 {
                out.push(Token::op(","));
            }
            if !cuts[k].cuts() {
                out.extend(item);
                continue;
            }
            let (value, alias) = item_alias(&item);
            out.extend(whole::cut(value, cuts[k]));
            if let Some(alias) = alias {
                out.extend([Token::word("AS"), Token::new(Tok::Quoted(alias))]);
            }
        }
        out.extend_from_slice(&select[end..]);
        return out;
    }
    let body = &select[at..];
    if body.windows(2).any(|w| w[0].is_op("(") && w[1].is_word("SELECT")) {
        return select;
    }
    let column = |k: usize| Token::word(&format!("rdb_v{k}"));
    let mut out = select[..at].to_vec();
    out.push(Token::word("SELECT"));
    let mut names = Vec::new();
    for (k, sort) in cuts.iter().enumerate() {
        if k > 0 {
            out.push(Token::op(","));
            names.push(Token::op(","));
        }
        out.extend(whole::cut(vec![column(k)], *sort));
        names.push(column(k));
    }
    out.push(Token::word("FROM"));
    out.extend(wrap(body.to_vec()));
    out.extend([Token::word("AS"), Token::word("rdb_rows")]);
    out.extend(wrap(names));
    out
}

/// The count of a TOP, an OFFSET or a FETCH, which takes plain numbers.
fn row_count(mut tokens: Vec<Token>, cx: &mut Cx) -> Result<Vec<Token>, TsqlError> {
    for t in &mut tokens {
        if let Some(count) = variable_alone(std::slice::from_ref(t), cx) {
            *t = count;
        }
    }
    rewrite_expr(tokens, cx)
}

/// The rows of an INSERT's VALUES, each variable that is a whole value written
/// as the column takes it.
fn stored_variables(mut rows: Vec<Token>, cx: &Cx) -> Vec<Token> {
    let mut depth = 0i32;
    for k in 0..rows.len() {
        if rows[k].is_op("(") {
            depth += 1;
        } else if rows[k].is_op(")") {
            depth -= 1;
        } else if depth == 1
            && k > 0
            && (rows[k - 1].is_op("(") || rows[k - 1].is_op(","))
            && rows.get(k + 1).is_some_and(|t| t.is_op(",") || t.is_op(")"))
            && let Some(value) = variable_alone(&rows[k..=k], cx)
        {
            rows[k] = value;
        }
    }
    rows
}

/// Whether the variable at `tokens[i]` is compared as it is: with a column,
/// or in an IN list.
fn compared_alone(tokens: &[Token], i: usize) -> bool {
    let before = i.checked_sub(1).map(|k| &tokens[k]);
    let after = tokens.get(i + 1);
    if arithmetic(before) || arithmetic(after) {
        return false;
    }
    let comparison = |t: &Token| ["=", "<>", "!=", "<", "<=", ">", ">=", "!<", "!>"].iter().any(|o| t.is_op(o));
    if before.is_some_and(|t| comparison(t) || ["BETWEEN", "AND", "LIKE"].iter().any(|w| t.is_word(w)))
        || after.is_some_and(|t| comparison(t) || ["IS", "IN", "NOT", "BETWEEN", "LIKE"].iter().any(|w| t.is_word(w)))
    {
        return true;
    }
    if !before.is_some_and(|t| t.is_op("(") || t.is_op(",")) {
        return false;
    }
    let mut depth = 0i32;
    for k in (0..i).rev() {
        if tokens[k].is_op(")") {
            depth += 1;
        } else if tokens[k].is_op("(") {
            if depth == 0 {
                return k > 0 && tokens[k - 1].is_word("IN");
            }
            depth -= 1;
        }
    }
    false
}

/// The arguments SQL Server reads as an `int`, by place.
fn reads_an_int(function: &str, place: usize) -> bool {
    match function {
        "LEFT" | "RIGHT" | "REPLICATE" | "ROUND" | "DATEADD" => place == 1,
        "SUBSTRING" | "STUFF" => place == 1 || place == 2,
        "CHARINDEX" => place == 2,
        "SPACE" | "CHAR" | "NCHAR" | "CHOOSE" => place == 0,
        "DATEFROMPARTS" => true,
        _ => false,
    }
}

/// A call's arguments with each float or decimal that SQL Server reads there
/// as an `int` cut to one: the engine's functions round it, or take no other
/// number. `None` when there is none.
fn int_arguments(function: &str, inner: &[Token], cx: &Cx) -> Option<Vec<Token>> {
    let wide = |a: &[Token]| whole::sort_of(a, cx.level.as_ref(), cx.env).has_fractions();
    let args = split_commas(inner);
    if !args.iter().enumerate().any(|(k, a)| reads_an_int(function, k) && wide(a)) {
        return None;
    }
    let mut out = Vec::new();
    for (k, a) in args.into_iter().enumerate() {
        if k > 0 {
            out.push(Token::op(","));
        }
        if !(reads_an_int(function, k) && wide(&a)) {
            out.extend(a);
            continue;
        }
        // Still to be rewritten, which cuts the value (`whole::cut`).
        out.extend([Token::word("CAST"), Token::op("(")]);
        out.extend(a);
        out.extend([Token::word("AS"), Token::word("int"), Token::op(")")]);
    }
    Some(out)
}

/// A declaration's type, `tokens` from its name on: the name and what is in
/// parentheses after it, and not a default or OUTPUT.
pub(crate) fn type_tokens(tokens: &[Token]) -> std::sync::Arc<[Token]> {
    let end = match tokens.get(1) {
        Some(t) if t.is_op("(") => matching_paren(tokens, 1).map_or(tokens.len(), |close| close + 1),
        _ => tokens.len().min(1),
    };
    tokens[..end].into()
}

/// `tokens`, a query a table is made from, with each parameter and variable
/// that is a column of it cast to its declared type
/// ([`crate::sqlcompat::typed_outputs`]): the engine reads the value as a
/// literal, so an int's column was text, and a NULL's always.
///
/// The engine keeps a time to the microsecond, and a column made here has no
/// companion for the seventh digit. A value that has one stays its text in a
/// MERGE's own copy (`copy`), which writes and compares it whole; a table the
/// client asked for is refused.
pub(crate) fn typed_parameters(tokens: Vec<Token>, env: &dyn Env, copy: bool) -> Result<Vec<Token>, TsqlError> {
    let mut finer = None;
    let typed = crate::sqlcompat::typed_outputs(tokens.clone(), true, |t, given| typed_parameter(t, given, env, false, &mut finer));
    match finer {
        None => Ok(typed),
        Some(_) if copy => {
            Ok(crate::sqlcompat::typed_outputs(tokens, true, |t, given| typed_parameter(t, given, env, true, &mut finer)))
        }
        Some(name) => Err(TsqlError::unsupported(format!(
            "SELECT … INTO of @{name}, a time whose seventh digit the new column would not keep (CAST it to one of six digits)"
        ))),
    }
}

/// `CAST(@p AS <its declared type>)` for [`typed_parameters`]; `None` leaves
/// it as it is. `finer` is given the name of a time with a seventh digit;
/// `as_text` casts every type that keeps one to text, so that the branches
/// of a UNION agree.
fn typed_parameter(t: &Token, given: Given, env: &dyn Env, as_text: bool, finer: &mut Option<String>) -> Option<Vec<Token>> {
    let Tok::UserVar(name) = &t.tok else { return None };
    let ty = env.declared_type(name)?;
    // A type the engine does not have: as before.
    map_type(&ty).ok()?;
    let kind = ty.first()?.ident()?.to_ascii_uppercase();
    let number = matches!(
        kind.as_str(),
        "TINYINT" | "SMALLINT" | "INT" | "INTEGER" | "BIGINT" | "DECIMAL" | "NUMERIC" | "DEC" | "MONEY" | "SMALLMONEY" | "FLOAT" | "REAL"
    );
    // Beside a column a string or a bit is of the column's type
    // (`ISNULL(created, @text)`, `ISNULL(n, @bit)`), as the literal is; a
    // cast one was refused there.
    let takes_the_others = matches!(
        kind.as_str(),
        "BIT" | "CHAR" | "NCHAR" | "VARCHAR" | "NVARCHAR" | "CHARACTER" | "TEXT" | "NTEXT" | "SYSNAME" | "XML"
    );
    match given {
        // What `+` means of a string is read from the parameter itself.
        Given::Operand if !number => return None,
        Given::Part if takes_the_others => return None,
        _ => {}
    }
    let text = env.param_text(name).unwrap_or_else(|| env.variable(name).and_then(|v| v.text()));
    let keeps = keeps_ticks(&ty);
    if keeps && text.as_deref().is_some_and(has_seventh_digit) {
        *finer = Some(name.clone());
    }
    let max = || [Token::op("("), Token::word("max"), Token::op(")")];
    let mut target = if keeps && as_text { vec![Token::word("nvarchar")] } else { ty.to_vec() };
    // No length written: a CAST would cut the value to 30.
    if target.len() == 1
        && (keeps && as_text || matches!(kind.as_str(), "CHAR" | "NCHAR" | "VARCHAR" | "NVARCHAR" | "CHARACTER" | "BINARY" | "VARBINARY"))
    {
        target.extend(max());
    }
    // A string that reads as a number is sent as one (`007` was 7).
    let binary = matches!(kind.as_str(), "BINARY" | "VARBINARY" | "IMAGE");
    let value = match text {
        Some(text) if !number && !binary && crate::pg_params::is_numeric_literal(&text) => literal_str(&text),
        _ => t.clone(),
    };
    let mut open = Token::op("(");
    open.space = false;
    let mut out = vec![Token::word("CAST"), open, value, Token::word("AS")];
    out[0].space = t.space;
    out.extend(target);
    out.push(Token::op(")"));
    for part in &mut out {
        part.span = t.span;
    }
    Some(out)
}

/// Whether a time's text has a seventh fractional digit that is not 0.
fn has_seventh_digit(text: &str) -> bool {
    text.split_once('.').is_some_and(|(_, fraction)| {
        let digits = fraction.as_bytes();
        digits.len() > 6 && digits[..7].iter().all(u8::is_ascii_digit) && digits[6] != b'0'
    })
}

fn is_string_type(tokens: &[Token]) -> bool {
    tokens.first().and_then(|t| t.upper()).is_some_and(|n| {
        matches!(
            n.as_str(),
            "CHAR" | "NCHAR" | "VARCHAR" | "NVARCHAR" | "TEXT" | "NTEXT" | "SYSNAME" | "XML"
        )
    })
}

// ---------------------------------------------------------------------------
// Expressions
// ---------------------------------------------------------------------------

pub(crate) struct Cx<'a> {
    pub(crate) env: &'a dyn Env,
    aliases: Vec<String>,
    /// The row lock a table hint asked for (`WITH (UPDLOCK)`: `FOR UPDATE`;
    /// `HOLDLOCK`, `REPEATABLEREAD`, `SERIALIZABLE`: `FOR SHARE`), put on the
    /// statement's SELECT. Hints were all dropped, so a read-then-write under
    /// UPDLOCK — SQL Server's way to serialise one — locked nothing, and two
    /// such transactions overwrote each other's increments.
    row_lock: Option<&'static str>,
    /// The call being rewritten is followed by OVER.
    window_next: bool,
    /// Past a select list (WHERE, GROUP BY, HAVING, ORDER BY): COUNT is
    /// left uncast there, where its type is no column's and the engine
    /// does not take a cast inside HAVING.
    past_select_list: bool,
    /// The FOR XML being rewritten is read back as text with
    /// `.value('.', …)`: its text is unescaped.
    xml_value: bool,
    /// A CREATE TABLE's column `COLLATE` is honoured ([`engine_collation`]);
    /// elsewhere it is dropped, as before.
    collations: bool,
    /// The top-level select list's explicit aliases ([`Forward::aliases`]).
    top_aliases: Vec<String>,
    /// The SELECT being rewritten is a derived table's (its rows are read,
    /// not compared): a column keeping a 100 ns digit is read whole there.
    project_ticks: bool,
    /// Output columns read whole with their 100 ns digit ([`Forward::ticks`]).
    tick_outputs: Vec<(String, &'static str)>,
    /// Output columns that are a binary of a known length
    /// ([`Forward::binary_lengths`]).
    binary_outputs: Vec<(String, super::tds::ColType)>,
    /// The one table an INFORMATION_SCHEMA view is read for (`WHERE
    /// TABLE_NAME = @t`, ANDed): only its rows are built.
    catalog_table: Option<String>,
    /// The one table a `sys` read is for (`object_id = OBJECT_ID('t')`,
    /// `OBJECT_NAME(object_id) = @p`), over views keyed by their table:
    /// only its rows are built. A subquery inherits it.
    sys_table: Option<String>,
    /// The words of a statement reading the catalogue, folded, with `*`
    /// when it has one: the views' rarely read columns are built only for a
    /// statement that names them. `None`: not known, all are.
    mentions: Option<std::collections::HashSet<String>>,
    /// The FROM relations of the SELECT whose list is being rewritten
    /// (`from_relations`): what types an aggregate's column argument.
    relations: Vec<(String, Option<String>)>,
    /// In a call, and whether the type of its value is read, by arithmetic
    /// around it or by the client: a NULL variable has its type there, and in
    /// no other call, whose text beside it the engine would refuse
    /// (`ISNULL(@f, '') = ''`).
    in_call: bool,
    type_read: bool,
    /// What the columns of the query being rewritten are read of.
    level: Option<Rc<whole::Level>>,
}

impl<'a> Cx<'a> {
    pub(crate) fn new(env: &'a dyn Env) -> Self {
        Cx {
            env,
            aliases: Vec::new(),
            row_lock: None,
            window_next: false,
            past_select_list: false,
            xml_value: false,
            collations: false,
            top_aliases: Vec::new(),
            project_ticks: false,
            tick_outputs: Vec::new(),
            binary_outputs: Vec::new(),
            catalog_table: None,
            sys_table: None,
            mentions: None,
            relations: Vec::new(),
            in_call: false,
            type_read: false,
            level: None,
        }
    }

    /// The constant columns of a catalogue view this statement may read.
    fn constants_of(&self, view: &str) -> Vec<catalog::Constant> {
        catalog::constants(view)
            .iter()
            .filter(|(name, ..)| self.mentions.as_ref().is_none_or(|m| m.contains("*") || m.contains(*name)))
            .copied()
            .collect()
    }
}

const STRING_FUNCTIONS: &[&str] = &[
    "NCHAR",
    "CHAR",
    "CONCAT",
    "CONCAT_WS",
    "UPPER",
    "LOWER",
    "LTRIM",
    "RTRIM",
    "TRIM",
    "SUBSTRING",
    "LEFT",
    "RIGHT",
    "REPLACE",
    "REPLICATE",
    "REVERSE",
    "STR",
    "FORMAT",
    "DB_NAME",
    "USER_NAME",
    "SUSER_SNAME",
    "SUSER_NAME",
    "HOST_NAME",
    "APP_NAME",
    "QUOTENAME",
    "STRING_AGG",
    "CHAR",
    "NCHAR",
    "SPACE",
    "OBJECT_NAME",
    "OBJECT_SCHEMA_NAME",
    "OBJECT_DEFINITION",
    "TYPE_NAME",
    "COL_NAME",
    "SCHEMA_NAME",
    "NEWID",
];

/// Whether the operand in `tokens[start..=end]` is plainly a string.
fn stringish(tokens: &[Token], start: usize, end: usize, cx: &Cx) -> bool {
    crate::core::stack_limit::must();
    let first = &tokens[start];
    match &first.tok {
        Tok::Str(_) => return true,
        Tok::UserVar(name) => {
            if let Some(p) = cx.env.param(name) {
                return p.string;
            }
            return cx.env.variable(name).is_some_and(|v| v.is_string());
        }
        Tok::Raw(r) => return r.starts_with('\''),
        Tok::Word(w) if end > start && tokens[start + 1].is_op("(") => {
            let upper = w.to_ascii_uppercase();
            if STRING_FUNCTIONS.contains(&upper.as_str()) {
                return true;
            }
            if upper == "CAST" || upper == "TRY_CAST" {
                if let Some(at) = find_top(&tokens[start + 2..end], 0, &["AS"]) {
                    return is_string_type(&tokens[start + 2 + at + 1..end]);
                }
            }
            if upper == "CONVERT" || upper == "TRY_CONVERT" {
                return is_string_type(&tokens[start + 2..end]);
            }
            if upper == "ISNULL" || upper == "COALESCE" {
                let args = split_commas(&tokens[start + 2..end]);
                return args
                    .iter()
                    .any(|a| !a.is_empty() && stringish(a, 0, a.len() - 1, cx));
            }
        }
        Tok::Op(o) if o == "(" => {
            if let Some(close) = matching_paren(tokens, start) {
                if close == end && close > start + 1 {
                    let inner = &tokens[start + 1..close];
                    // A parenthesised concatenation is a string.
                    return inner.iter().any(|t| matches!(t.tok, Tok::Str(_)))
                        && !inner.iter().any(|t| t.is_word("SELECT"));
                }
            }
        }
        _ => {}
    }
    false
}

fn operand_end(tokens: &[Token], i: usize) -> Option<usize> {
    let mut j = i;
    let first = tokens.get(j)?;
    if first.is_op("-") || first.is_op("+") {
        j += 1;
    }
    let t = tokens.get(j)?;
    if t.is_op("(") {
        return matching_paren(tokens, j);
    }
    if matches!(t.tok, Tok::Word(_)) && tokens.get(j + 1).is_some_and(|n| n.is_op("(")) {
        return matching_paren(tokens, j + 1);
    }
    while tokens.get(j + 1).is_some_and(|n| n.is_op(".")) && tokens.get(j + 2).is_some() {
        j += 2;
    }
    Some(j)
}

fn operand_start(tokens: &[Token], end: usize) -> Option<usize> {
    let mut j = end;
    if tokens.get(j)?.is_op(")") {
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
        if j > 0 && matches!(tokens[j - 1].tok, Tok::Word(_) | Tok::Raw(_)) {
            j -= 1;
        }
    }
    while j >= 2 && tokens[j - 1].is_op(".") {
        j -= 2;
    }
    Some(j)
}

fn interval_unit(part: &str) -> Option<(&'static str, i64)> {
    Some(match part.to_ascii_lowercase().as_str() {
        "year" | "yy" | "yyyy" => ("years", 1),
        "quarter" | "qq" | "q" => ("months", 3),
        "month" | "mm" | "m" => ("months", 1),
        "dayofyear" | "dy" | "y" | "day" | "dd" | "d" | "weekday" | "dw" | "w" => ("days", 1),
        "week" | "wk" | "ww" => ("days", 7),
        "hour" | "hh" => ("hours", 1),
        "minute" | "mi" | "n" => ("minutes", 1),
        "second" | "ss" | "s" => ("seconds", 1),
        "millisecond" | "ms" => ("milliseconds", 1),
        "microsecond" | "mcs" => ("microseconds", 1),
        _ => return None,
    })
}

fn extract_field(part: &str) -> Option<&'static str> {
    Some(match part.to_ascii_lowercase().as_str() {
        "year" | "yy" | "yyyy" => "year",
        "quarter" | "qq" | "q" => "quarter",
        "month" | "mm" | "m" => "month",
        "dayofyear" | "dy" | "y" => "doy",
        "day" | "dd" | "d" => "day",
        "weekday" | "dw" => "dow",
        "hour" | "hh" => "hour",
        "minute" | "mi" | "n" => "minute",
        "second" | "ss" | "s" => "second",
        "millisecond" | "ms" => "milliseconds",
        "microsecond" | "mcs" => "microseconds",
        _ => return None,
    })
}

/// A stable object id for a table name.
pub(crate) fn object_id(name: &str) -> i64 {
    let mut h: u32 = 0x811c9dc5;
    for b in name.to_lowercase().bytes() {
        h ^= b as u32;
        h = h.wrapping_mul(0x01000193);
    }
    (h & 0x3fff_ffff) as i64 + 1000
}

/// Comparisons that compare text without case where SQL Server does and the
/// engine would not: one naming a case-insensitive collation or
/// `database_default` (on a case-insensitive server), and, on such a server,
/// one between a string literal and an operand reading no column (`N'ABC' =
/// N'abc'`, `@x = N'Admin'`), which takes the database's collation. Both
/// operands go through the engine's key (`collation::CI_FUNCTION`); a column
/// side is the column's own business (its companion) and left alone unless
/// a collation is named. A variable assigned (`SET @x = N'a'`, `SELECT @a =
/// …`) is no comparison.
fn case_insensitive_comparisons(tokens: Vec<Token>, ci_default: bool) -> Vec<Token> {
    const STOP: &[&str] = &[
        "AND", "OR", "NOT", "WHEN", "THEN", "ELSE", "END", "CASE", "WHERE", "ON", "HAVING", "IF", "WHILE", "SET", "SELECT",
        "FROM", "ORDER", "GROUP", "UNION", "EXCEPT", "INTERSECT", "RETURN", "PRINT", "VALUES", "INTO", "BY", "DECLARE", "IS",
        "IN", "LIKE", "BETWEEN", "EXISTS", "TOP", "OUTPUT", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS", "APPLY",
        "ESCAPE",
    ];
    // LIKE too: its pattern compares under the same collation (`N'ABCdef'
    // LIKE N'abc%'` holds on a case-insensitive server).
    // And the SIMILAR TO a bracket pattern became (`bracket_like_patterns`).
    let is_pattern_op = |t: &Token| t.is_word("LIKE") || matches!(&t.tok, Tok::Raw(r) if r == "SIMILAR TO");
    let is_cmp = |t: &Token| {
        matches!(&t.tok, Tok::Op(o) if matches!(o.as_str(), "=" | "<>" | "!=" | "<" | ">" | "<=" | ">=")) || is_pattern_op(t)
    };
    let stops = |t: &Token| t.is_op(",") || t.is_op(";") || STOP.iter().any(|w| t.is_word(w));
    let ci_name = |n: &str| engine_collation(n).is_some() || (ci_default && (n.eq_ignore_ascii_case("database_default") || n.eq_ignore_ascii_case("catalog_default")));
    if !tokens.iter().any(is_cmp) {
        return tokens;
    }
    // (left start, op, right end exclusive, wrapped) of each comparison to
    // rewrite: wrapped in the key, or (literals under a byte collation) with
    // the COLLATE dropped, which the bytes already are.
    let mut spans: Vec<(usize, usize, usize, usize, bool)> = Vec::new();
    for op in 0..tokens.len() {
        // The last span alone can hold it: they are found in order.
        if !is_cmp(&tokens[op]) || spans.last().is_some_and(|&(.., b, _)| op < b) {
            continue;
        }
        // `x NOT LIKE p`: the operand is before the NOT.
        let left_end = if is_pattern_op(&tokens[op]) && op > 0 && tokens[op - 1].is_word("NOT") { op - 1 } else { op };
        let mut a = left_end;
        let mut depth = 0i32;
        while a > 0 {
            let t = &tokens[a - 1];
            if t.is_op(")") {
                depth += 1;
            } else if t.is_op("(") {
                if depth == 0 {
                    break;
                }
                depth -= 1;
            } else if depth == 0 && (stops(t) || is_cmp(t)) {
                break;
            }
            a -= 1;
        }
        let mut b = op + 1;
        depth = 0;
        while b < tokens.len() {
            let t = &tokens[b];
            if t.is_op("(") {
                depth += 1;
            } else if t.is_op(")") {
                if depth == 0 {
                    break;
                }
                depth -= 1;
            } else if depth == 0 && (stops(t) || is_cmp(t)) {
                break;
            }
            b += 1;
        }
        let (left, right) = (&tokens[a..left_end], &tokens[op + 1..b]);
        if left.is_empty() || right.is_empty() {
            continue;
        }
        // A variable assigned, not compared.
        let before = a.checked_sub(1).map(|k| &tokens[k]);
        if matches!(left, [t] if matches!(t.tok, Tok::UserVar(_)))
            && before.is_some_and(|t| t.is_word("SET") || t.is_word("SELECT") || t.is_word("DECLARE") || t.is_op(","))
        {
            continue;
        }
        let collated = |side: &[Token]| side.windows(2).any(|w| w[0].is_word("COLLATE") && w[1].ident().is_some_and(ci_name));
        let named = collated(left) || collated(right);
        // Reads no column: literals, variables, parameters, calls and casts.
        let columnless = |side: &[Token]| {
            side.iter().enumerate().all(|(k, t)| match &t.tok {
                Tok::Quoted(_) => false,
                Tok::Word(w) => {
                    side.get(k + 1).is_some_and(|n| n.is_op("("))
                        || w.eq_ignore_ascii_case("NULL")
                        || w.eq_ignore_ascii_case("AS")
                        || w.eq_ignore_ascii_case("COLLATE")
                        || k.checked_sub(1).is_some_and(|p| side[p].is_word("AS") || side[p].is_word("COLLATE"))
                }
                _ => true,
            })
        };
        let string = |side: &[Token]| side.iter().any(|t| matches!(t.tok, Tok::Str(_)));
        // A collation named that compares by the bytes (`_BIN2`, `_CS_AS`)
        // outranks the database's.
        let exact = |side: &[Token]| side.windows(2).any(|w| w[0].is_word("COLLATE") && w[1].ident().is_some_and(|n| !ci_name(n)));
        // Bytes compare as bytes (`CAST(N'a' AS varbinary(10))`, `0x61`).
        let binary = |side: &[Token]| {
            side.iter().any(|t| matches!(t.tok, Tok::Hex(_)) || ["VARBINARY", "BINARY", "IMAGE", "ROWVERSION"].iter().any(|w| t.is_word(w)))
        };
        if binary(left) || binary(right) {
            continue;
        }
        let both_columnless = columnless(left) && columnless(right);
        if (exact(left) || exact(right)) && !named {
            // A binary collation is the bytes for every comparison. A
            // dictionary one (`_CS_AS`) only for equality and a plain LIKE:
            // its order ('a' < 'B') and a bracket range are not the bytes',
            // so those stay refused rather than answered by the bytes.
            let dictionary = |side: &[Token]| {
                side.windows(2).any(|w| {
                    w[0].is_word("COLLATE")
                        && w[1].ident().is_some_and(|n| !ci_name(n) && !n.to_ascii_uppercase().contains("_BIN"))
                })
            };
            let ordering = matches!(&tokens[op].tok, Tok::Op(o) if matches!(o.as_str(), "<" | ">" | "<=" | ">="))
                || matches!(&tokens[op].tok, Tok::Raw(r) if r == "SIMILAR TO");
            if both_columnless && !(ordering && (dictionary(left) || dictionary(right))) {
                spans.push((a, left_end, op, b, false));
            }
            continue;
        }
        let literal = ci_default && both_columnless && (string(left) || string(right));
        if named || literal {
            spans.push((a, left_end, op, b, true));
        }
    }
    if spans.is_empty() {
        return tokens;
    }
    let wrap = |side: &[Token]| -> Vec<Token> {
        // The case-insensitive COLLATE it named is what the key does.
        let mut inner: Vec<Token> = Vec::new();
        let mut k = 0;
        while k < side.len() {
            if side[k].is_word("COLLATE") && side.get(k + 1).and_then(|n| n.ident()).is_some_and(ci_name) {
                k += 2;
                continue;
            }
            inner.push(side[k].clone());
            k += 1;
        }
        let mut out = vec![Token::raw(crate::core::rql::collation::CI_FUNCTION), Token::op("(")];
        out[0].space = side.first().is_none_or(|t| t.space);
        out[1].space = false;
        out.extend(inner);
        out.push(Token::op(")"));
        out
    };
    let bare = |side: &[Token]| -> Vec<Token> {
        let mut inner: Vec<Token> = Vec::new();
        let mut k = 0;
        while k < side.len() {
            if side[k].is_word("COLLATE") && side.get(k + 1).is_some_and(|n| n.ident().is_some()) {
                k += 2;
                continue;
            }
            inner.push(side[k].clone());
            k += 1;
        }
        inner
    };
    let mut out = Vec::with_capacity(tokens.len() + spans.len() * 6);
    let mut at = 0;
    for (a, left_end, op, b, wrapped) in spans {
        out.extend_from_slice(&tokens[at..a]);
        if wrapped {
            out.extend(wrap(&tokens[a..left_end]));
        } else {
            out.extend(bare(&tokens[a..left_end]));
        }
        // The operator, with the NOT of a NOT LIKE.
        out.extend_from_slice(&tokens[left_end..=op]);
        // A literal pattern is folded itself: the pattern stays a literal,
        // which a bracket set's SIMILAR TO needs (`N'[A-C]BC'`).
        let pattern = bare(&tokens[op + 1..b]);
        if wrapped && is_pattern_op(&tokens[op]) && let [Token { tok: Tok::Str(p), .. }] = pattern.as_slice() {
            let mut folded = pattern[0].clone();
            folded.tok = Tok::Str(String::from_utf8_lossy(p).to_lowercase().into_bytes());
            out.push(folded);
        } else if wrapped {
            out.extend(wrap(&tokens[op + 1..b]));
        } else {
            out.extend(bare(&tokens[op + 1..b]));
        }
        at = b;
    }
    out.extend_from_slice(&tokens[at..]);
    out
}

/// The declared length of a CHAR(n) / NCHAR(n) column `x` names, when every
/// column of the name has the same one.
fn bpchar_width(x: &[Token], env: &dyn Env) -> Option<usize> {
    if x.is_empty() || !x.iter().all(|t| t.ident().is_some() || t.is_op(".")) {
        return None;
    }
    let n = x.last()?.ident()?.to_ascii_lowercase();
    let database = env.database();
    let mut found: Option<usize> = None;
    for t in database.table_names() {
        let Some(v) = database.schema_view(&t) else { continue };
        for f in v.schema().fields.iter().filter(|f| !f.is_deleted && f.name == n) {
            let w = match f.text_typmod() {
                Some(crate::core::rql::type_modifier::TextTypmod::Bpchar(w)) if w > 0 => w as usize,
                _ => return None,
            };
            match found {
                Some(prev) if prev != w => return None,
                _ => found = Some(w),
            }
        }
    }
    found
}

/// Whether a string literal token was written `N'…'`: its source span is
/// the value's bytes, its doubled quotes and the two quotes, and one more
/// for the N.
fn unicode_literal(t: &Token) -> bool {
    let Tok::Str(v) = &t.tok else { return false };
    let quotes = v.iter().filter(|&&b| b == b'\'').count();
    let plain = v.len() + quotes + 2;
    t.span.1.saturating_sub(t.span.0) > plain
}

/// Whether `x` names a column declared non-Unicode in every table that has
/// a column of the name (`VARCHAR_MARK`).
fn varchar_column(x: &[Token], env: &dyn Env) -> bool {
    let Some(n) = x.last().and_then(|t| t.ident()).map(str::to_ascii_lowercase) else { return false };
    let database = env.database();
    let mut any = false;
    for t in database.table_names() {
        let Some(v) = database.schema_view(&t) else { continue };
        if v.schema().fields.iter().any(|f| !f.is_deleted && f.name == n) {
            if env.shown(&t, Some(&format!("{VARCHAR_MARK}{}", name_key(&n)))).is_none() {
                return false;
            }
            any = true;
        }
    }
    any
}

/// The type of `x` when it is a (qualified) column name every live column of
/// which, in any table, has that one type; `None` otherwise.
fn column_type(x: &[Token], env: &dyn Env) -> Option<crate::core::db_type::DbType> {
    if x.is_empty() || !x.iter().all(|t| t.ident().is_some() || t.is_op(".")) {
        return None;
    }
    let n = x.last()?.ident()?.to_ascii_lowercase();
    let database = env.database();
    let mut found: Option<crate::core::db_type::DbType> = None;
    for t in database.table_names() {
        let Some(v) = database.schema_view(&t) else { continue };
        for f in v.schema().fields.iter().filter(|f| !f.is_deleted && f.name == n) {
            match &found {
                Some(d) if *d != f.db_type => return None,
                _ => found = Some(f.db_type.clone()),
            }
        }
    }
    found
}

/// Whether `x` is a column of type bit: a (qualified) name every live
/// column of which, in any table, is a boolean; or, naming none, a catalogue
/// flag (`is_…`, `has_…`, the sys views' bit columns).
fn bit_operand(x: &[Token], env: &dyn Env) -> bool {
    if x.is_empty() || !x.iter().all(|t| t.ident().is_some() || t.is_op(".")) {
        return false;
    }
    let Some(n) = x.last().and_then(|t| t.ident()).map(str::to_ascii_lowercase) else { return false };
    let database = env.database();
    let mut seen = false;
    for t in database.table_names() {
        let Some(v) = database.schema_view(&t) else { continue };
        for f in v.schema().fields.iter().filter(|f| !f.is_deleted && f.name == n) {
            if f.db_type != crate::core::db_type::DbType::BOOL {
                return false;
            }
            seen = true;
        }
    }
    seen || n.starts_with("is_") || n.starts_with("has_")
}

/// A join nested without parentheses, `LEFT JOIN X x INNER JOIN Y y ON c1
/// ON c2` (NPoco's, Umbraco's content queries): the engine read the first
/// JOIN as missing its ON. One inner join nested in another join, as the
/// flat joins it means:
///
/// - `INNER JOIN X x INNER JOIN Y y ON c1 ON c2`: `INNER JOIN X x ON c2
///   INNER JOIN Y y ON c1` (inner joins regroup freely);
/// - `LEFT JOIN X x INNER JOIN Y y ON c1 ON c2`: `LEFT JOIN X x ON (c2) AND
///   EXISTS (SELECT 1 FROM Y y WHERE c1) LEFT JOIN Y y ON c1`: an `x` with no
///   `y` is no match (the group yields nothing for it), and each `y` of a
///   matched `x` is a row, as the group gives.
///
/// Any other nesting is left as written.
fn nested_joins(tokens: Vec<Token>) -> Vec<Token> {
    let mut tokens = tokens;
    for _ in 0..16 {
        match flatten_one_nested_join(&tokens) {
            Some(next) => tokens = next,
            None => break,
        }
    }
    tokens
}

fn flatten_one_nested_join(tokens: &[Token]) -> Option<Vec<Token>> {
    if tokens.iter().filter(|t| t.is_word("JOIN")).count() < 2 {
        return None;
    }
    const ENDS: &[&str] = &["WHERE", "GROUP", "ORDER", "HAVING", "UNION", "EXCEPT", "INTERSECT", "OPTION", "FOR", "WINDOW"];
    const JOIN_START: &[&str] = &["INNER", "LEFT", "RIGHT", "FULL", "JOIN", "CROSS", "OUTER"];
    // The end of a relation (name or parenthesised) and its alias from `k`.
    let relation_end = |mut k: usize| -> Option<usize> {
        if tokens.get(k).is_some_and(|t| t.is_op("(")) {
            k = matching_paren(tokens, k)? + 1;
        } else {
            while tokens.get(k).is_some_and(|t| t.ident().is_some()) && tokens.get(k + 1).is_some_and(|t| t.is_op(".")) {
                k += 2;
            }
            tokens.get(k)?.ident()?;
            k += 1;
        }
        if kw(tokens, k, "AS") {
            k += 1;
        }
        if tokens.get(k).is_some_and(|t| t.ident().is_some() && !JOIN_START.iter().chain(["ON"].iter()).any(|w| t.is_word(w))) {
            k += 1;
        }
        Some(k)
    };
    for j in 0..tokens.len() {
        if !tokens[j].is_word("JOIN") {
            continue;
        }
        // The outer join's kind: INNER / plain, or LEFT [OUTER].
        let left = (j >= 1 && tokens[j - 1].is_word("LEFT")) || (j >= 2 && tokens[j - 1].is_word("OUTER") && tokens[j - 2].is_word("LEFT"));
        let inner = !left && !(j >= 1 && (tokens[j - 1].is_word("RIGHT") || tokens[j - 1].is_word("FULL") || tokens[j - 1].is_word("CROSS") || tokens[j - 1].is_word("OUTER")));
        let x_end = relation_end(j + 1)?;
        // The nested join: INNER JOIN / JOIN only.
        let (inner_join_at, y_start) = if kw(tokens, x_end, "INNER") && kw(tokens, x_end + 1, "JOIN") {
            (x_end, x_end + 2)
        } else if kw(tokens, x_end, "JOIN") {
            (x_end, x_end + 1)
        } else {
            continue;
        };
        if !(left || inner) {
            continue;
        }
        let y_end = relation_end(y_start)?;
        if !kw(tokens, y_end, "ON") {
            continue;
        }
        // c1 runs to the next ON at depth 0 (the outer one), with no other
        // JOIN in between.
        let mut depth = 0i32;
        let mut outer_on = None;
        for m in y_end + 1..tokens.len() {
            let t = &tokens[m];
            if t.is_op("(") {
                depth += 1;
            } else if t.is_op(")") {
                if depth == 0 {
                    break;
                }
                depth -= 1;
            } else if depth == 0 {
                if t.is_word("ON") {
                    outer_on = Some(m);
                    break;
                }
                if JOIN_START.iter().chain(ENDS.iter()).any(|w| t.is_word(w)) {
                    break;
                }
            }
        }
        let outer_on = outer_on?;
        // c2 runs to the next join, clause word or closing parenthesis.
        let mut c2_end = tokens.len();
        depth = 0;
        for m in outer_on + 1..tokens.len() {
            let t = &tokens[m];
            if t.is_op("(") {
                depth += 1;
            } else if t.is_op(")") {
                if depth == 0 {
                    c2_end = m;
                    break;
                }
                depth -= 1;
            } else if depth == 0 && JOIN_START.iter().chain(ENDS.iter()).any(|w| t.is_word(w)) {
                c2_end = m;
                break;
            }
        }
        let x = &tokens[j + 1..x_end];
        let y = &tokens[y_start..y_end];
        let c1 = &tokens[y_end + 1..outer_on];
        let c2 = &tokens[outer_on + 1..c2_end];
        let _ = inner_join_at;
        let mut out: Vec<Token> = tokens[..=j].to_vec();
        out.extend_from_slice(x);
        out.push(Token::word("ON"));
        out.push(Token::op("("));
        out.extend_from_slice(c2);
        out.push(Token::op(")"));
        if left {
            out.push(Token::word("AND"));
            out.push(Token::word("EXISTS"));
            out.push(Token::op("("));
            out.push(Token::word("SELECT"));
            out.push(Token::new(Tok::Num("1".into())));
            out.push(Token::word("FROM"));
            out.extend_from_slice(y);
            out.push(Token::word("WHERE"));
            out.extend_from_slice(c1);
            out.push(Token::op(")"));
            out.push(Token::word("LEFT"));
        } else {
            out.push(Token::word("INNER"));
        }
        out.push(Token::word("JOIN"));
        out.extend_from_slice(y);
        out.push(Token::word("ON"));
        out.extend_from_slice(c1);
        out.extend_from_slice(&tokens[c2_end..]);
        return Some(out);
    }
    None
}

/// `sp_fkeys`' rows as a T-SQL SELECT over `sys.rdb_fkeys`, from its
/// arguments by name (`@pktable_name`, …) or position, each as T-SQL text
/// (`NULL`, `N'x'`, `@P0`). Names compare without case, as SQL Server's do.
pub(crate) fn sp_fkeys_select(args: &[(Option<String>, String)], ordered: bool) -> String {
    const NAMES: [&str; 6] = ["pktable_name", "pktable_owner", "pktable_qualifier", "fktable_name", "fktable_owner", "fktable_qualifier"];
    let mut by: [Option<String>; 6] = Default::default();
    let mut position = 0;
    for (name, value) in args {
        let at = match name {
            Some(n) => NAMES.iter().position(|x| x.eq_ignore_ascii_case(n.trim_start_matches('@'))),
            None => {
                position += 1;
                Some(position - 1)
            }
        };
        if let Some(at) = at.filter(|&a| a < 6) {
            by[at] = Some(value.clone());
        }
    }
    let mut conds = vec!["1 = 1".to_string()];
    for (at, column) in [(0, "PKTABLE_NAME"), (3, "FKTABLE_NAME")] {
        if let Some(v) = &by[at] {
            conds.push(format!("({v} IS NULL OR LOWER({column}) = LOWER({v}))"));
        }
    }
    // Named as ODBC names them, in capitals (a client reading them as
    // written: pyodbc, a DataTable). An INSERT … EXEC takes them by position.
    let columns = if ordered {
        [
            "PKTABLE_QUALIFIER", "PKTABLE_OWNER", "PKTABLE_NAME", "PKCOLUMN_NAME", "FKTABLE_QUALIFIER", "FKTABLE_OWNER",
            "FKTABLE_NAME", "FKCOLUMN_NAME", "KEY_SEQ", "UPDATE_RULE", "DELETE_RULE", "FK_NAME", "PK_NAME", "DEFERRABILITY",
        ]
        .iter()
        .map(|c| format!("{c} AS [{c}]"))
        .collect::<Vec<_>>()
        .join(", ")
    } else {
        "*".to_string()
    };
    format!(
        "SELECT {columns} FROM sys.rdb_fkeys WHERE {}{}",
        conds.join(" AND "),
        if ordered { " ORDER BY FKTABLE_NAME, KEY_SEQ" } else { "" }
    )
}

/// The object id of `column`'s DEFAULT (`sys.default_constraints`).
fn default_object_id(table: &str, column: &str) -> i64 {
    object_id(&format!("{table}\u{1}df\u{1}{column}"))
}

/// A default's definition as SQL Server shows it: a number in two pairs of
/// parentheses (`((0))`), anything else in one (`('x')`, `(getdate())`).
/// A string on a Unicode column (every text column reads as nvarchar here)
/// is shown `(N'z')`, as SQL Server shows the N'…' that the column's
/// scripts write.
fn tsql_default_definition(expression: &str, unicode: bool) -> String {
    let e = expression.trim();
    let e = e.split("::").next().unwrap_or(e).trim();
    let number = !e.is_empty() && e.trim_start_matches(['-', '+']).chars().all(|c| c.is_ascii_digit() || c == '.');
    if number {
        format!("(({e}))")
    } else if unicode && e.starts_with('\'') {
        format!("(N{e})")
    } else {
        format!("({e})")
    }
}

/// The foreign keys as objects (`sys.objects` type F, OBJECT_ID('FK_x',
/// 'F'), OBJECT_NAME of `sys.foreign_keys.object_id`): (object id, name as
/// declared, its table). The ids are `sys.foreign_keys`'.
fn fk_objects(env: &dyn Env) -> Vec<(i64, String, String)> {
    let database = env.database();
    let mut out = Vec::new();
    for t in database.table_names() {
        if t.starts_with("__") && env.shown(&t, None).is_none() {
            continue;
        }
        let Some(view) = database.schema_view(&t) else { continue };
        for fk in view.schema().foreign_keys.iter().filter(|k| !k.is_deleted) {
            let name = env.shown_object(&name_key(&fk.name)).unwrap_or_else(|| plain_name(&fk.name));
            out.push((object_id(&format!("{t}.{}", fk.name)), name, t.clone()));
        }
    }
    out
}

/// `COL_LENGTH`: a column's length in bytes as SQL Server counts it, `None`
/// for no such table or column. Text is the engine's one kind, shown as
/// SQL Server's Unicode one, so a declared length counts two bytes a
/// character (a column declared `varchar(n)` reads 2n, not n); text with no
/// declared length, and binary, are `max`: -1.
fn col_length(table: &str, column: &str, env: &dyn Env) -> Option<i64> {
    use crate::core::db_type::DbType as D;
    use crate::core::rql::type_modifier::TextTypmod;
    let mut table = object_name_in(table);
    if table.starts_with('#') {
        table = env.temp_name(&table);
    }
    let column = super::lex::last_name_part(column);
    let view = env.database().schema_view(&table)?;
    let schema = view.schema();
    let field = schema.fields.iter().find(|f| {
        !f.is_deleted
            && !crate::core::rql::nullable::is_hidden(&f.name)
            && (f.name.eq_ignore_ascii_case(&column)
                || env.shown(&table, Some(&f.name)).is_some_and(|s| s.eq_ignore_ascii_case(&column)))
    })?;
    // The bytes a fractional-second precision adds to a time.
    let fraction = |base: i64| match field.text_typmod() {
        Some(TextTypmod::Precision(p)) if p <= 2 => base,
        Some(TextTypmod::Precision(p)) if p <= 4 => base + 1,
        _ => base + 2,
    };
    Some(match &field.db_type {
        D::STRING if !field.json_text => match field.text_typmod() {
            Some(TextTypmod::Varchar(n) | TextTypmod::Bpchar(n)) if n > 0 => i64::from(n) * 2,
            _ => -1,
        },
        D::DECIMAL | D::I128 | D::U64 | D::U128 => {
            match crate::core::rql::type_modifier::precision_of(&field.name, &schema.type_modifiers).unwrap_or(38) {
                0..=9 => 5,
                10..=19 => 9,
                20..=28 => 13,
                _ => 17,
            }
        }
        D::TIME => fraction(3),
        D::TIMESTAMP | D::DATETIME if field.text_typmod().and_then(legacy_datetime_name) == Some("datetime") => 8,
        D::TIMESTAMP | D::DATETIME if field.text_typmod().and_then(legacy_datetime_name) == Some("smalldatetime") => 4,
        D::TIMESTAMP => fraction(6),
        D::DATETIME if field.without_time_zone => fraction(6),
        D::DATETIME => fraction(8),
        other => i64::from(type_ids(&tsql_type_name(other, field.without_time_zone, field.json_text)).1),
    })
}

/// `[dbo].[t]`, `dbo.t`, `t` written in a string (OBJECT_ID's argument),
/// as the engine keeps it (`sql_scan::stored_identifier`).
fn object_name_in(text: &str) -> String {
    crate::core::sql_scan::stored_identifier(&super::lex::last_name_part(text).to_lowercase()).into_owned()
}

/// A stored name as a person reads it, where no declared spelling is known.
fn plain_name(name: &str) -> String {
    super::lex::decode_dots(&crate::core::sql_scan::shown_spaces(name)).into_owned()
}

/// A relation's name as it is shown.
fn relation_shown(env: &dyn Env, name: &str) -> String {
    env.shown(name, None).unwrap_or_else(|| plain_name(name))
}

/// The CHECK constraints the login may see: (object id, name, table, the
/// constraint, its definition when the login may read it).
fn check_objects(env: &dyn Env) -> Vec<(i64, String, String, String, Option<String>)> {
    let database = env.database();
    let x = env.extras();
    let mut out = Vec::new();
    for t in database.table_names() {
        if (t.starts_with("__") && env.shown(&t, None).is_none()) || !x.sees(&t) {
            continue;
        }
        let Some(view) = database.schema_view(&t) else { continue };
        for c in view.schema().checks.iter().filter(|c| !c.is_deleted) {
            let name = env.shown_object(&name_key(&c.name)).unwrap_or_else(|| plain_name(&c.name));
            let definition = x.defines(&t).then(|| {
                let e = plain_name(c.shown().trim());
                if e.starts_with('(') && e.ends_with(')') { e } else { format!("({e})") }
            });
            out.push((object_id(&format!("{t}.{}", c.name)), name, t.clone(), c.name.clone(), definition));
        }
    }
    out
}

/// The columns' DEFAULTs as objects (`sys.default_constraints`): (object id,
/// name, table, definition). An identity's is none.
fn default_objects(env: &dyn Env) -> Vec<(i64, String, String, String)> {
    let database = env.database();
    let mut out = Vec::new();
    for t in database.table_names() {
        if t.starts_with("__") && env.shown(&t, None).is_none() {
            continue;
        }
        let Some(view) = database.schema_view(&t) else { continue };
        let schema = view.schema();
        for f in schema.fields.iter().filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name)) {
            let Some(default) = schema.defaults.iter().filter(|d| !d.is_deleted && d.column == f.name).map(|d| d.shown().into_owned()).next_back()
            else {
                continue;
            };
            if default.to_ascii_lowercase().starts_with("nextval(") {
                continue;
            }
            let unicode = f.db_type == crate::core::db_type::DbType::STRING && !f.json_text;
            out.push((
                default_object_id(&t, &f.name),
                default_constraint_name(env, &t, &f.name),
                t.clone(),
                tsql_default_definition(&default, unicode),
            ));
        }
    }
    out
}

/// An argument's text where it is known now: a literal, a parameter's value
/// or a variable's (`Some(None)` for NULL and DEFAULT).
fn settled_text(a: &[Token], env: &dyn Env) -> Option<Option<String>> {
    known_text(a, env).or_else(|| match a {
        [Token { tok: Tok::UserVar(v), .. }] => env.variable(v).map(|v| v.text()),
        [t] if t.is_word("DEFAULT") => Some(None),
        [Token { tok: Tok::Num(n), .. }] => Some(Some(n.clone())),
        _ => None,
    })
}

/// `item` as a FROM item, aliased by `name` unless `next` gives an alias: an
/// engine derived table needs one.
fn push_from_item(out: &mut Vec<Token>, item: String, next: Option<&Token>, name: &str) {
    out.push(Token::raw(item));
    let given = next.is_some_and(|a| a.is_word("AS") || (matches!(a.tok, Tok::Word(_) | Tok::Quoted(_)) && !is_clause_word(a)));
    if !given {
        out.push(Token::raw(quote_ident(name)));
    }
}

/// `fn_listextendedproperty(name, 'SCHEMA', s, 'TABLE' | 'VIEW', t, 'COLUMN',
/// c)`: the comments (`MS_Description`) of the level the arguments name, a
/// NULL name being each of its level.
fn extended_property_list(args: &[Vec<Token>], cx: &Cx) -> Result<String, TsqlError> {
    const COLUMNS: &str = "objtype:text objname:text name:text value:text";
    if args.len() != 7 {
        return Err(TsqlError::new(
            if args.len() < 7 { 313 } else { 8144 },
            "An insufficient or excessive number of arguments were supplied for the procedure or function fn_listextendedproperty.",
        ));
    }
    let mut known = Vec::with_capacity(7);
    for a in args {
        known.push(settled_text(a, cx.env).ok_or_else(|| TsqlError::unsupported("fn_listextendedproperty of an expression"))?);
    }
    let level = |k: usize| known[k].as_deref().map(str::to_ascii_uppercase);
    let ours = known[0].as_deref().is_none_or(|n| n.eq_ignore_ascii_case("MS_Description"))
        && level(1).as_deref() == Some("SCHEMA")
        && known[2].as_deref().is_none_or(|s| s.eq_ignore_ascii_case("dbo"));
    let x = cx.env.extras();
    let mut rows = Vec::new();
    for (relation, column, body) in x.comments.iter().filter(|_| ours) {
        let kind = if x.views.iter().any(|v| v.name == *relation) { "VIEW" } else { "TABLE" };
        let shown = relation_shown(cx.env, relation);
        if level(3).as_deref() != Some(kind) || known[4].as_deref().is_some_and(|n| !n.eq_ignore_ascii_case(&shown)) {
            continue;
        }
        let (ty, name) = match (column, level(5).as_deref()) {
            (None, None) => (kind, shown),
            (Some(c), Some("COLUMN")) => {
                let c = cx.env.shown(relation, Some(c)).unwrap_or_else(|| plain_name(c));
                if known[6].as_deref().is_some_and(|n| !n.eq_ignore_ascii_case(&c)) {
                    continue;
                }
                ("COLUMN", c)
            }
            _ => continue,
        };
        rows.push(format!("('{ty}', {}, 'MS_Description', {})", sql_str(&name), sql_str(body)));
    }
    Ok(super::lex::decode_dots(&filled_or_empty(rows, COLUMNS)).into_owned())
}

/// `GENERATE_SERIES(start, stop [, step])` in a FROM list: one column,
/// `value`, counting down when the start is the larger and no step is given.
fn series(args: &[Vec<Token>], cx: &mut Cx) -> Result<String, TsqlError> {
    if !(2..=3).contains(&args.len()) {
        return Err(TsqlError::new(174, "The GENERATE_SERIES function requires 2 to 3 arguments."));
    }
    let number = |a: &[Token]| -> Option<i64> {
        match a {
            [sign, n] if sign.is_op("-") => match &n.tok {
                Tok::Num(n) => n.parse::<i64>().ok().map(|n| -n),
                _ => None,
            },
            _ => settled_text(a, cx.env).flatten().and_then(|t| t.trim().parse().ok()),
        }
    };
    let ends = (number(&args[0]), number(&args[1]));
    let mut call = Vec::new();
    for (k, a) in args.iter().enumerate() {
        call.push(match (k, ends) {
            (0, (Some(n), _)) | (1, (_, Some(n))) => n.to_string(),
            _ => render_text(&rewrite_expr(a.clone(), cx)?),
        });
    }
    if args.len() == 2 && matches!(ends, (Some(a), Some(b)) if a > b) {
        call.push("-1".into());
    }
    let ints = matches!(ends, (Some(a), Some(b)) if i32::try_from(a).is_ok() && i32::try_from(b).is_ok());
    Ok(format!(
        "(SELECT {} AS \"value\" FROM generate_series({}) AS g(n))",
        if ints { "CAST(g.n AS integer)" } else { "g.n" },
        call.join(", ")
    ))
}

/// `SELECT g FROM GENERATE_SERIES(1, 3) g`: PostgreSQL names the function's
/// one column by its alias, SQL Server `value`. The bare alias is read as
/// that column when the query, whose items start at `at`, has this one
/// relation and no query inside, so that it can mean nothing else.
fn series_by_alias(tokens: Vec<Token>, at: usize) -> Vec<Token> {
    let Some(from) = find_top(&tokens, at, &["FROM"]) else { return tokens };
    if !kw(&tokens, from + 1, "GENERATE_SERIES") || !tokens.get(from + 2).is_some_and(|t| t.is_op("(")) {
        return tokens;
    }
    let Some(close) = matching_paren(&tokens, from + 2) else { return tokens };
    let alias_at = close + 1 + usize::from(kw(&tokens, close + 1, "AS"));
    let alias = match tokens.get(alias_at) {
        Some(t) if !is_clause_word(t) => t.ident().map(str::to_string),
        _ => None,
    };
    let Some(alias) = alias.filter(|a| !a.eq_ignore_ascii_case("value")) else { return tokens };
    let last = tokens.get(alias_at + 1).is_none_or(|t| {
        t.is_op(")") || ["WHERE", "GROUP", "HAVING", "ORDER", "OPTION", "OFFSET", "FOR"].iter().any(|w| t.is_word(w))
    });
    if !last || tokens[at..].iter().any(|t| t.is_word("SELECT")) {
        return tokens;
    }
    let named = |t: &Token| t.ident().is_some_and(|n| n.eq_ignore_ascii_case(&alias));
    let column = |part: &[Token]| -> Vec<Token> {
        part.iter()
            .enumerate()
            .map(|(k, t)| {
                let qualified = k > 0 && part[k - 1].is_op(".");
                let qualifies = part.get(k + 1).is_some_and(|n| n.is_op(".") || n.is_op("("));
                if named(t) && !qualified && !qualifies {
                    Token { tok: Tok::Word("value".into()), ..t.clone() }
                } else {
                    t.clone()
                }
            })
            .collect()
    };
    let mut out = tokens[..at].to_vec();
    // Whether an item other than the column itself is named as the relation
    // is: `10 - value AS s`.
    let mut output = false;
    for (k, item) in split_commas(&tokens[at..from]).into_iter().enumerate() {
        if k > 0 {
            out.push(Token::op(","));
        }
        if item.len() == 1 && named(&item[0]) {
            out.extend([Token::word("value"), Token::word("AS"), item[0].clone()]);
        } else if item.len() >= 3 && item[1].is_op("=") {
            // T-SQL's `alias = expr`.
            output |= named(&item[0]) || matches!(&item[0].tok, Tok::Str(s) if s.eq_ignore_ascii_case(alias.as_bytes()));
            out.extend(item[..2].iter().cloned());
            out.extend(column(&item[2..]));
        } else {
            let (expr, name) = split_alias(&item);
            let expr = expr.len();
            output |= name.is_some_and(|n| n.eq_ignore_ascii_case(&alias));
            out.extend(column(&item[..expr]));
            out.extend(item[expr..].iter().cloned());
        }
    }
    out.extend(tokens[from..=alias_at].iter().cloned());
    let tail = &tokens[alias_at + 1..];
    let mut read = column(tail);
    // A sort key that is a name alone is the select list's before it is the
    // relation's; within an expression it is the relation's.
    if let Some(order) = find_top(tail, 0, &["ORDER"]).filter(|_| output) {
        let mut depth = 0i32;
        for k in order + 1..tail.len() {
            if tail[k].is_op("(") {
                depth += 1;
            } else if tail[k].is_op(")") {
                depth -= 1;
            }
            let starts = tail[k - 1].is_word("BY") || tail[k - 1].is_op(",");
            let ends = tail.get(k + 1).is_none_or(|n| {
                n.is_op(",") || n.is_op(")") || ["ASC", "DESC", "OFFSET", "OPTION", "FOR"].iter().any(|w| n.is_word(w))
            });
            if depth == 0 && starts && ends {
                read[k] = tail[k].clone();
            }
        }
    }
    out.extend(read);
    out
}

/// `WITH c AS (… UNION ALL SELECT … FROM c)`: T-SQL has no word for a CTE
/// that reads itself, where the engine, as PostgreSQL, takes the name for a
/// table's without `RECURSIVE`. Put in when one of the CTEs does.
fn recursive_with(mut tokens: Vec<Token>) -> Vec<Token> {
    if !kw(&tokens, 0, "WITH") {
        return tokens;
    }
    let mut at = 1;
    while let Some(name) = tokens.get(at).and_then(|t| t.ident()) {
        let mut open = at + 1;
        if tokens.get(open).is_some_and(|t| t.is_op("(")) {
            let Some(close) = matching_paren(&tokens, open) else { break };
            open = close + 1;
        }
        if !kw(&tokens, open, "AS") || !tokens.get(open + 1).is_some_and(|t| t.is_op("(")) {
            break;
        }
        let Some(close) = matching_paren(&tokens, open + 1) else { break };
        if reads_itself(&tokens[open + 2..close], name) {
            tokens.insert(1, Token::word("RECURSIVE"));
            break;
        }
        if !tokens.get(close + 1).is_some_and(|t| t.is_op(",")) {
            break;
        }
        at = close + 2;
    }
    tokens
}

/// The levels the statement `tokens` lets a recursive CTE fill by its `OPTION
/// (MAXRECURSION n)`, as the engine counts them (`cte::RECURSION_PARAMETER`):
/// n past the anchor's own, and for 0 every one the engine goes to. `None`
/// when it says nothing. Of any statement: the CTE may be a view's.
pub(crate) fn recursion_levels(tokens: &[Token]) -> Result<Option<u32>, TsqlError> {
    let Some(at) = tokens.iter().rposition(|t| t.is_word("MAXRECURSION")) else { return Ok(None) };
    let option = find_top(tokens, 0, &["OPTION"]).filter(|&o| tokens.get(o + 1).is_some_and(|t| t.is_op("(")));
    let hint = option.is_some_and(|o| o + 1 < at && matching_paren(tokens, o + 1).is_some_and(|close| at < close));
    if !hint || !(tokens[at - 1].is_op("(") || tokens[at - 1].is_op(",")) {
        return Ok(None);
    }
    match tokens.get(at + 1).map(|t| &t.tok) {
        Some(Tok::Num(n)) if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => match n.parse::<u32>() {
            Ok(0) => Ok(Some(u32::MAX)),
            Ok(n) if n <= 32767 => Ok(Some(n + 1)),
            _ => {
                let message = format!("The value {n} specified for the MAXRECURSION option exceeds the allowed maximum of 32767.");
                Err(TsqlError { class: 15, ..TsqlError::new(310, message) })
            }
        },
        _ => Err(TsqlError::syntax("MAXRECURSION takes a number from 0 to 32767")),
    }
}

/// Whether a CTE's `body` is a UNION with `name` in a FROM list of it.
fn reads_itself(body: &[Token], name: &str) -> bool {
    let mut in_from = false;
    body.iter().any(|t| t.is_word("UNION"))
        && body.iter().enumerate().any(|(k, t)| {
            if t.is_word("FROM") {
                in_from = true;
            } else if ["SELECT", "WHERE", "GROUP", "HAVING", "ORDER", "UNION"].iter().any(|w| t.is_word(w)) {
                in_from = false;
            }
            let relation = k > 0
                && (["FROM", "JOIN", "APPLY"].iter().any(|w| body[k - 1].is_word(w)) || in_from && body[k - 1].is_op(","));
            relation
                && t.ident().is_some_and(|n| n.eq_ignore_ascii_case(name))
                && !body.get(k + 1).is_some_and(|n| n.is_op(".") || n.is_op("("))
        })
}

/// The number a binary literal's bytes write.
fn hex_number(bytes: &[u8]) -> Token {
    Token::new(Tok::Num(bytes.iter().fold(0u64, |n, b| (n << 8) | u64::from(*b)).to_string()))
}

/// Whether `t` is an operator of numbers.
fn arithmetic(t: Option<&Token>) -> bool {
    t.is_some_and(|t| ["+", "-", "*", "/", "%", "&", "|", "^"].iter().any(|o| t.is_op(o)))
}

/// Whether the CASE that `at` gives a result of (it stands after its THEN or
/// ELSE) answers a number: another result of it is one, or the CASE is a
/// term of arithmetic.
fn numeric_case(tokens: &[Token], at: usize) -> bool {
    let mut depth = 0i32;
    let start = tokens[..at].iter().rposition(|t| {
        if t.is_word("END") {
            depth += 1;
        } else if t.is_word("CASE") {
            depth -= 1;
        }
        depth < 0
    });
    let Some(start) = start else { return false };
    let mut depth = 0i32;
    let mut number = false;
    for k in start..tokens.len() {
        let t = &tokens[k];
        if t.is_word("CASE") {
            depth += 1;
        } else if t.is_word("END") {
            depth -= 1;
            if depth == 0 {
                return number || arithmetic(start.checked_sub(1).and_then(|p| tokens.get(p))) || arithmetic(tokens.get(k + 1));
            }
        } else if depth == 1 && (t.is_word("THEN") || t.is_word("ELSE")) {
            number |= tokens.get(k + 1).is_some_and(|r| matches!(r.tok, Tok::Num(_)));
        }
    }
    false
}

/// The bits of the catalogue's views read as numbers, which the engine's
/// booleans are not: `i.is_primary_key + 2*i.is_unique_constraint`,
/// `~t.is_disabled`, `1 = d.is_in_standby`, `CASE … THEN 1 ELSE
/// d.is_distributor END`; and a binary that is such a CASE's number
/// (`CASE d.state WHEN 1 THEN 0x2 ELSE 1 END`).
fn catalog_bits(tokens: Vec<Token>) -> Vec<Token> {
    let mut out: Vec<Token> = Vec::with_capacity(tokens.len());
    let mut i = 0;
    while i < tokens.len() {
        let qualified = tokens[i].ident().is_some() && tokens.get(i + 1).is_some_and(|d| d.is_op("."));
        let at = if qualified { i + 2 } else { i };
        let flag = tokens.get(at).and_then(|t| t.ident()).is_some_and(|w| {
            let w = w.to_ascii_lowercase();
            w.starts_with("is_") || w.starts_with("has_")
        });
        let result = i > 0 && (tokens[i - 1].is_word("THEN") || tokens[i - 1].is_word("ELSE"));
        if result
            && let Tok::Hex(b) = &tokens[i].tok
            && b.len() <= 7
            && numeric_case(&tokens, i)
        {
            let mut v = hex_number(b);
            v.space = tokens[i].space;
            out.push(v);
            i += 1;
            continue;
        }
        let whole = flag
            && !out.last().is_some_and(|p| p.is_op("."))
            && !tokens.get(at + 1).is_some_and(|t| t.is_op("(") || t.is_op("."));
        if whole && out.last().is_some_and(|p| p.is_op("~")) {
            out.pop();
            out.push(Token::raw("(NOT"));
            out.extend(tokens[i..=at].iter().cloned());
            out.push(Token::raw(")"));
        } else if whole
            && (arithmetic(out.last())
                || arithmetic(tokens.get(at + 1))
                || (i > 1 && ["=", "<>", "!="].iter().any(|o| tokens[i - 1].is_op(o)) && matches!(tokens[i - 2].tok, Tok::Num(_)))
                || (result && numeric_case(&tokens, i)))
        {
            out.push(Token::raw("CAST("));
            out.extend(tokens[i..=at].iter().cloned());
            out.push(Token::raw("AS integer)"));
        } else {
            out.extend(tokens[i..=at.min(tokens.len() - 1)].iter().cloned());
        }
        i = at + 1;
    }
    out
}

/// The column a CHECK constraint is about when it reads one alone (its
/// `parent_column_id`), else 0.
fn check_column(schema: &crate::core::row::schema::TableSchema, expression: &str) -> usize {
    let mut used: Vec<usize> = Vec::new();
    let visible = || schema.fields.iter().filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name));
    for word in expression.split(|c: char| !(c.is_alphanumeric() || c == '_')) {
        if let Some(k) = visible().position(|f| f.name.eq_ignore_ascii_case(word))
            && !used.contains(&k)
        {
            used.push(k);
        }
    }
    match used[..] {
        [k] => k + 1,
        _ => 0,
    }
}

/// `CROSS APPLY (…) [AS] t` is `CROSS JOIN LATERAL (…) t`; `OUTER APPLY`
/// is `LEFT JOIN LATERAL (…) t ON 1 = 1`, which keeps an outer row the
/// subquery has nothing for. EF Core writes these for `Take`/`First` inside
/// a projection or an `Include`.
fn apply_to_lateral(tokens: Vec<Token>) -> Result<Vec<Token>, TsqlError> {
    if !tokens.iter().any(|t| t.is_word("APPLY")) {
        return Ok(tokens);
    }
    let mut out = Vec::with_capacity(tokens.len() + 8);
    let mut on_at: Vec<usize> = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        let t = &tokens[i];
        let outer = t.is_word("OUTER");
        if (outer || t.is_word("CROSS")) && kw(&tokens, i + 1, "APPLY") {
            // An OPENJSON already read into its rows (`openjson::pass`): a
            // relation with its alias, which reads nothing of the row beside
            // it, so the APPLY is a plain join.
            if tokens.get(i + 2).is_some_and(|p| matches!(&p.tok, Tok::Raw(r) if r.starts_with("(VALUES ") || r.starts_with("(SELECT * FROM (VALUES "))) {
                let mut first = Token::word(if outer { "LEFT" } else { "CROSS" });
                first.space = t.space;
                out.push(first);
                out.push(Token::word("JOIN"));
                out.push(tokens[i + 2].clone());
                if outer {
                    out.push(Token::raw("ON 1 = 1"));
                }
                i += 3;
                continue;
            }
            if !tokens.get(i + 2).is_some_and(|p| p.is_op("(")) {
                return Err(TsqlError::unsupported("APPLY of a table-valued function"));
            }
            let close = matching_paren(&tokens, i + 2)
                .ok_or_else(|| TsqlError::syntax("unbalanced parentheses"))?;
            let mut end = close + 1;
            if kw(&tokens, end, "AS") {
                end += 1;
            }
            if tokens
                .get(end)
                .is_some_and(|a| a.ident().is_some() && !is_clause_word(a))
            {
                end += 1;
            } else {
                return Err(TsqlError::syntax("APPLY needs an alias"));
            }
            let mut first = Token::word(if outer { "LEFT" } else { "CROSS" });
            first.space = t.space;
            out.push(first);
            out.push(Token::word("JOIN"));
            out.push(Token::word("LATERAL"));
            if outer {
                on_at.push(end);
            }
            i += 2;
            continue;
        }
        out.push(t.clone());
        i += 1;
        if on_at.last() == Some(&i) {
            on_at.pop();
            out.push(Token::word("ON"));
            out.push(Token::new(Tok::Num("1".into())));
            out.push(Token::op("="));
            out.push(Token::new(Tok::Num("1".into())));
        }
    }
    Ok(out)
}

/// `~CAST(x AS bit)`, SQL Server's NOT of the bit a number makes (1 for any
/// non-zero), as the comparison it is: `((x) = 0)`. EF Core writes equality
/// of two computed integers this way (`~CAST(a ^ b AS bit)`, a date's month
/// against today's). The engine's `~` is an integer's, and a boolean has no
/// bitwise NOT there. NULL stays NULL.
fn bit_not_as_comparison(tokens: Vec<Token>) -> Vec<Token> {
    if !tokens.iter().any(|t| t.is_op("~")) {
        return tokens;
    }
    let mut out: Vec<Token> = Vec::with_capacity(tokens.len() + 8);
    let mut i = 0usize;
    while i < tokens.len() {
        let cast = tokens[i].is_op("~")
            && tokens.get(i + 1).is_some_and(|t| t.is_word("CAST"))
            && tokens.get(i + 2).is_some_and(|t| t.is_op("("));
        let close = if cast { crate::sqlcompat::matching_paren(&tokens, i + 2) } else { None };
        match close {
            Some(close) if close >= i + 6 && tokens[close - 1].is_word("bit") && tokens[close - 2].is_word("AS") => {
                let mut open = Token::op("(");
                open.space = tokens[i].space;
                out.push(open);
                out.push(Token::op("("));
                out.extend(bit_not_as_comparison(tokens[i + 3..close - 2].to_vec()));
                out.push(Token::op(")"));
                out.push(Token::op("="));
                out.push(Token::raw("0"));
                out.push(Token::op(")"));
                i = close + 1;
            }
            _ => {
                out.push(tokens[i].clone());
                i += 1;
            }
        }
    }
    out
}

pub(crate) fn rewrite_expr(tokens: Vec<Token>, cx: &mut Cx) -> Result<Vec<Token>, TsqlError> {
    crate::core::stack_limit::must();
    crate::core::cancel::text_read(tokens.len() * 8);
    let tokens = super::openjson::pass(tokens, cx.env)?;
    let tokens = case_insensitive_comparisons(tokens, cx.env.case_insensitive());
    let tokens = nested_joins(tokens);
    let tokens = bit_not_as_comparison(apply_to_lateral(tokens)?);
    let mut out: Vec<Token> = Vec::with_capacity(tokens.len() + 4);
    let mut i = 0usize;
    let n = tokens.len();
    while i < n {
        let t = &tokens[i];
        // `db.dbo.t`, `dbo.t`: the engine has one schema.
        if let Some(name) = t.ident() {
            if tokens.get(i + 1).is_some_and(|d| d.is_op("."))
                && !out.last().is_some_and(|p| p.is_op("."))
            {
                let schema_next = tokens
                    .get(i + 2)
                    .and_then(|x| x.ident())
                    .is_some_and(|s| s.eq_ignore_ascii_case("dbo"))
                    && tokens.get(i + 3).is_some_and(|d| d.is_op("."));
                if name.eq_ignore_ascii_case("dbo")
                    && tokens.get(i + 2).is_some_and(|x| x.ident().is_some())
                {
                    i += 2;
                    continue;
                }
                if schema_next {
                    i += 4;
                    continue;
                }
                // `db.sys.objects`, `[db].[INFORMATION_SCHEMA].[TABLES]`: the
                // view in that database, which here is this one (Liquibase,
                // EF Core and SSMS qualify every catalogue read this way).
                if let (Some(schema), true, Some(view)) = (
                    tokens.get(i + 2).and_then(|x| x.ident()),
                    tokens.get(i + 3).is_some_and(|d| d.is_op(".")),
                    tokens.get(i + 4).and_then(|x| x.ident()),
                ) {
                    if (schema.eq_ignore_ascii_case("sys") || schema.eq_ignore_ascii_case("information_schema"))
                        && !tokens.get(i + 5).is_some_and(|d| d.is_op("."))
                    {
                        if let Some(sql) = catalog_view(schema, view, cx)? {
                            out.push(Token::raw(sql));
                            let alias_given = tokens.get(i + 5).is_some_and(|a| {
                                a.is_word("AS") || (matches!(a.tok, Tok::Word(_) | Tok::Quoted(_)) && !is_clause_word(a))
                            });
                            if !alias_given {
                                out.push(Token::raw(quote_ident(&view.to_lowercase())));
                            }
                            i += 5;
                            continue;
                        }
                    }
                }
                if tokens.get(i + 2).is_some_and(|d| d.is_op(".")) {
                    // `db..t`
                    i += 3;
                    continue;
                }
                // `sys.schemas.name`: a column of the FROM item `sys.schemas`,
                // which is aliased by its view's name, so read as
                // `schemas.name` (mssql-jdbc's getSchemas). The view's body
                // was put in its place ("a subquery used as a value returned
                // 2 rows").
                if (name.eq_ignore_ascii_case("sys") || name.eq_ignore_ascii_case("information_schema"))
                    && tokens.get(i + 2).is_some_and(|x| x.ident().is_some())
                    && tokens.get(i + 3).is_some_and(|d| d.is_op("."))
                    && tokens.get(i + 4).is_some_and(|x| x.ident().is_some() || x.is_op("*"))
                {
                    i += 2;
                    continue;
                }
                // `sys.fn_helpcollations()`: the collations, a table-valued
                // function (Gitea checks for a case-sensitive one).
                if name.eq_ignore_ascii_case("sys")
                    && tokens.get(i + 2).and_then(|x| x.ident()).is_some_and(|v| v.eq_ignore_ascii_case("fn_helpcollations"))
                    && tokens.get(i + 3).is_some_and(|p| p.is_op("("))
                    && tokens.get(i + 4).is_some_and(|p| p.is_op(")"))
                {
                    if let Some(sql) = catalog_view("sys", "fn_helpcollations", cx)? {
                        out.push(Token::raw(sql));
                        let alias_given = tokens.get(i + 5).is_some_and(|a| {
                            a.is_word("AS") || (matches!(a.tok, Tok::Word(_) | Tok::Quoted(_)) && !is_clause_word(a))
                        });
                        if !alias_given {
                            out.push(Token::raw(quote_ident("fn_helpcollations")));
                        }
                        i += 5;
                        continue;
                    }
                }
                // `sys.fn_listextendedproperty(…)`, a table-valued function.
                if name.eq_ignore_ascii_case("sys")
                    && tokens.get(i + 3).is_some_and(|p| p.is_op("("))
                    && let Some(function) = tokens.get(i + 2).and_then(|x| x.ident()).map(str::to_ascii_lowercase)
                    && matches!(function.as_str(), "fn_listextendedproperty" | "fn_varbintohexsubstring" | "fn_varbintohexstr")
                {
                    let close = matching_paren(&tokens, i + 3).ok_or_else(|| TsqlError::syntax("unbalanced parentheses"))?;
                    let args = split_commas(&tokens[i + 4..close]);
                    if function == "fn_listextendedproperty" {
                        let list = extended_property_list(&args, cx)?;
                        push_from_item(&mut out, list, tokens.get(close + 1), &function);
                    } else {
                        // (0x before it or not, binary, from byte, bytes: 0 is
                        // all): the whole value, as tools ask for a `sid`.
                        let whole = |k: usize, n: &str| args.get(k).is_none_or(|a| matches!(&a[..], [Token { tok: Tok::Num(v), .. }] if v == n));
                        let (value, prefix) = match args.len() {
                            1 => (&args[0], true),
                            4 if whole(2, "1") && whole(3, "0") => (&args[1], whole(0, "1")),
                            _ => return Err(TsqlError::unsupported(format!("{function} of a part of a value"))),
                        };
                        let value = render_text(&rewrite_expr(value.clone(), cx)?);
                        out.push(Token::raw(format!("({}encode(({value}), 'hex'))", if prefix { "'0x' || " } else { "" })));
                    }
                    i = close + 1;
                    continue;
                }
                // sys.tables, INFORMATION_SCHEMA.COLUMNS: views of the
                // catalogue.
                if let Some(view) = tokens.get(i + 2).and_then(|x| x.ident()) {
                    if let Some(sql) = catalog_view(name, view, cx)? {
                        out.push(Token::raw(sql));
                        let alias_given = tokens.get(i + 3).is_some_and(|a| {
                            a.is_word("AS")
                                || (matches!(a.tok, Tok::Word(_) | Tok::Quoted(_))
                                    && !is_clause_word(a))
                        });
                        if !alias_given {
                            out.push(Token::raw(quote_ident(&view.to_lowercase())));
                        }
                        i += 3;
                        continue;
                    }
                }
            }
        }
        // `sysobjects`, bare or under `dbo.` (cut above): the old catalogue,
        // unless a table of the database has that name.
        let in_from = out
            .last()
            .is_some_and(|p| p.is_word("FROM") || p.is_word("JOIN") || p.is_word("APPLY") || p.is_op(",") && cx.past_select_list);
        if in_from
            && let Some(old) = t.ident().map(str::to_ascii_lowercase)
            && matches!(old.as_str(), "sysobjects" | "sysindexes" | "sysprocesses")
            && !tokens.get(i + 1).is_some_and(|d| d.is_op(".") || d.is_op("("))
            && cx.env.database().schema_view(&old).is_none()
        {
            if let Some(sql) = catalog_view("sys", &old, cx)? {
                push_from_item(&mut out, sql, tokens.get(i + 1), &old);
                i += 1;
                continue;
            }
        }
        if in_from
            && tokens.get(i + 1).is_some_and(|p| p.is_op("("))
            && let Some(function) = t.ident().map(str::to_ascii_lowercase)
            && matches!(function.as_str(), "fn_listextendedproperty" | "generate_series")
        {
            let close = matching_paren(&tokens, i + 1).ok_or_else(|| TsqlError::syntax("unbalanced parentheses"))?;
            let args = split_commas(&tokens[i + 2..close]);
            let item = if function == "generate_series" { series(&args, cx)? } else { extended_property_list(&args, cx)? };
            push_from_item(&mut out, item, tokens.get(close + 1), &function);
            i = close + 1;
            continue;
        }
        // A subquery: a query of its own (TOP, FOR JSON, …).
        if t.is_op("(") && kw(&tokens, i + 1, "SELECT") {
            let close = matching_paren(&tokens, i)
                .ok_or_else(|| TsqlError::syntax("unbalanced parentheses"))?;
            // `(SELECT … FOR XML PATH(''), TYPE).value('.', 'nvarchar(max)')`
            let value_call = tokens.get(close + 1).is_some_and(|d| d.is_op("."))
                && tokens.get(close + 2).is_some_and(|w| w.is_word("value"))
                && tokens.get(close + 3).is_some_and(|o| o.is_op("("));
            let outer_xml = std::mem::replace(&mut cx.xml_value, value_call);
            // A derived table's rows are read as they are: its columns
            // keeping a 100 ns digit whole (`project_ticks`).
            cx.project_ticks = out.last().is_some_and(|p| p.is_word("FROM") || p.is_word("JOIN") || p.is_word("APPLY"));
            let inner = rewrite_select("", tokens[i + 1..close].to_vec(), cx, false);
            cx.project_ticks = false;
            cx.xml_value = outer_xml;
            out.push(t.clone());
            out.extend(inner?);
            out.push(tokens[close].clone());
            i = close + 1;
            if value_call {
                i = matching_paren(&tokens, close + 3)
                    .ok_or_else(|| TsqlError::syntax("unbalanced .value()"))?
                    + 1;
            }
            continue;
        }
        // A table hint, WITH (NOLOCK), or query hints, OPTION (…): dropped.
        if (t.is_word("WITH")
            && matches!(
                out.last().map(|p| &p.tok),
                Some(Tok::Word(_) | Tok::Quoted(_) | Tok::Raw(_))
            )
            && !out.last().is_some_and(|p| {
                p.upper()
                    .is_some_and(|w| matches!(w.as_str(), "AS" | "SELECT"))
            }))
            || t.is_word("OPTION")
        {
            if tokens.get(i + 1).is_some_and(|p| p.is_op("(")) {
                let close = matching_paren(&tokens, i + 1)
                    .ok_or_else(|| TsqlError::syntax("unbalanced hint"))?;
                if t.is_word("WITH") {
                    note_lock_hints(&tokens[i + 2..close], cx);
                }
                i = close + 1;
                continue;
            }
        }
        if let Tok::Word(word) = &t.tok {
            if tokens.get(i + 1).is_some_and(|p| p.is_op("("))
                && !out.last().is_some_and(|p| p.is_op("."))
                && (!is_clause_word(t) || t.is_word("LEFT") || t.is_word("RIGHT"))
                // `THEN (SELECT TOP(1) …)`, `AND (SELECT …)`: a keyword
                // before a subquery, not a call, whose subquery is then
                // translated (its TOP went to the engine as written).
                && !kw(&tokens, i + 2, "SELECT")
            {
                let close = matching_paren(&tokens, i + 1)
                    .ok_or_else(|| TsqlError::syntax("unbalanced parentheses"))?;
                cx.window_next = kw(&tokens, close + 1, "OVER");
                let beside_arithmetic = arithmetic(i.checked_sub(1).map(|k| &tokens[k])) || arithmetic(tokens.get(close + 1));
                // An IN list's column gives its variables their type, and a
                // window function takes a plain count, and a default of its
                // first argument's type.
                let offset = t.is_word("LAG") || t.is_word("LEAD");
                let mut list;
                let inner = if (offset || t.is_word("IN") || t.is_word("NTILE"))
                    && tokens[i + 2..close].iter().any(|v| matches!(v.tok, Tok::UserVar(_)))
                {
                    list = stored_variables(tokens[i + 1..=close].to_vec(), cx);
                    if offset {
                        list[1] = tokens[i + 2].clone();
                    }
                    &list[1..list.len() - 1]
                } else {
                    &tokens[i + 2..close]
                };
                let outer = (cx.in_call, cx.type_read);
                (cx.in_call, cx.type_read) = (outer.0 || !is_keyword_before_paren(word), outer.1 || beside_arithmetic);
                let mut replacement = rewrite_call(word, inner, cx);
                let kept = matches!(replacement, Ok(None));
                if kept {
                    replacement = rewrite_expr(inner.to_vec(), cx).map(Some);
                }
                (cx.in_call, cx.type_read) = outer;
                let mut replacement = replacement?.unwrap_or_default();
                if !kept {
                    // The session's own numbers wider than an int, as such.
                    let wide = match word.to_ascii_uppercase().as_str() {
                        "SCOPE_IDENTITY" | "IDENT_CURRENT" => Some("numeric"),
                        "ROWCOUNT_BIG" => Some("bigint"),
                        _ => None,
                    };
                    if let (Some(ty), true, [n]) = (wide, beside_arithmetic, &mut replacement[..])
                        && let Tok::Num(digits) = &n.tok
                    {
                        *n = variable_token(&Value::Num(digits.clone()), Some(&[Token::word(ty)]), false);
                    }
                    out.extend(replacement);
                    // A table-valued full-text function may go without an
                    // alias in SQL Server; the derived table it is needs one.
                    if (word.eq_ignore_ascii_case("CONTAINSTABLE") || word.eq_ignore_ascii_case("FREETEXTTABLE"))
                        && !tokens.get(close + 1).is_some_and(|a| {
                            a.is_word("AS") || (matches!(a.tok, Tok::Word(_) | Tok::Quoted(_)) && !is_clause_word(a))
                        })
                    {
                        out.push(Token::raw(format!("AS {}", word.to_ascii_lowercase())));
                    }
                    i = close + 1;
                    continue;
                }
                out.push(t.clone());
                let mut open = tokens[i + 1].clone();
                open.space = false;
                out.push(open);
                out.extend(replacement);
                out.push(tokens[close].clone());
                i = close + 1;
                continue;
            }
        }
        match &t.tok {
            Tok::UserVar(name) => {
                if let Some(p) = cx.env.param(name) {
                    let mut v = Token::new(Tok::Param(p.index));
                    v.space = t.space;
                    out.push(v);
                } else if let Some(v) = cx.env.variable(name) {
                    let beside_arithmetic = arithmetic(i.checked_sub(1).map(|k| &tokens[k])) || arithmetic(tokens.get(i + 1));
                    let untyped = v == Value::Null && cx.in_call && !cx.type_read && !beside_arithmetic;
                    let beside = untyped || compared_alone(&tokens, i);
                    let mut v = variable_token(&v, cx.env.declared_type(name).as_deref(), beside);
                    v.space = t.space;
                    out.push(v);
                } else {
                    return Err(TsqlError::new(
                        137,
                        format!("Must declare the scalar variable \"@{name}\"."),
                    ));
                }
            }
            Tok::SysVar(name) => {
                let v = cx
                    .env
                    .system(name)
                    .ok_or_else(|| TsqlError::unsupported(format!("@@{}", name.to_uppercase())))?;
                // A numeric(38,0), whatever its digits.
                let wide = name.eq_ignore_ascii_case("identity")
                    && (arithmetic(i.checked_sub(1).map(|k| &tokens[k])) || arithmetic(tokens.get(i + 1)));
                out.push(if wide { variable_token(&v, Some(&[Token::word("numeric")]), false) } else { v.token() });
            }
            Tok::Op(o) if o == "+" => {
                // Concatenation, when either side is plainly a string.
                let left_string = out.last().is_some_and(|p| p.is_op("||"))
                    || operand_start(&out, out.len().saturating_sub(1))
                        .is_some_and(|s| !out.is_empty() && stringish(&out, s, out.len() - 1, cx));
                let right_string =
                    operand_end(&tokens, i + 1).is_some_and(|e| stringish(&tokens, i + 1, e, cx));
                let unary = out
                    .last()
                    .is_none_or(|p| matches!(&p.tok, Tok::Op(o) if o != ")"));
                if (left_string || right_string) && !unary {
                    out.push(Token::op("||"));
                } else {
                    out.push(t.clone());
                }
            }
            // SQL Server's `^` is bitwise exclusive OR, PostgreSQL's `#`
            // (there `^` is a power).
            Tok::Op(o) if o == "^" => {
                let mut xor = Token::op("#");
                xor.space = t.space;
                out.push(xor);
            }
            // A binary beside a numeric operator is the number its bytes
            // write (`@@MICROSOFTVERSION / 0x10000 & 0xff`).
            Tok::Hex(b)
                if b.len() <= 7
                    && [i.checked_sub(1), Some(i + 1)].into_iter().flatten().filter_map(|k| tokens.get(k)).any(|n| {
                        ["&", "|", "^", "/", "*", "%"].iter().any(|o| n.is_op(o))
                    }) =>
            {
                let mut v = hex_number(b);
                v.space = t.space;
                out.push(v);
            }
            Tok::Op(o) if o == "!<" => out.push(Token::op(">=")),
            Tok::Op(o) if o == "!>" => out.push(Token::op("<=")),
            Tok::Word(w) => {
                let upper = w.to_ascii_uppercase();
                match upper.as_str() {
                    // A case- or accent-sensitive collation (`_CS_`, `_AS`
                    // without `_CI`, `_BIN`, `_BIN2`) compares by the bytes:
                    // `COLLATE "C"`, which outranks a case-insensitive
                    // column's own (`collate_rewrite`). A case-insensitive
                    // one is the column's default here, and dropped.
                    "COLLATE" => {
                        let name = tokens.get(i + 1).and_then(|n| n.ident().map(str::to_ascii_uppercase)).unwrap_or_default();
                        if name.contains("_BIN") || (name.contains("_CS") && !name.contains("_CI")) {
                            let marker = if name.contains("_BIN") {
                                crate::core::rql::collation::BINARY_NAME
                            } else {
                                crate::core::rql::collation::CASE_SENSITIVE_NAME
                            };
                            let mut c = Token::raw(format!("COLLATE {marker}"));
                            c.space = true;
                            out.push(c);
                        }
                        i += 2;
                        continue;
                    }
                    "CURRENT_TIMESTAMP" => out.push(Token::raw("localtimestamp")),
                    "CURRENT_USER" | "SESSION_USER" | "SYSTEM_USER" | "USER"
                        if !tokens.get(i + 1).is_some_and(|p| p.is_op("(")) =>
                    {
                        out.push(literal_str(cx.env.user()));
                    }
                    "WITH"
                        if tokens.get(i + 1).is_some_and(|p| p.is_op("("))
                            && matches!(
                                out.last().map(|p| &p.tok),
                                Some(Tok::Word(_) | Tok::Quoted(_) | Tok::Raw(_))
                            ) =>
                    {
                        // A table hint: WITH (NOLOCK).
                        let close = matching_paren(&tokens, i + 1)
                            .ok_or_else(|| TsqlError::syntax("unbalanced hint"))?;
                        note_lock_hints(&tokens[i + 2..close], cx);
                        i = close + 1;
                        continue;
                    }
                    "OPTION" if tokens.get(i + 1).is_some_and(|p| p.is_op("(")) => {
                        let close = matching_paren(&tokens, i + 1)
                            .ok_or_else(|| TsqlError::syntax("unbalanced OPTION"))?;
                        i = close + 1;
                        continue;
                    }
                    "NOLOCK" | "READUNCOMMITTED" | "ROWLOCK" | "UPDLOCK" | "HOLDLOCK"
                    | "READPAST" | "TABLOCK" | "TABLOCKX"
                        if out.last().is_some_and(|p| p.is_op("("))
                            && tokens.get(i + 1).is_some_and(|p| p.is_op(")")) =>
                    {
                        // An old-style hint: t (NOLOCK).
                        note_lock_hints(std::slice::from_ref(t), cx);
                        out.pop();
                        i += 2;
                        continue;
                    }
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

pub(crate) fn is_clause_word(t: &Token) -> bool {
    t.upper().is_some_and(|w| {
        matches!(
            w.as_str(),
            "WHERE"
                | "FROM"
                | "LATERAL"
                | "JOIN"
                | "INNER"
                | "LEFT"
                | "RIGHT"
                | "FULL"
                | "CROSS"
                | "ON"
                | "GROUP"
                | "ORDER"
                | "HAVING"
                | "UNION"
                | "OUTER"
                | "WITH"
                | "OPTION"
                | "FOR"
                | "EXCEPT"
                | "INTERSECT"
                | "SELECT"
                | "INSERT"
                | "UPDATE"
                | "DELETE"
                | "SET"
                | "DECLARE"
                | "PRINT"
                | "EXEC"
                | "IF"
                | "END"
                | "ELSE"
                | "BEGIN"
                | "OFFSET"
                | "FETCH"
        )
    })
}

/// The columns of a full-text predicate's first argument: `col`, `t.col`,
/// or `(col, …)`, each as SQL. `*` names the full-text index's columns,
/// which only the table-valued forms know the table of.
fn fulltext_columns(arg: &[Token], cx: &mut Cx) -> Result<Vec<String>, TsqlError> {
    let list: Vec<Vec<Token>> = if arg.first().is_some_and(|t| t.is_op("(")) && matching_paren(arg, 0) == Some(arg.len() - 1) {
        split_commas(&arg[1..arg.len() - 1])
    } else {
        vec![arg.to_vec()]
    };
    let mut out = Vec::new();
    for part in list {
        if part.len() == 1 && part[0].is_op("*") {
            return Err(TsqlError::unsupported("CONTAINS or FREETEXT over * (name the columns)"));
        }
        let reference = part.iter().enumerate().all(|(k, t)| if k % 2 == 1 { t.is_op(".") } else { t.ident().is_some() });
        if part.is_empty() || part.len() % 2 == 0 || !reference {
            return Err(TsqlError::syntax("a full-text predicate names columns"));
        }
        out.push(render_text(&rewrite_expr(part, cx)?));
    }
    Ok(out)
}

/// A full-text predicate's search string, from a literal, a variable or a
/// parameter of the statement.
fn fulltext_search(arg: &[Token], cx: &Cx) -> Result<String, TsqlError> {
    super::fulltext::search_text(arg, |name| {
        if cx.env.param(name).is_some() {
            return cx.env.param_text(name);
        }
        cx.env.variable(name).map(|v| match v {
            Value::Null => None,
            Value::Str(s) => Some(s),
            Value::Int(i) => Some(i.to_string()),
            Value::Num(n) => Some(n),
            Value::Bytes(b) => Some(String::from_utf8_lossy(&b).into_owned()),
        })
    })
}

/// The columns a table's full-text index covers, from its word index.
fn fulltext_index_columns(database: &Database, table: &str) -> Option<Vec<String>> {
    let view = database.schema_view(table)?;
    let schema = view.schema();
    let [words, _] = super::fulltext::index_names(table);
    let decl = schema
        .secondary_indexes
        .iter()
        .find(|d| !d.is_deleted && d.name.eq_ignore_ascii_case(&words) && d.method.is_text())?;
    decl.columns
        .iter()
        .map(|wo| {
            schema
                .fields
                .iter()
                .find(|f| !f.is_deleted && f.write_order as u32 == *wo)
                .map(|f| ident_sql(&f.name))
        })
        .collect()
}

/// SQL Server's system databases and their ids. The catalogue's default
/// database answers for all of them (`resolve_database`): it is `master`.
const SYSTEM_DATABASES: &[(&str, i64)] = &[("master", 1), ("tempdb", 2), ("model", 3), ("msdb", 4)];

/// A database's id (`DB_ID`, `sys.databases.database_id`): the system
/// databases' own, the default database `master`'s, and otherwise one made
/// from its folded name, so it is the same in every session, after a
/// restart, and whatever other databases come and go. It was the
/// database's place in the list, and `DB_ID(x)` was 5 for any `x`.
pub(crate) fn database_id(name: &str, default: Option<&str>) -> i64 {
    let folded = name.to_lowercase();
    if let Some(&(_, id)) = SYSTEM_DATABASES.iter().find(|(n, _)| *n == folded) {
        return id;
    }
    if default.is_some_and(|d| d.eq_ignore_ascii_case(&folded)) {
        return 1;
    }
    // FNV-1a over the folded name, past the system ids, within an `int`.
    let mut h: u64 = 0xcbf29ce484222325;
    for b in folded.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    5 + (h % 2_000_000_000) as i64
}

/// Every database a session can name, with its id: the system databases,
/// then the catalogue's others (the default one is `master`).
fn database_ids(env: &dyn Env) -> Vec<(String, i64)> {
    let default = env.default_database();
    let mut out: Vec<(String, i64)> = SYSTEM_DATABASES.iter().map(|(n, id)| (n.to_string(), *id)).collect();
    for name in env.databases() {
        let id = database_id(&name, default.as_deref());
        if id > 4 {
            out.push((name, id));
        }
    }
    out
}

/// A CAST's or CONVERT's target type: a character type without a length
/// is 30 long there, as SQL Server's (`CAST(x AS varchar)` keeps 30
/// characters), where a column declared so is 1.
fn cast_type(ty: &[Token]) -> Vec<Token> {
    match ty {
        [t] if t.upper().is_some_and(|w| matches!(w.as_str(), "VARCHAR" | "NVARCHAR" | "CHAR" | "NCHAR")) => {
            vec![t.clone(), Token::op("("), Token::new(Tok::Num("30".into())), Token::op(")")]
        }
        _ => ty.to_vec(),
    }
}

/// CAST / CONVERT between text and binary as SQL Server does them, or
/// `None` to leave the cast to the engine: text to varbinary takes the
/// text's bytes (`bytes_of`), binary to text reads them (`binary_to_text`).
fn binary_cast(value: &[Token], form: Option<ByteForm>, target_type: &[Token], style: Option<u32>, target: &str) -> Option<String> {
    let v = render_text(value);
    if target == "bytea" {
        let bytes = match form? {
            ByteForm::Varchar | ByteForm::Nvarchar => bytes_of(&v, form?),
            ByteForm::Binary => format!("({v})"),
        };
        // A length cuts the bytes to it there and then, and binary(n) pads
        // them with zero bytes: DATALENGTH, comparisons and HASHBYTES of
        // `CAST(0x1E AS binary(4))` read 0x1E000000, as SQL Server's do.
        return Some(match binary_size(target_type) {
            Some((n, true)) => format!("substr(({bytes}) || decode(repeat('00', {n}), 'hex'), 1, {n})"),
            Some((n, false)) => format!("substr(({bytes}), 1, {n})"),
            None if form == Some(ByteForm::Binary) => return None,
            None => bytes,
        });
    }
    match form? {
        ByteForm::Binary => binary_to_text(&v, target_type, style, target),
        _ => None,
    }
}

/// `binary(n)` / `varbinary(n)` as (n, fixed); a bare one is 30 long in a
/// CAST, as SQL Server's; `None` for `varbinary(max)` and other types.
fn binary_size(ty: &[Token]) -> Option<(u16, bool)> {
    let first = ty.first()?;
    let fixed = first.is_word("BINARY");
    if !(fixed || first.is_word("VARBINARY")) {
        return None;
    }
    if ty.len() == 1 {
        return Some((30, fixed));
    }
    match (&ty.get(1)?.tok, &ty.get(2)?.tok) {
        (Tok::Op(o), Tok::Num(n)) if o == "(" => n.parse::<u16>().ok().filter(|n| (1..=8000).contains(n)).map(|n| (n, fixed)),
        _ => None,
    }
}

/// The bytes a value has when SQL Server converts it to binary or hashes
/// it: varchar's are one byte a character (code page 1252, read as
/// Latin-1), nvarchar's UTF-16LE (`CAST(N'A' AS varbinary)` is 0x4100).
#[derive(Clone, Copy, Debug, PartialEq)]
enum ByteForm {
    Binary,
    Varchar,
    Nvarchar,
}

/// What `expr` (untranslated) is, for its bytes; `None` when unknown.
/// Literals, parameters and variables are exact. A text column is taken as
/// nvarchar: the engine keeps no varchar/nvarchar distinction for columns,
/// and nvarchar is what .NET clients and EF schemas use. A known
/// difference: HASHBYTES / CAST AS varbinary over a varchar column gives
/// UTF-16LE bytes where SQL Server gives single-byte ones.
fn byte_form(expr: &[Token], cx: &Cx) -> Option<ByteForm> {
    use crate::core::db_type::DbType as D;
    let of_type = |ty: &[Token]| {
        let w = ty.first()?.upper()?;
        Some(match w.as_str() {
            "VARBINARY" | "BINARY" | "IMAGE" => ByteForm::Binary,
            "NVARCHAR" | "NCHAR" | "NTEXT" | "SYSNAME" => ByteForm::Nvarchar,
            "VARCHAR" | "CHAR" | "TEXT" => ByteForm::Varchar,
            _ => return None,
        })
    };
    match expr {
        [t] => match &t.tok {
            Tok::Hex(_) => Some(ByteForm::Binary),
            Tok::Str(_) => Some(if t.national { ByteForm::Nvarchar } else { ByteForm::Varchar }),
            Tok::UserVar(name) => {
                // A parameter's and a variable's declared type is known:
                // varchar's bytes are single-byte, nvarchar's UTF-16LE.
                let text = |ansi: bool| if ansi { ByteForm::Varchar } else { ByteForm::Nvarchar };
                if let Some(p) = cx.env.param(name) {
                    return p.string.then_some(text(p.ansi));
                }
                match cx.env.variable(name)? {
                    Value::Bytes(_) => Some(ByteForm::Binary),
                    v if v.is_string() => Some(text(cx.env.variable_is_ansi(name))),
                    _ => None,
                }
            }
            _ => match column_db_type(expr, cx)? {
                D::BYTEA => Some(ByteForm::Binary),
                D::STRING | D::CHAR => Some(ByteForm::Nvarchar),
                _ => None,
            },
        },
        [_, d, _] if d.is_op(".") => match column_db_type(expr, cx)? {
            D::BYTEA => Some(ByteForm::Binary),
            D::STRING | D::CHAR => Some(ByteForm::Nvarchar),
            _ => None,
        },
        [name, open, ..] if open.is_op("(") && matching_paren(expr, 1) == Some(expr.len() - 1) => {
            let inner = &expr[2..expr.len() - 1];
            match name.upper()?.as_str() {
                "CAST" | "TRY_CAST" => of_type(&inner[find_top(inner, 0, &["AS"])? + 1..]),
                "CONVERT" | "TRY_CONVERT" => of_type(split_commas(inner).first()?),
                "HASHBYTES" => Some(ByteForm::Binary),
                _ => None,
            }
        }
        _ => None,
    }
}

/// `value` (translated) as the bytes SQL Server gives it.
fn bytes_of(value: &str, form: ByteForm) -> String {
    match form {
        ByteForm::Binary => value.to_string(),
        ByteForm::Varchar => format!("convert_to(CAST(({value}) AS text), 'LATIN1')"),
        ByteForm::Nvarchar => format!("convert_to(CAST(({value}) AS text), 'UTF16LE')"),
    }
}

/// The engine type of one column of the current statement's relations.
fn column_db_type(arg: &[Token], cx: &Cx) -> Option<crate::core::db_type::DbType> {
    let (qualifier, name) = match arg {
        [c] => (None, c.ident()),
        [q, d, c] if d.is_op(".") => (q.ident().map(str::to_lowercase), c.ident()),
        _ => return None,
    };
    let name = name?.to_lowercase();
    let mut found = cx.relations.iter().filter(|(l, _)| qualifier.as_ref().is_none_or(|q| q == l)).filter_map(|(_, t)| {
        let view = cx.env.database().schema_view(&name_key(t.as_deref()?))?;
        let f = view.schema().fields.iter().find(|f| !f.is_deleted && f.name == name)?.db_type.clone();
        Some(f)
    });
    match (found.next(), found.next()) {
        (Some(t), None) => Some(t),
        _ => None,
    }
}

/// A binary value converted to text, as SQL Server converts it: the bytes
/// read as characters (varchar: one a byte; nvarchar: UTF-16LE), or with
/// CONVERT style 1 / 2 their hex digits, `0x1E2F` / `1E2F`. The engine's
/// bytea text form (`\x1e2f`) was what came back.
fn binary_to_text(value: &str, target_type: &[Token], style: Option<u32>, target: &str) -> Option<String> {
    let national = target_type.first()?.upper().is_some_and(|w| matches!(w.as_str(), "NVARCHAR" | "NCHAR" | "NTEXT" | "SYSNAME"));
    if !(national || target_type.first()?.upper().is_some_and(|w| matches!(w.as_str(), "VARCHAR" | "CHAR" | "TEXT"))) {
        return None;
    }
    let text = match style {
        Some(1) => format!("'0x' || upper(encode(({value}), 'hex'))"),
        Some(2) => format!("upper(encode(({value}), 'hex'))"),
        _ if national => format!("convert_from(({value}), 'UTF16LE')"),
        _ => format!("convert_from(({value}), 'LATIN1')"),
    };
    Some(format!("CAST(({text}) AS {target})"))
}

/// `TRY_CAST(v AS t)` / `TRY_CONVERT(t, v)`: NULL where the cast would
/// fail. Guarded by whether `v`'s text reads as a `t`
/// (`pg_input_is_valid`), so a value converted from another type is judged
/// by its text. One to a whole-number type is cut first, as `sort` says
/// ([`whole::cut`]); of an unknown type it is cut if it is a number, and a
/// text with a fraction is NULL.
fn try_cast(value: Vec<Token>, target: &str, sort: whole::Sort) -> Vec<Token> {
    let tried = |v: &str| {
        format!("CASE WHEN pg_input_is_valid(CAST(({v}) AS text), {}) THEN CAST(({v}) AS {target}) END", sql_str(target))
    };
    if sort != whole::Sort::Unknown {
        return vec![Token::raw(tried(&render_text(&whole::cut(value, sort))))];
    }
    let written = render_text(&value);
    vec![Token::raw(format!(
        "CASE WHEN pg_typeof({written}) {} THEN {} ELSE {} END",
        whole::IS_CUT,
        tried(&render_text(&whole::cut_text(value))),
        tried(&format!("CAST(({written}) AS text)"))
    ))]
}

/// What `written`, cast to `target`, is as far as the cast has to cut it: a
/// value of another type than the whole-number ones is not.
fn cast_sort(written: &[Token], target: &str, cx: &Cx) -> whole::Sort {
    if matches!(target, "utinyint" | "smallint" | "integer" | "bigint") {
        whole::sort_of(written, cx.level.as_ref(), cx.env)
    } else {
        whole::Sort::Other
    }
}

fn rewrite_call(name: &str, inner: &[Token], cx: &mut Cx) -> Result<Option<Vec<Token>>, TsqlError> {
    let upper = name.to_ascii_uppercase();
    let cut = int_arguments(&upper, inner, cx);
    let inner = cut.as_deref().unwrap_or(inner);
    if matches!(upper.as_str(), "CONTAINS" | "FREETEXT") {
        use super::fulltext::{Predicate, condition};
        let a = split_commas(inner);
        if !(2..=3).contains(&a.len()) {
            return Err(TsqlError::syntax(format!("{upper} takes columns and a search condition")));
        }
        let predicate = if upper == "CONTAINS" { Predicate::Contains } else { Predicate::Freetext };
        let columns = fulltext_columns(&a[0], cx)?;
        let search = fulltext_search(&a[1], cx)?;
        return Ok(Some(vec![Token::raw(condition(predicate, &columns, &search)?)]));
    }
    if matches!(upper.as_str(), "CONTAINSTABLE" | "FREETEXTTABLE") {
        use super::fulltext::{Predicate, table};
        let a = split_commas(inner);
        if !(3..=5).contains(&a.len()) {
            return Err(TsqlError::syntax(format!("{upper} takes a table, columns and a search condition")));
        }
        let predicate = if upper == "CONTAINSTABLE" { Predicate::Contains } else { Predicate::Freetext };
        let (name, _) = table_name_at(&a[0], 0).ok_or_else(|| TsqlError::syntax(format!("{upper} needs a table")))?;
        let name = name.to_lowercase();
        let database = cx.env.database().clone();
        let key = primary_key(&database, &name).ok_or_else(|| {
            TsqlError::new(7601, format!("Cannot use a CONTAINS or FREETEXT predicate on table '{name}' because it is not full-text indexed."))
        })?;
        let columns = if a[1].len() == 1 && a[1][0].is_op("*") {
            fulltext_index_columns(&database, &name).ok_or_else(|| {
                TsqlError::new(7601, format!("Cannot use a CONTAINS or FREETEXT predicate on table '{name}' because it is not full-text indexed."))
            })?
        } else {
            fulltext_columns(&a[1], cx)?
        };
        let search = fulltext_search(&a[2], cx)?;
        // `LANGUAGE x` is set aside; a number is top_n_by_rank.
        let top = a[3..].iter().find_map(|x| match x.as_slice() {
            [Token { tok: Tok::Num(n), .. }] => n.parse::<u64>().ok(),
            _ => None,
        });
        return Ok(Some(vec![Token::raw(table(predicate, &name, &key, &columns, &search, top)?)]));
    }
    let raw = || split_commas(inner);
    let args = |cx: &mut Cx| -> Result<Vec<Vec<Token>>, TsqlError> {
        let mut out = Vec::new();
        for a in split_commas(inner) {
            out.push(rewrite_expr(a, cx)?);
        }
        Ok(out)
    };
    let arity = |a: &Vec<Vec<Token>>, want: &[usize]| -> Result<(), TsqlError> {
        if want.contains(&a.len()) {
            Ok(())
        } else {
            Err(TsqlError::new(
                174,
                format!("The {upper} function requires {} argument(s).", want[0]),
            ))
        }
    };
    let text_arg = |a: &[Token]| -> Option<String> {
        match a {
            [
                Token {
                    tok: Tok::Str(s), ..
                },
            ] => Some(String::from_utf8_lossy(s).into_owned()),
            [
                Token {
                    tok: Tok::Word(w), ..
                },
            ] => Some(w.clone()),
            _ => None,
        }
    };
    if let Some(v) = cx.env.function(&upper) {
        if inner.is_empty() {
            return Ok(Some(vec![v.token()]));
        }
    }
    Ok(Some(match upper.as_str() {
        // SQL Server's COUNT is an int; COUNT_BIG is the bigint. A window
        // (COUNT(*) OVER …) is left as it is: the cast cannot sit between.
        // `COUNT(DISTINCT x)` is left a bigint (the engine refuses a
        // DISTINCT aggregate inside a cast), and the session sends it as
        // SQL Server's int (`Forward::ticks`, `int`): see `read_ticks_whole`.
        "COUNT" if !cx.window_next && !cx.past_select_list && !kw(inner, 0, "DISTINCT") => {
            let mut inner_tokens = vec![Token::raw("count"), Token::op("(")];
            inner_tokens[1].space = false;
            inner_tokens.extend(rewrite_expr(inner.to_vec(), cx)?);
            inner_tokens.push(Token::op(")"));
            let mut out = wrap(inner_tokens);
            out.push(Token::raw("::integer"));
            wrap(out)
        }
        // SQL Server's SUM of an int, smallint or tinyint is an int, and its
        // AVG one too, cut toward zero (AVG of 1 and 2 is 1): the engine's
        // are a bigint and an exact average, which EF Core's GetInt32
        // refuses or which answered 1.5.
        // A bigint's are a bigint (the engine's SUM of one is a numeric).
        "SUM" | "AVG" if !cx.window_next && integer_column_type(inner, cx).is_some() => {
            let ty = integer_column_type(inner, cx).unwrap_or("integer");
            let mut call = vec![Token::raw(upper.to_lowercase()), Token::op("(")];
            call[1].space = false;
            call.extend(rewrite_expr(inner.to_vec(), cx)?);
            call.push(Token::op(")"));
            let mut out = vec![Token::raw(if upper == "AVG" { "(trunc(" } else { "((" })];
            out.extend(call);
            out.push(Token::raw(format!("))::{ty}")));
            out
        }
        "COUNT_BIG" => {
            let mut out = vec![Token::raw("count"), Token::op("(")];
            out[1].space = false;
            out.extend(rewrite_expr(inner.to_vec(), cx)?);
            out.push(Token::op(")"));
            out
        }
        // NCHAR(n) / CHAR(n): the character of that code point; UNICODE(s) /
        // ASCII(s): the first character's code point.
        // CHAR takes 0..255 (NULL past it), NCHAR a code point.
        "NCHAR" | "CHAR" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            if upper == "CHAR" {
                let v = render_text(&a[0]);
                vec![Token::raw(format!("(CASE WHEN ({v}) BETWEEN 0 AND 255 THEN chr({v}) END)"))]
            } else {
                call("chr", a)
            }
        }
        // NULL for an empty string, as SQL Server answers.
        "UNICODE" | "ASCII" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let v = render_text(&a[0]);
            vec![Token::raw(format!("(CASE WHEN char_length({v}) > 0 THEN ascii({v}) END)"))]
        }
        // `ISNULL(b, 0)` / `COALESCE(b, 0)` over a bit (the engine's boolean)
        // with a number: SQL Server converts the bit, here it is read as
        // its 0 / 1 (Gitea's `ISNULL(p.is_primary_key, 0)`, a user's bit
        // column compared `= 0` or summed after).
        "ISNULL" | "COALESCE" => {
            let mut a = args(cx)?;
            // Bits beside numbers, in any order, NULLs anywhere: `COALESCE(b,
            // NULL, 5)`, `COALESCE(NULL, b, 3)`, `COALESCE(CAST(NULL AS bit),
            // 2)`, `COALESCE(b, CAST(NULL AS int), 3)`. Each was "COALESCE
            // types boolean and integer cannot be matched", where SQL Server
            // takes the int (higher precedence) and reads the bit as 0 / 1.
            let rendered = |x: &Vec<Token>| render_text(x).to_ascii_lowercase().split_whitespace().collect::<Vec<_>>().join(" ");
            let number = |x: &Vec<Token>| matches!(x.as_slice(), [t] if matches!(t.tok, Tok::Num(_)));
            let null = |x: &Vec<Token>| matches!(x.as_slice(), [t] if t.is_word("NULL"));
            // Matched on the argument as rendered: by now it may be one raw
            // token, and `bit` already spelled `boolean`.
            let cast_to_bit = |x: &Vec<Token>| {
                let text = rendered(x);
                (text.starts_with("cast") && (text.ends_with(" as bit)") || text.ends_with(" as boolean)")))
                    || text.ends_with("::boolean")
                    || text.ends_with("::bit")
            };
            let typed_null_number = |x: &Vec<Token>| {
                let text = rendered(x);
                let target = text
                    .strip_prefix("cast(null as ")
                    .and_then(|t| t.strip_suffix(')'))
                    .or_else(|| text.strip_prefix("null::"))
                    .map(|t| t.split('(').next().unwrap_or("").trim().to_string());
                target.is_some_and(|t| {
                    matches!(
                        t.as_str(),
                        "int" | "integer" | "bigint" | "smallint" | "tinyint" | "int4" | "int8" | "int2" | "numeric" | "decimal" | "float" | "float8" | "real" | "money"
                    )
                })
            };
            let is_bit = |x: &Vec<Token>| bit_operand(x, cx.env) || cast_to_bit(x);
            let numeric = |x: &Vec<Token>| number(x) || typed_null_number(x);
            let bit_with_number = a.len() >= 2
                && a.iter().any(is_bit)
                && a.iter().any(|x| number(x))
                && a.iter().all(|x| is_bit(x) || numeric(x) || null(x));
            if bit_with_number {
                let first_is_bit = is_bit(&a[0]);
                for x in a.iter_mut() {
                    if !is_bit(x) {
                        continue;
                    }
                    let mut cast = vec![Token::raw("CAST"), Token::op("(")];
                    cast[1].space = false;
                    cast.extend(x.drain(..));
                    cast.push(Token::raw("AS integer)"));
                    *x = cast;
                }
                // ISNULL converts the replacement to the first argument's
                // type, bit: any number but 0 is 1. COALESCE takes the
                // highest-precedence type (int), and keeps it.
                for x in a.iter_mut().skip(1).filter(|_| upper == "ISNULL" && first_is_bit) {
                    if let [t] = x.as_slice()
                        && let Tok::Num(n) = &t.tok
                    {
                        let one = written_number(n).parse::<f64>().is_ok_and(|v| v != 0.0);
                        *x = vec![Token::new(Tok::Num(if one { "1" } else { "0" }.into()))];
                    }
                }
            }
            call("coalesce", a)
        }
        "LEN" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let mut cast = vec![Token::raw("CAST"), Token::op("(")];
            cast[1].space = false;
            cast.extend(a.into_iter().next().unwrap());
            cast.push(Token::raw("AS text)"));
            call("char_length", vec![call("rtrim", vec![cast])])
        }
        // SQL Server's storage width: text here is NVARCHAR (two bytes a
        // character), binary its bytes, a number its fixed width. Counted
        // as UTF-8 it was 4 for N'Zoë' (SQL Server 6), and apps size their
        // limits by it.
        // HASHBYTES(algorithm, value): the digest of the value's bytes as
        // SQL Server has them (`bytes_of`: N'pw' hashes its UTF-16LE).
        "HASHBYTES" => {
            let r = raw();
            if r.len() != 2 {
                return Err(TsqlError::new(174, "The hashbytes function requires 2 argument(s)."));
            }
            let algorithm = text_arg(&r[0]).map(|a| a.trim().to_ascii_uppercase());
            let form = byte_form(&r[1], cx).unwrap_or(ByteForm::Nvarchar);
            let value = bytes_of(&render_text(&rewrite_expr(r[1].clone(), cx)?), form);
            let sql = match algorithm.as_deref() {
                Some("MD5") => format!("decode(md5({value}), 'hex')"),
                Some("SHA" | "SHA1") => format!("sha1({value})"),
                Some("SHA2_256") => format!("sha256({value})"),
                Some("SHA2_512") => format!("sha512({value})"),
                Some("MD2" | "MD4") => return Err(TsqlError::unsupported("HASHBYTES with MD2 or MD4")),
                _ => {
                    return Err(TsqlError::new(
                        8116,
                        "Argument data type is invalid for argument 1 of hashbytes function.",
                    ));
                }
            };
            vec![Token::raw(sql)]
        }
        "DATALENGTH" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let arg = &a[0];
            let width = |n: usize| vec![Token::raw(format!("(CASE WHEN ({}) IS NULL THEN NULL ELSE {n} END)", render_text(arg)))];
            let text = || {
                let mut cast = vec![Token::raw("CAST"), Token::op("(")];
                cast[1].space = false;
                cast.extend(arg.clone());
                cast.push(Token::raw("AS text)"));
                let mut out = vec![Token::raw("(2 *")];
                out.extend(call("char_length", vec![cast]));
                out.push(Token::op(")"));
                out
            };
            // A column declared VARCHAR / CHAR / TEXT: a byte a character.
            let bytes = || {
                let mut cast = vec![Token::raw("CAST"), Token::op("(")];
                cast[1].space = false;
                cast.extend(arg.clone());
                cast.push(Token::raw("AS text)"));
                call("char_length", vec![cast])
            };
            // A CHAR(n) / NCHAR(n) column holds its declared width, padded.
            if let Some(n) = bpchar_width(arg, cx.env) {
                return Ok(Some(width(if varchar_column(arg, cx.env) { n } else { 2 * n })));
            }
            match column_type(arg, cx.env) {
                // N'…' two bytes a character, '…' (VARCHAR) one.
                _ if matches!(arg.as_slice(), [t] if matches!(t.tok, Tok::Str(_))) => {
                    if unicode_literal(&arg[0]) { text() } else { bytes() }
                }
                Some(crate::core::db_type::DbType::STRING) if varchar_column(arg, cx.env) => bytes(),
                Some(crate::core::db_type::DbType::STRING) => text(),
                Some(crate::core::db_type::DbType::I8 | crate::core::db_type::DbType::U8 | crate::core::db_type::DbType::BOOL) => width(1),
                Some(crate::core::db_type::DbType::I16) => width(2),
                Some(crate::core::db_type::DbType::I32 | crate::core::db_type::DbType::F32) => width(4),
                Some(crate::core::db_type::DbType::I64 | crate::core::db_type::DbType::F64) => width(8),
                Some(crate::core::db_type::DbType::UUID) => width(16),
                _ => call("octet_length", a),
            }
        }
        "GETDATE" | "SYSDATETIME" => vec![Token::raw("localtimestamp")],
        "GETUTCDATE" | "SYSUTCDATETIME" => vec![Token::raw("(now() at time zone 'UTC')")],
        "SYSDATETIMEOFFSET" => vec![Token::raw("now()")],
        "NEWID" => vec![Token::raw("gen_random_uuid()")],
        "NEWSEQUENTIALID" => vec![Token::raw("uuidv7()")],
        "IIF" => {
            let a = args(cx)?;
            arity(&a, &[3])?;
            let mut it = a.into_iter();
            let mut out = vec![Token::raw("(CASE WHEN")];
            out.extend(it.next().unwrap());
            out.push(Token::word("THEN"));
            out.extend(it.next().unwrap());
            out.push(Token::word("ELSE"));
            out.extend(it.next().unwrap());
            out.push(Token::raw("END)"));
            out
        }
        "CHOOSE" => {
            let a = args(cx)?;
            if a.len() < 2 {
                return Err(TsqlError::new(
                    174,
                    "The CHOOSE function requires at least 2 arguments.",
                ));
            }
            let mut it = a.into_iter();
            let mut out = vec![Token::raw("(CASE")];
            out.extend(wrap(it.next().unwrap()));
            for (k, v) in it.enumerate() {
                out.push(Token::raw(format!("WHEN {} THEN", k + 1)));
                out.extend(v);
            }
            out.push(Token::raw("END)"));
            out
        }
        "CHARINDEX" => {
            let a = args(cx)?;
            arity(&a, &[2, 3])?;
            let mut it = a.into_iter();
            let (sub, s) = (it.next().unwrap(), it.next().unwrap());
            match it.next() {
                None => call("strpos", vec![s, sub]),
                Some(pos) => {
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
        "SUBSTRING" => call("substr", args(cx)?),
        "LEFT" | "RIGHT" if cut.is_some() => call(if upper == "LEFT" { "left" } else { "right" }, args(cx)?),
        "REPLICATE" => call("repeat", args(cx)?),
        "SPACE" => {
            let mut a = args(cx)?;
            a.insert(0, vec![literal_str(" ")]);
            call("repeat", a)
        }
        "SQUARE" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let x = wrap(a.into_iter().next().unwrap());
            let mut out = x.clone();
            out.push(Token::op("*"));
            out.extend(x);
            wrap(out)
        }
        "LOG" => {
            let a = args(cx)?;
            if a.len() == 1 {
                call("ln", a)
            } else {
                let mut a = a;
                a.swap(0, 1);
                call("log", a)
            }
        }
        "LOG10" => call("log", args(cx)?),
        "RAND" => vec![Token::raw("random()")],
        // The value rounded and its type kept (`expr::TextFunc::RoundKept`):
        // `ROUND(price, 2)` over a `decimal(19,6)` is 7.990000, which
        // PostgreSQL's `round` returns as 7.99, a numeric of two places;
        // a float stays a float, an integer an integer. A third argument
        // that is not 0 truncates.
        "ROUND" => {
            let a = args(cx)?;
            if a.len() == 3 {
                let truncate =
                    !matches!(a[2].as_slice(), [Token { tok: Tok::Num(n), .. }] if written_number(n) == "0");
                let mut a = a;
                a.truncate(2);
                if truncate {
                    call("__rdb_trunc_kept", a)
                } else {
                    call("__rdb_round_kept", a)
                }
            } else if a.len() == 2 {
                call("__rdb_round_kept", a)
            } else {
                call("round", a)
            }
        }
        "STR" => {
            let a = args(cx)?;
            let mut cast = vec![Token::raw("CAST"), Token::op("(")];
            cast[1].space = false;
            cast.extend(a.into_iter().next().unwrap_or_default());
            cast.push(Token::raw("AS text)"));
            cast
        }
        "QUOTENAME" => {
            let r = raw();
            // The quote is known here or refused; one SQL Server does not
            // take is NULL.
            let quote = match r.get(1) {
                None => Some("[".to_string()),
                Some(q) => settled_text(q, cx.env).ok_or_else(|| TsqlError::unsupported("QUOTENAME with an expression as its quote"))?,
            };
            let (open, close) = match quote.as_deref().map(|q| q.chars().next().unwrap_or('[')) {
                Some('[' | ']') => ("[", "]"),
                Some('(' | ')') => ("(", ")"),
                Some('<' | '>') => ("<", ">"),
                Some('{' | '}') => ("{", "}"),
                Some('\'') => ("'", "'"),
                Some('"') => ("\"", "\""),
                Some('`') => ("`", "`"),
                _ => return Ok(Some(vec![Token::raw("CAST(NULL AS text)")])),
            };
            let a = args(cx)?;
            let mut out = vec![Token::raw(format!("({} ||", sql_str(open)))];
            out.extend(call(
                "replace",
                vec![a.into_iter().next().unwrap_or_default(), vec![literal_str(close)], vec![literal_str(&close.repeat(2))]],
            ));
            out.push(Token::raw(format!("|| {})", sql_str(close))));
            out
        }
        "STRING_AGG" => {
            // STRING_AGG(x, sep) [WITHIN GROUP (ORDER BY …)] — the WITHIN
            // GROUP is handled by the caller seeing it after the call.
            let a = args(cx)?;
            arity(&a, &[2])?;
            let mut it = a.into_iter();
            let mut value = wrap(it.next().unwrap());
            value.push(Token::raw("::text"));
            call("string_agg", vec![value, it.next().unwrap()])
        }
        "DATEADD" => {
            let r = raw();
            if r.len() != 3 {
                return Err(TsqlError::new(
                    174,
                    "The DATEADD function requires 3 argument(s).",
                ));
            }
            let part = text_arg(&r[0]).unwrap_or_default();
            let (unit, factor) = interval_unit(&part).ok_or_else(|| {
                TsqlError::new(155, format!("'{part}' is not a recognized dateadd option."))
            })?;
            let amount = rewrite_expr(r[1].clone(), cx)?;
            let date = rewrite_expr(r[2].clone(), cx)?;
            let text = !r[2].is_empty() && stringish(&r[2], 0, r[2].len() - 1, cx);
            let mut out = wrap(date);
            if text {
                // `'1990-01-01'`: a time, not text joined to the interval.
                out.push(Token::raw("::timestamp"));
            }
            out.push(Token::op("+"));
            let mut step = wrap(amount);
            step.push(Token::raw(format!("* interval '{factor} {unit}'")));
            out.extend(wrap(step));
            wrap(out)
        }
        "DATEDIFF" | "DATEDIFF_BIG" => {
            let r = raw();
            if r.len() != 3 {
                return Err(TsqlError::new(
                    174,
                    "The DATEDIFF function requires 3 argument(s).",
                ));
            }
            let part = text_arg(&r[0]).unwrap_or_default().to_ascii_lowercase();
            let a = render_text(&rewrite_expr(r[1].clone(), cx)?);
            let b = render_text(&rewrite_expr(r[2].clone(), cx)?);
            // Boundaries crossed, as SQL Server counts.
            let sql = match part.as_str() {
                "year" | "yy" | "yyyy" => format!(
                    "(extract(year from ({b})::timestamp) - extract(year from ({a})::timestamp))::int"
                ),
                "quarter" | "qq" | "q" => format!(
                    "((extract(year from ({b})::timestamp) - extract(year from ({a})::timestamp)) * 4 + extract(quarter from ({b})::timestamp) - extract(quarter from ({a})::timestamp))::int"
                ),
                "month" | "mm" | "m" => format!(
                    "((extract(year from ({b})::timestamp) - extract(year from ({a})::timestamp)) * 12 + extract(month from ({b})::timestamp) - extract(month from ({a})::timestamp))::int"
                ),
                "day" | "dd" | "d" | "dayofyear" | "dy" | "y" => {
                    format!("(({b})::date - ({a})::date)")
                }
                "hour" | "hh" => format!(
                    "(extract(epoch from date_trunc('hour', ({b})::timestamp) - date_trunc('hour', ({a})::timestamp)) / 3600)::int"
                ),
                "minute" | "mi" | "n" => format!(
                    "(extract(epoch from date_trunc('minute', ({b})::timestamp) - date_trunc('minute', ({a})::timestamp)) / 60)::int"
                ),
                "second" | "ss" | "s" => format!(
                    "(extract(epoch from date_trunc('second', ({b})::timestamp) - date_trunc('second', ({a})::timestamp)))::bigint"
                ),
                "millisecond" | "ms" => format!(
                    "(extract(epoch from ({b})::timestamp - ({a})::timestamp) * 1000)::bigint"
                ),
                other => return Err(TsqlError::unsupported(format!("DATEDIFF by {other}"))),
            };
            vec![Token::raw(sql)]
        }
        "DATEPART" | "DATENAME" => {
            let r = raw();
            if r.len() != 2 {
                return Err(TsqlError::new(
                    174,
                    format!("The {upper} function requires 2 argument(s)."),
                ));
            }
            let part = text_arg(&r[0]).unwrap_or_default();
            let field = extract_field(&part)
                .ok_or_else(|| TsqlError::unsupported(format!("{upper} of {part}")))?;
            let d = rewrite_expr(r[1].clone(), cx)?;
            // SQL Server's parts are whole units, cut (DATEPART(second) of
            // `…:59.999999` is 59, which extract's 59.999999 rounded to
            // 60), and its millisecond and microsecond are within the
            // second (extract's count the minute's).
            let mut out = vec![Token::raw(format!("(floor(extract({field} from"))];
            let mut ts = wrap(d);
            ts.push(Token::raw("::timestamp"));
            out.extend(wrap(ts));
            out.push(Token::raw(match field {
                "dow" => "))::int + 1)",
                // `((floor(extract(…)))::bigint % 1000)::int`: with the `(`
                // put in front below. One `)` short, the statement's own
                // FROM sat inside an open parenthesis, and the engine took
                // it for a SELECT without FROM ("column … does not exist").
                "milliseconds" => ")))::bigint % 1000)::int",
                "microseconds" => ")))::bigint % 1000000)::int",
                _ => "))::int)",
            }));
            if matches!(field, "milliseconds" | "microseconds") {
                out.insert(0, Token::raw("("));
            }
            if upper == "DATENAME" {
                let mut cast = vec![Token::raw("CAST(")];
                cast.extend(out);
                cast.push(Token::raw("AS text)"));
                cast
            } else {
                out
            }
        }
        "YEAR" | "MONTH" | "DAY" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let mut out = vec![Token::raw(format!(
                "(extract({} from",
                upper.to_lowercase()
            ))];
            let mut ts = wrap(a.into_iter().next().unwrap());
            ts.push(Token::raw("::timestamp"));
            out.extend(wrap(ts));
            out.push(Token::raw(")::int)"));
            out
        }
        "EOMONTH" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let d = render_text(&a[0]);
            vec![Token::raw(format!(
                "((date_trunc('month', ({d})::timestamp) + interval '1 month' - interval '1 day')::date)"
            ))]
        }
        "DATEFROMPARTS" => {
            let a = args(cx)?;
            arity(&a, &[3])?;
            let parts: Vec<String> = a.iter().map(|x| render_text(x)).collect();
            vec![Token::raw(format!(
                "CAST(concat({}, '-', {}, '-', {}) AS date)",
                parts[0], parts[1], parts[2]
            ))]
        }
        "CAST" | "TRY_CAST" => {
            let at =
                find_top(inner, 0, &["AS"]).ok_or_else(|| TsqlError::syntax("CAST needs AS"))?;
            let form = byte_form(&inner[..at], cx);
            let value = rewrite_expr(inner[..at].to_vec(), cx)?;
            let target = map_type(&cast_type(&inner[at + 1..]))?;
            let sort = cast_sort(&inner[..at], &target, cx);
            if upper == "TRY_CAST" {
                return Ok(Some(try_cast(value, &target, sort)));
            }
            let value = whole::cut(value, sort);
            if let Some(sql) = binary_cast(&value, form, &inner[at + 1..], None, &target) {
                vec![Token::raw(sql)]
            } else {
                let mut out = vec![Token::raw("CAST"), Token::op("(")];
                out[1].space = false;
                out.extend(value);
                out.push(Token::raw(format!("AS {target})")));
                out
            }
        }
        "CONVERT" | "TRY_CONVERT" => {
            let r = raw();
            if r.len() < 2 {
                return Err(TsqlError::new(
                    174,
                    "The CONVERT function requires at least 2 argument(s).",
                ));
            }
            let target = map_type(&cast_type(&r[0]))?;
            let form = byte_form(&r[1], cx);
            let written = rewrite_expr(r[1].clone(), cx)?;
            let sort = cast_sort(&r[1], &target, cx);
            let value = whole::cut(written.clone(), sort);
            let style = r.get(2).and_then(|s| render_text(s).parse::<u32>().ok());
            if upper == "CONVERT" && let Some(sql) = binary_cast(&value, form, &r[0], style, &target) {
                return Ok(Some(vec![Token::raw(sql)]));
            }
            let pattern = match (style, target.as_str()) {
                (Some(s), t) if t == "text" || t.starts_with("varchar") => match s {
                    23 => Some("YYYY-MM-DD"),
                    120 | 20 => Some("YYYY-MM-DD HH24:MI:SS"),
                    121 | 21 | 126 | 127 => Some(if s >= 126 {
                        "YYYY-MM-DD\"T\"HH24:MI:SS.MS"
                    } else {
                        "YYYY-MM-DD HH24:MI:SS.MS"
                    }),
                    112 => Some("YYYYMMDD"),
                    101 => Some("MM/DD/YYYY"),
                    103 => Some("DD/MM/YYYY"),
                    104 => Some("DD.MM.YYYY"),
                    108 | 8 => Some("HH24:MI:SS"),
                    _ => None,
                },
                _ => None,
            };
            if let Some(p) = pattern {
                let mut ts = wrap(value);
                ts.push(Token::raw("::timestamp"));
                call("to_char", vec![ts, vec![literal_str(p)]])
            } else if upper == "TRY_CONVERT" {
                try_cast(written, &target, sort)
            } else {
                let mut out = vec![Token::raw("CAST"), Token::op("(")];
                out[1].space = false;
                out.extend(value);
                out.push(Token::raw(format!("AS {target})")));
                out
            }
        }
        "OBJECT_ID" => {
            let r = raw();
            let name = r
                .first()
                .and_then(|a| text_arg(a))
                .map(|t| object_name_in(&t));
            // OBJECT_ID('name', 'U' | 'P' | …): tables and procedures.
            let kind = r
                .get(1)
                .and_then(|a| text_arg(a))
                .map(|k| k.trim().to_ascii_uppercase());
            let name = name.map(|n| {
                if n.starts_with('#') {
                    cx.env.temp_name(&n)
                } else {
                    n
                }
            });
            let exists = name.as_deref().is_some_and(|n| {
                let table = cx.env.database().has_table(n);
                let routine = cx.env.routines().iter().any(|(r, _)| r == n);
                let view = cx.env.extras().views.iter().any(|v| v.name == n);
                match kind.as_deref() {
                    Some("U") => table,
                    Some("P") => routine,
                    Some("V") => view,
                    Some(_) => false,
                    None => table || routine || view,
                }
            });
            // A constraint's name is matched as it is shown.
            let as_shown = name.as_deref().map(plain_name);
            // A foreign key, by its name (`IF OBJECT_ID('FK_x', 'F') IS NOT
            // NULL ALTER TABLE … DROP CONSTRAINT FK_x`).
            let fk = match (&as_shown, kind.as_deref()) {
                (Some(n), None | Some("F")) if !exists => {
                    fk_objects(cx.env).into_iter().find(|(_, shown, _)| shown.eq_ignore_ascii_case(n)).map(|(id, ..)| id)
                }
                _ => None,
            };
            // A primary key or UNIQUE constraint, by its name, with the id
            // `sys.objects` and `sys.key_constraints` give it.
            let fk = fk.or_else(|| match (&as_shown, kind.as_deref()) {
                (Some(n), None | Some("C")) if !exists => {
                    check_objects(cx.env).into_iter().find(|(_, shown, ..)| shown.eq_ignore_ascii_case(n)).map(|(id, ..)| id)
                }
                _ => None,
            });
            let fk = fk.or_else(|| match (&as_shown, kind.as_deref()) {
                (Some(n), None | Some("D")) if !exists => {
                    default_objects(cx.env).into_iter().find(|(_, shown, ..)| shown.eq_ignore_ascii_case(n)).map(|(id, ..)| id)
                }
                _ => None,
            });
            let fk = fk.or_else(|| match (&as_shown, kind.as_deref()) {
                (Some(n), None | Some("PK") | Some("UQ")) if !exists => {
                    let database = cx.env.database();
                    database.table_names().into_iter().find_map(|t| {
                        table_indexes(cx.env, &t)
                            .into_iter()
                            .filter(|i| i.primary || i.constraint)
                            .filter(|i| match kind.as_deref() {
                                Some("PK") => i.primary,
                                Some("UQ") => !i.primary,
                                _ => true,
                            })
                            .find(|i| i.name.eq_ignore_ascii_case(n))
                            .map(|i| object_id(&format!("{t}.{}", i.name)))
                    })
                }
                _ => None,
            });
            vec![match (name, fk) {
                (_, Some(id)) => Token::new(Tok::Num(id.to_string())),
                (Some(n), _) if exists => Token::new(Tok::Num(object_id(&n).to_string())),
                _ => Token::raw("CAST(NULL AS integer)"),
            }]
        }
        // The object an id names, by name (OBJECT_NAME) or by schema
        // (OBJECT_SCHEMA_NAME, `dbo` for every object here); NULL for an id
        // no object has. A literal id is answered now; any other argument
        // (`o.object_id`, `OBJECT_ID('dbo.t')`) as a CASE over this
        // database's objects. It was NULL for every non-literal argument,
        // silently (Liquibase, EF Core and SSMS scripts read it per row).
        "OBJECT_NAME" | "OBJECT_SCHEMA_NAME" => {
            let objects: Vec<(i64, String)> = cx
                .env
                .database()
                .table_names()
                .into_iter()
                .filter(|n| !n.starts_with("__") || cx.env.shown(n, None).is_some())
                .map(|n| (object_id(&n), relation_shown(cx.env, &n)))
                .chain(cx.env.routines().into_iter().map(|(n, d)| (object_id(&n), catalog::routine_shown(&n, &d))))
                .chain(cx.env.extras().views.iter().map(|v| (object_id(&v.name), relation_shown(cx.env, &v.name))))
                .chain(fk_objects(cx.env).into_iter().map(|(id, n, _)| (id, n)))
                .chain(check_objects(cx.env).into_iter().map(|(id, n, ..)| (id, n)))
                .chain(default_objects(cx.env).into_iter().map(|(id, n, ..)| (id, n)))
                .collect();
            let schema = upper == "OBJECT_SCHEMA_NAME";
            let answer = |name: &str| if schema { literal_str("dbo") } else { literal_str(name) };
            let r = raw();
            let literal: Option<i64> = r.first().and_then(|a| text_arg(a)).and_then(|t| t.parse().ok());
            if let Some(id) = literal {
                return Ok(Some(vec![match objects.iter().find(|(o, _)| *o == id) {
                    Some((_, n)) => answer(n),
                    None => Token::raw("CAST(NULL AS text)"),
                }]));
            }
            let a = args(cx)?;
            let Some(arg) = a.into_iter().next() else {
                return Err(TsqlError::syntax(format!("{name} takes an object id")));
            };
            if objects.is_empty() {
                return Ok(Some(vec![Token::raw("CAST(NULL AS text)")]));
            }
            let mut out = vec![Token::raw("(CASE (")];
            out.extend(arg);
            out.push(Token::raw(")"));
            for (id, n) in &objects {
                out.push(Token::raw(format!("WHEN {id} THEN")));
                out.push(answer(n));
            }
            out.push(Token::raw("ELSE CAST(NULL AS text) END)"));
            out
        }
        // The text of an object by its id: a column DEFAULT's definition
        // (`sys.columns.default_object_id`, as `sys.default_constraints`
        // shows it) or a routine's text; NULL for any other id. Directus's
        // column read takes `object_definition(c.default_object_id)`.
        "OBJECT_DEFINITION" => {
            let a = args(cx)?;
            let Some(arg) = a.into_iter().next() else {
                return Err(TsqlError::syntax("OBJECT_DEFINITION takes an object id"));
            };
            let mut texts: Vec<(i64, String)> = default_objects(cx.env).into_iter().map(|(id, _, _, text)| (id, text)).collect();
            texts.extend(cx.env.routines().into_iter().map(|(n, d)| (object_id(&n), d)));
            texts.extend(cx.env.extras().views.iter().filter_map(|v| Some((object_id(&v.name), super::lex::decode_dots(v.definition.as_deref()?).into_owned()))));
            texts.extend(check_objects(cx.env).into_iter().filter_map(|(id, _, _, _, text)| Some((id, text?))));
            if texts.is_empty() {
                return Ok(Some(vec![Token::raw("CAST(NULL AS text)")]));
            }
            let mut out = vec![Token::raw("(CASE (")];
            out.extend(arg);
            out.push(Token::raw(")"));
            for (id, text) in &texts {
                out.push(Token::raw(format!("WHEN {id} THEN")));
                out.push(literal_str(text));
            }
            out.push(Token::raw("ELSE CAST(NULL AS text) END)"));
            out
        }
        // A column's name by its table's object id and its `column_id`
        // (its place among the table's columns, as sys.columns and
        // sys.index_columns number them); NULL for any other pair.
        // Liquibase's index snapshot reads it per index column.
        "COL_NAME" => {
            let a = args(cx)?;
            let [object, column] = <[Vec<Token>; 2]>::try_from(a)
                .map_err(|_| TsqlError::syntax("COL_NAME takes a table's object id and a column id"))?;
            let database = cx.env.database();
            let mut out = vec![Token::raw("(CASE")];
            let mut any = false;
            for t in database.table_names() {
                if t.starts_with("__") && cx.env.shown(&t, None).is_none() {
                    continue;
                }
                let Some(view) = database.schema_view(&t) else { continue };
                let visible: Vec<String> = view
                    .schema()
                    .fields
                    .iter()
                    .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                    .map(|f| cx.env.shown(&t, Some(&f.name)).unwrap_or_else(|| plain_name(&f.name)))
                    .collect();
                for (k, name) in visible.iter().enumerate() {
                    any = true;
                    out.push(Token::raw("WHEN ("));
                    out.extend(object.clone());
                    out.push(Token::raw(format!(") = {} AND (", object_id(&t))));
                    out.extend(column.clone());
                    out.push(Token::raw(format!(") = {} THEN", k + 1)));
                    out.push(literal_str(name));
                }
            }
            for v in &cx.env.extras().views {
                for (k, (name, ..)) in v.columns.iter().enumerate() {
                    any = true;
                    out.push(Token::raw("WHEN ("));
                    out.extend(object.clone());
                    out.push(Token::raw(format!(") = {} AND (", object_id(&v.name))));
                    out.extend(column.clone());
                    out.push(Token::raw(format!(") = {} THEN", k + 1)));
                    out.push(literal_str(&cx.env.shown(&v.name, Some(name)).unwrap_or_else(|| plain_name(name))));
                }
            }
            if !any {
                return Ok(Some(vec![Token::raw("CAST(NULL AS text)")]));
            }
            out.push(Token::raw("ELSE CAST(NULL AS text) END)"));
            out
        }
        // A type's name by its `user_type_id`, and back; NULL for any other.
        "TYPE_NAME" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let arms: String = catalog::TYPE_NAMES.iter().map(|(id, name)| format!(" WHEN {id} THEN '{name}'")).collect();
            vec![Token::raw(format!("(CASE ({}){arms} ELSE CAST(NULL AS text) END)", render_text(&a[0])))]
        }
        "TYPE_ID" => {
            let a = args(cx)?;
            arity(&a, &[1])?;
            let arms: String = catalog::TYPE_NAMES.iter().map(|(id, name)| format!(" WHEN '{name}' THEN {id}")).collect();
            vec![Token::raw(format!("(CASE lower(replace(replace({}, '[', ''), ']', '')){arms} ELSE CAST(NULL AS integer) END)", render_text(&a[0])))]
        }
        // What SET CONTEXT_INFO set in this session.
        "CONTEXT_INFO" if inner.is_empty() => vec![match cx.env.function("CONTEXT_INFO") {
            Some(v @ Value::Bytes(_)) => v.token(),
            _ => Token::raw("CAST(NULL AS bytea)"),
        }],
        "CONNECTIONPROPERTY" => {
            let r = raw();
            arity(&r, &[1])?;
            let name = settled_text(&r[0], cx.env)
                .ok_or_else(|| TsqlError::unsupported("CONNECTIONPROPERTY of an expression"))?
                .unwrap_or_default();
            vec![match cx.env.connection_property(&name.to_ascii_lowercase()) {
                Value::Null => Token::raw("CAST(NULL AS text)"),
                v => v.token(),
            }]
        }
        // An identity column's first value and step.
        "IDENT_SEED" | "IDENT_INCR" => {
            let r = raw();
            arity(&r, &[1])?;
            let table = settled_text(&r[0], cx.env)
                .ok_or_else(|| TsqlError::unsupported(format!("{upper} of an expression")))?
                .map(|t| object_name_in(&t))
                .unwrap_or_default();
            let sequence = cx.env.database().schema_view(&table).and_then(|v| {
                let schema = v.schema();
                schema.defaults.iter().filter(|d| !d.is_deleted).find_map(|d| {
                    let e = d.expression.to_lowercase();
                    e.starts_with("nextval(").then(|| e.split('\'').nth(1).unwrap_or_default().to_string())
                })
            });
            let x = cx.env.extras();
            let found = sequence.and_then(|s| x.sequences.iter().find(|(n, ..)| *n == s).map(|(_, seed, step)| if upper == "IDENT_SEED" { *seed } else { *step }));
            vec![Token::raw(match found {
                Some(n) => format!("CAST({n} AS numeric(38,0))"),
                None => "CAST(NULL AS numeric(38,0))".into(),
            })]
        }
        // No full-text service of SQL Server's kind, and no Windows login
        // policy: off, and unknown.
        "FULLTEXTSERVICEPROPERTY" => vec![Token::raw("CAST(0 AS integer)")],
        "LOGINPROPERTY" | "FULLTEXTCATALOGPROPERTY" => vec![Token::raw("CAST(NULL AS integer)")],
        "SCHEMA_ID" => {
            let r = raw();
            let name = r
                .first()
                .and_then(|a| text_arg(a))
                .unwrap_or_else(|| "dbo".into());
            vec![if name.eq_ignore_ascii_case("dbo") {
                Token::new(Tok::Num("1".into()))
            } else {
                Token::raw("CAST(NULL AS integer)")
            }]
        }
        "SCHEMA_NAME" => vec![literal_str("dbo")],
        // An id per database, the same in every session and across
        // restarts (`database_id`); NULL for a name or id no database has.
        "DB_NAME" if !inner.is_empty() => {
            let id = render_text(&rewrite_expr(inner.to_vec(), cx)?);
            let arms: String = database_ids(cx.env)
                .into_iter()
                .map(|(name, id)| format!(" WHEN {id} THEN {}", sql_str(&name)))
                .collect();
            vec![Token::raw(format!("CAST(CASE ({id}){arms} END AS text)"))]
        }
        // As DB_ID() and sys.databases name it: the server's default
        // database is `master` (id 1) there, so `WHERE name = DB_NAME()`
        // found no row in it.
        "DB_NAME" => {
            let current = cx.env.database_name();
            let shown = if database_id(current, cx.env.default_database().as_deref()) == 1 { "master" } else { current };
            vec![literal_str(shown)]
        }
        "DB_ID" if !inner.is_empty() => {
            let name = render_text(&rewrite_expr(inner.to_vec(), cx)?);
            let arms: String = database_ids(cx.env)
                .into_iter()
                .map(|(n, id)| format!(" WHEN {} THEN {id}", sql_str(&n.to_lowercase())))
                .collect();
            vec![Token::raw(format!("CAST(CASE lower({name}){arms} END AS integer)"))]
        }
        "DB_ID" => {
            let id = database_id(cx.env.database_name(), cx.env.default_database().as_deref());
            vec![Token::raw(format!("CAST({id} AS integer)"))]
        }
        "USER_NAME" | "SUSER_NAME" | "SUSER_SNAME" | "ORIGINAL_LOGIN" | "USER_ID"
            if inner.is_empty() || upper != "USER_ID" =>
        {
            vec![literal_str(cx.env.user())]
        }
        // COL_LENGTH('table', 'column'): the column's length in bytes, NULL
        // for a table or a column there is none of. Migration scripts guard
        // an ADD or a DROP COLUMN with it.
        "COL_LENGTH" => {
            let r = raw();
            arity(&r, &[2])?;
            let known = |a: &[Token]| -> Result<Option<String>, TsqlError> {
                match known_text(a, cx.env) {
                    Some(text) => Ok(text),
                    None => match a {
                        [Token { tok: Tok::UserVar(v), .. }] => Ok(cx.env.variable(v).and_then(|v| v.text())),
                        _ => Err(TsqlError::unsupported("COL_LENGTH of an expression")),
                    },
                }
            };
            let length = match (known(&r[0])?, known(&r[1])?) {
                (Some(table), Some(column)) => col_length(&table, &column, cx.env),
                _ => None,
            };
            vec![match length {
                Some(n) => Token::raw(format!("CAST({n} AS smallint)")),
                None => Token::raw("CAST(NULL AS smallint)"),
            }]
        }
        "COLUMNPROPERTY" | "OBJECTPROPERTY" | "OBJECTPROPERTYEX" | "INDEXPROPERTY"
        | "COLLATIONPROPERTY" => vec![Token::raw("CAST(NULL AS integer)")],
        "SERVERPROPERTY" | "DATABASEPROPERTYEX" => {
            let r = raw();
            let prop = r.last().and_then(|a| text_arg(a)).unwrap_or_default();
            let v = if prop.eq_ignore_ascii_case("collation") && cx.env.case_insensitive() {
                // The collation text compares by when it names none.
                Value::Str("SQL_Latin1_General_CP1_CI_AS".into())
            } else {
                server_property(&prop)
            };
            vec![v.token()]
        }
        // HAS_PERMS_BY_NAME(securable, class, permission): the privilege
        // gates are the engine's; the sys schema is not readable as tables.
        "HAS_PERMS_BY_NAME" => {
            let r = raw();
            let securable = r
                .first()
                .and_then(|a| text_arg(a))
                .unwrap_or_default()
                .to_ascii_lowercase();
            let sys = securable.contains("[sys]")
                || securable.starts_with("sys.")
                || securable.contains(".sys.");
            vec![Token::new(Tok::Num(if sys { "0" } else { "1" }.into()))]
        }
        // STUFF(s, start, length, replacement)
        "STUFF" => {
            let a = args(cx)?;
            arity(&a, &[4])?;
            let text = |k: usize| render_text(&a[k]);
            vec![Token::raw(format!(
                "(substring({s}, 1, ({start}) - 1) || coalesce({r}, '') || substring({s}, ({start}) + ({len})))",
                s = text(0),
                start = text(1),
                len = text(2),
                r = text(3)
            ))]
        }
        "STRING_SPLIT" | "OPENJSON" | "OPENXML" | "OPENQUERY" | "OPENROWSET" | "PATINDEX"
        | "FORMAT" | "TRANSLATE" | "SOUNDEX" | "DIFFERENCE" => {
            return Err(TsqlError::unsupported(upper));
        }
        "ERROR_MESSAGE" | "ERROR_NUMBER" | "ERROR_SEVERITY" | "ERROR_STATE" | "ERROR_LINE"
        | "ERROR_PROCEDURE" | "XACT_STATE" | "SCOPE_IDENTITY" | "IDENT_CURRENT"
        | "ROWCOUNT_BIG" | "HOST_NAME" | "APP_NAME" | "IS_SRVROLEMEMBER" | "IS_MEMBER"
        | "HAS_DBACCESS" | "SESSIONPROPERTY" => {
            let v = cx.env.function(&upper).unwrap_or(Value::Null);
            vec![v.token()]
        }
        _ => return Ok(None),
    }))
}

/// What SERVERPROPERTY tells a client.
pub(crate) fn server_property(name: &str) -> Value {
    let s = |v: &str| Value::Str(v.into());
    match name.to_ascii_lowercase().as_str() {
        "productversion" => s("16.0.4000.0"),
        "productlevel" => s("RTM"),
        "productmajorversion" => s("16"),
        "productminorversion" => s("0"),
        "edition" => s("Developer Edition (64-bit)"),
        "engineedition" => Value::Int(3),
        "servername" | "machinename" => s("rasterizeddb"),
        "instancename" => Value::Null,
        "collation" => s("Latin1_General_BIN2"),
        "isclustered"
        | "isfulltextinstalled"
        | "isintegratedsecurityonly"
        | "ishadrenabled"
        | "isxtpsupported" => Value::Int(0),
        "issingleuser" => Value::Int(0),
        "status" => s("ONLINE"),
        "updateability" => s("READ_WRITE"),
        "recovery" => s("FULL"),
        "useraccess" => s("MULTI_USER"),
        "version" => Value::Int(957),
        "editionid" => Value::Int(-2117995310),
        "productbuild" => s("4000"),
        "resourceversion" => s("16.00.4000"),
        "computernamephysicalnetbios" => s("rasterizeddb"),
        "processid" => Value::Int(i64::from(std::process::id())),
        "lcid" => Value::Int(1033),
        "comparisonstyle" => Value::Int(0),
        "sqlcharset" => Value::Int(1),
        "sqlcharsetname" => s("iso_1"),
        "pathseparator" => s(std::path::MAIN_SEPARATOR_STR),
        "licensetype" => s("DISABLED"),
        "filestreamconfiguredlevel"
        | "filestreameffectivelevel"
        | "isadvancedanalyticsinstalled"
        | "isbigdatacluster"
        | "isexternalauthenticationonly"
        | "islocaldb"
        | "ispolybaseinstalled"
        | "istempdbmetadatamemoryoptimized" => Value::Int(0),
        _ => Value::Null,
    }
}

// ---------------------------------------------------------------------------
// Catalogue views
// ---------------------------------------------------------------------------

pub(crate) fn sql_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// A `sys.` or `INFORMATION_SCHEMA.` view as a derived table built now, or
/// `None` when `schema.view` is not one.
fn catalog_view(schema: &str, view: &str, cx: &Cx) -> Result<Option<String>, TsqlError> {
    // Names are listed with their dots (`lex::NAME_DOT`): the view is a
    // VALUES list, where every name is a string.
    Ok(catalog_view_stored(schema, view, cx)?.map(|sql| super::lex::decode_dots(&sql).into_owned()))
}

/// A table's keys and indexes, in one order: the primary key first, then
/// the unique keys (table-level, then a column's own UNIQUE) and the
/// indexes. `sys.indexes` numbers them by it, the INFORMATION_SCHEMA
/// constraint views read the keys from it, and `sys.objects` / OBJECT_ID
/// name the constraints by it.
struct Index {
    name: String,
    columns: Vec<String>,
    unique: bool,
    primary: bool,
    constraint: bool,
    filter: Option<String>,
}

fn table_indexes(env: &dyn Env, t: &str) -> Vec<Index> {
    let database = env.database();
    let shown_table = |t: &str| relation_shown(env, t);

        let Some(view) = database.schema_view(t) else { return Vec::new() };
        let schema = view.schema();
        let named = |engine: &str| {
            env
                .shown_object(&name_key(engine))
                .unwrap_or_else(|| plain_name(crate::sqlcompat::plain_index_name(t, engine)))
        };
        // A key over a column's collation key (`__ci_name`) is the
        // column's, to a reader of the catalogue.
        let base = |column: &str| -> String {
            match crate::core::rql::collation::companion_of(column) {
                Some((base, _)) => base.to_string(),
                None => column.to_string(),
            }
        };
        let mut out: Vec<Index> = Vec::new();
        let primary = schema.unique_keys.iter().find(|k| !k.is_deleted && k.primary);
        match (primary, schema.primary_key.as_deref()) {
            (Some(k), _) => out.push(Index {
                name: named(&k.name),
                columns: k.columns.iter().map(|c| base(c)).collect(),
                unique: true,
                primary: true,
                constraint: false,
                filter: None,
            }),
            (None, Some(column)) => out.push(Index {
                name: env.shown_object(&name_key(&format!("pk_{t}"))).unwrap_or_else(|| format!("PK_{}", shown_table(t))),
                columns: vec![column.to_string()],
                unique: true,
                primary: true,
                constraint: false,
                filter: None,
            }),
            (None, None) => {}
        }
        let key_columns: Option<Vec<String>> = out.first().map(|k| k.columns.clone());
        for k in schema.unique_keys.iter().filter(|k| !k.is_deleted && !k.primary && k.exclusion.is_none()) {
            let columns: Vec<String> = k.columns.iter().map(|c| base(c)).collect();
            // The primary key's own record under another mark (a
            // table made before the mark was kept): once.
            if key_columns.as_ref().is_some_and(|pk| *pk == columns)
                && (k.name.eq_ignore_ascii_case(&format!("pk_{t}")) || k.name.eq_ignore_ascii_case(&format!("{t}_pkey")))
            {
                continue;
            }
            // The key a primary key over a case-insensitive column keeps on
            // its companion (`<t>_id_key`, `<t>_a_b_ci_key`): the primary
            // key's own, not an index a client made.
            if key_columns.as_ref().is_some_and(|pk| *pk == columns)
                && k.columns.iter().any(|c| crate::core::rql::collation::is_companion(c))
            {
                continue;
            }
            out.push(Index {
                name: named(&k.name),
                columns,
                unique: true,
                primary: false,
                constraint: !k.from_index,
                filter: k.predicate.as_ref().map(|p| format!("({p})")),
            });
        }
        // A column's own UNIQUE (`w int UNIQUE`), kept on the field: a
    // constraint as much as a table-level one, which the listing missed.
    // A case-insensitive column's is on its companion (`__ci_v`).
    for f in schema.fields.iter().filter(|f| !f.is_deleted && f.is_unique) {
        let column = base(&f.name);
        if out.iter().any(|i| (i.primary || i.unique) && i.columns.len() == 1 && i.columns[0].eq_ignore_ascii_case(&column)) {
            continue;
        }
        let engine = crate::core::rql::unique_key::implicit_key_name(t, &column);
        out.push(Index { name: named(&engine), columns: vec![column], unique: true, primary: false, constraint: true, filter: None });
    }
    for x in schema.secondary_indexes.iter().filter(|x| !x.is_deleted) {
            let columns: Vec<String> = x
                .columns
                .iter()
                .filter_map(|wo| schema.fields.iter().find(|f| !f.is_deleted && f.write_order == u64::from(*wo)).map(|f| base(&f.name)))
                .collect();
            // An index the engine keeps for a key listed above.
            if out.iter().any(|i| i.unique && x.unique && i.columns == columns) {
                continue;
            }
            out.push(Index { name: named(&x.name), columns, unique: x.unique, primary: false, constraint: false, filter: None });
        }
        out
    }

fn catalog_view_stored(schema: &str, view: &str, cx: &Cx) -> Result<Option<String>, TsqlError> {
    let schema = schema.to_ascii_lowercase();
    let view = view.to_ascii_lowercase();
    if schema != "sys" && schema != "information_schema" {
        return Ok(None);
    }
    let database = cx.env.database();
    let mut tables: Vec<String> = database
        .table_names()
        .into_iter()
        .filter(|n| {
            // `__` marks the engine's own relations; a table this front
            // end made under such a name (EF Core's `__EFMigrationsHistory`)
            // is the client's, known by its recorded declared name.
            (!n.starts_with("__") || cx.env.shown(n, None).is_some())
                && n != crate::auth::ROLE_TABLE
                && !n.starts_with(crate::core::rql::json_map::SHADOW_TABLE_PREFIX)
        })
        .collect();
    tables.sort();
    let db = cx.env.database_name().to_string();
    // Names as they were declared over this protocol (`NAMES_TABLE`).
    let shown_table = |t: &str| relation_shown(cx.env, t);
    let shown_column = |t: &str, c: &str| cx.env.shown(t, Some(c)).unwrap_or_else(|| plain_name(c));
    let extras = cx.env.extras();
    let mut views: Vec<&catalog::ViewInfo> = extras.views.iter().collect();
    // A read for one table builds only its rows (`catalog_table_named`,
    // `sys_table_named`).
    if schema == "sys"
        && matches!(view.as_str(), "columns" | "all_columns" | "indexes" | "index_columns" | "syscomments")
        && let Some(only) = cx.sys_table.as_deref()
    {
        // As OBJECT_ID names it: the engine's name (dots encoded), or as shown.
        tables.retain(|t| {
            t.eq_ignore_ascii_case(only)
                || shown_table(t).eq_ignore_ascii_case(only)
                || super::lex::decode_dots(t).eq_ignore_ascii_case(only)
        });
        views.retain(|v| v.name.eq_ignore_ascii_case(only) || shown_table(&v.name).eq_ignore_ascii_case(only));
    }
    if schema == "information_schema" {
        if let Some(only) = cx.catalog_table.as_deref() {
            tables.retain(|t| {
                shown_table(t).eq_ignore_ascii_case(only) || super::lex::decode_dots(t).eq_ignore_ascii_case(only)
            });
            views.retain(|v| v.name.eq_ignore_ascii_case(only) || shown_table(&v.name).eq_ignore_ascii_case(only));
        }
    }
    // A view with no rows still has its columns' types: an empty database's
    // `sys.tables` gave every column as text, and Umbraco's first boot joined
    // its `object_id` to `sys.indexes`' integer one ("operator does not
    // exist: text = integer").
    let empty = |cols: &[&str]| -> String {
        format!(
            "(SELECT {} WHERE 1 = 0)",
            cols.iter()
                .map(|c| {
                    let ty = match *c {
                        c if c.starts_with("is_") || c.starts_with("uses_") => "boolean",
                        "create_date" | "modify_date" | "crdate" => "timestamp",
                        "id" | "uid" | "parent_obj" | "ordinal_position" => "integer",
                        c if c.ends_with("_id")
                            || matches!(
                                c,
                                "column_id" | "max_length" | "precision" | "scale" | "key_ordinal" | "index_column_id" | "state" | "compatibility_level"
                            ) =>
                        {
                            "integer"
                        }
                        _ => "text",
                    };
                    format!("CAST(NULL AS {ty}) AS {}", ident_sql(c))
                })
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    let values = |rows: Vec<String>, cols: &[&str], fallback: String| -> String {
        if rows.is_empty() {
            fallback
        } else {
            format!(
                "(SELECT * FROM (VALUES {}) AS v({}))",
                rows.join(", "),
                cols.iter()
                    .map(|c| ident_sql(c))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
    };
    let columns_of = |table: &str| -> Vec<(String, String, bool, Option<String>, bool)> {
        // (name, type, nullable, default, identity)
        let Some(view) = database.schema_view(table) else {
            return Vec::new();
        };
        let schema = view.schema();
        schema
            .fields
            .iter()
            .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
            .map(|f| {
                let default = schema
                    .defaults
                    .iter()
                    .filter(|d| !d.is_deleted && d.column == f.name)
                    .map(|d| d.expression.clone())
                    .next_back();
                let identity = default
                    .as_deref()
                    .is_some_and(|d| d.to_ascii_lowercase().starts_with("nextval("));
                let pk = schema.primary_key.as_deref() == Some(f.name.as_str());
                // A declared length: `nvarchar(40)`, `nchar(3)` (both kinds
                // of text are the engine's one: shown as SQL Server's
                // Unicode ones).
                let ty = match (f.db_type == crate::core::db_type::DbType::STRING && !f.json_text, f.text_typmod()) {
                    (true, Some(crate::core::rql::type_modifier::TextTypmod::Varchar(n))) if n > 0 => format!("nvarchar({n})"),
                    (true, Some(crate::core::rql::type_modifier::TextTypmod::Bpchar(n))) if n > 0 => format!("nchar({n})"),
                    (_, Some(t)) if legacy_datetime_name(t).is_some() => legacy_datetime_name(t).unwrap_or_default().to_string(),
                    _ => tsql_type_name(&f.db_type, f.without_time_zone, f.json_text),
                };
                // Nullable when the column keeps a NULL flag (`__null_x`):
                // every column but the key read YES, NOT NULL ones too.
                let flag = crate::core::rql::nullable::flag_column_name(&f.name);
                let nullable = !pk && schema.fields.iter().any(|g| !g.is_deleted && g.name == flag);
                (f.name.clone(), ty, nullable, default, identity)
            })
            .collect()
    };
    let indexes_of = |t: &str| -> Vec<Index> { table_indexes(cx.env, t) };
    // The view with the constant columns the statement reads.
    let with = |rows: Vec<String>, cols: &[&str], fallback: String| -> String {
        let (rows, cols, fallback) = catalog::with_constants(rows, cols, fallback, &cx.constants_of(view.as_str()));
        values(rows, &cols, fallback)
    };
    // A column's precision and scale (`sys.columns`), its type written as
    // `columns_of` writes it.
    let precision_of = |t: &str, name: &str, ty: &str| -> (i64, i64) {
        let Some(view) = database.schema_view(t) else { return (0, 0) };
        let schema = view.schema();
        let field = schema.fields.iter().find(|f| !f.is_deleted && f.name == name);
        if ty == "decimal" {
            let p = crate::core::rql::type_modifier::precision_of(name, &schema.type_modifiers).unwrap_or(38);
            let s = field.and_then(|f| f.scale).unwrap_or(crate::core::value_codec::DECIMAL_SCALE);
            return (i64::from(p), i64::from(s));
        }
        // The digits of a second it keeps: seven with its 100 ns digit.
        let tick = tick_column(name);
        let fraction = if schema.fields.iter().any(|f| !f.is_deleted && f.name == tick) {
            7
        } else {
            match field.and_then(|f| f.text_typmod()) {
                Some(crate::core::rql::type_modifier::TextTypmod::Precision(p)) => {
                    i64::from(p & crate::core::rql::type_modifier::PRECISION_DIGITS)
                }
                _ => 6,
            }
        };
        catalog::precision_and_scale(ty, fraction)
    };
    // Its bytes, from its type: a declared length counts two a character.
    let bytes_of = |ty: &str, precision: i64, default: i32| -> i64 {
        if ty.starts_with("decimal") {
            return catalog::decimal_bytes(precision);
        }
        ty.split_once('(')
            .and_then(|(_, r)| r.trim_end_matches(')').parse::<i64>().ok())
            .map_or(i64::from(default), |n| n * 2)
    };
    let sql = match (schema.as_str(), view.as_str()) {
        ("sys", "tables") | ("sys", "objects") | ("sys", "all_objects") | ("sys", "procedures") => {
            let cols = OBJECT_COLUMNS;
            let mut rows: Vec<String> = Vec::new();
            if view != "procedures" {
                rows.extend(tables.iter().map(|t| format!("({}, {}, NULL::integer, 1, 0, 'U', 'USER_TABLE', localtimestamp, localtimestamp, false)", sql_str(&shown_table(t)), object_id(t))));
            }
            if view != "tables" {
                rows.extend(cx.env.routines().iter().map(|(n, d)| format!("({}, {}, NULL::integer, 1, 0, 'P', 'SQL_STORED_PROCEDURE', localtimestamp, localtimestamp, false)", sql_str(&catalog::routine_shown(n, d)), object_id(n))));
            }
            if matches!(view.as_str(), "objects" | "all_objects") {
                rows.extend(views.iter().map(|v| view_object(&shown_table(&v.name), &v.name)));
                for (id, name, t, ..) in check_objects(cx.env) {
                    rows.push(format!(
                        "({}, {id}, NULL::integer, 1, {}, 'C', 'CHECK_CONSTRAINT', localtimestamp, localtimestamp, false)",
                        sql_str(&name),
                        object_id(&t)
                    ));
                }
                for t in &tables {
                    for (name, _, _, default, identity) in columns_of(t) {
                        if default.is_some() && !identity {
                            rows.push(format!(
                                "({}, {}, NULL::integer, 1, {}, 'D', 'DEFAULT_CONSTRAINT', localtimestamp, localtimestamp, false)",
                                sql_str(&default_constraint_name(cx.env, t, &name)),
                                default_object_id(t, &name),
                                object_id(t)
                            ));
                        }
                    }
                }
            }
            if matches!(view.as_str(), "objects" | "all_objects") {
                // Primary keys and UNIQUE constraints, by the ids
                // `sys.key_constraints` gives them.
                for t in &tables {
                    for index in indexes_of(t).iter().filter(|i| i.primary || i.constraint) {
                        if index.columns.iter().all(|c| crate::core::rql::collation::is_companion(c))
                            || (!index.primary && index.name.ends_with("_ci_key"))
                        {
                            continue;
                        }
                        let (kind, desc) = if index.primary { ("PK", "PRIMARY_KEY_CONSTRAINT") } else { ("UQ", "UNIQUE_CONSTRAINT") };
                        rows.push(format!(
                            "({}, {}, NULL::integer, 1, {}, '{kind}', '{desc}', localtimestamp, localtimestamp, false)",
                            sql_str(&index.name),
                            object_id(&format!("{t}.{}", index.name)),
                            object_id(t)
                        ));
                    }
                }
                rows.extend(fk_objects(cx.env).iter().map(|(id, n, t)| format!("({}, {id}, NULL::integer, 1, {}, 'F', 'FOREIGN_KEY_CONSTRAINT', localtimestamp, localtimestamp, false)", sql_str(n), object_id(t))));
            }
            with(rows, &cols, empty(&cols))
        }
        ("sys", "views") | ("sys", "all_views") => {
            let rows = views.iter().map(|v| view_object(&shown_table(&v.name), &v.name)).collect();
            with(rows, &OBJECT_COLUMNS, empty(&OBJECT_COLUMNS))
        }
        ("sys", "sql_modules") | ("sys", "all_sql_modules") => {
            let cols = ["object_id", "definition", "uses_ansi_nulls", "uses_quoted_identifier", "is_schema_bound"];
            let mut rows: Vec<String> = cx.env.routines().iter().map(|(n, d)| format!("({}, {}, true, true, false)", object_id(n), sql_str(d))).collect();
            // A view's or a constraint's text, NULL for a login that may not
            // read it.
            let shown = |d: Option<&str>| d.map(sql_str).unwrap_or_else(|| "CAST(NULL AS text)".into());
            rows.extend(views.iter().map(|v| format!("({}, {}, true, true, false)", object_id(&v.name), shown(v.definition.as_deref()))));
            with(rows, &cols, empty(&cols))
        }
        ("sys", "system_sql_modules") => {
            let cols = ["object_id", "definition", "uses_ansi_nulls", "uses_quoted_identifier", "is_schema_bound"];
            with(Vec::new(), &cols, empty(&cols))
        }
        ("sys", "fn_helpcollations") => {
            const COLLATIONS: &[(&str, &str)] = &[
                ("Latin1_General_BIN2", "Latin1-General, binary code point comparison sort"),
                ("Latin1_General_CI_AS", "Latin1-General, case-insensitive, accent-sensitive"),
                ("Latin1_General_CS_AS", "Latin1-General, case-sensitive, accent-sensitive"),
                ("Latin1_General_CI_AI", "Latin1-General, case-insensitive, accent-insensitive"),
                ("Latin1_General_100_CI_AS_SC_UTF8", "Latin1-General-100, case-insensitive, accent-sensitive, UTF-8"),
                ("Latin1_General_100_CS_AS_SC_UTF8", "Latin1-General-100, case-sensitive, accent-sensitive, UTF-8"),
                ("SQL_Latin1_General_CP1_CI_AS", "Latin1-General, case-insensitive, accent-sensitive, SQL Server Sort Order 52"),
                ("SQL_Latin1_General_CP1_CS_AS", "Latin1-General, case-sensitive, accent-sensitive, SQL Server Sort Order 51"),
            ];
            let rows: Vec<String> = COLLATIONS.iter().map(|(n, d)| format!("({}, {})", sql_str(n), sql_str(d))).collect();
            format!("(SELECT * FROM (VALUES {}) AS v(name, description))", rows.join(", "))
        }
        ("sys", "schemas") => "(SELECT * FROM (VALUES ('dbo', 1, 1), ('sys', 4, 4), ('INFORMATION_SCHEMA', 3, 4)) AS v(name, schema_id, principal_id))".into(),
        ("sys", "databases") => {
            let mut rows = Vec::new();
            // Readers take a snapshot and never wait for writers: what SQL
            // Server calls READ_COMMITTED_SNAPSHOT and snapshot isolation,
            // both on (Gitea reads the first and turns it on when it is off).
            for (name, id) in database_ids(cx.env) {
                rows.push(format!(
                    "({}, {id}, 'Latin1_General_BIN2', 0, 'ONLINE', 160, true, 1, 'ON', 'FULL', 'MULTI_USER', false, false, 0, 'DISABLED')",
                    sql_str(&name)
                ));
            }
            let cols = [
                "name", "database_id", "collation_name", "state", "state_desc", "compatibility_level",
                "is_read_committed_snapshot_on", "snapshot_isolation_state", "snapshot_isolation_state_desc", "recovery_model_desc",
                "user_access_desc", "is_auto_close_on", "is_read_only", "containment", "delayed_durability_desc",
            ];
            with(rows, &cols, empty(&cols))
        }
        ("sys", "columns") | ("sys", "all_columns") => {
            // `default_object_id`: the column's DEFAULT in
            // `sys.default_constraints`, 0 without one. knex reads it to
            // find the constraint to drop before it alters a column.
            // And the flags Liquibase's column snapshot, EF Core and SSMS
            // read (Keycloak on SQL Server stopped on `is_filestream`): none
            // of those features exists here, so each is off; a character
            // column has the database's collation.
            let cols = [
                "object_id", "name", "column_id", "system_type_id", "user_type_id", "max_length", "precision", "scale", "is_nullable",
                "is_identity", "is_computed", "default_object_id", "collation_name", "is_filestream", "is_rowguidcol", "is_sparse",
                "is_column_set", "generated_always_type", "generated_always_type_desc", "is_hidden", "is_masked", "is_xml_document",
                "xml_collection_id", "rule_object_id", "is_ansi_padded", "is_replicated", "is_non_sql_subscribed", "is_merge_published",
                "is_dts_replicated", "encryption_type", "is_dropped_ledger_column",
            ];
            let mut rows = Vec::new();
            for t in &tables {
                let view = database.schema_view(t);
                for (k, (name, ty, nullable, default, identity)) in columns_of(t).into_iter().enumerate() {
                    // Its DEFAULT's row in `sys.default_constraints`.
                    let default_id = if default.is_some() && !identity { default_object_id(t, &name) } else { 0 };
                    let (type_id, max_len) = type_ids(&ty);
                    let (precision, scale) = precision_of(t, &name, &ty);
                    // A declared length, in bytes as SQL Server counts
                    // them (two per character of nvarchar / nchar).
                    let max_len = bytes_of(&ty, precision, max_len);
                    // As INFORMATION_SCHEMA.COLUMNS says: a case-insensitive
                    // column has the server's collation (every one read BIN2).
                    let binary = view.as_ref().is_none_or(|v| crate::core::rql::collation::of(&name, &v.schema().fields).is_binary());
                    let collation = if matches!(type_id, 35 | 99 | 167 | 175 | 231 | 239) {
                        sql_str(&shown_collation(cx.env, t, &name, binary))
                    } else {
                        "CAST(NULL AS text)".to_string()
                    };
                    rows.push(format!(
                        "({}, {}, {}, {type_id}, {type_id}, {max_len}, {precision}, {scale}, {nullable}, {identity}, false, {default_id}, {collation}, false, false, false, \
                         false, 0, 'NOT_APPLICABLE', false, false, false, 0, 0, true, false, false, false, false, CAST(NULL AS integer), false)",
                        object_id(t),
                        sql_str(&shown_column(t, &name)),
                        k + 1
                    ));
                }
            }
            for v in &views {
                for (k, (name, oid, typmod)) in v.columns.iter().enumerate() {
                    let ty = catalog::type_of_oid(*oid, *typmod);
                    let (type_id, max_len) = type_ids(&ty);
                    let (precision, scale) = catalog::precision_and_scale(&ty, 6);
                    let max_len = bytes_of(&ty, precision, max_len);
                    let collation = if matches!(type_id, 231 | 239) { "'SQL_Latin1_General_CP1_CI_AS'" } else { "CAST(NULL AS text)" };
                    rows.push(format!(
                        "({}, {}, {}, {type_id}, {type_id}, {max_len}, {precision}, {scale}, true, false, false, 0, {collation}, false, false, false, \
                         false, 0, 'NOT_APPLICABLE', false, false, false, 0, 0, true, false, false, false, false, CAST(NULL AS integer), false)",
                        object_id(&v.name),
                        sql_str(&shown_column(&v.name, name)),
                        k + 1
                    ));
                }
            }
            with(rows, &cols, empty(&cols))
        }
        // The columns the engine numbers itself. `seed_value` and
        // `increment_value` are its sequence's.
        ("sys", "identity_columns") => {
            let cols = [
                "object_id", "name", "column_id", "system_type_id", "user_type_id", "max_length", "precision", "scale", "is_nullable",
                "is_identity", "is_computed", "seed_value", "increment_value", "last_value", "is_not_for_replication",
            ];
            let mut rows = Vec::new();
            for t in &tables {
                for (k, (name, ty, nullable, default, identity)) in columns_of(t).into_iter().enumerate() {
                    if !identity {
                        continue;
                    }
                    let (type_id, max_len) = type_ids(&ty);
                    let (precision, scale) = precision_of(t, &name, &ty);
                    // `nextval('orders_id_seq')`
                    let sequence = default.as_deref().and_then(|d| d.split('\'').nth(1)).unwrap_or_default().to_lowercase();
                    let (seed, step) = extras
                        .sequences
                        .iter()
                        .find(|(n, ..)| *n == sequence)
                        .map_or(("CAST(NULL AS bigint)".to_string(), "CAST(NULL AS bigint)".to_string()), |(_, a, b)| {
                            (format!("CAST({a} AS bigint)"), format!("CAST({b} AS bigint)"))
                        });
                    rows.push(format!(
                        "({}, {}, {}, {type_id}, {type_id}, {}, {precision}, {scale}, {nullable}, true, false, {seed}, {step}, CAST(NULL AS bigint), false)",
                        object_id(t),
                        sql_str(&shown_column(t, &name)),
                        k + 1,
                        bytes_of(&ty, precision, max_len),
                    ));
                }
            }
            let fallback = empty(&cols)
                .replace("CAST(NULL AS text) AS seed_value", "CAST(NULL AS bigint) AS seed_value")
                .replace("CAST(NULL AS text) AS increment_value", "CAST(NULL AS bigint) AS increment_value")
                .replace("CAST(NULL AS text) AS last_value", "CAST(NULL AS bigint) AS last_value");
            values(rows, &cols, fallback)
        }
        // The procedures' parameters, from their definitions.
        ("sys", "parameters" | "all_parameters") => {
            let cols = [
                "object_id", "name", "parameter_id", "system_type_id", "user_type_id", "max_length", "precision", "scale", "is_output",
                "is_cursor_ref", "has_default_value", "is_xml_document", "default_value", "xml_collection_id", "is_readonly", "is_nullable",
            ];
            let mut rows = Vec::new();
            for (n, d) in cx.env.routines() {
                let Some(Ok(def)) = super::lex::lex(&d).ok().and_then(|t| super::routines::parse_create(&t)) else { continue };
                for (k, p) in def.params.iter().enumerate() {
                    let ty = p.ty.to_ascii_lowercase();
                    let id = catalog::TYPE_NAMES.iter().find(|(_, t)| *t == ty).map_or(231, |(id, _)| *id);
                    // The length and precision are not kept with the
                    // parameter's type: unknown here, not guessed.
                    let (precision, scale) = if matches!(ty.as_str(), "decimal" | "numeric" | "datetime2" | "datetimeoffset" | "time") {
                        ("CAST(NULL AS integer)".to_string(), "CAST(NULL AS integer)".to_string())
                    } else {
                        let (p, s) = catalog::precision_and_scale(&ty, 0);
                        (p.to_string(), s.to_string())
                    };
                    let length = match ty.as_str() {
                        "char" | "nchar" | "varchar" | "nvarchar" | "binary" | "varbinary" | "decimal" | "numeric" => "CAST(NULL AS integer)".to_string(),
                        _ => type_ids(&ty).1.to_string(),
                    };
                    rows.push(format!(
                        "({}, {}, {}, {}, {id}, {length}, {precision}, {scale}, {}, false, false, false, CAST(NULL AS text), 0, false, true)",
                        object_id(&n),
                        sql_str(&format!("@{}", p.name)),
                        k + 1,
                        if id == 256 { 231 } else { id },
                        p.output
                    ));
                }
            }
            let fallback = empty(&cols).replace("CAST(NULL AS text) AS has_default_value", "CAST(NULL AS boolean) AS has_default_value");
            values(rows, &cols, fallback)
        }
        // One partition for each table's rows and for each of its other
        // indexes, with the engine's row estimate (NULL when it has none).
        ("sys", part @ ("partitions" | "dm_db_partition_stats" | "sysindexes" | "system_internals_allocation_units")) => {
            let mut rows = Vec::new();
            for t in &tables {
                let indexes = indexes_of(t);
                let clustered = indexes.first().is_some_and(|i| i.primary);
                let count = extras
                    .rows
                    .iter()
                    .find(|(n, _)| n == t)
                    .map_or_else(|| "CAST(NULL AS bigint)".to_string(), |(_, n)| format!("CAST({n} AS bigint)"));
                let table_row = (if clustered { 1 } else { 0 }, if clustered { indexes[0].name.clone() } else { shown_table(t) });
                let all = std::iter::once(table_row)
                    .chain(indexes.iter().enumerate().skip(usize::from(clustered)).map(|(k, i)| (k + 1, i.name.clone())));
                for (id, name) in all {
                    let partition = object_id(&format!("{t}\u{1}partition\u{1}{id}"));
                    let object = object_id(t);
                    rows.push(match part {
                        "partitions" => format!(
                            "(CAST({partition} AS bigint), {object}, {id}, 1, CAST({partition} AS bigint), {count}, 0, 'NONE', 0, false, 'OFF')"
                        ),
                        "sysindexes" => format!(
                            "({object}, 0, {id}, {count}, {count}, {}, 0, 0, 0, CAST(NULL AS integer), CAST(NULL AS integer), CAST(NULL AS integer))",
                            if id == 0 { "CAST(NULL AS text)".to_string() } else { sql_str(&name) }
                        ),
                        _ => format!(
                            "(CAST({partition} AS bigint), {object}, {id}, 1, {count}, CAST(NULL AS bigint), CAST(NULL AS bigint), CAST(NULL AS bigint))"
                        ),
                    });
                }
            }
            match part {
                "partitions" => filled_or_empty(
                    rows,
                    "partition_id:bigint object_id:integer index_id:integer partition_number:integer hobt_id:bigint rows:bigint data_compression:integer data_compression_desc:text filestream_filegroup_id:integer xml_compression:boolean xml_compression_desc:text",
                ),
                "sysindexes" => filled_or_empty(
                    rows,
                    "id:integer status:integer indid:integer rows:bigint rowcnt:bigint name:text origfillfactor:integer keycnt:integer minlen:integer dpages:integer reserved:integer used:integer",
                ),
                _ => filled_or_empty(
                    rows,
                    "partition_id:bigint object_id:integer index_id:integer partition_number:integer row_count:bigint used_page_count:bigint reserved_page_count:bigint in_row_data_page_count:bigint",
                ),
            }
        }
        // SQL Server 2022's built-in types as it lists them: `sysname` is
        // its own user type (256) over nvarchar's system type, so the usual
        // join `sys.columns c JOIN sys.types t ON t.user_type_id =
        // c.user_type_id` names each column once (with 231 for both, every
        // nvarchar column came back twice).
        ("sys", "types") => {
            // (name, system_type_id, user_type_id, max_length, precision, scale, text)
            let types: &[(&str, i32, i32, i32, i32, i32, bool)] = &[
                ("bit", 104, 104, 1, 1, 0, false), ("tinyint", 48, 48, 1, 3, 0, false), ("smallint", 52, 52, 2, 5, 0, false),
                ("int", 56, 56, 4, 10, 0, false), ("bigint", 127, 127, 8, 19, 0, false), ("decimal", 106, 106, 17, 38, 38, false),
                ("numeric", 108, 108, 17, 38, 38, false), ("money", 60, 60, 8, 19, 4, false), ("float", 62, 62, 8, 53, 0, false),
                ("real", 59, 59, 4, 24, 0, false), ("date", 40, 40, 3, 10, 0, false), ("time", 41, 41, 5, 16, 7, false),
                ("datetime2", 42, 42, 8, 27, 7, false), ("datetimeoffset", 43, 43, 10, 34, 7, false), ("datetime", 61, 61, 8, 23, 3, false),
                ("smalldatetime", 58, 58, 4, 16, 0, false), ("char", 175, 175, 8000, 0, 0, true), ("varchar", 167, 167, 8000, 0, 0, true),
                ("nchar", 239, 239, 8000, 0, 0, true), ("nvarchar", 231, 231, 8000, 0, 0, true), ("text", 35, 35, 16, 0, 0, true),
                ("ntext", 99, 99, 16, 0, 0, true), ("binary", 173, 173, 8000, 0, 0, false), ("varbinary", 165, 165, 8000, 0, 0, false),
                ("image", 34, 34, 16, 0, 0, false), ("uniqueidentifier", 36, 36, 16, 0, 0, false), ("xml", 241, 241, -1, 0, 0, false),
                ("sysname", 231, 256, 256, 0, 0, true),
            ];
            let rows: Vec<String> = types
                .iter()
                .map(|(n, sys, user, len, prec, scale, text)| {
                    format!(
                        "({}, {sys}, {user}, 4, NULL::integer, {len}, {prec}, {scale}, {}, {}, false, false, 0, 0, false, false)",
                        sql_str(n),
                        if *text { "'SQL_Latin1_General_CP1_CI_AS'" } else { "NULL::text" },
                        *n != "sysname"
                    )
                })
                .collect();
            values(
                rows,
                &[
                    "name", "system_type_id", "user_type_id", "schema_id", "principal_id", "max_length", "precision", "scale",
                    "collation_name", "is_nullable", "is_user_defined", "is_assembly_type", "default_object_id",
                    "rule_object_id", "is_table_type", "is_memory_optimized",
                ],
                String::new(),
            )
        }
        // One list for both views, so an index has the same `index_id` in
        // each: the primary key first (clustered), then the unique keys and
        // the indexes. Names as declared (`shown_object`), else without the
        // table prefix this front end gives an index.
        // One statistics object per index, as SQL Server keeps one
        // (`stats_id` is the index's `index_id`): Liquibase's index snapshot
        // joins sys.stats to sys.indexes on the name (Keycloak's
        // indexExists preconditions). Column statistics are not kept.
        ("sys", "stats") => {
            let cols = [
                "object_id", "name", "stats_id", "auto_created", "user_created", "no_recompute", "has_filter",
                "filter_definition", "is_temporary", "is_incremental", "has_persisted_sample", "stats_generation_method",
                "stats_generation_method_desc", "auto_drop",
            ];
            let mut rows = Vec::new();
            for t in &tables {
                for (k, index) in indexes_of(t).iter().enumerate() {
                    rows.push(format!(
                        "({}, {}, {}, false, false, false, {}, {}, false, false, false, 0, 'Stats created by internal statistics generator', false)",
                        object_id(t),
                        sql_str(&index.name),
                        k + 1,
                        index.filter.is_some(),
                        index.filter.as_deref().map_or_else(|| "NULL::text".to_string(), sql_str)
                    ));
                }
            }
            let fallback = format!(
                "(SELECT {} WHERE 1 = 0)",
                cols.iter()
                    .map(|c| {
                        let ty = match *c {
                            "name" | "filter_definition" | "stats_generation_method_desc" => "text",
                            "object_id" | "stats_id" | "stats_generation_method" => "integer",
                            _ => "boolean",
                        };
                        format!("CAST(NULL AS {ty}) AS {}", ident_sql(c))
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            values(rows, &cols, fallback)
        }
        ("sys", view @ ("indexes" | "index_columns")) => {
            if view == "indexes" {
                let cols = ["object_id", "name", "index_id", "type", "type_desc", "is_unique", "is_primary_key", "is_unique_constraint", "has_filter", "filter_definition"];
                let mut rows = Vec::new();
                for t in &tables {
                    for (k, index) in indexes_of(t).iter().enumerate() {
                        rows.push(format!(
                            "({}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
                            object_id(t),
                            sql_str(&index.name),
                            k + 1,
                            if index.primary { 1 } else { 2 },
                            if index.primary { "'CLUSTERED'" } else { "'NONCLUSTERED'" },
                            index.unique,
                            index.primary,
                            index.constraint,
                            index.filter.is_some(),
                            index.filter.as_deref().map_or_else(|| "NULL::text".to_string(), sql_str)
                        ));
                    }
                }
                let fallback = format!(
                    "(SELECT {} WHERE 1 = 0)",
                    cols.iter()
                        .map(|c| {
                            let ty = match *c {
                                "name" | "type_desc" | "filter_definition" => "text",
                                c if c.starts_with("is_") || c == "has_filter" => "boolean",
                                _ => "integer",
                            };
                            format!("CAST(NULL AS {ty}) AS {}", ident_sql(c))
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                );
                with(rows, &cols, fallback)
            } else {
                let cols = ["object_id", "index_id", "index_column_id", "column_id", "key_ordinal", "partition_ordinal", "is_descending_key", "is_included_column"];
                let mut rows = Vec::new();
                for t in &tables {
                    let columns: Vec<String> = columns_of(t).into_iter().map(|c| c.0).collect();
                    for (k, index) in indexes_of(t).iter().enumerate() {
                        for (n, column) in index.columns.iter().enumerate() {
                            // A column the table no longer shows (a key over
                            // a hidden companion) has no `column_id`.
                            let Some(at) = columns.iter().position(|c| c.eq_ignore_ascii_case(column)) else { continue };
                            rows.push(format!("({}, {}, {}, {}, {}, 0, false, false)", object_id(t), k + 1, n + 1, at + 1, n + 1));
                        }
                    }
                }
                let fallback = format!(
                    "(SELECT {} WHERE 1 = 0)",
                    cols.iter()
                        .map(|c| format!("CAST(NULL AS {}) AS {}", if c.starts_with("is_") { "boolean" } else { "integer" }, ident_sql(c)))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
                with(rows, &cols, fallback)
            }
        }
        // Each PRIMARY KEY and UNIQUE constraint, as `sys.indexes` lists it
        // (`unique_index_id` is its `index_id` there): Liquibase and EF Core
        // read a table's primary key from here. A key the engine keeps on a
        // case-insensitive column's hidden companion is no constraint of its
        // own.
        ("sys", "key_constraints") => {
            let cols = ["object_id", "name", "parent_object_id", "type", "type_desc", "unique_index_id", "schema_id", "is_system_named"];
            let mut rows = Vec::new();
            for t in &tables {
                for (k, index) in indexes_of(t).iter().enumerate() {
                    // `<table>_<cols>_ci_key` is the hidden key a primary key
                    // over a case-insensitive column keeps on its companions
                    // (`collation::primary_key_companion_unique`).
                    if !(index.primary || index.constraint)
                        || index.columns.iter().all(|c| crate::core::rql::collation::is_companion(c))
                        || (!index.primary && index.name.ends_with("_ci_key"))
                    {
                        continue;
                    }
                    rows.push(format!(
                        "({}, {}, {}, {}, {}, {}, 1, false)",
                        object_id(&format!("{t}.{}", index.name)),
                        sql_str(&index.name),
                        object_id(t),
                        if index.primary { "'PK'" } else { "'UQ'" },
                        if index.primary { "'PRIMARY_KEY_CONSTRAINT'" } else { "'UNIQUE_CONSTRAINT'" },
                        k + 1
                    ));
                }
            }
            let fallback = format!(
                "(SELECT {} WHERE 1 = 0)",
                cols.iter()
                    .map(|c| {
                        let ty = match *c {
                            "name" | "type" | "type_desc" => "text",
                            "is_system_named" => "boolean",
                            _ => "integer",
                        };
                        format!("CAST(NULL AS {ty}) AS {}", ident_sql(c))
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            with(rows, &cols, fallback)
        }
        // No rows (the engine's defaults, checks and keys are not named
        // objects a script can drop one by one), but each with the columns
        // scripts read: EF Core's DropColumn / AlterColumn joins
        // `default_constraints` to `columns` on `parent_column_id`.
        // The SQL Server 2000 text of objects, which xorm (Gitea) joins to
        // `sys.columns.default_object_id` for a column's default: a row per
        // DEFAULT (its definition) and per routine (its text).
        ("sys", "syscomments") => {
            let cols = ["id", "number", "colid", "status", "ctext", "texttype", "language", "encrypted", "compressed", "text"];
            let mut rows = Vec::new();
            for t in &tables {
                for (name, ty, _, default, identity) in columns_of(t) {
                    let Some(default) = default.filter(|_| !identity) else { continue };
                    let text = tsql_default_definition(&default, ty.starts_with('n'));
                    rows.push(format!(
                        "({}, 0, 1, 0, CAST(NULL AS bytea), 2, 0, false, false, {})",
                        default_object_id(t, &name),
                        sql_str(&text)
                    ));
                }
            }
            for (n, d) in cx.env.routines() {
                rows.push(format!("({}, 0, 1, 0, CAST(NULL AS bytea), 2, 0, false, false, {})", object_id(&n), sql_str(&d)));
            }
            let texts = views
                .iter()
                .filter_map(|v| Some((object_id(&v.name), v.definition.clone()?)))
                .chain(check_objects(cx.env).into_iter().filter_map(|(id, _, _, _, d)| Some((id, d?))));
            for (id, text) in texts {
                rows.push(format!("({id}, 0, 1, 0, CAST(NULL AS bytea), 2, 0, false, false, {})", sql_str(&text)));
            }
            let fallback = "(SELECT CAST(NULL AS integer) AS id, CAST(NULL AS integer) AS number, CAST(NULL AS integer) AS colid, \
                            CAST(NULL AS integer) AS status, CAST(NULL AS bytea) AS ctext, CAST(NULL AS integer) AS texttype, \
                            CAST(NULL AS integer) AS language, false AS encrypted, false AS compressed, CAST(NULL AS text) AS text WHERE 1 = 0)"
                .to_string();
            values(rows, &cols, fallback)
        }
        // A row for each column's DEFAULT, named as declared (or as SQL
        // Server names one), its definition in SQL Server's parentheses.
        ("sys", "default_constraints") => {
            let cols = ["object_id", "name", "parent_object_id", "parent_column_id", "definition", "type", "type_desc", "is_system_named", "schema_id"];
            let mut rows = Vec::new();
            for t in &tables {
                for (k, (name, ty, _, default, identity)) in columns_of(t).into_iter().enumerate() {
                    let Some(default) = default.filter(|_| !identity) else { continue };
                    let declared = cx.env.shown(t, Some(&format!("{DEFAULT_MARK}{}", name_key(&name)))).is_some();
                    rows.push(format!(
                        "({}, {}, {}, {}, {}, 'D', 'DEFAULT_CONSTRAINT', {}, 1)",
                        default_object_id(t, &name),
                        sql_str(&default_constraint_name(cx.env, t, &name)),
                        object_id(t),
                        k + 1,
                        sql_str(&tsql_default_definition(&default, ty.starts_with('n'))),
                        !declared
                    ));
                }
            }
            let fallback = format!(
                "(SELECT {} WHERE 1 = 0)",
                cols.iter()
                    .map(|c| format!("CAST(NULL AS {}) AS {}", if c.ends_with("_id") || c.starts_with("is_") { "integer" } else { "text" }, ident_sql(c)))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            with(rows, &cols, fallback)
        }
        // The foreign keys, as SQL Server lists them (EF Core, mssql-jdbc's
        // getImportedKeys, SSMS): `foreign_keys` one row per key,
        // `foreign_key_columns` one per column pair, and `rdb_fkeys` the
        // rows `sp_fkeys` answers (its fourteen ODBC columns).
        ("sys", view @ ("foreign_keys" | "foreign_key_columns" | "rdb_fkeys")) => {
            use crate::core::rql::foreign_key::ReferentialAction as R;
            // SQL Server's numbering of an action in sys.foreign_keys, and
            // ODBC's in sp_fkeys.
            let sys_action = |a: &R| match a {
                R::NoAction | R::Restrict => (0, "NO_ACTION", 1),
                R::Cascade => (1, "CASCADE", 0),
                R::SetNull => (2, "SET_NULL", 2),
                R::SetDefault => (3, "SET_DEFAULT", 3),
            };
            // A key over a case-insensitive column is kept on its
            // companion (`__ci_x`): the column's, to the catalogue.
            let plain_column = |c: &str| -> String {
                let c = c.trim_matches('"');
                crate::core::rql::collation::companion_of(c).map_or_else(|| c.to_string(), |(base, _)| base.to_string())
            };
            let column_id = |t: &str, c: &str| -> usize {
                let c = plain_column(c);
                columns_of(t).iter().position(|(n, ..)| n.eq_ignore_ascii_case(&c)).map_or(0, |k| k + 1)
            };
            let d = sql_str(&db);
            let mut rows = Vec::new();
            for t in &tables {
                let Some(sv) = database.schema_view(t) else { continue };
                for fk in sv.schema().foreign_keys.iter().filter(|k| !k.is_deleted) {
                    let name = cx.env.shown_object(&name_key(&fk.name)).unwrap_or_else(|| plain_name(&fk.name));
                    let fk_id = object_id(&format!("{t}.{}", fk.name));
                    let parent = fk.parent_table.to_lowercase();
                    let parent_indexes = indexes_of(&parent);
                    let key_at = parent_indexes.iter().position(|i| {
                        (i.primary || i.unique)
                            && i.columns.iter().map(|c| c.to_ascii_lowercase()).eq(fk.parent_columns.iter().map(|c| plain_column(c).to_ascii_lowercase()))
                    });
                    let pk_name = key_at.map(|k| parent_indexes[k].name.clone());
                    let (del, del_desc, del_odbc) = sys_action(&fk.on_delete);
                    let (upd, upd_desc, upd_odbc) = sys_action(&fk.on_update);
                    match view {
                        "foreign_keys" => rows.push(format!(
                            "({fk_id}, {}, {}, {}, {}, {del}, '{del_desc}', {upd}, '{upd_desc}', 'F', 'FOREIGN_KEY_CONSTRAINT', false, false, 1, false)",
                            sql_str(&name),
                            object_id(t),
                            object_id(&parent),
                            key_at.map_or(0, |k| k + 1),
                        )),
                        "foreign_key_columns" => {
                            for (k, (c, pc)) in fk.columns.iter().zip(&fk.parent_columns).enumerate() {
                                rows.push(format!(
                                    "({fk_id}, {}, {}, {}, {}, {})",
                                    k + 1,
                                    object_id(t),
                                    column_id(t, c),
                                    object_id(&parent),
                                    column_id(&parent, pc)
                                ));
                            }
                        }
                        _ => {
                            for (k, (c, pc)) in fk.columns.iter().zip(&fk.parent_columns).enumerate() {
                                rows.push(format!(
                                    "({d}, 'dbo', {}, {}, {d}, 'dbo', {}, {}, {}, {upd_odbc}, {del_odbc}, {}, {}, 7)",
                                    sql_str(&shown_table(&parent)),
                                    sql_str(&shown_column(&parent, &plain_column(pc))),
                                    sql_str(&shown_table(t)),
                                    sql_str(&shown_column(t, &plain_column(c))),
                                    k + 1,
                                    sql_str(&name),
                                    pk_name.as_deref().map(sql_str).unwrap_or_else(|| "CAST(NULL AS text)".into()),
                                ));
                            }
                        }
                    }
                }
            }
            let cols: &[&str] = match view {
                "foreign_keys" => &[
                    "object_id", "name", "parent_object_id", "referenced_object_id", "key_index_id", "delete_referential_action",
                    "delete_referential_action_desc", "update_referential_action", "update_referential_action_desc", "type", "type_desc",
                    "is_disabled", "is_not_trusted", "schema_id", "is_system_named",
                ],
                "foreign_key_columns" => &[
                    "constraint_object_id", "constraint_column_id", "parent_object_id", "parent_column_id", "referenced_object_id",
                    "referenced_column_id",
                ],
                _ => &[
                    "PKTABLE_QUALIFIER", "PKTABLE_OWNER", "PKTABLE_NAME", "PKCOLUMN_NAME", "FKTABLE_QUALIFIER", "FKTABLE_OWNER",
                    "FKTABLE_NAME", "FKCOLUMN_NAME", "KEY_SEQ", "UPDATE_RULE", "DELETE_RULE", "FK_NAME", "PK_NAME", "DEFERRABILITY",
                ],
            };
            let numeric = |c: &str| {
                let c = c.to_ascii_lowercase();
                c.ends_with("_id") || c.ends_with("_action") || c.starts_with("is_") || matches!(c.as_str(), "key_seq" | "update_rule" | "delete_rule" | "deferrability")
            };
            let fallback = format!(
                "(SELECT {} WHERE 1 = 0)",
                cols.iter()
                    .map(|c| format!("CAST(NULL AS {}) AS {}", if numeric(c) { "integer" } else { "text" }, ident_sql(c)))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            with(rows, cols, fallback)
        }
        ("sys", "check_constraints") => {
            let cols = [
                "object_id", "name", "parent_object_id", "parent_column_id", "definition", "type", "type_desc", "is_disabled", "schema_id",
                "is_not_trusted", "is_not_for_replication", "uses_database_collation", "is_system_named",
            ];
            let rows = check_objects(cx.env)
                .into_iter()
                .filter_map(|(id, name, t, engine, definition)| {
                    let view = database.schema_view(&t)?;
                    let schema = view.schema();
                    let check = schema.checks.iter().find(|c| !c.is_deleted && c.name == engine)?;
                    Some(format!(
                        "({id}, {}, {}, {}, {}, 'C', 'CHECK_CONSTRAINT', false, 1, false, false, true, {})",
                        sql_str(&name),
                        object_id(&t),
                        check_column(schema, &check.shown()),
                        definition.as_deref().map(sql_str).unwrap_or_else(|| "CAST(NULL AS text)".into()),
                        cx.env.shown_object(&name_key(&engine)).is_none()
                    ))
                })
                .collect();
            with(rows, &cols, empty(&cols))
        }
        // The comments on tables, views and columns, as the property tools
        // keep them under.
        ("sys", "extended_properties") => {
            let mut rows = Vec::new();
            for (table, column, body) in &extras.comments {
                let minor = match column {
                    None => 0,
                    Some(c) => {
                        let at = match extras.views.iter().find(|v| v.name == *table) {
                            Some(v) => v.columns.iter().position(|(n, ..)| n.eq_ignore_ascii_case(c)),
                            None => columns_of(table).iter().position(|(n, ..)| n.eq_ignore_ascii_case(c)),
                        };
                        let Some(at) = at else { continue };
                        at + 1
                    }
                };
                rows.push(format!("(1, 'OBJECT_OR_COLUMN', {}, {minor}, 'MS_Description', {})", object_id(table), sql_str(body)));
            }
            filled_or_empty(rows, "class:integer class_desc:text major_id:integer minor_id:integer name:text value:text")
        }
        // `sp_columns`' rows, `sp_pkeys`' and `sp_helpindex`' (as
        // `rdb_fkeys` are `sp_fkeys`').
        ("sys", "rdb_columns") => {
            let d = sql_str(&db);
            let null = || "CAST(NULL AS integer)".to_string();
            let mut rows = Vec::new();
            let mut push = |relation: &str, k: usize, name: &str, ty: &str, (precision, scale): (i64, i64), nullable: bool, default: Option<String>, identity: bool| {
                let base = ty.split('(').next().unwrap_or(ty);
                let length = ty.split_once('(').and_then(|(_, r)| r.trim_end_matches(')').parse::<i64>().ok());
                // ODBC 3's type, the size, its bytes, whether a number, and
                // the SQL Server 6.5 type sp_columns still tells.
                let (code, size, bytes, radix, old) = match base {
                    "bit" => (-7, 1, 1, false, 50),
                    "tinyint" => (-6, 3, 1, true, if nullable { 38 } else { 48 }),
                    "smallint" => (5, 5, 2, true, if nullable { 38 } else { 52 }),
                    "int" => (4, 10, 4, true, if nullable { 38 } else { 56 }),
                    "bigint" => (-5, 19, 8, true, 63),
                    "real" => (7, 24, 4, true, if nullable { 109 } else { 59 }),
                    "float" => (6, 53, 8, true, if nullable { 109 } else { 62 }),
                    "decimal" => (3, precision, precision + 2, true, 106),
                    "date" => (91, 10, 6, false, 0),
                    "time" => (-154, precision, 12, false, 0),
                    "datetime" | "smalldatetime" | "datetime2" => (93, precision, 16, false, if nullable { 111 } else { 61 }),
                    "datetimeoffset" => (-155, precision, 20, false, 0),
                    "uniqueidentifier" => (-11, 36, 16, false, 37),
                    "varbinary" => (-3, 0, 0, false, 37),
                    "nchar" => (-8, length.unwrap_or(0), length.unwrap_or(0) * 2, false, 39),
                    _ => (-9, length.unwrap_or(0), length.unwrap_or(0) * 2, false, 39),
                };
                let scaled = matches!(base, "tinyint" | "smallint" | "int" | "bigint" | "decimal" | "time" | "datetime" | "smalldatetime" | "datetime2" | "datetimeoffset");
                let text = matches!(base, "nchar" | "nvarchar" | "varbinary");
                rows.push(format!(
                    "({d}, 'dbo', {}, {}, {code}, {}, {size}, {bytes}, {}, {}, {}, CAST(NULL AS text), {}, {}, {}, {}, {}, '{}', 0, 0, 0, {}, \
                     CAST(NULL AS text), CAST(NULL AS text), CAST(NULL AS text), CAST(NULL AS text), CAST(NULL AS text), CAST(NULL AS text), {old})",
                    sql_str(&shown_table(relation)),
                    sql_str(&shown_column(relation, name)),
                    sql_str(&if identity { format!("{base} identity") } else { base.to_string() }),
                    if scaled { scale.to_string() } else { null() },
                    if radix { "10".to_string() } else { null() },
                    i32::from(nullable),
                    default
                        .filter(|_| !identity)
                        .map_or_else(|| "CAST(NULL AS text)".to_string(), |x| sql_str(&tsql_default_definition(&x, ty.starts_with('n')))),
                    if matches!(code, 91 | 93) { "9".to_string() } else { code.to_string() },
                    match code {
                        91 => "1".to_string(),
                        93 => "3".to_string(),
                        _ => null(),
                    },
                    if text { bytes.to_string() } else { null() },
                    k + 1,
                    if nullable { "YES" } else { "NO" },
                    i32::from(identity),
                ));
            };
            for t in &tables {
                for (k, (name, ty, nullable, default, identity)) in columns_of(t).into_iter().enumerate() {
                    push(t, k, &name, &ty, precision_of(t, &name, &ty), nullable, default, identity);
                }
            }
            for v in &views {
                for (k, (name, oid, typmod)) in v.columns.iter().enumerate() {
                    let ty = catalog::type_of_oid(*oid, *typmod);
                    push(&v.name, k, name, &ty, catalog::precision_and_scale(&ty, 6), true, None, false);
                }
            }
            filled_or_empty(
                rows,
                "table_qualifier:text table_owner:text table_name:text column_name:text data_type:integer type_name:text precision:integer length:integer \
                 scale:integer radix:integer nullable:integer remarks:text column_def:text sql_data_type:integer sql_datetime_sub:integer \
                 char_octet_length:integer ordinal_position:integer is_nullable:text ss_is_sparse:integer ss_is_column_set:integer \
                 ss_is_computed:integer ss_is_identity:integer ss_udt_catalog_name:text ss_udt_schema_name:text ss_udt_assembly_type_name:text \
                 ss_xml_schemacollection_catalog_name:text ss_xml_schemacollection_schema_name:text ss_xml_schemacollection_name:text ss_data_type:integer",
            )
        }
        ("sys", list @ ("rdb_pkeys" | "rdb_helpindex")) => {
            let d = sql_str(&db);
            let mut rows = Vec::new();
            for t in &tables {
                let table = sql_str(&shown_table(t));
                for index in indexes_of(t) {
                    if list == "rdb_pkeys" {
                        if index.primary {
                            for (k, c) in index.columns.iter().enumerate() {
                                rows.push(format!("({d}, 'dbo', {table}, {}, {}, {})", sql_str(&shown_column(t, c)), k + 1, sql_str(&index.name)));
                            }
                        }
                        continue;
                    }
                    let mut what = vec![if index.primary { "clustered" } else { "nonclustered" }];
                    if index.unique {
                        what.push("unique");
                    }
                    if index.primary {
                        what.push("primary key");
                    } else if index.constraint {
                        what.push("unique key");
                    }
                    let keys: Vec<String> = index.columns.iter().map(|c| shown_column(t, c)).collect();
                    rows.push(format!(
                        "({table}, {}, {}, {})",
                        sql_str(&index.name),
                        sql_str(&format!("{} located on PRIMARY", what.join(", "))),
                        sql_str(&keys.join(", "))
                    ));
                }
            }
            if list == "rdb_pkeys" {
                filled_or_empty(rows, "table_qualifier:text table_owner:text table_name:text column_name:text key_seq:integer pk_name:text")
            } else {
                filled_or_empty(rows, "table_name:text index_name:text index_description:text index_keys:text")
            }
        }
        // No computed columns are kept as such: Directus's schema reader
        // LEFT JOINs computed_columns and was refused (208) without it.
        ("sys", "computed_columns") => {
            let cols: &[&str] = &[
                "object_id", "name", "column_id", "system_type_id", "user_type_id", "max_length", "precision", "scale",
                "is_nullable", "is_computed", "definition", "is_persisted", "uses_database_collation",
            ];
            let numeric = |c: &str| {
                c.ends_with("_id")
                    || c.starts_with("is_")
                    || matches!(
                        c,
                        "class" | "key_ordinal" | "partition_ordinal" | "delete_referential_action" | "update_referential_action"
                            | "max_length" | "precision" | "scale"
                    )
            };
            format!(
                "(SELECT {} WHERE 1 = 0)",
                cols.iter()
                    .map(|c| format!("CAST(NULL AS {}) AS {}", if numeric(c) { "integer" } else { "text" }, ident_sql(c)))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
        ("information_schema", "tables") => {
            let cols = ["table_catalog", "table_schema", "table_name", "table_type"];
            let mut rows: Vec<String> = tables.iter().map(|t| format!("({}, 'dbo', {}, 'BASE TABLE')", sql_str(&db), sql_str(&shown_table(t)))).collect();
            rows.extend(views.iter().map(|v| format!("({}, 'dbo', {}, 'VIEW')", sql_str(&db), sql_str(&shown_table(&v.name)))));
            values(rows, &cols, empty(&cols))
        }
        ("information_schema", "columns") => {
            // SQL Server's columns, in its order: tools read the numeric,
            // datetime and collation ones (`DATA_TYPE + '(' +
            // CAST(DATETIME_PRECISION …)`), and a name it lacked failed.
            let cols = [
                "table_catalog", "table_schema", "table_name", "column_name", "ordinal_position", "column_default",
                "is_nullable", "data_type", "character_maximum_length", "character_octet_length", "numeric_precision",
                "numeric_precision_radix", "numeric_scale", "datetime_precision", "character_set_catalog",
                "character_set_schema", "character_set_name", "collation_catalog", "collation_schema", "collation_name",
                "domain_catalog", "domain_schema", "domain_name",
            ];
            let int = |v: Option<i64>| v.map(|v| v.to_string()).unwrap_or_else(|| "CAST(NULL AS integer)".into());
            let text = |v: Option<&str>| v.map(sql_str).unwrap_or_else(|| "CAST(NULL AS text)".into());
            let mut rows = Vec::new();
            for t in &tables {
                let view = database.schema_view(t);
                let schema = view.as_ref().map(|v| v.schema());
                for (k, (name, ty, nullable, default, identity)) in columns_of(t).into_iter().enumerate() {
                    let base = ty.split('(').next().unwrap_or(&ty).to_string();
                    let len = ty.split_once('(').and_then(|(_, r)| r.trim_end_matches(')').parse::<i64>().ok());
                    let field = schema.and_then(|s| s.fields.iter().find(|f| !f.is_deleted && f.name == name));
                    let is_text = base.starts_with("nvarchar") || base.starts_with("varchar") || base.starts_with("nchar");
                    let max_len = len.or_else(|| (ty.ends_with("(max)")).then_some(-1));
                    let octets = match max_len {
                        Some(-1) => Some(-1),
                        Some(n) if is_text => Some(n * 2),
                        other => other,
                    };
                    let (precision, radix, scale) = match base.as_str() {
                        "tinyint" => (Some(3), Some(10), Some(0)),
                        "smallint" => (Some(5), Some(10), Some(0)),
                        "int" => (Some(10), Some(10), Some(0)),
                        "bigint" => (Some(19), Some(10), Some(0)),
                        "real" => (Some(24), Some(2), None),
                        "float" => (Some(53), Some(2), None),
                        "decimal" => {
                            let mods = schema.map(|s| &s.type_modifiers[..]).unwrap_or(&[]);
                            let p = crate::core::rql::type_modifier::precision_of(&name, mods).unwrap_or(38);
                            let sc = field.and_then(|f| f.scale).unwrap_or(crate::core::value_codec::DECIMAL_SCALE);
                            (Some(i64::from(p)), Some(10), Some(i64::from(sc)))
                        }
                        _ => (None, None, None),
                    };
                    // The fractional digits the column keeps: a declared
                    // precision, else the engine's microseconds.
                    let datetime = matches!(base.as_str(), "datetime2" | "datetimeoffset" | "time" | "date" | "datetime" | "smalldatetime").then(|| {
                        // `datetime` shows three digits, `smalldatetime` none,
                        // as SQL Server reports them.
                        match base.as_str() {
                            "date" | "smalldatetime" => return 0,
                            "datetime" => return 3,
                            _ => {}
                        }
                        match field.and_then(|f| f.text_typmod()) {
                            Some(crate::core::rql::type_modifier::TextTypmod::Precision(p)) => {
                                i64::from(p & crate::core::rql::type_modifier::PRECISION_DIGITS)
                            }
                            _ => 6,
                        }
                    });
                    let collation = is_text.then(|| {
                        let binary = schema.is_some_and(|s| crate::core::rql::collation::of(&name, &s.fields).is_binary());
                        shown_collation(cx.env, t, &name, binary)
                    });
                    rows.push(format!(
                        "({}, 'dbo', {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
                        sql_str(&db),
                        sql_str(&shown_table(t)),
                        sql_str(&shown_column(t, &name)),
                        k + 1,
                        // As sys.default_constraints shows it; an identity
                        // has none.
                        default
                            .filter(|_| !identity)
                            .map(|d| sql_str(&tsql_default_definition(&d, ty.starts_with('n'))))
                            .unwrap_or_else(|| "CAST(NULL AS text)".into()),
                        sql_str(if nullable { "YES" } else { "NO" }),
                        sql_str(&base),
                        int(max_len),
                        int(octets),
                        int(precision),
                        int(radix),
                        int(scale),
                        int(datetime),
                        text(None),
                        text(None),
                        text(is_text.then_some("UNICODE")),
                        text(None),
                        text(None),
                        text(collation.as_deref()),
                        text(None),
                        text(None),
                        text(None),
                    ));
                }
            }
            for v in &views {
                for (k, (name, oid, typmod)) in v.columns.iter().enumerate() {
                    let ty = catalog::type_of_oid(*oid, *typmod);
                    let base = ty.split('(').next().unwrap_or(&ty);
                    let (p, s) = catalog::precision_and_scale(&ty, 6);
                    let characters = matches!(base, "nvarchar" | "nchar");
                    let len = if characters || base == "varbinary" {
                        Some(ty.split_once('(').and_then(|(_, r)| r.trim_end_matches(')').parse::<i64>().ok()).unwrap_or(-1))
                    } else {
                        None
                    };
                    let number = matches!(base, "tinyint" | "smallint" | "int" | "bigint" | "decimal" | "real" | "float");
                    let approximate = matches!(base, "real" | "float");
                    let time = matches!(base, "date" | "time" | "datetime2" | "datetimeoffset");
                    rows.push(format!(
                        "({}, 'dbo', {}, {}, {}, {}, 'YES', {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
                        sql_str(&db),
                        sql_str(&shown_table(&v.name)),
                        sql_str(&shown_column(&v.name, name)),
                        k + 1,
                        text(None),
                        sql_str(base),
                        int(len),
                        int(len.map(|n| if n > 0 { n * 2 } else { n })),
                        int(number.then_some(p)),
                        int(number.then_some(if approximate { 2 } else { 10 })),
                        int((number && !approximate).then_some(s)),
                        int(time.then_some(s)),
                        text(None),
                        text(None),
                        text(characters.then_some("UNICODE")),
                        text(None),
                        text(None),
                        text(characters.then_some("SQL_Latin1_General_CP1_CI_AS")),
                        text(None),
                        text(None),
                        text(None),
                    ));
                }
            }
            values(rows, &cols, empty(&cols))
        }
        ("information_schema", "schemata") => format!("(SELECT * FROM (VALUES ({}, 'dbo', 'dbo')) AS v(catalog_name, schema_name, schema_owner))", sql_str(&db)),
        ("information_schema", "routines") => {
            let cols = ["specific_catalog", "specific_schema", "specific_name", "routine_catalog", "routine_schema", "routine_name", "routine_type", "routine_definition", "created", "last_altered"];
            let rows = cx.env.routines().iter().map(|(n, d)| format!("({db}, 'dbo', {n}, {db}, 'dbo', {n}, 'PROCEDURE', {d}, localtimestamp, localtimestamp)", db = sql_str(&db), n = sql_str(&catalog::routine_shown(n, d)), d = sql_str(d))).collect();
            values(rows, &cols, empty(&cols))
        }
        ("information_schema", "views") => {
            // (SQL Server says NO of every view here, one that can be written too.)
            let cols = ["table_catalog", "table_schema", "table_name", "view_definition", "check_option", "is_updatable"];
            let rows = views
                .iter()
                .map(|v| {
                    format!(
                        "({}, 'dbo', {}, {}, 'NONE', 'NO')",
                        sql_str(&db),
                        sql_str(&shown_table(&v.name)),
                        v.definition.as_deref().map(sql_str).unwrap_or_else(|| "CAST(NULL AS text)".into())
                    )
                })
                .collect();
            values(rows, &cols, empty(&cols).replace("CAST(NULL AS boolean) AS is_updatable", "CAST(NULL AS text) AS is_updatable"))
        }
        ("information_schema", "check_constraints") => {
            let cols = ["constraint_catalog", "constraint_schema", "constraint_name", "check_clause"];
            let rows = check_objects(cx.env)
                .into_iter()
                .map(|(_, name, _, _, definition)| {
                    format!(
                        "({}, 'dbo', {}, {})",
                        sql_str(&db),
                        sql_str(&name),
                        definition.as_deref().map(sql_str).unwrap_or_else(|| "CAST(NULL AS text)".into())
                    )
                })
                .collect();
            values(rows, &cols, empty(&cols))
        }
        // The primary key, the UNIQUE constraints (not unique indexes, as in
        // SQL Server) and the foreign keys. Umbraco reads
        // `CONSTRAINT_COLUMN_USAGE` before its first table is made, and
        // validates its schema by these afterwards.
        ("information_schema", view @ ("table_constraints" | "key_column_usage" | "constraint_column_usage" | "referential_constraints")) => {
            struct Constraint {
                table: String,
                name: String,
                kind: &'static str,
                columns: Vec<String>,
                // A foreign key's: the key it references, and its rules.
                references: Option<(String, &'static str, &'static str)>,
            }
            let rule = |a: &crate::core::rql::foreign_key::ReferentialAction| {
                use crate::core::rql::foreign_key::ReferentialAction as R;
                match a {
                    R::NoAction | R::Restrict => "NO ACTION",
                    R::Cascade => "CASCADE",
                    R::SetNull => "SET NULL",
                    R::SetDefault => "SET DEFAULT",
                }
            };
            let mut constraints: Vec<Constraint> = Vec::new();
            for t in &tables {
                for index in indexes_of(t).into_iter().filter(|i| i.primary || i.constraint) {
                    constraints.push(Constraint {
                        table: t.clone(),
                        name: index.name,
                        kind: if index.primary { "PRIMARY KEY" } else { "UNIQUE" },
                        columns: index.columns,
                        references: None,
                    });
                }
                let Some(sv) = database.schema_view(t) else { continue };
                for fk in sv.schema().foreign_keys.iter().filter(|k| !k.is_deleted) {
                    let parent_key = indexes_of(&fk.parent_table)
                        .into_iter()
                        .find(|i| (i.primary || i.unique) && i.columns.iter().map(|c| c.to_ascii_lowercase()).eq(fk.parent_columns.iter().map(|c| c.to_ascii_lowercase())))
                        .map(|i| i.name)
                        .unwrap_or_default();
                    constraints.push(Constraint {
                        table: t.clone(),
                        name: cx.env.shown_object(&name_key(&fk.name)).unwrap_or_else(|| plain_name(&fk.name)),
                        kind: "FOREIGN KEY",
                        columns: fk.columns.clone(),
                        references: Some((parent_key, rule(&fk.on_update), rule(&fk.on_delete))),
                    });
                }
            }
            if view == "table_constraints" {
                for (_, name, t, ..) in check_objects(cx.env) {
                    if tables.contains(&t) {
                        constraints.push(Constraint { table: t, name, kind: "CHECK", columns: Vec::new(), references: None });
                    }
                }
            }
            let d = sql_str(&db);
            let (cols, rows): (&[&str], Vec<String>) = match view {
                "table_constraints" => (
                    &["constraint_catalog", "constraint_schema", "constraint_name", "table_catalog", "table_schema", "table_name", "constraint_type", "is_deferrable", "initially_deferred"],
                    constraints
                        .iter()
                        .map(|c| format!("({d}, 'dbo', {}, {d}, 'dbo', {}, '{}', 'NO', 'NO')", sql_str(&c.name), sql_str(&shown_table(&c.table)), c.kind))
                        .collect(),
                ),
                "key_column_usage" => (
                    &["constraint_catalog", "constraint_schema", "constraint_name", "table_catalog", "table_schema", "table_name", "column_name", "ordinal_position"],
                    constraints
                        .iter()
                        .flat_map(|c| {
                            c.columns.iter().enumerate().map(move |(k, col)| {
                                (c, k, col)
                            })
                        })
                        .map(|(c, k, col)| format!("({d}, 'dbo', {}, {d}, 'dbo', {}, {}, {})", sql_str(&c.name), sql_str(&shown_table(&c.table)), sql_str(&shown_column(&c.table, col)), k + 1))
                        .collect(),
                ),
                "constraint_column_usage" => (
                    &["table_catalog", "table_schema", "table_name", "column_name", "constraint_catalog", "constraint_schema", "constraint_name"],
                    constraints
                        .iter()
                        .flat_map(|c| c.columns.iter().map(move |col| (c, col)))
                        .map(|(c, col)| format!("({d}, 'dbo', {}, {}, {d}, 'dbo', {})", sql_str(&shown_table(&c.table)), sql_str(&shown_column(&c.table, col)), sql_str(&c.name)))
                        .collect(),
                ),
                _ => (
                    &["constraint_catalog", "constraint_schema", "constraint_name", "unique_constraint_catalog", "unique_constraint_schema", "unique_constraint_name", "match_option", "update_rule", "delete_rule"],
                    constraints
                        .iter()
                        .filter_map(|c| c.references.as_ref().map(|r| (c, r)))
                        .map(|(c, (key, update, delete))| format!("({d}, 'dbo', {}, {d}, 'dbo', {}, 'SIMPLE', '{update}', '{delete}')", sql_str(&c.name), sql_str(key)))
                        .collect(),
                ),
            };
            values(rows, cols, empty(cols))
        }
        // The SQL Server 2000 catalogue, which Gitea still reads
        // (`select name from sysobjects where xtype = 'U'`): the tables and
        // the procedures, as `sys.objects` has them.
        ("sys", "sysobjects") => {
            let cols = ["name", "id", "xtype", "type", "uid", "parent_obj", "crdate"];
            let mut rows: Vec<String> = tables
                .iter()
                .map(|t| format!("({}, {}, 'U', 'U', 1, 0, localtimestamp)", sql_str(&shown_table(t)), object_id(t)))
                .collect();
            rows.extend(cx.env.routines().iter().map(|(n, d)| format!("({}, {}, 'P', 'P', 1, 0, localtimestamp)", sql_str(&catalog::routine_shown(n, d)), object_id(n))));
            rows.extend(views.iter().map(|v| format!("({}, {}, 'V', 'V', 1, 0, localtimestamp)", sql_str(&shown_table(&v.name)), object_id(&v.name))));
            values(rows, &cols, empty(&cols))
        }
        ("sys", other) => {
            let databases = database_ids(cx.env);
            let name = cx.env.database_name();
            let current = (name, database_id(name, cx.env.default_database().as_deref()));
            match catalog::server_view(other, &extras, &databases, current)? {
                Some(sql) => sql,
                // What the engine has nothing of: no rows.
                None => catalog::empty_view(other)
                    .ok_or_else(|| TsqlError::new(208, format!("Invalid object name '{schema}.{view}'.")))?,
            }
        }
        _ => return Err(TsqlError::new(208, format!("Invalid object name '{schema}.{view}'."))),
    };
    Ok(Some(sql))
}

/// The columns `sys.objects` and the views of one kind of object share.
const OBJECT_COLUMNS: [&str; 10] =
    ["name", "object_id", "principal_id", "schema_id", "parent_object_id", "type", "type_desc", "create_date", "modify_date", "is_ms_shipped"];

/// A view's row of [`OBJECT_COLUMNS`].
fn view_object(shown: &str, name: &str) -> String {
    format!("({}, {}, NULL::integer, 1, 0, 'V', 'VIEW', localtimestamp, localtimestamp, false)", sql_str(shown), object_id(name))
}

/// `VALUES` rows under `columns` (`name:type …`); with no rows, the columns
/// alone.
fn filled_or_empty(rows: Vec<String>, columns: &str) -> String {
    let columns: Vec<(&str, &str)> = columns.split_whitespace().map(|c| c.split_once(':').unwrap_or((c, "text"))).collect();
    if rows.is_empty() {
        let list: Vec<String> = columns.iter().map(|(n, ty)| format!("CAST(NULL AS {ty}) AS {}", ident_sql(n))).collect();
        return format!("(SELECT {} WHERE 1 = 0)", list.join(", "));
    }
    let names: Vec<String> = columns.iter().map(|(n, _)| ident_sql(n)).collect();
    format!("(SELECT * FROM (VALUES {}) AS v({}))", rows.join(", "), names.join(", "))
}

/// `datetime` or `smalldatetime`, for a column declared so over this
/// protocol (`type_modifier::SQLSERVER_DATETIME`); `None` for any other.
fn legacy_datetime_name(t: crate::core::rql::type_modifier::TextTypmod) -> Option<&'static str> {
    use crate::core::rql::type_modifier::{TextTypmod, SQLSERVER_DATETIME, SQLSERVER_SMALLDATETIME};
    match t {
        TextTypmod::Precision(p) if p & SQLSERVER_DATETIME != 0 => Some("datetime"),
        TextTypmod::Precision(p) if p & SQLSERVER_SMALLDATETIME != 0 => Some("smalldatetime"),
        _ => None,
    }
}

/// The SQL Server name of an engine column type.
fn tsql_type_name(t: &crate::core::db_type::DbType, without_tz: bool, json: bool) -> String {
    use crate::core::db_type::DbType as D;
    match t {
        D::BOOL => "bit".into(),
        D::I8 | D::U8 => "tinyint".into(),
        D::I16 => "smallint".into(),
        D::I32 | D::U16 => "int".into(),
        D::I64 | D::U32 => "bigint".into(),
        D::F32 => "real".into(),
        D::F64 => "float".into(),
        D::DECIMAL | D::I128 | D::U64 | D::U128 => "decimal".into(),
        D::DATETIME if without_tz => "datetime2".into(),
        D::DATETIME => "datetimeoffset".into(),
        D::TIMESTAMP => "datetime2".into(),
        D::UUID => "uniqueidentifier".into(),
        D::DATE => "date".into(),
        D::TIME => "time".into(),
        D::BYTEA => "varbinary(max)".into(),
        D::STRING if json => "nvarchar(max)".into(),
        _ => "nvarchar(max)".into(),
    }
}

pub(crate) fn type_ids(ty: &str) -> (i32, i32) {
    match ty.split('(').next().unwrap_or(ty) {
        "bit" => (104, 1),
        "tinyint" => (48, 1),
        "smallint" => (52, 2),
        "int" => (56, 4),
        "bigint" => (127, 8),
        "real" => (59, 4),
        "float" => (62, 8),
        "decimal" => (106, 17),
        "datetime2" => (42, 8),
        "datetime" => (61, 8),
        "smalldatetime" => (58, 4),
        "datetimeoffset" => (43, 10),
        "date" => (40, 3),
        "time" => (41, 5),
        "uniqueidentifier" => (36, 16),
        "varbinary" => (165, -1),
        "nchar" => (239, -1),
        _ => (231, -1),
    }
}

// ---------------------------------------------------------------------------
// Statements
// ---------------------------------------------------------------------------

fn table_name_at(tokens: &[Token], i: usize) -> Option<(String, usize)> {
    let mut j = i;
    let mut name = tokens.get(j)?.ident()?.to_string();
    while tokens.get(j + 1).is_some_and(|t| t.is_op(".")) {
        match tokens.get(j + 2).and_then(|t| t.ident()) {
            Some(next) => {
                name = next.to_string();
                j += 2;
            }
            None => {
                // `db..t`
                j += 1;
            }
        }
    }
    Some((name.to_lowercase(), j + 1))
}

/// Refuses a write that names a table of another database (`db.dbo.t`,
/// `db..t`) or server, as what it writes or what it reads: names are cut to
/// their last part ([`table_name_at`]), and this database's table of that
/// name was written. `DROP` and `ALTER` of a table or a view, and `CREATE
/// TABLE`, too.
pub(crate) fn refuse_other_database(tokens: &[Token], env: &dyn Env) -> Result<(), TsqlError> {
    let dot = |k: usize| tokens.get(k).is_some_and(|t| t.is_op("."));
    // No name of three parts.
    if !(1..tokens.len()).any(|k| dot(k) && (dot(k + 1) || dot(k + 2))) {
        return Ok(());
    }
    let at = with_write::spans(tokens).map_or(0, |s| s.main);
    let head = tokens.get(at).and_then(|t| t.upper()).unwrap_or_default();
    let mut targets = Vec::new();
    let mut sources = Vec::new();
    match head.as_str() {
        "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "TRUNCATE" => {
            let mut k = at + 1;
            if kw(tokens, k, "TOP") {
                let count = tokens.get(k + 1).is_some_and(|t| t.is_op("("));
                k = count.then(|| matching_paren(tokens, k + 1)).flatten().map_or(k + 2, |close| close + 1);
                k += usize::from(kw(tokens, k, "PERCENT"));
            }
            while ["INTO", "FROM", "TABLE", "BULK"].iter().any(|w| kw(tokens, k, w)) {
                k += 1;
            }
            targets.push(k);
            sources = with_write::relation_starts(tokens, head == "MERGE");
        }
        "SELECT" => {
            let Some(into) = find_top(tokens, at + 1, &["INTO"]) else { return Ok(()) };
            targets.push(into + 1);
            sources = with_write::relation_starts(tokens, false);
        }
        "DROP" | "ALTER" if kw(tokens, 1, "TABLE") || kw(tokens, 1, "VIEW") => {
            targets.push(if kw(tokens, 2, "IF") { 4 } else { 2 });
            if head == "DROP" {
                targets.extend((2..tokens.len()).filter(|&k| tokens[k].is_op(",")).map(|k| k + 1));
            }
        }
        "CREATE" if kw(tokens, 1, "TABLE") => targets.push(2),
        _ => return Ok(()),
    }
    let fold = |name: &str| super::lex::decode_dots(name).to_lowercase();
    // As USE reads a name: the system databases are the default one.
    let resolved = |name: &str| {
        let name = fold(name);
        match SYSTEM_DATABASES.iter().any(|(system, _)| *system == name) {
            true => fold(&env.default_database().unwrap_or_else(|| env.database_name().to_string())),
            false => name,
        }
    };
    let own = resolved(env.database_name());
    for (k, written) in targets.into_iter().map(|k| (k, true)).chain(sources.into_iter().map(|k| (k, false))) {
        let Some(first) = tokens.get(k).and_then(|t| t.ident()) else { continue };
        let mut parts = vec![first];
        let mut end = k + 1;
        while dot(end) {
            // Empty in `db..t`.
            let part = tokens.get(end + 1).and_then(|t| t.ident());
            end += 1 + usize::from(part.is_some());
            parts.push(part.unwrap_or_default());
        }
        let [.., database, schema, name] = parts[..] else { continue };
        // `t.c.nodes(…)`: a function's rows, no table's.
        let called = tokens.get(end).is_some_and(|t| t.is_op("(")) && !with_write::old_hint(tokens, end);
        // The catalogue's views are read of this database whatever is named,
        // and a #table is of no database.
        let catalogue = schema.eq_ignore_ascii_case("sys")
            || schema.eq_ignore_ascii_case("information_schema")
            || ["sysobjects", "sysindexes", "sysprocesses"].iter().any(|v| name.eq_ignore_ascii_case(v));
        if !written && (called || catalogue) || name.starts_with('#') || name.starts_with(crate::sqlcompat::TEMP_PREFIX) {
            continue;
        }
        if parts.len() > 3 {
            let server = super::lex::decode_dots(parts[parts.len() - 4]);
            return Err(TsqlError::new(7202, format!("Could not find server '{server}' in sys.servers.")));
        }
        let other = resolved(database);
        if other == own {
            continue;
        }
        if env.databases().iter().any(|d| fold(d) == other) {
            return Err(TsqlError::unsupported(format!(
                "a write that names a table of another database ('{0}'): USE {0} first",
                super::lex::decode_dots(database)
            )));
        }
        let shown: Vec<_> = parts.iter().map(|p| super::lex::decode_dots(p)).collect();
        return Err(TsqlError::new(208, format!("Invalid object name '{}'.", shown.join("."))));
    }
    Ok(())
}

pub(crate) fn identity_column(database: &Database, table: &str) -> Option<String> {
    let view = database.schema_view(table)?;
    view.schema()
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

fn primary_key(database: &Database, table: &str) -> Option<String> {
    database.schema_view(table)?.schema().primary_key.clone()
}

/// `TOP (n)` / `TOP n` right after `SELECT [DISTINCT]`: removed, and its
/// count returned.
fn take_top(
    tokens: &mut Vec<Token>,
    at: usize,
    cx: &mut Cx,
) -> Result<Option<Vec<Token>>, TsqlError> {
    if !kw(tokens, at, "TOP") {
        return Ok(None);
    }
    let (count, end) = if tokens.get(at + 1).is_some_and(|t| t.is_op("(")) {
        let close =
            matching_paren(tokens, at + 1).ok_or_else(|| TsqlError::syntax("unbalanced TOP"))?;
        (tokens[at + 2..close].to_vec(), close + 1)
    } else {
        (tokens.get(at + 1).cloned().into_iter().collect(), at + 2)
    };
    if kw(tokens, end, "PERCENT") || (kw(tokens, end, "WITH") && kw(tokens, end + 1, "TIES")) {
        return Err(TsqlError::unsupported("TOP … PERCENT / WITH TIES"));
    }
    tokens.drain(at..end);
    Ok(Some(row_count(count, cx)?))
}

/// Rewrites a SELECT. `name_items` names unaliased columns as written.
fn rewrite_select(
    sql: &str,
    tokens: Vec<Token>,
    cx: &mut Cx,
    name_items: bool,
) -> Result<Vec<Token>, TsqlError> {
    crate::core::stack_limit::must();
    crate::core::cancel::text_read(tokens.len() * 8);
    // A query has its own select list, wherever it sits.
    let outer = std::mem::replace(&mut cx.past_select_list, false);
    let level = whole::Level::of_query(&tokens, cx.level.as_ref());
    let outer_level = cx.level.replace(level);
    let r = match find_top(&tokens, 1, &["FOR"]) {
        Some(f) if kw(&tokens, f + 1, "JSON") => for_json(tokens, f, cx, name_items),
        Some(f) if kw(&tokens, f + 1, "XML") => for_xml(tokens, f, cx, name_items),
        _ => rewrite_select_inner(sql, tokens, cx, name_items),
    };
    cx.past_select_list = outer;
    cx.level = outer_level;
    r
}

/// FOR JSON / FOR XML's result column, as SQL Server names it.
const JSON_COLUMN: &str = "JSON_F52E2B61-18A1-11d1-B105-00805F49916B";
const XML_COLUMN: &str = "XML_F52E2B61-18A1-11d1-B105-00805F49916B";

/// A FOR JSON / FOR XML query's parts: its select items (expression, key)
/// and what follows them, split at ORDER BY.
struct Shaped {
    items: Vec<(Vec<Token>, String)>,
    tail: Vec<Token>,
    order: Option<Vec<Token>>,
    /// DISTINCT, TOP, GROUP BY, aggregates, OFFSET, UNION: the rows are
    /// those of the query as written, read through a derived table.
    derived: bool,
    /// An item holds a subquery. The engine answers a correlated subquery
    /// wrongly inside a derived table and refuses one beside HAVING, so
    /// neither is used then.
    subquery: bool,
}

fn shape_for(tokens: &[Token], cx: &Cx, what: &str) -> Result<Shaped, TsqlError> {
    let mut i = 1;
    let mut derived = false;
    if kw(tokens, i, "DISTINCT") || kw(tokens, i, "TOP") {
        derived = true;
    }
    if kw(tokens, i, "DISTINCT") || kw(tokens, i, "ALL") {
        i += 1;
    }
    if kw(tokens, i, "TOP") {
        i += 1;
        if tokens.get(i).is_some_and(|t| t.is_op("(")) {
            i = matching_paren(tokens, i).ok_or_else(|| TsqlError::syntax("unbalanced TOP"))? + 1;
        } else {
            i += 1;
        }
    }
    let end = find_top(
        tokens,
        i,
        &[
            "FROM",
            "WHERE",
            "GROUP",
            "HAVING",
            "ORDER",
            "UNION",
            "EXCEPT",
            "INTERSECT",
            "OPTION",
            "OFFSET",
        ],
    )
    .unwrap_or(tokens.len());
    let mut items = Vec::new();
    for item in split_commas(&tokens[i..end]) {
        if item.len() == 1 && item[0].is_op("*") {
            // SELECT * FROM one table: its columns.
            let from = find_top(tokens, end, &["FROM"])
                .ok_or_else(|| TsqlError::unsupported(format!("FOR {what} of SELECT *")))?;
            let (table, after) = table_name_at(tokens, from + 1)
                .ok_or_else(|| TsqlError::unsupported(format!("FOR {what} of SELECT *")))?;
            if find_top(tokens, after, &["JOIN"]).is_some()
                || tokens.get(after).is_some_and(|t| t.is_op(","))
            {
                return Err(TsqlError::unsupported(format!(
                    "FOR {what} of SELECT * over a join"
                )));
            }
            let view =
                cx.env.database().schema_view(&table).ok_or_else(|| {
                    TsqlError::new(208, format!("Invalid object name '{table}'."))
                })?;
            for f in view
                .schema()
                .fields
                .iter()
                .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
            {
                items.push((
                    vec![Token::new(Tok::Quoted(f.name.clone()))],
                    f.name.clone(),
                ));
            }
            continue;
        }
        let (expr, alias) = if item.len() >= 3
            && item[1].is_op("=")
            && matches!(item[0].tok, Tok::Word(_) | Tok::Quoted(_) | Tok::Str(_))
        {
            let name = match &item[0].tok {
                Tok::Word(w) | Tok::Quoted(w) => w.clone(),
                Tok::Str(b) => String::from_utf8_lossy(b).into_owned(),
                _ => unreachable!(),
            };
            (item[2..].to_vec(), Some(name))
        } else {
            split_alias(&item)
        };
        let column = expr.len() % 2 == 1
            && expr.iter().enumerate().all(|(k, t)| {
                if k % 2 == 1 {
                    t.is_op(".")
                } else {
                    matches!(t.tok, Tok::Word(_) | Tok::Quoted(_))
                }
            });
        let key = match alias {
            Some(a) => a,
            None if column => expr
                .last()
                .and_then(|t| t.ident())
                .unwrap_or_default()
                .to_string(),
            None => String::new(),
        };
        let aggregate = expr.iter().enumerate().any(|(k, t)| {
            t.upper().is_some_and(|w| {
                matches!(
                    w.as_str(),
                    "COUNT" | "COUNT_BIG" | "SUM" | "AVG" | "MIN" | "MAX" | "STRING_AGG"
                )
            }) && expr.get(k + 1).is_some_and(|o| o.is_op("("))
        });
        derived |= aggregate;
        items.push((expr, key));
    }
    let mut tail = tokens[end..].to_vec();
    if find_top(
        &tail,
        0,
        &["GROUP", "HAVING", "OFFSET", "UNION", "EXCEPT", "INTERSECT"],
    )
    .is_some()
    {
        derived = true;
    }
    let mut order = None;
    if let Some(o) = find_top(&tail, 0, &["ORDER"]) {
        if kw(&tail, o + 1, "BY") && !derived {
            order = Some(tail[o + 2..].to_vec());
            tail.truncate(o);
        }
    }
    let subquery = items.iter().any(|(e, _)| {
        e.windows(2)
            .any(|w| w[0].is_op("(") && w[1].is_word("SELECT"))
    });
    if derived && subquery {
        return Err(TsqlError::unsupported(format!(
            "FOR {what} with a subquery in a query with DISTINCT, TOP, GROUP BY or aggregates"
        )));
    }
    Ok(Shaped {
        items,
        tail,
        order,
        derived,
        subquery,
    })
}

/// The options after FOR JSON / FOR XML: (mode, its argument, ROOT,
/// other words).
fn for_options(tokens: &[Token]) -> (String, Option<String>, Option<String>, Vec<String>) {
    let mut mode = String::new();
    let mut arg = None;
    let mut root = None;
    let mut words = Vec::new();
    for (k, part) in split_commas(tokens).into_iter().enumerate() {
        let word = part.first().and_then(|t| t.upper()).unwrap_or_default();
        let inner = if part.get(1).is_some_and(|t| t.is_op("(")) {
            part.get(2).and_then(|t| match &t.tok {
                Tok::Str(b) => Some(String::from_utf8_lossy(b).into_owned()),
                _ => None,
            })
        } else {
            None
        };
        if k == 0 {
            mode = word;
            arg = inner;
        } else if word == "ROOT" {
            root = Some(inner.unwrap_or_else(|| "root".into()));
        } else {
            words.push(word);
        }
    }
    (mode, arg, root, words)
}

/// A JSON string's text, as SQL text: `"key"` escaped, then quoted.
fn json_key_sql(key: &str) -> String {
    let mut j = String::from("\"");
    for c in key.chars() {
        match c {
            '"' => j.push_str("\\\""),
            '\\' => j.push_str("\\\\"),
            c if (c as u32) < 0x20 => j.push_str(&format!("\\u{:04x}", c as u32)),
            c => j.push(c),
        }
    }
    j.push('"');
    sql_str(&j)
}

/// Whether an item's expression is JSON already (a FOR JSON subquery,
/// JSON_QUERY), which goes in as it is rather than as a string.
fn is_json_already(expr: &[Token]) -> bool {
    (expr.first().is_some_and(|t| t.is_op("("))
        && kw(expr, 1, "SELECT")
        && matching_paren(expr, 0) == Some(expr.len() - 1)
        && find_top(&expr[1..expr.len() - 1], 1, &["FOR"])
            .is_some_and(|f| kw(&expr[1..], f + 1, "JSON")))
        || (kw(expr, 0, "JSON_QUERY") && expr.get(1).is_some_and(|t| t.is_op("(")))
}

/// One row's JSON object, from (key path, value SQL, already JSON).
fn json_object_sql(members: &[(Vec<String>, String, bool)], include_nulls: bool) -> String {
    // Nested by the key paths' first parts, in the order they appear.
    let mut groups: Vec<(String, Vec<(Vec<String>, String, bool)>)> = Vec::new();
    let mut parts = Vec::new();
    for (path, value, raw) in members {
        if path.len() > 1 {
            match groups.iter_mut().find(|(g, _)| *g == path[0]) {
                Some((_, v)) => v.push((path[1..].to_vec(), value.clone(), *raw)),
                None => {
                    groups.push((
                        path[0].clone(),
                        vec![(path[1..].to_vec(), value.clone(), *raw)],
                    ));
                    parts.push(format!("\u{0}{}", path[0]));
                }
            }
            continue;
        }
        let key = json_key_sql(&format!("{}", path[0]));
        let json = if *raw {
            format!("({value})")
        } else {
            format!("(to_jsonb({value}))::text")
        };
        parts.push(if include_nulls {
            format!("{key} || ':' || coalesce({json}, 'null')")
        } else {
            format!("CASE WHEN ({value}) IS NULL THEN NULL ELSE {key} || ':' || {json} END")
        });
    }
    let parts: Vec<String> = parts
        .into_iter()
        .map(|p| match p.strip_prefix('\u{0}') {
            Some(group) => {
                let members = &groups.iter().find(|(g, _)| g == group).unwrap().1;
                format!(
                    "{} || ':' || {}",
                    json_key_sql(group),
                    json_object_sql(members, include_nulls)
                )
            }
            None => p,
        })
        .collect();
    format!(
        "('{{' || coalesce(concat_ws(',', {}), '') || '}}')",
        parts.join(", ")
    )
}

fn for_json(
    tokens: Vec<Token>,
    at: usize,
    cx: &mut Cx,
    top_level: bool,
) -> Result<Vec<Token>, TsqlError> {
    crate::core::stack_limit::must();
    let (mode, _, root, words) = for_options(&tokens[at + 2..]);
    if mode != "PATH" && mode != "AUTO" {
        return Err(TsqlError::syntax("FOR JSON needs PATH or AUTO"));
    }
    let query = &tokens[..at];
    if mode == "AUTO" && find_top(query, 1, &["JOIN"]).is_some() {
        return Err(TsqlError::unsupported(
            "FOR JSON AUTO over a join (its nesting by table); use FOR JSON PATH",
        ));
    }
    let include_nulls = words.iter().any(|w| w == "INCLUDE_NULL_VALUES");
    let unwrapped = words.iter().any(|w| w == "WITHOUT_ARRAY_WRAPPER");
    let shaped = shape_for(query, cx, "JSON")?;
    if let Some((_, _)) = shaped.items.iter().find(|(_, k)| k.is_empty()) {
        return Err(TsqlError::new(
            13605,
            "Column expressions and data sources without names or aliases cannot be formatted as JSON text using FOR JSON clause. Add alias to the unnamed column or table.",
        ));
    }
    let path = |key: &str| -> Vec<String> {
        if mode == "PATH" {
            // A bracketed alias's dots arrive as `lex::NAME_DOT`.
            super::lex::decode_dots(&key).split('.').map(str::to_string).collect()
        } else {
            vec![key.to_string()]
        }
    };
    let (members, from_sql) = if shaped.derived {
        // The query as written, its items named c0, c1, …, read through a
        // derived table.
        let mut inner = vec![tokens[0].clone()];
        let select_end = find_top(
            query,
            1,
            &[
                "FROM",
                "WHERE",
                "GROUP",
                "HAVING",
                "ORDER",
                "UNION",
                "EXCEPT",
                "INTERSECT",
                "OPTION",
                "OFFSET",
            ],
        )
        .unwrap_or(query.len());
        let first_item = (1..select_end)
            .find(|&k| !(kw(query, k, "DISTINCT") || kw(query, k, "ALL") || kw(query, k, "TOP")))
            .unwrap_or(1);
        let mut k = 1;
        while k < first_item {
            inner.push(query[k].clone());
            k += 1;
        }
        // TOP (n): keep its parenthesized count.
        if kw(query, first_item.saturating_sub(1), "TOP")
            && query.get(first_item).is_some_and(|t| t.is_op("("))
        {
            let close = matching_paren(query, first_item).unwrap_or(first_item);
            inner.extend(query[first_item..=close].iter().cloned());
        } else if kw(query, first_item.saturating_sub(1), "TOP") {
            inner.push(query[first_item].clone());
        }
        for (n, (expr, _)) in shaped.items.iter().enumerate() {
            if n > 0 {
                inner.push(Token::op(","));
            }
            inner.extend(expr.iter().cloned());
            inner.push(Token::word("AS"));
            inner.push(Token::new(Tok::Quoted(format!("c{n}"))));
        }
        inner.extend(shaped.tail.iter().cloned());
        let body = render_text(&rewrite_select_inner("", inner, cx, false)?);
        let members = shaped
            .items
            .iter()
            .enumerate()
            .map(|(n, (expr, key))| {
                (
                    path(key),
                    format!("__json.{}", quote_ident(&format!("c{n}"))),
                    is_json_already(expr),
                )
            })
            .collect::<Vec<_>>();
        (members, format!("FROM ({body}) AS __json"))
    } else {
        let mut members = Vec::new();
        for (expr, key) in &shaped.items {
            let value = render_text(&rewrite_expr(expr.clone(), cx)?);
            members.push((path(key), value, is_json_already(expr)));
        }
        let outer = std::mem::replace(&mut cx.past_select_list, true);
        let tail = rewrite_expr(shaped.tail.clone(), cx);
        cx.past_select_list = outer;
        (members, render_text(&tail?))
    };
    let object = json_object_sql(&members, include_nulls);
    let order = match &shaped.order {
        Some(o) => {
            let outer = std::mem::replace(&mut cx.past_select_list, true);
            let r = rewrite_expr(o.clone(), cx);
            cx.past_select_list = outer;
            format!(" ORDER BY {}", render_text(&r?))
        }
        None => String::new(),
    };
    let rows = format!("string_agg({object}, ','{order})");
    let mut value = if unwrapped {
        rows
    } else {
        format!("('[' || {rows} || ']')")
    };
    if let Some(r) = root {
        value = format!(
            "('{{' || {} || ':' || coalesce({value}, '[]') || '}}')",
            json_key_sql(&r)
        );
    }
    // At the top a query of no rows answers no rows; as a subquery, NULL.
    // (With a subquery in its items: a row holding NULL.)
    let having = if top_level && !shaped.subquery {
        " HAVING count(*) > 0"
    } else {
        ""
    };
    Ok(vec![Token::raw(format!(
        "SELECT {value} AS {} {from_sql}{having}",
        quote_ident(JSON_COLUMN)
    ))])
}

fn xml_escape_sql(value: &str) -> String {
    format!(
        "replace(replace(replace(CAST({value} AS text), '&', '&amp;'), '<', '&lt;'), '>', '&gt;')"
    )
}

/// FOR XML PATH: rows as elements (`PATH('')`: none), columns as elements
/// named by their aliases (an unnamed column: its text alone), ROOT.
fn for_xml(
    tokens: Vec<Token>,
    at: usize,
    cx: &mut Cx,
    top_level: bool,
) -> Result<Vec<Token>, TsqlError> {
    crate::core::stack_limit::must();
    let (mode, arg, root, words) = for_options(&tokens[at + 2..]);
    if mode != "PATH" {
        return Err(TsqlError::unsupported(format!(
            "FOR XML {} (FOR XML PATH is)",
            mode.to_lowercase()
        )));
    }
    if words.iter().any(|w| w != "TYPE") {
        return Err(TsqlError::unsupported(format!(
            "FOR XML … {}",
            words.join(", ")
        )));
    }
    let row = arg.unwrap_or_else(|| "row".into());
    let shaped = shape_for(&tokens[..at], cx, "XML")?;
    if shaped.derived {
        return Err(TsqlError::unsupported(
            "FOR XML over DISTINCT, TOP, GROUP BY or aggregates",
        ));
    }
    let escape = !cx.xml_value;
    let mut parts = Vec::new();
    for (expr, key) in &shaped.items {
        let value = render_text(&rewrite_expr(expr.clone(), cx)?);
        let text = if escape {
            xml_escape_sql(&value)
        } else {
            format!("CAST({value} AS text)")
        };
        // A column named by an alias is an element; an unnamed one (or
        // one aliased [*]) is its text.
        let named = !key.is_empty() && key != "*";
        parts.push(if named {
            format!(
                "CASE WHEN ({value}) IS NULL THEN NULL ELSE {} || {text} || {} END",
                sql_str(&format!("<{key}>")),
                sql_str(&format!("</{key}>"))
            )
        } else {
            text
        });
    }
    let mut object = format!("concat({})", parts.join(", "));
    if !row.is_empty() {
        object = format!(
            "({} || {object} || {})",
            sql_str(&format!("<{row}>")),
            sql_str(&format!("</{row}>"))
        );
    }
    let outer = std::mem::replace(&mut cx.past_select_list, true);
    let tail = rewrite_expr(shaped.tail.clone(), cx);
    let order = match &shaped.order {
        Some(o) => rewrite_expr(o.clone(), cx).map(|o| format!(" ORDER BY {}", render_text(&o))),
        None => Ok(String::new()),
    };
    cx.past_select_list = outer;
    let (tail, order) = (render_text(&tail?), order?);
    let mut value = format!("string_agg({object}, ''{order})");
    if let Some(r) = root {
        value = format!(
            "({} || coalesce({value}, '') || {})",
            sql_str(&format!("<{r}>")),
            sql_str(&format!("</{r}>"))
        );
    }
    let having = if top_level && !shaped.subquery {
        " HAVING count(*) > 0"
    } else {
        ""
    };
    Ok(vec![Token::raw(format!(
        "SELECT {value} AS {} {tail}{having}",
        quote_ident(XML_COLUMN)
    ))])
}

/// What follows a query's select list. A term of its GROUP BY, HAVING and
/// ORDER BY is written as the list's items are: the engine matches the two, and
/// `ISNULL(@x, f)` over a NULL was typed in the list alone.
fn rewrite_clauses(rest: Vec<Token>, cx: &mut Cx) -> Result<Vec<Token>, TsqlError> {
    let outer = std::mem::replace(&mut cx.type_read, false);
    let mut at = find_top(&rest, 0, &["GROUP", "HAVING", "ORDER"])
        .filter(|at| rest[*at..].iter().any(|t| matches!(t.tok, Tok::UserVar(_))))
        .unwrap_or(rest.len());
    let mut out = rewrite_expr(rest[..at].to_vec(), cx)?;
    while at < rest.len() {
        let having = rest[at].is_word("HAVING");
        if !having && !((rest[at].is_word("GROUP") || rest[at].is_word("ORDER")) && kw(&rest, at + 1, "BY")) {
            cx.type_read = false;
            out.extend(rewrite_expr(rest[at..].to_vec(), cx)?);
            break;
        }
        let body = if having { at + 1 } else { at + 2 };
        let end = find_top(&rest, body, &["HAVING", "ORDER", "OPTION", "FOR", "UNION", "EXCEPT", "INTERSECT"]).unwrap_or(rest.len());
        out.extend_from_slice(&rest[at..body]);
        let terms = if having { vec![rest[body..end].to_vec()] } else { split_commas(&rest[body..end]) };
        for (n, term) in terms.into_iter().enumerate() {
            if n > 0 {
                out.push(Token::op(","));
            }
            let term = if having { term } else { blanks_as_numbers(term, cx) };
            cx.type_read = !term.iter().any(blank);
            out.extend(rewrite_expr(term, cx)?);
        }
        at = end;
    }
    cx.type_read = outer;
    Ok(out)
}

fn rewrite_select_inner(
    sql: &str,
    tokens: Vec<Token>,
    cx: &mut Cx,
    name_items: bool,
) -> Result<Vec<Token>, TsqlError> {
    let mut tokens = tokens;
    let mut i = 0usize;
    let mut out = Vec::new();
    while tokens.get(i).is_some_and(|t| t.is_op("(")) {
        out.push(tokens[i].clone());
        i += 1;
    }
    if !kw(&tokens, i, "SELECT") {
        return rewrite_expr(tokens, cx);
    }
    out.push(tokens[i].clone());
    i += 1;
    if kw(&tokens, i, "DISTINCT") || kw(&tokens, i, "ALL") {
        out.push(tokens[i].clone());
        i += 1;
    }
    let top = take_top(&mut tokens, i, cx)?;
    if cx.relations.is_empty() && !cx.past_select_list {
        tokens = series_by_alias(tokens, i);
    }
    let end = find_top(
        &tokens,
        i,
        &[
            "FROM",
            "INTO",
            "WHERE",
            "GROUP",
            "HAVING",
            "ORDER",
            "UNION",
            "EXCEPT",
            "INTERSECT",
            "OPTION",
            "FOR",
            "OFFSET",
        ],
    )
    .unwrap_or(tokens.len());
    let project = std::mem::take(&mut cx.project_ticks) || name_items;
    let mut items = split_commas(&tokens[i..end]);
    items = read_ticks_whole(items, &tokens, end, project, cx)?;
    let mut prepared = Vec::new();
    for item in items {
        let (expr, alias) = item_alias(&item);
        if let Some(a) = &alias {
            cx.aliases.push(a.clone());
            if name_items {
                cx.top_aliases.push(a.clone());
            }
        }
        let blank = name_items && alias.is_none() && !is_column_reference(&expr);
        let name = alias.or_else(|| {
            if name_items {
                implicit_name(sql, &expr)
            } else {
                None
            }
        });
        // SQL Server leaves an unaliased expression's column unnamed
        // (`SELECT COUNT_BIG(*)`), as tools keyed on names expect; the
        // engine would label it `count`. `?column?` is sent as no name.
        let name = name.or_else(|| blank.then(|| BLANK_NAME.to_string()));
        prepared.push((expr, name));
    }
    let saved = std::mem::take(&mut cx.aliases);
    let item_relations = from_relations(&tokens, end);
    let outer_relations = std::mem::replace(&mut cx.relations, item_relations.clone());
    // Each item's rewritten text and alias: an ORDER BY of the same
    // expression is sent as the alias, which the engine resolves where it
    // would refuse a grouped expression it does not see in the list. The
    // first of several of one text.
    let mut item_texts: HashMap<String, String> = HashMap::new();
    // Columns read from the catalogue's views alone, sent in the width SQL
    // Server keeps them in.
    let narrow = name_items && !cx.past_select_list && only_catalog(&tokens[end..]);
    // A grouped query sorts by its output, where even a column is named by
    // its alias; any other sorts by the column itself.
    let grouped = find_top(&tokens, end, &["GROUP"]).is_some()
        || tokens[..end].iter().enumerate().any(|(k, t)| {
            t.upper().is_some_and(|w| matches!(w.as_str(), "COUNT" | "COUNT_BIG" | "SUM" | "AVG" | "MIN" | "MAX" | "STRING_AGG"))
                && tokens.get(k + 1).is_some_and(|p| p.is_op("("))
        });
    for (k, (expr, name)) in prepared.into_iter().enumerate() {
        if k > 0 {
            out.push(Token::op(","));
        }
        // A whole-number literal is an `int` in T-SQL (EF Core selects
        // `1 AS [c]` and reads it with GetInt32); the engine's is a bigint.
        let int_literal = matches!(&expr[..], [t] if matches!(&t.tok, Tok::Num(n)
            if n.parse::<i32>().is_ok()));
        // A tinyint parameter alone: a tinyint. The type it is bound with is
        // a smallint (`number_type`).
        let tinyint = name_items && !cx.past_select_list && matches!(&expr[..], [t] if matches!(&t.tok, Tok::UserVar(p)
            if cx.env.param(p).is_some() && whole_parameter(p, cx) == Some("TINYINT")));
        let expr = blanks_as_numbers(expr, cx);
        let env = cx.env;
        // A decimal expression typed as SQL Server types it (not by its
        // values): `COALESCE(price, 0.0)` keeps the column's scale.
        let plain_column = is_column_reference(&expr);
        let typed = if plain_column { None } else { decimal_type(&expr, cx) };
        // A select item `COUNT(DISTINCT x)`: an int, as SQL Server's COUNT,
        // sent so by the session (its value is the engine's bigint).
        let count_distinct = !cx.past_select_list
            && expr.len() > 3
            && expr[0].is_word("COUNT")
            && expr[1].is_op("(")
            && kw(&expr, 2, "DISTINCT")
            && matching_paren(&expr, 1) == Some(expr.len() - 1);
        let name = match (count_distinct, name) {
            (true, n) => {
                let shown = match n {
                    Some(n) if n != BLANK_NAME => n,
                    _ => format!("{BLANK_NAME}t{}", cx.tick_outputs.len()),
                };
                cx.tick_outputs.push((shown.clone(), "int"));
                Some(shown)
            }
            (false, n) => n,
        };
        // A binary of a known length, sent as `varbinary(n)` (ODBC clients
        // misread a max binary beside other columns): named so the session
        // finds it, a blank name kept blank (`?column?…`).
        let binary = if count_distinct || !name_items || cx.past_select_list { None } else { binary_length(&expr) };
        let name = match (binary, name) {
            (Some(n), name) => {
                let shown = match name {
                    Some(name) if name != BLANK_NAME => name,
                    _ => format!("{BLANK_NAME}b{}", cx.binary_outputs.len()),
                };
                cx.binary_outputs.push((shown.clone(), n));
                Some(shown)
            }
            (None, name) => name,
        };
        if narrow && plain_column {
            if expr.last().is_some_and(|t| t.is_op("*")) {
                cx.tick_outputs.extend(catalog::NARROW.iter().map(|(n, ty)| (n.to_string(), *ty)));
            } else if let Some(c) = expr.last().and_then(|t| t.ident()) {
                let c = c.to_lowercase();
                if let Some((_, ty)) = catalog::NARROW.iter().find(|(n, _)| *n == c) {
                    cx.tick_outputs.push((name.clone().unwrap_or(c), *ty));
                }
            }
        }
        // Its type is the client's to read, but beside a blank a NULL has none.
        let outer = cx.type_read;
        cx.type_read = !expr.iter().any(blank);
        let rewritten = rewrite_expr(sql_server_null_order(expr, &|key: &[Token]| key_not_null(key, &item_relations, env)), cx);
        cx.type_read = outer;
        let mut rewritten = rewritten?;
        if let Some((p, sc)) = typed {
            let mut cast = vec![Token::raw("CAST(")];
            cast.extend(rewritten);
            cast.push(Token::raw(format!("AS numeric({p},{sc}))")));
            rewritten = cast;
        }
        if int_literal {
            let n = render_text(&rewritten);
            rewritten = vec![Token::raw(format!("CAST({n} AS integer)"))];
        }
        if tinyint {
            let p = render_text(&rewritten);
            rewritten = vec![Token::raw(format!("CAST({p} AS utinyint)"))];
        }
        // An expression only: a column is sorted by as itself. Sent as the
        // output's alias, `ORDER BY [d].[Id]` over a join lost the column's
        // collation (a uniqueidentifier sorted by its bytes there).
        if let Some(n) = name.as_ref().filter(|n| *n != BLANK_NAME && (!plain_column || grouped)) {
            item_texts.entry(render_text(&rewritten)).or_insert_with(|| n.clone());
        }
        out.extend(rewritten);
        if let Some(name) = name {
            out.push(Token::word("AS"));
            out.push(Token::raw(quote_ident(&name)));
        }
    }
    cx.aliases = saved;
    cx.relations = outer_relations;
    let mut rest: Vec<Token> = tokens[end..].to_vec();
    // Comparisons and sorts over a column keeping a 100 ns digit read it.
    let relations = from_relations(&rest, 0);
    let scope = tick_scope(&relations, cx);
    rest = tick_pass(rest, &scope, cx)?;
    if let Some(order) = find_top(&rest, 0, &["ORDER"]) {
        if kw(&rest, order + 1, "BY") && !item_texts.is_empty() {
            let stop = find_top(
                &rest,
                order + 2,
                &["OFFSET", "OPTION", "FOR", "UNION", "EXCEPT", "INTERSECT"],
            )
            .unwrap_or(rest.len());
            let mut terms = Vec::new();
            for term in split_commas(&rest[order + 2..stop]) {
                let mut body = term.clone();
                let mut direction = Vec::new();
                if body
                    .last()
                    .is_some_and(|t| t.is_word("ASC") || t.is_word("DESC"))
                {
                    direction.push(body.pop().unwrap());
                }
                let mut probe = Cx::new(cx.env);
                probe.level = cx.level.clone();
                let as_listed = blanks_as_numbers(body.clone(), &probe);
                probe.type_read = !as_listed.iter().any(blank);
                let text = render_text(&rewrite_expr(as_listed, &mut probe)?);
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
    // OFFSET n ROWS FETCH NEXT m ROWS ONLY
    let mut limit: Option<Vec<Token>> = top;
    let mut offset: Option<Vec<Token>> = None;
    if let Some(at) = find_top(&rest, 0, &["OFFSET"]) {
        let rows_at = find_top(&rest, at, &["ROWS", "ROW"])
            .ok_or_else(|| TsqlError::syntax("OFFSET needs ROWS"))?;
        offset = Some(rest[at + 1..rows_at].to_vec());
        let mut tail_start = rows_at + 1;
        if kw(&rest, tail_start, "FETCH") {
            let rows2 = find_top(&rest, tail_start, &["ROWS", "ROW"])
                .ok_or_else(|| TsqlError::syntax("FETCH needs ROWS ONLY"))?;
            limit = Some(rest[tail_start + 2..rows2].to_vec());
            tail_start = rows2 + 1;
            if kw(&rest, tail_start, "ONLY") {
                tail_start += 1;
            }
        }
        let tail: Vec<Token> = rest[tail_start..].to_vec();
        rest.truncate(at);
        rest.extend(tail);
    }
    if find_top(&rest, 0, &["UNION", "EXCEPT", "INTERSECT"]).is_some() && limit.is_some() {
        return Err(TsqlError::unsupported("TOP or OFFSET in a UNION branch"));
    }
    if let Some(u) = find_top(&rest, 0, &["UNION", "EXCEPT", "INTERSECT"]) {
        let mut j = u + 1;
        if kw(&rest, j, "ALL") {
            j += 1;
        }
        let outer = std::mem::replace(&mut cx.past_select_list, true);
        let tail = rewrite_clauses(rest[..j].to_vec(), cx);
        cx.past_select_list = outer;
        out.extend(tail?);
        // A branch reads its columns as the first one does.
        cx.project_ticks = project;
        // Not kept while the branches after this one are read: each held a
        // copy of all that follow it.
        let branch = rest.split_off(j);
        drop((rest, tokens));
        out.extend(rewrite_select(sql, branch, cx, false)?);
        cx.aliases.clear();
        return Ok(out);
    }
    // FOR JSON / FOR XML / FOR UPDATE.
    if let Some(f) = find_top(&rest, 0, &["FOR"]) {
        if kw(&rest, f + 1, "JSON") || kw(&rest, f + 1, "XML") || kw(&rest, f + 1, "BROWSE") {
            return Err(TsqlError::unsupported("FOR JSON / FOR XML"));
        }
    }
    let catalog_hint = if reads_catalog(&rest) { catalog_table_named(&rest, cx) } else { None };
    let sys_hint = sys_table_named(&rest, cx).or_else(|| cx.sys_table.clone());
    let rest = if reads_catalog(&rest) { fold_catalog_names(rest) } else { rest };
    let env = cx.env;
    let rest = sql_server_null_order(rest, &|key: &[Token]| key_not_null(key, &relations, env));
    let outer = std::mem::replace(&mut cx.past_select_list, true);
    let outer_hint = std::mem::replace(&mut cx.catalog_table, catalog_hint);
    let outer_sys = std::mem::replace(&mut cx.sys_table, sys_hint);
    let tail = rewrite_clauses(rest, cx);
    cx.catalog_table = outer_hint;
    cx.sys_table = outer_sys;
    cx.past_select_list = outer;
    out.extend(tail?);
    if let Some(l) = limit {
        out.push(Token::word("LIMIT"));
        out.extend(row_count(l, cx)?);
    }
    if let Some(o) = offset {
        out.push(Token::word("OFFSET"));
        out.extend(row_count(o, cx)?);
    }
    cx.aliases.clear();
    Ok(out)
}

/// Notes the row lock a table hint list asks for in `cx.row_lock`.
fn note_lock_hints(hints: &[Token], cx: &mut Cx) {
    for h in hints {
        match h.upper().as_deref() {
            Some("UPDLOCK" | "XLOCK") => cx.row_lock = Some("FOR UPDATE"),
            Some("HOLDLOCK" | "REPEATABLEREAD" | "SERIALIZABLE") if cx.row_lock.is_none() => {
                cx.row_lock = Some("FOR SHARE")
            }
            _ => {}
        }
    }
}

/// Whether a row lock can go on this SELECT: the engine, like PostgreSQL,
/// refuses `FOR UPDATE` with an aggregate, a grouping, DISTINCT or a set
/// operation. Such a statement keeps running without the lock, as before.
fn lockable(tokens: &[Token]) -> bool {
    !tokens.iter().enumerate().any(|(k, t)| {
        matches!(
            t.upper().as_deref(),
            Some("GROUP" | "DISTINCT" | "UNION" | "INTERSECT" | "EXCEPT" | "HAVING")
        ) || (matches!(t.upper().as_deref(), Some("COUNT" | "SUM" | "MIN" | "MAX" | "AVG" | "COUNT_BIG" | "STRING_AGG"))
            && tokens.get(k + 1).is_some_and(|p| p.is_op("(")))
    })
}

/// A select item's expression and alias, T-SQL's `alias = expr` too.
fn item_alias(item: &[Token]) -> (Vec<Token>, Option<String>) {
    if let [name, eq, expr @ ..] = item
        && eq.is_op("=")
        && !expr.is_empty()
    {
        match &name.tok {
            Tok::Word(w) | Tok::Quoted(w) => return (expr.to_vec(), Some(w.clone())),
            Tok::Str(s) => return (expr.to_vec(), Some(String::from_utf8_lossy(s).into_owned())),
            _ => {}
        }
    }
    split_alias(item)
}

fn split_alias(item: &[Token]) -> (Vec<Token>, Option<String>) {
    let n = item.len();
    let name_of = |t: &Token| match &t.tok {
        Tok::Word(w) | Tok::Quoted(w) => Some(w.clone()),
        Tok::Str(s) => Some(String::from_utf8_lossy(s).into_owned()),
        _ => None,
    };
    if n >= 3 && item[n - 2].is_word("AS") {
        if let Some(a) = name_of(&item[n - 1]) {
            return (item[..n - 2].to_vec(), Some(a));
        }
    }
    if n >= 2 {
        let last = &item[n - 1];
        let before = &item[n - 2];
        const NOT_ALIAS: &[&str] = &[
            "END", "NULL", "AS", "AND", "OR", "NOT", "IS", "IN", "LIKE", "THEN", "ELSE", "WHEN",
            "CASE", "BETWEEN", "DESC", "ASC", "DISTINCT", "COLLATE",
        ];
        let implicit = match &last.tok {
            Tok::Quoted(_) | Tok::Str(_) => true,
            Tok::Word(w) => !NOT_ALIAS.iter().any(|k| k.eq_ignore_ascii_case(w)),
            _ => false,
        };
        let operand_before = matches!(
            before.tok,
            Tok::Word(_)
                | Tok::Quoted(_)
                | Tok::Num(_)
                | Tok::Str(_)
                | Tok::UserVar(_)
                | Tok::SysVar(_)
        ) || before.is_op(")");
        let before_keyword = before
            .upper()
            .is_some_and(|w| NOT_ALIAS.contains(&w.as_str()) && w != "END" && w != "NULL");
        if implicit && operand_before && !before_keyword && !before.is_op(".") {
            if let Some(a) = name_of(last) {
                return (item[..n - 1].to_vec(), Some(a));
            }
        }
    }
    (item.to_vec(), None)
}

/// The table a catalogue read is for, when its WHERE says one as `[q.]
/// TABLE_NAME = <text, @variable or parameter>` with no top-level OR: the
/// INFORMATION_SCHEMA views are built for it alone, where every table's
/// rows were built and filtered (seconds per lookup with a hundred tables,
/// each one EF Core's migrations and a copy tool make).
fn catalog_table_named(rest: &[Token], cx: &Cx) -> Option<String> {
    let w = find_top(rest, 0, &["WHERE"])?;
    let end = find_top(rest, w + 1, &["GROUP", "HAVING", "ORDER", "UNION", "EXCEPT", "INTERSECT", "OPTION", "FOR"]).unwrap_or(rest.len());
    let cond = &rest[w + 1..end];
    if find_top(cond, 0, &["OR"]).is_some() {
        return None;
    }
    let mut depth = 0i32;
    for (k, t) in cond.iter().enumerate() {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        }
        if depth != 0 || !t.ident().is_some_and(|n| n.eq_ignore_ascii_case("table_name")) {
            continue;
        }
        if k > 0 && cond[k - 1].is_op(".") && k > 1 && !cond[k - 2].ident().is_some() {
            continue;
        }
        if !cond.get(k + 1).is_some_and(|o| o.is_op("=")) || cond.get(k + 3).is_some_and(|n| n.is_op(".") || n.is_op("+")) {
            continue;
        }
        return match &cond.get(k + 2)?.tok {
            Tok::Str(b) => Some(String::from_utf8_lossy(b).into_owned()),
            Tok::UserVar(v) => cx
                .env
                .param_text(v)
                .flatten()
                .or_else(|| cx.env.variable(v).and_then(|x| x.text())),
            _ => None,
        };
    }
    None
}

/// The one table a `sys` read is for: its WHERE (no top-level OR) pins
/// `[q.]object_id = OBJECT_ID('t')` or `OBJECT_NAME([q.]object_id) =
/// <text, @variable or parameter>`, and every `sys` view the statement
/// reads is one keyed by its table (columns, indexes, index_columns,
/// syscomments; types, which no table keys). xorm (Gitea) reads each
/// table's columns and indexes so at start, and every view was built for
/// every table: a second a lookup, a hundred tables.
fn sys_table_named(rest: &[Token], cx: &Cx) -> Option<String> {
    const KEYED: &[&str] = &["columns", "all_columns", "indexes", "index_columns", "syscomments", "types"];
    let mut any = false;
    for w in rest.windows(3) {
        if w[0].ident().is_some_and(|n| n.eq_ignore_ascii_case("sys")) && w[1].is_op(".") {
            let view = w[2].ident()?.to_ascii_lowercase();
            if !KEYED.contains(&view.as_str()) {
                return None;
            }
            any = true;
        }
    }
    if !any {
        return None;
    }
    let w = find_top(rest, 0, &["WHERE"])?;
    let end = find_top(rest, w + 1, &["GROUP", "HAVING", "ORDER", "UNION", "EXCEPT", "INTERSECT", "OPTION", "FOR"]).unwrap_or(rest.len());
    let cond = &rest[w + 1..end];
    if find_top(cond, 0, &["OR"]).is_some() {
        return None;
    }
    let value = |t: &Token| -> Option<String> {
        match &t.tok {
            Tok::Str(b) => Some(String::from_utf8_lossy(b).into_owned()),
            Tok::UserVar(v) => cx.env.param_text(v).flatten().or_else(|| cx.env.variable(v).and_then(|x| x.text())),
            _ => None,
        }
    };
    let is_object_id = |k: usize| cond.get(k).and_then(|t| t.ident()).is_some_and(|n| n.eq_ignore_ascii_case("object_id"));
    for k in 0..cond.len() {
        // `[q.]object_id = OBJECT_ID('t')`
        if is_object_id(k)
            && !cond.get(k + 1).is_some_and(|t| t.is_op("("))
            && cond.get(k + 1).is_some_and(|t| t.is_op("="))
            && cond.get(k + 2).is_some_and(|t| t.is_word("OBJECT_ID"))
            && cond.get(k + 3).is_some_and(|t| t.is_op("("))
            && cond.get(k + 5).is_some_and(|t| t.is_op(")"))
        {
            return cond.get(k + 4).and_then(value).map(|n| object_name_in(&n));
        }
        // `OBJECT_NAME([q.]object_id) = v`
        if cond[k].is_word("OBJECT_NAME") && cond.get(k + 1).is_some_and(|t| t.is_op("(")) {
            let close = matching_paren(cond, k + 1)?;
            if close > k + 1 && is_object_id(close - 1) && cond.get(close + 1).is_some_and(|t| t.is_op("=")) {
                return cond.get(close + 2).and_then(value).map(|n| object_name_in(&n));
            }
        }
    }
    None
}

/// Whether a SELECT's `rest` reads `sys` views and nothing else, with no
/// UNION: every relation of its FROM is one.
fn only_catalog(rest: &[Token]) -> bool {
    if !kw(rest, 0, "FROM") || find_top(rest, 0, &["UNION", "EXCEPT", "INTERSECT"]).is_some() {
        return false;
    }
    let end = find_top(rest, 1, &["WHERE", "GROUP", "HAVING", "ORDER", "OPTION", "FOR", "OFFSET"]).unwrap_or(rest.len());
    let mut depth = 0i32;
    let mut starts = true;
    for k in 1..end {
        let t = &rest[k];
        if starts {
            // `sys.x`, `db.sys.x`; not this module's own `sys.rdb_…`.
            let at = if rest.get(k + 1).is_some_and(|d| d.is_op(".")) && !t.ident().is_some_and(|w| w.eq_ignore_ascii_case("sys")) { k + 2 } else { k };
            let view = rest.get(at + 2).and_then(|v| v.ident()).unwrap_or_default();
            if !(rest.get(at).and_then(|w| w.ident()).is_some_and(|w| w.eq_ignore_ascii_case("sys")) && rest.get(at + 1).is_some_and(|d| d.is_op(".")))
                || view.to_ascii_lowercase().starts_with("rdb_")
            {
                return false;
            }
            starts = false;
            continue;
        }
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 0 && (t.is_op(",") || t.is_word("JOIN") || t.is_word("APPLY")) {
            starts = true;
        }
    }
    true
}

/// Whether `tokens` read a catalogue view (`sys.x`, `INFORMATION_SCHEMA.x`).
fn reads_catalog(tokens: &[Token]) -> bool {
    tokens.windows(2).any(|w| {
        w[1].is_op(".")
            && w[0].ident().is_some_and(|n| n.eq_ignore_ascii_case("sys") || n.eq_ignore_ascii_case("INFORMATION_SCHEMA"))
    })
}

/// A catalogue view's name column compared with one value (`name =
/// N'orders'`, `TABLE_NAME = @t`, `name LIKE …`), compared without case, as
/// SQL Server's catalogue compares under the database's collation: the views
/// list names as they were declared (`NAMES_TABLE`), and a lookup spelled
/// otherwise found nothing.
fn fold_catalog_names(tokens: Vec<Token>) -> Vec<Token> {
    const NAMES: &[&str] = &[
        "name", "table_name", "column_name", "constraint_name", "routine_name", "specific_name", "type_desc",
    ];
    let is_name = |t: &Token| t.ident().is_some_and(|n| NAMES.iter().any(|k| n.eq_ignore_ascii_case(k)));
    let single = |t: &Token| matches!(t.tok, Tok::Str(_) | Tok::UserVar(_) | Tok::Param(_));
    let mut out: Vec<Token> = Vec::with_capacity(tokens.len() + 8);
    let mut i = 0;
    while i < tokens.len() {
        // `[q.]name <op> value`
        let (start, end) = if is_name(&tokens[i]) {
            (i, i + 1)
        } else {
            out.push(tokens[i].clone());
            i += 1;
            continue;
        };
        let qualified = out.last().is_some_and(|t| t.is_op(".")) && out.len() >= 2;
        let op = tokens.get(end);
        let compares = op.is_some_and(|o| o.is_op("=") || o.is_op("<>") || o.is_op("!=") || o.is_word("LIKE"));
        let like = op.is_some_and(|o| o.is_word("LIKE"));
        let literal = tokens.get(end + 1).is_some_and(|t| matches!(t.tok, Tok::Str(_)));
        // LIKE takes no call on its pattern side: only a literal pattern,
        // lowercased here, folds.
        if compares
            && (literal || !like)
            && tokens.get(end + 1).is_some_and(single)
            && !tokens.get(end + 2).is_some_and(|t| t.is_op("."))
        {
            // The qualifier already written goes inside the call.
            let mut left: Vec<Token> = Vec::new();
            if qualified {
                let dot = out.pop().unwrap();
                let q = out.pop().unwrap();
                left.push(q);
                left.push(dot);
            }
            left.extend(tokens[start..end].iter().cloned());
            let mut call = Token::raw("lower");
            call.space = left.first().is_some_and(|t| t.space);
            out.push(call);
            let mut open = Token::op("(");
            open.space = false;
            out.push(open);
            for (k, t) in left.into_iter().enumerate() {
                let mut t = t;
                if k == 0 {
                    t.space = false;
                }
                out.push(t);
            }
            out.push(Token::op(")"));
            out.push(tokens[end].clone());
            let mut value = tokens[end + 1].clone();
            if let Tok::Str(text) = &mut value.tok {
                *text = String::from_utf8_lossy(text).to_lowercase().into_bytes();
                out.push(value);
            } else {
                out.push(Token::raw("lower"));
                let mut open = Token::op("(");
                open.space = false;
                out.push(open);
                value.space = false;
                out.push(value);
                out.push(Token::op(")"));
            }
            i = end + 2;
            continue;
        }
        out.push(tokens[i].clone());
        i += 1;
    }
    out
}

/// The name an unaliased expression item is given, which the front end
/// sends as none (`conn::exchange`). One that must be found again among the
/// columns has a letter and a number behind it: the engine numbers its own
/// unnamed columns and describes `?column?1` as `?column?`.
const BLANK_NAME: &str = "?column?";

/// The type of the binary a select item is, when SQL Server declares a
/// length: `CAST(x AS varbinary(n))` and `CONVERT(varbinary(n), x)` (30 with
/// no length, as SQL Server's CAST), `binary(n)` (fixed: padded with zero
/// bytes), HASHBYTES (varbinary(8000)), a `0x…` literal (its bytes). `None`
/// for max and anything else.
fn binary_length(expr: &[Token]) -> Option<super::tds::ColType> {
    use super::tds::ColType;
    let whole_call = |name: &str| {
        expr.len() > 2 && expr[0].is_word(name) && expr[1].is_op("(") && matching_paren(expr, 1) == Some(expr.len() - 1)
    };
    // `varbinary`, `varbinary(n)`, `varbinary(max)`, `binary(n)` at `at`,
    // within `end`.
    let declared = |at: usize, end: usize| -> Option<ColType> {
        let t = expr.get(at)?;
        let fixed = t.is_word("BINARY");
        if !(fixed || t.is_word("VARBINARY")) {
            return None;
        }
        let n = if at + 1 >= end || !expr[at + 1].is_op("(") {
            // `binary` alone is binary(1) in a declaration, binary(30) in a
            // CAST; both as SQL Server's CAST.
            30
        } else {
            match &expr.get(at + 2)?.tok {
                Tok::Num(n) => n.parse::<u16>().ok().filter(|n| (1..=8000).contains(n))?,
                _ => return None,
            }
        };
        Some(if fixed { ColType::Binary(n) } else { ColType::VarBinary(n) })
    };
    if let [t] = expr {
        return match &t.tok {
            Tok::Hex(b) if !b.is_empty() && b.len() <= 8000 => Some(ColType::VarBinary(b.len() as u16)),
            _ => None,
        };
    }
    if whole_call("HASHBYTES") {
        return Some(ColType::VarBinary(8000));
    }
    let end = expr.len() - 1;
    if whole_call("CONVERT") {
        return declared(2, end);
    }
    if whole_call("CAST") {
        let mut depth = 0usize;
        for k in 2..end {
            let t = &expr[k];
            if t.is_op("(") {
                depth += 1;
            } else if t.is_op(")") {
                depth = depth.saturating_sub(1);
            } else if depth == 0 && t.is_word("AS") {
                return declared(k + 1, end);
            }
        }
    }
    None
}

/// Whether a select item is a (qualified) column, or a `*`.
fn is_column_reference(item: &[Token]) -> bool {
    if item.last().is_some_and(|t| t.is_op("*")) {
        return true;
    }
    item.len() % 2 == 1
        && item.iter().enumerate().all(|(k, t)| {
            if k % 2 == 1 {
                t.is_op(".")
            } else {
                matches!(t.tok, Tok::Word(_) | Tok::Quoted(_)) && !t.is_word("NULL") && !t.is_word("TRUE") && !t.is_word("FALSE")
            }
        })
}

fn implicit_name(_sql: &str, item: &[Token]) -> Option<String> {
    if item.last().is_some_and(|t| t.is_op("*")) {
        return None;
    }
    let is_column = item.len() % 2 == 1
        && item.iter().enumerate().all(|(k, t)| {
            if k % 2 == 1 {
                t.is_op(".")
            } else {
                matches!(t.tok, Tok::Word(_) | Tok::Quoted(_))
            }
        });
    if is_column {
        let name = item.last()?.ident()?.to_string();
        if name == name.to_lowercase() {
            return None;
        }
        return Some(name);
    }
    None
}

/// `OUTPUT INSERTED.a, DELETED.b` as a RETURNING list.
fn output_clause(
    tokens: &[Token],
    at: usize,
    end: usize,
    deleted_ok: bool,
    cx: &mut Cx,
) -> Result<Vec<Token>, TsqlError> {
    let mut items = Vec::new();
    for part in split_commas(&tokens[at + 1..end]) {
        if part.iter().any(|t| t.is_word("INTO")) {
            return Err(TsqlError::unsupported("OUTPUT … INTO"));
        }
        let mut cleaned = Vec::new();
        let mut k = 0;
        while k < part.len() {
            let t = &part[k];
            if let Some(w) = t.ident() {
                let lw = w.to_ascii_lowercase();
                if (lw == "inserted" || lw == "deleted")
                    && part.get(k + 1).is_some_and(|d| d.is_op("."))
                {
                    if lw == "deleted" && !deleted_ok {
                        return Err(TsqlError::unsupported("OUTPUT DELETED in an UPDATE"));
                    }
                    k += 2;
                    continue;
                }
            }
            cleaned.push(t.clone());
            k += 1;
        }
        let (expr, alias) = split_alias(&cleaned);
        let name = alias.or_else(|| expr.last().and_then(|t| t.ident()).map(str::to_string));
        let mut item = rewrite_expr(expr, cx)?;
        if let Some(n) = name {
            if n != "*" {
                item.push(Token::word("AS"));
                item.push(Token::raw(quote_ident(&n)));
            }
        }
        items.push(item);
    }
    let mut out = vec![Token::word("RETURNING")];
    for (k, item) in items.into_iter().enumerate() {
        if k > 0 {
            out.push(Token::op(","));
        }
        out.extend(item);
    }
    Ok(out)
}

/// Whether a sort key is a column (`c`, `q.c`) of one of `relations`
/// declared NOT NULL: its NULL placement can change nothing.
fn key_not_null(key: &[Token], relations: &[(String, Option<String>)], env: &dyn Env) -> bool {
    // A name as written, or as an output's alias (`"G"`, raw).
    let name_of = |t: &Token| -> Option<String> {
        match &t.tok {
            Tok::Raw(r) if r.len() > 2 && r.starts_with('"') && r.ends_with('"') => Some(r[1..r.len() - 1].replace("\"\"", "\"")),
            _ => t.ident().map(str::to_string),
        }
    };
    let (qualifier, name) = match key {
        [c] => (None, name_of(c)),
        [q, d, c] if d.is_op(".") => (name_of(q).map(|q| q.to_lowercase()), name_of(c)),
        _ => return false,
    };
    let Some(name) = name.map(|n| n.to_lowercase()) else { return false };
    let mut found = relations.iter().filter(|(l, _)| qualifier.as_ref().is_none_or(|q| q == l)).filter_map(|(_, table)| {
        let view = env.database().schema_view(&name_key(table.as_deref()?))?;
        let fields = &view.schema().fields;
        fields.iter().find(|f| !f.is_deleted && f.name == name)?;
        let flag = crate::core::rql::nullable::flag_column_name(&name);
        Some(!fields.iter().any(|f| !f.is_deleted && f.name == flag))
    });
    match (found.next(), found.next()) {
        (Some(not_null), None) => not_null,
        _ => false,
    }
}

/// Every ORDER BY in `tokens` (a statement's, a window's, a
/// `WITHIN GROUP`'s, at any depth) sorting NULLs as SQL Server does: first
/// ascending, last descending (NULL is its least value), where the engine,
/// as PostgreSQL, puts them last ascending. A term naming where its NULLs
/// go is left as written.
fn sql_server_null_order(tokens: Vec<Token>, not_null: &dyn Fn(&[Token]) -> bool) -> Vec<Token> {
    if !tokens.iter().any(|t| t.is_word("ORDER")) {
        return tokens;
    }
    let mut out: Vec<Token> = Vec::with_capacity(tokens.len() + 8);
    let mut i = 0;
    while i < tokens.len() {
        if !(tokens[i].is_word("ORDER") && kw(&tokens, i + 1, "BY")) {
            out.push(tokens[i].clone());
            i += 1;
            continue;
        }
        let order_at = out.len();
        out.push(tokens[i].clone());
        out.push(tokens[i + 1].clone());
        // The list: to a clause word or the closing parenthesis at its
        // depth.
        let mut j = i + 2;
        let mut depth = 0i32;
        let mut term: Vec<Token> = Vec::new();
        let mut emitted = 0usize;
        let flush = |term: &mut Vec<Token>, out: &mut Vec<Token>, emitted: &mut usize| {
            if term.is_empty() {
                return;
            }
            // `ORDER BY (SELECT 0)`, `(SELECT NULL)`, `(SELECT CAST(0 AS
            // integer))`: Hibernate's SQL Server paging idiom, a constant
            // that sorts nothing. Kept, the engine read its value as a
            // select-list position (42P10 "position 0").
            if constant_sort_key(term) {
                term.clear();
                return;
            }
            if *emitted > 0 {
                out.push(Token::op(","));
            }
            *emitted += 1;
            let named = term.iter().any(|t| t.is_word("NULLS"));
            let descending = term.last().is_some_and(|t| t.is_word("DESC"));
            // A key that cannot be NULL needs no placement, and keeps the
            // scan's own sort (and its LIMIT): a placement sorts after it.
            let key = match term.last() {
                Some(t) if t.is_word("ASC") || t.is_word("DESC") => &term[..term.len() - 1],
                _ => &term[..],
            };
            let named = named || not_null(key);
            out.append(term);
            if !named {
                out.push(Token::word("NULLS"));
                out.push(Token::word(if descending { "LAST" } else { "FIRST" }));
            }
        };
        while j < tokens.len() {
            let t = &tokens[j];
            if t.is_op("(") {
                depth += 1;
            } else if t.is_op(")") {
                if depth == 0 {
                    break;
                }
                depth -= 1;
            } else if depth == 0
                && (t.is_op(",") || t.upper().is_some_and(|w| {
                    matches!(w.as_str(), "OFFSET" | "FETCH" | "FOR" | "OPTION" | "UNION" | "EXCEPT" | "INTERSECT" | "ROWS" | "RANGE" | "LIMIT")
                }))
            {
                flush(&mut term, &mut out, &mut emitted);
                if !t.is_op(",") {
                    break;
                }
                j += 1;
                continue;
            }
            term.push(t.clone());
            j += 1;
        }
        flush(&mut term, &mut out, &mut emitted);
        // Every term a constant: no ORDER BY at all.
        if emitted == 0 {
            out.truncate(order_at);
        }
        i = j;
    }
    out
}

/// A sort term that is a constant scalar subquery (`(SELECT 0)`, `(SELECT
/// NULL)`, `(SELECT CAST(0 AS integer))`, with ASC / DESC / NULLS): it puts
/// every row level.
fn constant_sort_key(term: &[Token]) -> bool {
    let mut end = term.len();
    while end > 0 && ["ASC", "DESC", "NULLS", "FIRST", "LAST"].iter().any(|w| term[end - 1].is_word(w)) {
        end -= 1;
    }
    let key = &term[..end];
    if key.len() < 4 || !key[0].is_op("(") || !key[key.len() - 1].is_op(")") || !key[1].is_word("SELECT") {
        return false;
    }
    if matching_paren(key, 0) != Some(key.len() - 1) {
        return false;
    }
    let inner = &key[2..key.len() - 1];
    let literal = |t: &Token| matches!(t.tok, Tok::Num(_) | Tok::Str(_)) || t.is_word("NULL");
    match inner {
        [t] => literal(t),
        [cast, open, rest @ ..] if (cast.is_word("CAST") || cast.is_word("CONVERT")) && open.is_op("(") => {
            // Literals, the AS, and the type name right after it: no column.
            rest.last().is_some_and(|t| t.is_op(")"))
                && rest.iter().enumerate().all(|(k, t)| match &t.tok {
                    Tok::Word(_) | Tok::Quoted(_) => {
                        t.is_word("AS") || t.is_word("NULL") || k.checked_sub(1).is_some_and(|p| rest[p].is_word("AS"))
                    }
                    _ => true,
                })
                && rest.iter().any(literal)
        }
        _ => false,
    }
}

/// SQL Server's decimal result type of an expression over decimals, by its
/// rules: COALESCE / ISNULL / CASE / IIF take precision max(s) + max(p - s)
/// and scale max(s); `+` and `-` one digit more; `*` p1 + p2 + 1 and
/// s1 + s2; SUM (38, s); AVG (38, max(s, 6)); CAST its declared type; a
/// literal its own digits (`0.0` is numeric(1,1)); a column its declared
/// type; integers as decimals of their width. Past 38 digits the scale
/// gives way, not below 6. `None` for what this does not type (division,
/// floats, text, an undeclared numeric), and for what has no fraction.
/// The engine types `COALESCE(c, 0.0)` by its values: a decimal(18,6) 0
/// went to the client as 0.0 where SQL Server sends 0.000000.
fn decimal_type(expr: &[Token], cx: &Cx) -> Option<(u32, u32)> {
    let t = decimal_type_of(expr, cx)?;
    // A cast in a value position; a CASE's WHEN condition is not one:
    // `CASE WHEN CAST(b AS binary(4)) = 0x… THEN 1 ELSE 0 END` is an int
    // in SQL Server, and was sent as numeric(1,0) (a .NET GetInt32 throws).
    let mut condition_depth: Vec<i32> = Vec::new();
    let mut depth = 0i32;
    let mut cast = false;
    for x in expr {
        if x.is_op("(") {
            depth += 1;
        } else if x.is_op(")") {
            depth -= 1;
        } else if x.is_word("WHEN") {
            condition_depth.push(depth);
        } else if x.is_word("THEN") && condition_depth.last() == Some(&depth) {
            condition_depth.pop();
        } else if condition_depth.is_empty() && (x.is_word("CAST") || x.is_word("CONVERT")) {
            cast = true;
        }
    }
    (t.1 > 0 || cast).then_some(t)
}

fn decimal_type_of(expr: &[Token], cx: &Cx) -> Option<(u32, u32)> {
    crate::core::stack_limit::must();
    use crate::core::db_type::DbType as D;
    let fit = |p: u32, s: u32| -> (u32, u32) {
        if p <= 38 {
            (p.max(1), s)
        } else {
            let int = p.saturating_sub(s);
            (38, (38u32.saturating_sub(int)).max(s.min(6)).min(s))
        }
    };
    let union = |a: (u32, u32), b: (u32, u32)| -> (u32, u32) {
        let s = a.1.max(b.1);
        fit(s + a.0.saturating_sub(a.1).max(b.0.saturating_sub(b.1)), s)
    };
    // Parentheses around the whole.
    if expr.first().is_some_and(|t| t.is_op("(")) && matching_paren(expr, 0) == Some(expr.len() - 1) {
        return decimal_type_of(&expr[1..expr.len() - 1], cx);
    }
    // `a + b`, `a - b`, `a * b` at the top level (the last one binds
    // loosest; a lone leading sign is the operand's).
    let mut depth = 0i32;
    let mut split: Option<(usize, String)> = None;
    for (k, t) in expr.iter().enumerate() {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 0 && k > 0 {
            if let Tok::Op(o) = &t.tok {
                if matches!(o.as_str(), "+" | "-") && !matches!(&expr[k - 1].tok, Tok::Op(_)) {
                    split = Some((k, o.clone()));
                } else if matches!(o.as_str(), "*" | "/" | "%") && split.as_ref().is_none_or(|(_, so)| !matches!(so.as_str(), "+" | "-")) {
                    split = Some((k, o.clone()));
                }
            }
        }
    }
    if let Some((k, op)) = split {
        let (a, b) = (decimal_type_of(&expr[..k], cx)?, decimal_type_of(&expr[k + 1..], cx)?);
        return match op.as_str() {
            "+" | "-" => {
                let s = a.1.max(b.1);
                Some(fit(s + a.0.saturating_sub(a.1).max(b.0.saturating_sub(b.1)) + 1, s))
            }
            "*" => Some(fit(a.0 + b.0 + 1, a.1 + b.1)),
            _ => None,
        };
    }
    if let [sign, rest @ ..] = expr {
        if sign.is_op("-") || sign.is_op("+") {
            return decimal_type_of(rest, cx);
        }
    }
    match expr {
        [t] => match &t.tok {
            Tok::Num(n) => {
                let n = n.trim_start_matches(['+', '-']);
                if n.contains(['e', 'E']) {
                    return None;
                }
                let (int, frac) = n.split_once('.').unwrap_or((n, ""));
                let int = int.trim_start_matches('0');
                let s = frac.len() as u32;
                Some(fit(((int.len() as u32) + s).max(s).max(1), s))
            }
            Tok::Word(w) if w.eq_ignore_ascii_case("NULL") => None,
            _ => column_decimal_type(expr, cx),
        },
        [_, d, _] if d.is_op(".") => column_decimal_type(expr, cx),
        [name, open, ..] if open.is_op("(") && matching_paren(expr, 1) == Some(expr.len() - 1) => {
            let f = name.upper()?;
            let inner = &expr[2..expr.len() - 1];
            match f.as_str() {
                "COALESCE" | "ISNULL" => {
                    let mut acc: Option<(u32, u32)> = None;
                    for a in split_commas(inner) {
                        if a.len() == 1 && a[0].is_word("NULL") {
                            continue;
                        }
                        let t = decimal_type_of(&a, cx)?;
                        acc = Some(acc.map_or(t, |x| union(x, t)));
                    }
                    acc
                }
                "IIF" => {
                    let args = split_commas(inner);
                    let [_, a, b] = args.as_slice() else { return None };
                    Some(union(decimal_type_of(a, cx)?, decimal_type_of(b, cx)?))
                }
                // Over an integer column an int (`integer_column`), not a
                // decimal.
                "SUM" | "AVG" if integer_column(inner, cx) => None,
                "SUM" => decimal_type_of(inner, cx).map(|(_, s)| (38, s)),
                "AVG" => decimal_type_of(inner, cx).map(|(_, s)| (38, s.max(6))),
                "MIN" | "MAX" | "ABS" => decimal_type_of(inner, cx),
                "CAST" => {
                    let at = find_top(inner, 0, &["AS"])?;
                    declared_decimal(&inner[at + 1..])
                }
                "CONVERT" => declared_decimal(split_commas(inner).first()?),
                _ => None,
            }
        }
        [case, ..] if case.is_word("CASE") && expr.last().is_some_and(|t| t.is_word("END")) => {
            // Each THEN's and the ELSE's value.
            let mut acc: Option<(u32, u32)> = None;
            let mut depth = 0i32;
            let mut start: Option<usize> = None;
            for (k, t) in expr.iter().enumerate() {
                if t.is_op("(") {
                    depth += 1;
                } else if t.is_op(")") {
                    depth -= 1;
                }
                if depth != 0 {
                    continue;
                }
                let ends = t.is_word("WHEN") || t.is_word("ELSE") || t.is_word("END");
                if let (true, Some(st)) = (ends, start) {
                    let value = &expr[st..k];
                    if !(value.len() == 1 && value[0].is_word("NULL")) {
                        let v = decimal_type_of(value, cx)?;
                        acc = Some(acc.map_or(v, |x| union(x, v)));
                    }
                    start = None;
                }
                if t.is_word("THEN") || t.is_word("ELSE") {
                    start = Some(k + 1);
                }
            }
            acc
        }
        _ => None,
    }
    .filter(|_| true)
    .or_else(|| {
        let _ = D::DECIMAL;
        None
    })
}

/// A written decimal type (`decimal(18,6)`, `numeric(10)`, `money`): its
/// precision and scale.
fn declared_decimal(ty: &[Token]) -> Option<(u32, u32)> {
    let name = ty.first()?.upper()?;
    let args: Vec<u32> = if ty.get(1).is_some_and(|t| t.is_op("(")) {
        let close = matching_paren(ty, 1)?;
        split_commas(&ty[2..close])
            .iter()
            .map(|a| render_text(a).trim().parse::<u32>().ok())
            .collect::<Option<Vec<_>>>()?
    } else {
        Vec::new()
    };
    match name.as_str() {
        "DECIMAL" | "NUMERIC" | "DEC" => Some((*args.first().unwrap_or(&18), *args.get(1).unwrap_or(&0))),
        "MONEY" => Some((19, 4)),
        "SMALLMONEY" => Some((10, 4)),
        _ => None,
    }
}

/// A column operand's decimal type among the current SELECT's relations:
/// a declared numeric's, or an integer's as a decimal of its width.
fn column_decimal_type(arg: &[Token], cx: &Cx) -> Option<(u32, u32)> {
    use crate::core::db_type::DbType as D;
    let (qualifier, name) = match arg {
        [c] => (None, c.ident()),
        [q, d, c] if d.is_op(".") => (q.ident().map(str::to_lowercase), c.ident()),
        _ => return None,
    };
    let name = name?.to_lowercase();
    let mut found = cx.relations.iter().filter(|(l, _)| qualifier.as_ref().is_none_or(|q| q == l)).filter_map(|(_, t)| {
        let view = cx.env.database().schema_view(&name_key(t.as_deref()?))?;
        let schema = view.schema();
        let f = schema.fields.iter().find(|f| !f.is_deleted && f.name == name)?;
        Some(match f.db_type {
            D::DECIMAL => {
                let p = crate::core::rql::type_modifier::precision_of(&name, &schema.type_modifiers)?;
                (p, f.scale.unwrap_or(crate::core::value_codec::DECIMAL_SCALE))
            }
            D::I8 | D::U8 => (3, 0),
            D::I16 => (5, 0),
            D::I32 | D::U16 => (10, 0),
            D::I64 | D::U32 => (19, 0),
            _ => return None,
        })
    });
    match (found.next(), found.next()) {
        (Some(t), None) => Some(t),
        _ => None,
    }
}

/// Whether SQL Server sums and averages `arg` (an aggregate's argument) as a
/// whole number ([`integer_column_type`]).
fn integer_column(arg: &[Token], cx: &Cx) -> bool {
    integer_column_type(arg, cx).is_some()
}

/// What the values of a `CASE` or a call in [`blanks_as_numbers`] are.
struct Branches {
    /// Its first token.
    from: usize,
    case: bool,
    /// `ISNULL`, whose type is its first argument's.
    isnull: bool,
    /// `IIF` or `CHOOSE`, whose first argument is no value of it.
    chooses: bool,
    /// None of its values is looked at: another call, or parentheses.
    other: bool,
    /// It is in a condition or a cast, where a parameter's NULL has no type.
    skip: bool,
    /// Between a `CASE`'s WHEN and THEN.
    when: bool,
    commas: usize,
    blanks: Vec<usize>,
    number: bool,
}

/// A string of no characters, or of blanks alone.
fn blank(t: &Token) -> bool {
    matches!(&t.tok, Tok::Str(s) if s.iter().all(|b| *b == b' '))
}

/// `expr`, a select item, with each blank string that stands for a number's
/// parameter or variable (`ISNULL(@p, '')`, `CASE … THEN @p ELSE '' END`)
/// as the 0 SQL Server reads it as: such a value is of the parameter's type,
/// and the engine refuses '' as a number once it is the one chosen.
///
/// Not one declared decimal: SQL Server too refuses the blank there.
fn blanks_as_numbers(mut expr: Vec<Token>, cx: &Cx) -> Vec<Token> {
    let parameter = |t: &Token| {
        matches!(&t.tok, Tok::UserVar(p) if cx.env.declared_type(p).is_some_and(|ty| {
            number_type(&ty).is_some() && !["DECIMAL", "NUMERIC", "DEC"].iter().any(|d| ty[0].is_word(d))
        }))
    };
    if !expr.iter().any(blank) || !expr.iter().any(parameter) {
        return expr;
    }
    // Whether the tokens `from..=to` are the whole of one of `b`'s values.
    let is_value = |b: &Branches, from: usize, to: usize| {
        let (Some(before), Some(after)) = (from.checked_sub(1).map(|k| &expr[k]), expr.get(to + 1)) else { return false };
        if b.other {
            false
        } else if b.case {
            (before.is_word("THEN") || before.is_word("ELSE")) && ["WHEN", "ELSE", "END"].iter().any(|w| after.is_word(w))
        } else {
            !(b.chooses && b.commas == 0) && (before.is_op("(") || before.is_op(",")) && (after.is_op(",") || after.is_op(")"))
        }
    };
    let mut zeros: Vec<usize> = Vec::new();
    let mut open: Vec<Branches> = Vec::new();
    let mut i = 0;
    while i < expr.len() {
        let t = &expr[i];
        let case = t.is_word("CASE");
        if case || t.is_op("(") {
            // A subquery's own list is rewritten by itself.
            if !case && (kw(&expr, i + 1, "SELECT") || kw(&expr, i + 1, "WITH")) {
                match matching_paren(&expr, i) {
                    Some(close) => i = close + 1,
                    None => return expr,
                }
                continue;
            }
            let called = if case { None } else { i.checked_sub(1).and_then(|k| expr[k].upper()) };
            let called = called.as_deref().unwrap_or_default();
            let isnull = called == "ISNULL";
            let chooses = matches!(called, "IIF" | "CHOOSE");
            let skip = matches!(called, "CAST" | "CONVERT" | "TRY_CAST" | "TRY_CONVERT")
                || open.last().is_some_and(|b| b.skip || b.when || (b.chooses && b.commas == 0));
            open.push(Branches {
                from: if called.is_empty() { i } else { i - 1 },
                case,
                isnull,
                chooses,
                other: !(case || isnull || chooses || called == "COALESCE"),
                skip,
                when: false,
                commas: 0,
                blanks: Vec::new(),
                number: false,
            });
        } else if t.is_op(")") || (t.is_word("END") && open.last().is_some_and(|b| b.case)) {
            let Some(done) = open.pop() else { return expr };
            if done.number && !done.skip && !beside_a_string(&expr, done.from, i, cx) {
                zeros.extend(done.blanks);
            }
            if done.number && open.last().is_some_and(|b| is_value(b, done.from, i)) {
                open.last_mut().expect("just seen").number = true;
            }
        } else if let Some(b) = open.last_mut() {
            if t.is_op(",") {
                b.commas += 1;
            } else if b.case && (t.is_word("WHEN") || t.is_word("THEN")) {
                b.when = t.is_word("WHEN");
            } else if is_value(b, i, i) {
                if parameter(t) {
                    b.number = true;
                } else if blank(t) && !(b.isnull && b.commas == 0) {
                    b.blanks.push(i);
                }
            }
        }
        i += 1;
    }
    for k in zeros {
        expr[k].tok = Tok::Num("0".into());
    }
    expr
}

/// Whether `+` joins the operand `tokens[from..=to]` to a string: SQL Server
/// refuses the pair, and here it is a concatenation.
fn beside_a_string(tokens: &[Token], from: usize, to: usize, cx: &Cx) -> bool {
    let before = from >= 2
        && tokens[from - 1].is_op("+")
        && operand_start(tokens, from - 2).is_some_and(|start| stringish(tokens, start, from - 2, cx));
    before
        || tokens.get(to + 1).is_some_and(|t| t.is_op("+"))
            && operand_end(tokens, to + 2).is_some_and(|end| stringish(tokens, to + 2, end, cx))
}

/// The whole-number type the parameter or variable `name` is declared.
fn whole_parameter(name: &str, cx: &Cx) -> Option<&'static str> {
    let ty = cx.env.declared_type(name)?.first()?.upper()?;
    ["TINYINT", "SMALLINT", "INT", "INTEGER", "BIGINT"].into_iter().find(|t| *t == ty)
}

/// The SQL Server result type of SUM / AVG over `arg` when it is one
/// integer column, parameter or conversion (`CAST(x AS int)`): `integer` for
/// tinyint, smallint and int, `bigint` for a bigint.
fn integer_column_type(arg: &[Token], cx: &Cx) -> Option<&'static str> {
    use crate::core::db_type::DbType as D;
    if let [Token { tok: Tok::UserVar(name), .. }] = arg {
        return whole_parameter(name, cx).map(|t| if t == "BIGINT" { "bigint" } else { "integer" });
    }
    if let [name, open, inner @ .., _] = arg
        && open.is_op("(")
        && matching_paren(arg, 1) == Some(arg.len() - 1)
    {
        let ty = match name.upper()?.as_str() {
            "CAST" | "TRY_CAST" => &inner[find_top(inner, 0, &["AS"])? + 1..],
            "CONVERT" | "TRY_CONVERT" => inner,
            _ => return None,
        };
        return match number_type(ty)?.0 {
            "bigint" => Some("bigint"),
            "integer" | "smallint" => Some("integer"),
            _ => None,
        };
    }
    let (qualifier, name) = match arg {
        [c] => (None, c.ident()),
        [q, d, c] if d.is_op(".") => (q.ident().map(str::to_lowercase), c.ident()),
        _ => return None,
    };
    let name = name?.to_lowercase();
    let mut found = cx.relations.iter().filter(|(l, _)| qualifier.as_ref().is_none_or(|q| q == l)).filter_map(|(_, t)| {
        let view = cx.env.database().schema_view(&name_key(t.as_deref()?))?;
        view.schema().fields.iter().find(|f| !f.is_deleted && f.name == name).map(|f| f.db_type.clone())
    });
    match (found.next(), found.next()) {
        (Some(D::I8 | D::I16 | D::I32 | D::U8 | D::U16), None) => Some("integer"),
        (Some(D::I64 | D::U32), None) => Some("bigint"),
        _ => None,
    }
}

/// The relations a SELECT's FROM clause (from `at`, its FROM) reads: each
/// one's label (alias, else name) and, for a table, its name; a derived
/// table's or a function's is `None`.
fn from_relations(tokens: &[Token], at: usize) -> Vec<(String, Option<String>)> {
    if !kw(tokens, at, "FROM") {
        return Vec::new();
    }
    let end = find_top(tokens, at + 1, &["WHERE", "GROUP", "HAVING", "ORDER", "UNION", "EXCEPT", "INTERSECT", "OPTION", "FOR", "OFFSET", "WINDOW"])
        .unwrap_or(tokens.len());
    let from = &tokens[at + 1..end];
    let mut out = Vec::new();
    let mut k = 0;
    while k < from.len() {
        // Past joins' words and conditions to the next relation.
        let t = &from[k];
        if t.is_op(",") || t.is_word("JOIN") || t.is_word("APPLY") {
            k += 1;
            continue;
        }
        if t.is_word("ON") {
            k = find_top(from, k + 1, &["JOIN", "CROSS", "OUTER", "INNER", "LEFT", "RIGHT", "FULL"])
                .or_else(|| (k + 1..from.len()).find(|&j| from[j].is_op(",")))
                .unwrap_or(from.len());
            continue;
        }
        if matches!(t.upper().as_deref(), Some("INNER" | "LEFT" | "RIGHT" | "FULL" | "CROSS" | "OUTER" | "LATERAL")) {
            k += 1;
            continue;
        }
        let (table, after) = if t.is_op("(") {
            let Some(close) = matching_paren(from, k) else { break };
            (None, close + 1)
        } else if let Some((name, after)) = table_name_at(from, k) {
            if from.get(after).is_some_and(|p| p.is_op("(")) {
                // A function: `f(…) AS x`.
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
        if kw(from, j, "WITH") && from.get(j + 1).is_some_and(|p| p.is_op("(")) {
            j = matching_paren(from, j + 1).map_or(from.len(), |c| c + 1);
        }
        if kw(from, j, "AS") {
            j += 1;
        }
        let alias = from.get(j).filter(|a| a.ident().is_some() && !is_clause_word(a) && !a.is_word("ON")).and_then(|a| a.ident());
        let label = alias.map(str::to_lowercase).or_else(|| table.clone()).unwrap_or_default();
        out.push((label, table));
        k = if alias.is_some() { j + 1 } else { j };
    }
    out
}

/// A select list's items with each column keeping a 100 ns digit read
/// whole: `q.c` as `__rdb_t7_text(q.c, coalesce(q.__t7_c, 0))` under its name, which
/// the session sends as `datetime2(7)` ([`Forward::ticks`]); a `*` over
/// such a table spelled out. Unchanged where nothing reads one.
fn read_ticks_whole(items: Vec<Vec<Token>>, tokens: &[Token], from: usize, project: bool, cx: &mut Cx) -> Result<Vec<Vec<Token>>, TsqlError> {
    let relations = from_relations(tokens, from);
    let ticks = tick_scope(&relations, cx);
    if ticks.is_empty() {
        return Ok(items);
    }
    let sql_server = |ty: &str| match ty {
        "timestamptz" => "datetimeoffset",
        "time" => "time",
        _ => "datetime2",
    };
    // `*`, `q.*`: the relation's columns spelled out, when every relation
    // it covers is a table, then read as any column is.
    let mut expanded: Vec<Vec<Token>> = Vec::with_capacity(items.len());
    for item in items {
        let star = item.last().is_some_and(|t| t.is_op("*"));
        if star {
            let qualifier = (item.len() == 3).then(|| item[0].ident().map(str::to_lowercase)).flatten();
            let covered: Vec<&(String, Option<String>)> = relations
                .iter()
                .filter(|(l, _)| qualifier.as_ref().is_none_or(|q| q == l))
                .collect();
            if covered.iter().any(|(_, t)| t.is_none()) || covered.iter().all(|(l, _)| !ticks.iter().any(|(tl, _)| tl == l)) {
                expanded.push(item);
                continue;
            }
            for (label, table) in covered {
                let Some(view) = cx.env.database().schema_view(&name_key(table.as_deref().unwrap_or(""))) else { continue };
                for f in view.schema().fields.iter().filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name)) {
                    expanded.push(vec![Token::new(Tok::Quoted(label.clone())), Token::op("."), Token::new(Tok::Quoted(f.name.clone()))]);
                }
            }
            continue;
        }
        expanded.push(item);
    }
    let mut out = Vec::with_capacity(expanded.len());
    for item in expanded {
        let (expr, alias) = split_alias(&item);
        let column = (is_column_reference(&expr) && expr.len() <= 3).then(|| {
            let name = expr.last()?.ident()?.to_lowercase();
            let qualifier = (expr.len() == 3).then(|| expr[0].ident().map(str::to_lowercase)).flatten();
            let mut found = ticks.iter().filter(|(l, _)| qualifier.as_ref().is_none_or(|q| q == l)).filter_map(|(l, cols)| {
                cols.iter().find(|(c, _)| *c == name).map(|(c, ty)| (l.clone(), c.clone(), *ty))
            });
            let hit = found.next()?;
            // A bare name two relations have is not resolved here.
            (qualifier.is_some() || found.next().is_none()).then_some(hit)
        }).flatten();
        let Some((label, column, ty)) = column else {
            // `min(c)`, `max(c)`, `DATEADD(part, n, c)`, read whole.
            if project {
                if let Some(whole) = whole_time_item(&expr, &ticks) {
                    let (sql, ty) = whole;
                    let shown = alias.clone().unwrap_or_else(|| format!("{BLANK_NAME}t{}", cx.tick_outputs.len()));
                    cx.tick_outputs.push((shown.clone(), sql_server(ty)));
                    let mut rewritten = vec![Token::raw(render_text(&rewrite_expr(sql, cx)?))];
                    rewritten.push(Token::word("AS"));
                    rewritten.push(Token::new(Tok::Quoted(shown)));
                    out.push(rewritten);
                    continue;
                }
            }
            // Anything else: its comparisons and arguments read the digit.
            let mut item_tokens = tick_pass(expr, &ticks, cx)?;
            if let Some(a) = alias {
                item_tokens.push(Token::word("AS"));
                item_tokens.push(Token::new(Tok::Quoted(a)));
            }
            out.push(item_tokens);
            continue;
        };
        if !project {
            return Err(tick_refused(&column, "a subquery's select list"));
        }
        let shown = alias.clone().unwrap_or_else(|| {
            let table = relations.iter().find(|(l, _)| *l == label).and_then(|(_, t)| t.clone()).unwrap_or_default();
            cx.env.shown(&table, Some(&column)).unwrap_or_else(|| expr.last().and_then(|t| t.ident()).unwrap_or(&column).to_string())
        });
        let q = if expr.len() == 3 { format!("{}.", ident_sql(&label)) } else { String::new() };
        cx.tick_outputs.push((shown.clone(), sql_server(ty)));
        out.push(vec![
            // The digit is NULL in a row whose time came from the column's
            // DEFAULT, which fills the column alone: a 0, not a NULL time.
            Token::raw(format!("__rdb_t7_text({q}{}, coalesce({q}{}, 0))", ident_sql(&column), ident_sql(&tick_column(&column)))),
            Token::word("AS"),
            Token::new(Tok::Quoted(shown)),
        ]);
    }
    Ok(out)
}

/// A select item that is a time computed from one column keeping a 100 ns
/// digit and read whole: `min(c)` / `max(c)` (the least or greatest of its
/// seven-digit texts, which order as the times do) and `DATEADD(part, n,
/// c)` for a part of a microsecond or more (added to the microsecond the
/// value is in, its digit carried). Its tokens (with raw SQL inside) and
/// engine type.
fn whole_time_item(expr: &[Token], ticks: &TickScope) -> Option<(Vec<Token>, &'static str)> {
    let name = expr.first()?.upper()?;
    if !expr.get(1)?.is_op("(") || matching_paren(expr, 1)? != expr.len() - 1 {
        return None;
    }
    let args = split_commas(&expr[2..expr.len() - 1]);
    let column = |arg: &[Token]| -> Option<(Option<String>, String, &'static str)> {
        let (end, q, c, ty) = tick_operand(arg, 0, ticks)?;
        (end == arg.len()).then_some((q, c, ty))
    };
    let sql = |q: &Option<String>, c: &str| match q {
        Some(q) => format!("{}.{}", ident_sql(q), ident_sql(c)),
        None => ident_sql(c),
    };
    match (name.as_str(), args.as_slice()) {
        ("MIN" | "MAX", [arg]) => {
            let (q, c, ty) = column(arg)?;
            let d = sql(&q, &tick_column(&c));
            Some((vec![Token::raw(format!("{}(__rdb_t7_text({}, coalesce({d}, 0)))", name.to_lowercase(), sql(&q, &c)))], ty))
        }
        ("DATEADD", [part, n, arg]) => {
            let p = part.first()?.upper()?;
            if matches!(p.as_str(), "NANOSECOND" | "NS") {
                return None;
            }
            let (q, c, ty) = column(arg)?;
            let d = format!("coalesce({}, 0)", sql(&q, &tick_column(&c)));
            // The digit within the microsecond the value is in (0-9).
            let within = format!("(({d} % 10) + 10) % 10");
            let mut call = vec![Token::raw("__rdb_t7_text("), Token::word("DATEADD"), Token::op("(")];
            call.extend(part.iter().cloned());
            call.push(Token::op(","));
            call.extend(n.iter().cloned());
            call.push(Token::op(","));
            call.push(Token::raw(format!("__rdb_t7_floor({}, {d})", sql(&q, &c))));
            call.push(Token::op(")"));
            call.push(Token::raw(format!(", {within})")));
            Some((call, ty))
        }
        _ => None,
    }
}

/// A column operand at `at` (`c`, `q.c`) that keeps a 100 ns digit, among
/// `relations`: (its tokens' end, the relation's label as written or none,
/// the column, its engine type).
fn tick_operand(
    tokens: &[Token],
    at: usize,
    relations: &[(String, Vec<(String, &'static str)>)],
) -> Option<(usize, Option<String>, String, &'static str)> {
    let first = tokens.get(at)?;
    first.ident()?;
    if first.upper().is_some_and(|w| matches!(w.as_str(), "NULL" | "AND" | "OR" | "NOT")) {
        return None;
    }
    let (qualifier, name, end) = if tokens.get(at + 1).is_some_and(|d| d.is_op(".")) {
        (Some(first.ident()?.to_lowercase()), tokens.get(at + 2)?.ident()?.to_lowercase(), at + 3)
    } else {
        (None, first.ident()?.to_lowercase(), at + 1)
    };
    // Not a call, and not the middle of a longer name.
    if tokens.get(end).is_some_and(|t| t.is_op("(") || t.is_op(".")) || (at > 0 && tokens[at - 1].is_op(".")) {
        return None;
    }
    let mut found = relations
        .iter()
        .filter(|(l, _)| qualifier.as_ref().is_none_or(|q| q == l))
        .filter_map(|(l, cols)| cols.iter().find(|(c, _)| *c == name).map(|(c, ty)| (l.clone(), c.clone(), *ty)));
    let (label, column, ty) = found.next()?;
    if qualifier.is_none() && found.next().is_some() {
        return None;
    }
    Some((end, qualifier.map(|_| label), column, ty))
}

/// The end of the operand starting at `at`: one token, a call, or a
/// parenthesised expression.
fn tick_value_end(tokens: &[Token], at: usize) -> Option<usize> {
    let t = tokens.get(at)?;
    if t.is_op("(") {
        return matching_paren(tokens, at).map(|c| c + 1);
    }
    if t.is_word("CAST") || t.ident().is_some() && tokens.get(at + 1).is_some_and(|p| p.is_op("(")) {
        let open = at + 1;
        return matching_paren(tokens, open).map(|c| c + 1);
    }
    // `q.c`, `@p`, a literal.
    let mut end = at + 1;
    while tokens.get(end).is_some_and(|d| d.is_op(".")) && tokens.get(end + 1).is_some_and(|n| n.ident().is_some()) {
        end += 2;
    }
    Some(end)
}

/// The relations among `relations` with columns keeping a 100 ns digit:
/// each one's label and those columns.
type TickScope = Vec<(String, Vec<(String, &'static str)>)>;

fn tick_scope(relations: &[(String, Option<String>)], cx: &Cx) -> TickScope {
    relations
        .iter()
        .filter_map(|(label, table)| Some((label.clone(), tick_columns(cx.env, table.as_ref()?))))
        .filter(|(_, t)| !t.is_empty())
        .collect()
}

/// The refusal of a column keeping a 100 ns digit where its digit cannot
/// be read yet: an answer to the microsecond would differ from SQL
/// Server's with nothing to say so.
fn tick_refused(column: &str, what: &str) -> TsqlError {
    TsqlError::unsupported(format!(
        "{what} over column \"{}\", a datetime2(7)/datetimeoffset(7)/time(7) whose seventh digit it would not read",
        super::lex::decode_dots(column)
    ))
}

/// What a region of a SELECT, UPDATE or DELETE (its FROM and after, a
/// select item, a WHERE) does with the columns keeping a 100 ns digit in
/// `ticks`, made to read the digit: `c op v` (either way round) compares
/// the column, then the digits (`__rdb_t7_digit(v)` for a value, the other
/// column's digit for one); `[NOT] IN (…)` and `[NOT] BETWEEN` the same
/// way; ORDER BY and GROUP BY `c` take the digit next. A reference whose
/// digit matters and is not read here is refused (`tick_refused`), not
/// answered to the microsecond. A subquery is its own SELECT's.
fn tick_pass(rest: Vec<Token>, ticks: &TickScope, cx: &mut Cx) -> Result<Vec<Token>, TsqlError> {
    if ticks.is_empty() {
        return Ok(rest);
    }
    let column_sql = |q: &Option<String>, c: &str| match q {
        Some(q) => format!("{}.{}", ident_sql(q), ident_sql(c)),
        None => ident_sql(c),
    };
    // The ORDER BY and GROUP BY lists: their spans.
    let list_span = |word: &str| -> Option<(usize, usize)> {
        let at = find_top(&rest, 0, &[word]).filter(|&o| kw(&rest, o + 1, "BY"))?;
        let end = find_top(&rest, at + 2, &["HAVING", "ORDER", "UNION", "EXCEPT", "INTERSECT", "OPTION", "FOR", "OFFSET", "WINDOW"])
            .unwrap_or(rest.len());
        Some((at + 2, end))
    };
    let order = list_span("ORDER");
    let group = list_span("GROUP");
    let within = |span: Option<(usize, usize)>, i: usize| span.is_some_and(|(a, b)| i >= a && i < b);
    let compare_op = |t: Option<&Token>| -> Option<String> {
        match &t?.tok {
            Tok::Op(o) if matches!(o.as_str(), "=" | "<>" | "!=" | "<" | "<=" | ">" | ">=") => Some(o.clone()),
            _ => None,
        }
    };
    let boundary = |t: Option<&Token>| {
        t.is_none_or(|t| {
            t.is_op("(") || t.is_op(",")
                || t.upper().is_some_and(|w| matches!(w.as_str(), "AND" | "OR" | "NOT" | "WHERE" | "ON" | "HAVING" | "WHEN" | "THEN" | "ELSE"))
        })
    };
    let arithmetic = |t: Option<&Token>| t.is_some_and(|t| matches!(&t.tok, Tok::Op(o) if matches!(o.as_str(), "+" | "-" | "*" | "/" | "%" | "||")));
    // The SQL of `col op` the value at `v` (its tokens), digits included.
    let compare = |cx: &mut Cx, q: &Option<String>, column: &str, op: &str, v: &[Token], other: Option<(Option<String>, String)>| -> Result<String, TsqlError> {
        let col = column_sql(q, column);
        let mine = format!("coalesce({}, 0)", column_sql(q, &tick_column(column)));
        let (value, digit) = match other {
            Some((q2, c2)) => (column_sql(&q2, &c2), format!("coalesce({}, 0)", column_sql(&q2, &tick_column(&c2)))),
            None => {
                let value = render_text(&rewrite_expr(v.to_vec(), cx)?);
                let mut d = vec![Token::raw("coalesce(__rdb_t7_digit("), Token::op("(")];
                d.extend(v.iter().cloned());
                d.push(Token::op(")"));
                d.push(Token::raw("), 0)"));
                (value, render_text(&rewrite_expr(d, cx)?))
            }
        };
        Ok(match op {
            "=" => format!("({col} = {value} AND {mine} = {digit})"),
            "<>" | "!=" => format!("(NOT ({col} = {value} AND {mine} = {digit}))"),
            o => {
                let strict = &o[..1];
                format!("({col} {strict} {value} OR ({col} = {value} AND {mine} {o} {digit}))")
            }
        })
    };
    let mut out: Vec<Token> = Vec::with_capacity(rest.len() + 8);
    let mut i = 0;
    while i < rest.len() {
        // A subquery: rewritten as its own SELECT.
        if rest[i].is_op("(") && kw(&rest, i + 1, "SELECT") {
            let close = matching_paren(&rest, i).unwrap_or(rest.len() - 1);
            out.extend(rest[i..=close].iter().cloned());
            i = close + 1;
            continue;
        }
        let Some((end, q, column, _)) = tick_operand(&rest, i, ticks) else {
            // `v op c`: turned round.
            if boundary(i.checked_sub(1).map(|k| &rest[k])) && tick_operand(&rest, i, ticks).is_none() {
                if let Some(v_end) = tick_value_end(&rest, i).filter(|&e| e > i) {
                    if let (Some(op), Some((c_end, q, column, _))) = (compare_op(rest.get(v_end)), tick_operand(&rest, v_end + 1, ticks)) {
                        if !arithmetic(rest.get(c_end)) && !arithmetic(i.checked_sub(1).map(|k| &rest[k])) {
                            let flipped = match op.as_str() {
                                "<" => ">",
                                "<=" => ">=",
                                ">" => "<",
                                ">=" => "<=",
                                o => o,
                            };
                            let v = rest[i..v_end].to_vec();
                            out.push(Token::raw(compare(cx, &q, &column, flipped, &v, None)?));
                            i = c_end;
                            continue;
                        }
                    }
                }
            }
            out.push(rest[i].clone());
            i += 1;
            continue;
        };
        let digit = column_sql(&q, &tick_column(&column));
        // ORDER BY / GROUP BY `c`: the digit next.
        let mut after_dir = if within(order, i) && (kw(&rest, end, "ASC") || kw(&rest, end, "DESC")) { end + 1 } else { end };
        // SQL Server's null order, written in already where this query is
        // a derived table (`sql_server_null_order` ran over the outer
        // query's tail, this one included): part of the term.
        if within(order, i) && kw(&rest, after_dir, "NULLS") && (kw(&rest, after_dir + 1, "FIRST") || kw(&rest, after_dir + 1, "LAST")) {
            after_dir += 2;
        }
        let whole_term = rest.get(after_dir).is_none_or(|t| t.is_op(",") || is_clause_word(t))
            && (kw(&rest, i.saturating_sub(1), "BY") || rest.get(i.wrapping_sub(1)).is_some_and(|t| t.is_op(",")));
        // An expression term is read as any argument is, below.
        // A grouped query's ORDER BY names its output, where the column is
        // its seven-digit text already (`read_ticks_whole`).
        if within(order, i) && whole_term && group.is_some() {
            out.extend(rest[i..after_dir].iter().cloned());
            i = after_dir;
            continue;
        }
        if (within(order, i) || within(group, i)) && whole_term {
            out.extend(rest[i..after_dir].iter().cloned());
            out.push(Token::op(","));
            if within(order, i) {
                let dir = if kw(&rest, end, "DESC") { " DESC" } else { "" };
                out.push(Token::raw(format!("coalesce({digit}, 0){dir}")));
            } else {
                out.push(Token::raw(digit));
            }
            i = after_dir;
            continue;
        }
        if arithmetic(i.checked_sub(1).map(|k| &rest[k])) || arithmetic(rest.get(end)) {
            return Err(tick_refused(&column, "arithmetic"));
        }
        // `c IS [NOT] NULL`.
        if kw(&rest, end, "IS") {
            out.extend(rest[i..end].iter().cloned());
            i = end;
            continue;
        }
        if let Some(op) = compare_op(rest.get(end)) {
            let v_end = tick_value_end(&rest, end + 1).ok_or_else(|| tick_refused(&column, "a comparison"))?;
            if arithmetic(rest.get(v_end)) {
                return Err(tick_refused(&column, "a comparison with an expression"));
            }
            let other = tick_operand(&rest, end + 1, ticks).filter(|(e, ..)| *e == v_end).map(|(_, q2, c2, _)| (q2, c2));
            let v = rest[end + 1..v_end].to_vec();
            out.push(Token::raw(compare(cx, &q, &column, &op, &v, other)?));
            i = v_end;
            continue;
        }
        // `c [NOT] IN (v, …)`.
        let not = kw(&rest, end, "NOT");
        let k = end + usize::from(not);
        if kw(&rest, k, "IN") && rest.get(k + 1).is_some_and(|t| t.is_op("(")) {
            let close = matching_paren(&rest, k + 1).ok_or_else(|| TsqlError::syntax("unbalanced IN"))?;
            if kw(&rest, k + 2, "SELECT") {
                return Err(tick_refused(&column, "IN (SELECT …)"));
            }
            let mut terms = Vec::new();
            for v in split_commas(&rest[k + 2..close]) {
                let other = tick_operand(&v, 0, ticks).filter(|(e, ..)| *e == v.len()).map(|(_, q2, c2, _)| (q2, c2));
                terms.push(compare(cx, &q, &column, "=", &v, other)?);
            }
            let any = format!("({})", terms.join(" OR "));
            out.push(Token::raw(if not { format!("(NOT {any})") } else { any }));
            i = close + 1;
            continue;
        }
        // `c [NOT] BETWEEN a AND b`.
        if kw(&rest, k, "BETWEEN") {
            let a_end = tick_value_end(&rest, k + 1).ok_or_else(|| tick_refused(&column, "BETWEEN"))?;
            if !kw(&rest, a_end, "AND") {
                return Err(tick_refused(&column, "BETWEEN with an expression"));
            }
            let b_end = tick_value_end(&rest, a_end + 1).ok_or_else(|| tick_refused(&column, "BETWEEN"))?;
            if arithmetic(rest.get(b_end)) {
                return Err(tick_refused(&column, "BETWEEN with an expression"));
            }
            let bound = |at: usize, e: usize| tick_operand(&rest, at, ticks).filter(|(x, ..)| *x == e).map(|(_, q2, c2, _)| (q2, c2));
            let (ba, bb) = (bound(k + 1, a_end), bound(a_end + 1, b_end));
            let (va, vb) = (rest[k + 1..a_end].to_vec(), rest[a_end + 1..b_end].to_vec());
            let both = format!("({} AND {})", compare(cx, &q, &column, ">=", &va, ba)?, compare(cx, &q, &column, "<=", &vb, bb)?);
            out.push(Token::raw(if not { format!("(NOT {both})") } else { both }));
            i = b_end;
            continue;
        }
        // An argument: read as SQL Server reads it.
        let col = column_sql(&q, &column);
        let floor = format!("__rdb_t7_floor({col}, coalesce({digit}, 0))");
        let exact = format!("__rdb_t7_text({col}, coalesce({digit}, 0))");
        let call = enclosing_call(&rest, i);
        let name = call.and_then(|(n, _)| rest[n].upper()).unwrap_or_default();
        let first_arg = call.and_then(|(_, o)| rest.get(o + 1)).and_then(|t| t.upper()).unwrap_or_default();
        let sub_microsecond = matches!(first_arg.as_str(), "NANOSECOND" | "NS");
        let distinct = kw(&rest, i.saturating_sub(1), "DISTINCT");
        let text_type = |t: &str| matches!(t, "VARCHAR" | "NVARCHAR" | "CHAR" | "NCHAR" | "TEXT" | "NTEXT");
        // The length of a text type at `at` (`varchar(10)`), if written.
        let length_at = |at: usize| -> Option<String> {
            (rest.get(at + 1).is_some_and(|t| t.is_op("(")))
                .then(|| rest.get(at + 2).map(|t| render_text(std::slice::from_ref(t))))
                .flatten()
                .filter(|n| n.parse::<u32>().is_ok())
        };
        let cut = |text: String, len: Option<String>| match len {
            Some(n) => format!("substring({text}, 1, {n})"),
            None => format!("substring({text}, 1, 30)"),
        };
        // Replaces the whole call (`CAST(c AS varchar)`) by `sql`.
        let replace_call = |out: &mut Vec<Token>, sql: String| -> Option<usize> {
            let (n, open) = call?;
            let close = matching_paren(&rest, open)?;
            out.truncate(out.len().checked_sub(i - n)?);
            out.push(Token::raw(sql));
            Some(close + 1)
        };
        match name.as_str() {
            "YEAR" | "MONTH" | "DAY" | "EOMONTH" => out.push(Token::raw(floor)),
            // `DATEPART(nanosecond | microsecond | millisecond, c)`: within the
            // second, from the microsecond the value is in, the 100 ns digit
            // added for nanoseconds (SQL Server's answer is a multiple of
            // 100). Written out here, from the floor and the digit.
            "DATEPART"
                if matches!(first_arg.as_str(), "NANOSECOND" | "NS" | "MICROSECOND" | "MCS" | "MILLISECOND" | "MS")
                    && rest.get(end).is_some_and(|t| t.is_op(")")) =>
            {
                let d = format!("coalesce({digit}, 0)");
                let within_second = format!("(extract(microseconds from {floor}) % 1000000)");
                let sql = match first_arg.as_str() {
                    "NANOSECOND" | "NS" => format!("CAST({within_second} * 1000 + ((({d} % 10) + 10) % 10) * 100 AS integer)"),
                    "MICROSECOND" | "MCS" => format!("CAST({within_second} AS integer)"),
                    _ => format!("CAST(floor({within_second} / 1000) AS integer)"),
                };
                let (n, _) = call.ok_or_else(|| tick_refused(&column, "DATEPART"))?;
                out.truncate(out.len().checked_sub(i - n).ok_or_else(|| tick_refused(&column, "DATEPART"))?);
                out.push(Token::raw(sql));
                i = end + 1;
                continue;
            }
            "DATEPART" | "DATENAME" | "DATEDIFF" | "DATEDIFF_BIG" if !sub_microsecond => out.push(Token::raw(floor)),
            // `COUNT(DISTINCT c)`: the engine counts distinct values of a
            // column only; `SELECT COUNT(*) FROM (SELECT DISTINCT c …)`
            // (EF Core's) reads the digit.
            "COUNT" if distinct => return Err(tick_refused(&column, "COUNT(DISTINCT …)")),
            "COUNT" => out.extend(rest[i..end].iter().cloned()),
            "CAST" if kw(&rest, end, "AS") => {
                let ty = rest.get(end + 1).and_then(|t| t.upper()).unwrap_or_default();
                if ty == "DATE" {
                    out.push(Token::raw(floor));
                } else if text_type(&ty) {
                    let sql = cut(exact, length_at(end + 1));
                    i = replace_call(&mut out, sql).ok_or_else(|| tick_refused(&column, "CAST"))?;
                    continue;
                } else {
                    return Err(tick_refused(&column, &format!("CAST to {}", ty.to_lowercase())));
                }
            }
            "CONVERT" => {
                let (_, open) = call.expect("a call");
                let ty = first_arg.clone();
                let style = rest.get(end).filter(|t| t.is_op(",")).and_then(|_| rest.get(end + 1)).map(|t| render_text(std::slice::from_ref(t)));
                if ty == "DATE" {
                    out.push(Token::raw(floor));
                } else if text_type(&ty) {
                    let len = length_at(open + 1);
                    match style.as_deref().and_then(|s| s.parse::<u32>().ok()) {
                        None | Some(0 | 21 | 121) => {
                            i = replace_call(&mut out, cut(exact, len)).ok_or_else(|| tick_refused(&column, "CONVERT"))?;
                            continue;
                        }
                        Some(126 | 127) => {
                            i = replace_call(&mut out, cut(format!("replace({exact}, ' ', 'T')"), len)).ok_or_else(|| tick_refused(&column, "CONVERT"))?;
                            continue;
                        }
                        // Styles without a fraction.
                        Some(1..=14 | 20 | 23 | 100..=114 | 120) => out.push(Token::raw(floor)),
                        Some(_) => return Err(tick_refused(&column, "CONVERT with this style")),
                    }
                } else {
                    return Err(tick_refused(&column, &format!("CONVERT to {}", ty.to_lowercase())));
                }
            }
            _ => return Err(tick_refused(&column, if name.is_empty() { "this use" } else { &name })),
        }
        i = end;
    }
    Ok(out)
}

/// The call whose parentheses enclose `at`: its name's position and its
/// opening parenthesis'.
fn enclosing_call(tokens: &[Token], at: usize) -> Option<(usize, usize)> {
    let mut depth = 0i32;
    for k in (0..at).rev() {
        let t = &tokens[k];
        if t.is_op(")") {
            depth += 1;
        } else if t.is_op("(") {
            if depth == 0 {
                return (k > 0 && tokens[k - 1].ident().is_some()).then(|| (k - 1, k));
            }
            depth -= 1;
        }
    }
    None
}

/// Whether a column type keeps SQL Server's seventh fractional digit:
/// `datetime2`, `datetimeoffset` or `time` with precision 7, which is
/// theirs when none is written. The column gets a hidden 100 ns digit
/// beside it (`nullable::TICK_DIGIT_PREFIX`).
fn keeps_ticks(ty: &[Token]) -> bool {
    let Some(name) = ty.first().and_then(|t| t.upper()) else { return false };
    if !matches!(name.as_str(), "DATETIME2" | "DATETIMEOFFSET" | "TIME") {
        return false;
    }
    match ty.get(1) {
        Some(open) if open.is_op("(") => matches!(ty.get(2).map(|t| &t.tok), Some(Tok::Num(n)) if n == "7"),
        _ => true,
    }
}

/// A time column's 100 ns digit companion.
pub(crate) fn tick_column(column: &str) -> String {
    format!("{}{}", crate::core::rql::nullable::TICK_DIGIT_PREFIX, column)
}

/// The columns of `table` keeping a 100 ns digit, by their engine names,
/// with their engine type (for the cast of a value written to one).
pub(crate) fn tick_columns(env: &dyn Env, table: &str) -> Vec<(String, &'static str)> {
    use crate::core::db_type::DbType as D;
    let Some(view) = env.database().schema_view(&name_key(table)) else { return Vec::new() };
    let fields = &view.schema().fields;
    // The columns a live digit column names, read off the digit columns:
    // most tables have none, and this runs for every statement. It asked,
    // for each field, whether any field was its digit column, writing that
    // name out each time: 150 stored fields were 22,000 strings a
    // statement, most of a point lookup's time on the pilot.
    let prefix = crate::core::rql::nullable::TICK_DIGIT_PREFIX.len();
    let bases: Vec<&str> = fields
        .iter()
        .filter(|f| !f.is_deleted && crate::core::rql::nullable::is_tick_digit(&f.name))
        .map(|f| &f.name[prefix..])
        .collect();
    if bases.is_empty() {
        return Vec::new();
    }
    fields
        .iter()
        .filter(|f| !f.is_deleted && bases.iter().any(|b| *b == f.name))
        .filter_map(|f| {
            let ty = match f.db_type {
                D::TIMESTAMP => "timestamp",
                D::DATETIME if f.without_time_zone => "timestamp",
                D::DATETIME => "timestamptz",
                D::TIME => "time",
                _ => return None,
            };
            Some((f.name.clone(), ty))
        })
        .collect()
}

/// A value written to a column keeping a 100 ns digit (`v`, as the engine
/// reads it): the column's (the value, which the engine keeps to the
/// microsecond) and its digit's (how far it lies from that microsecond,
/// `__rdb_t7_digit`).
fn tick_value(v: &str, _ty: &str) -> (String, String) {
    if v.trim().eq_ignore_ascii_case("DEFAULT") {
        return (v.to_string(), "DEFAULT".to_string());
    }
    (v.to_string(), format!("CAST(__rdb_t7_digit({v}) AS smallint)"))
}

/// Rows of rendered values for `columns` of `table`, with each column
/// keeping a 100 ns digit written as [`tick_value`] and its digit's column
/// added at the end: the column list and rows to write.
/// A value's text as written, where it is one a statement can know:
/// `Some(Some(text))` a literal or a bound parameter's, `Some(None)` a
/// NULL, `None` an expression.
pub(crate) type KnownText = Option<Option<String>>;

/// The known text of a value written as `v` ([`KnownText`]).
fn known_text(v: &[Token], env: &dyn Env) -> KnownText {
    match v {
        [t] => match &t.tok {
            Tok::Str(b) => Some(Some(String::from_utf8_lossy(b).into_owned())),
            Tok::Word(w) if w.eq_ignore_ascii_case("NULL") => Some(None),
            Tok::UserVar(n) => env.param_text(n),
            _ => None,
        },
        _ => None,
    }
}

pub(crate) fn with_ticks(
    env: &dyn Env,
    table: &str,
    columns: &[String],
    rows: Vec<Vec<String>>,
    texts: &[Vec<KnownText>],
) -> (Vec<String>, Vec<Vec<String>>) {
    let ticks = tick_columns(env, table);
    let at: Vec<(usize, &'static str, String)> = columns
        .iter()
        .enumerate()
        .filter_map(|(k, c)| {
            let bare = c.trim_matches('"');
            ticks.iter().find(|(t, _)| t.eq_ignore_ascii_case(bare)).map(|(t, ty)| (k, *ty, tick_column(t)))
        })
        .collect();
    if at.is_empty() {
        return (columns.to_vec(), rows);
    }
    let mut cols = columns.to_vec();
    cols.extend(at.iter().map(|(_, _, d)| ident_sql(d)));
    let rows = rows
        .into_iter()
        .enumerate()
        .map(|(r, mut row)| {
            let mut digits = Vec::new();
            for (k, ty, _) in &at {
                if let Some(v) = row.get_mut(*k) {
                    // A value whose text is known: its digit worked out
                    // here, by the same reading (`tick_offset`), so the
                    // statement stays one of plain values (an expression a
                    // row made a bulk copy half as fast).
                    let digit = match texts.get(r).and_then(|t| t.get(*k)) {
                        Some(Some(Some(text))) => crate::core::rql::pg_functions::tick_offset(text).to_string(),
                        Some(Some(None)) => "NULL".to_string(),
                        _ => tick_value(v, ty).1,
                    };
                    digits.push(digit);
                }
            }
            row.extend(digits);
            row
        })
        .collect();
    (cols, rows)
}

/// The query of an `INSERT … SELECT` without a FROM, which writes the one row
/// its list gives, with each value split as those of `VALUES` are
/// ([`with_ticks`]): the columns to write and the query. `None` for one that
/// reads rows, whose digits are not carried.
fn one_row_with_ticks(select: &[Token], table: &str, columns: &[String], cx: &mut Cx) -> Result<Option<(Vec<String>, Vec<Token>)>, TsqlError> {
    const NOT_ONE_ROW: &[&str] =
        &["FROM", "GROUP", "HAVING", "ORDER", "UNION", "EXCEPT", "INTERSECT", "OPTION", "FOR", "OFFSET", "INTO"];
    if !kw(select, 0, "SELECT")
        || ["DISTINCT", "ALL", "TOP"].iter().any(|w| kw(select, 1, w))
        || find_top(select, 1, NOT_ONE_ROW).is_some()
    {
        return Ok(None);
    }
    let end = find_top(select, 1, &["WHERE"]).unwrap_or(select.len());
    let items = split_commas(&select[1..end]);
    if items.len() != columns.len() || items.iter().any(|item| item.last().is_none_or(|t| t.is_op("*"))) {
        return Ok(None);
    }
    let whole = whole_columns(table, columns, columns.len(), cx.env);
    let (mut values, mut known) = (Vec::new(), Vec::new());
    for (k, item) in items.iter().enumerate() {
        let value = split_alias(item).0;
        known.push(known_text(&value, cx.env));
        values.push(render_text(&stored_value(value, whole.get(k) == Some(&true), cx)?));
    }
    let (columns, rows) = with_ticks(cx.env, table, columns, vec![values], &[known]);
    let mut out = vec![select[0].clone(), Token::raw(rows.concat().join(", "))];
    out.extend_from_slice(&select[end..]);
    Ok(Some((columns, out)))
}

fn rewrite_insert(sql: &str, tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, TsqlError> {
    let mut i = 1usize;
    if kw(&tokens, i, "TOP") {
        return Err(TsqlError::unsupported("INSERT TOP"));
    }
    if kw(&tokens, i, "INTO") {
        i += 1;
    }
    let (table, mut j) =
        table_name_at(&tokens, i).ok_or_else(|| TsqlError::syntax("INSERT needs a table"))?;
    let mut out = vec![
        Token::word("INSERT"),
        Token::word("INTO"),
        Token::raw(ident_sql(&table)),
    ];
    let mut explicit_columns: Vec<String> = Vec::new();
    let mut column_list_at: Option<usize> = None;
    if kw(&tokens, j, "WITH") && tokens.get(j + 1).is_some_and(|t| t.is_op("(")) {
        j = matching_paren(&tokens, j + 1).ok_or_else(|| TsqlError::syntax("unbalanced hint"))? + 1;
    }
    if tokens.get(j).is_some_and(|t| t.is_op("(")) {
        let close = matching_paren(&tokens, j)
            .ok_or_else(|| TsqlError::syntax("unbalanced column list"))?;
        if !kw(&tokens, j + 1, "SELECT") {
            let names: Vec<String> = split_commas(&tokens[j + 1..close])
                .iter()
                .filter_map(|p| p.last().and_then(|t| t.ident()).map(ident_sql))
                .collect();
            out.push(Token::raw(format!("({})", names.join(", "))));
            explicit_columns = names;
            column_list_at = Some(out.len() - 1);
            j = close + 1;
        }
    }
    let mut returning = None;
    if kw(&tokens, j, "OUTPUT") {
        let end = find_top(
            &tokens,
            j,
            &["VALUES", "SELECT", "DEFAULT", "EXEC", "EXECUTE"],
        )
        .ok_or_else(|| TsqlError::syntax("OUTPUT needs VALUES or SELECT after it"))?;
        returning = Some(output_clause(&tokens, j, end, false, cx)?);
        j = end;
    }
    if kw(&tokens, j, "DEFAULT") && kw(&tokens, j + 1, "VALUES") {
        out.push(Token::raw("DEFAULT VALUES"));
    } else if kw(&tokens, j, "VALUES") && !tick_columns(cx.env, &table).is_empty() {
        // No column list: the table's columns, in order, as written.
        // (Without the identity column, which SQL Server fills.)
        if column_list_at.is_none() {
            let view = cx.env.database().schema_view(&name_key(&table));
            let identity = identity_column(cx.env.database(), &table);
            explicit_columns = view
                .map(|v| {
                    v.schema()
                        .fields
                        .iter()
                        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                        .filter(|f| identity.as_deref() != Some(f.name.as_str()))
                        .map(|f| ident_sql(&f.name))
                        .collect()
                })
                .unwrap_or_default();
            out.push(Token::raw(String::new()));
            column_list_at = Some(out.len() - 1);
        }
        // Rows written to a column keeping a 100 ns digit: each value split
        // into the column's and its digit's (`with_ticks`).
        let whole = whole_columns(&table, &explicit_columns, explicit_columns.len(), cx.env);
        let mut rows = Vec::new();
        let mut texts = Vec::new();
        for row in split_commas(&tokens[j + 1..]) {
            if !(row.first().is_some_and(|t| t.is_op("(")) && row.last().is_some_and(|t| t.is_op(")"))) {
                return Err(TsqlError::syntax("VALUES needs parenthesised rows"));
            }
            let mut vals = Vec::new();
            let mut known = Vec::new();
            for (k, v) in split_commas(&row[1..row.len() - 1]).into_iter().enumerate() {
                known.push(known_text(&v, cx.env));
                vals.push(render_text(&stored_value(v, whole.get(k) == Some(&true), cx)?));
            }
            rows.push(vals);
            texts.push(known);
        }
        let (cols, rows) = with_ticks(cx.env, &table, &explicit_columns, rows, &texts);
        out[column_list_at.unwrap()] = Token::raw(format!("({})", cols.join(", ")));
        out.push(Token::word("VALUES"));
        let rendered: Vec<String> = rows.iter().map(|r| format!("({})", r.join(", "))).collect();
        out.push(Token::raw(rendered.join(", ")));
    } else if kw(&tokens, j, "VALUES") {
        out.push(Token::word("VALUES"));
        let rows = stored_variables(tokens[j + 1..].to_vec(), cx);
        out.extend(rewrite_expr(cut_rows(rows, &table, &explicit_columns, cx.env), cx)?);
    } else if kw(&tokens, j, "EXEC") || kw(&tokens, j, "EXECUTE") {
        // `INSERT INTO @t EXEC sp_fkeys @P0, …` (mssql-jdbc's
        // getImportedKeys): the procedure's rows as a SELECT.
        let (proc, next) = table_name_at(&tokens, j + 1).unwrap_or_default();
        if proc.to_ascii_lowercase().rsplit('.').next() == Some("sp_fkeys") {
            let mut args: Vec<(Option<String>, String)> = Vec::new();
            for part in split_commas(&tokens[next.max(j + 2).min(tokens.len())..]) {
                match (part.first().map(|t| &t.tok), part.get(1)) {
                    (Some(Tok::UserVar(n)), Some(eq)) if eq.is_op("=") => args.push((Some(n.to_ascii_lowercase()), render_text(&part[2..]))),
                    _ if !part.is_empty() => args.push((None, render_text(&part))),
                    _ => {}
                }
            }
            // One text, lexed whole: the rewrite reads spans of `sql`.
            let text = format!("{} {}", render_text(&tokens[..j]), sp_fkeys_select(&args, false));
            let again = super::lex::lex(&text).map_err(|e| TsqlError::syntax(e.0))?;
            return rewrite_insert(&text, again, cx);
        }
        // The help procedures that are one SELECT (`INSERT #t EXEC
        // master.dbo.xp_msver`), with arguments known now.
        let name = proc.to_ascii_lowercase();
        let name = name.rsplit('.').next().unwrap_or_default();
        let mut args = Vec::new();
        for part in split_commas(&tokens[next.max(j + 2).min(tokens.len())..]) {
            let (named, value) = match (part.first().map(|t| &t.tok), part.get(1)) {
                (Some(Tok::UserVar(n)), Some(eq)) if eq.is_op("=") => (Some(n.to_ascii_lowercase()), &part[2..]),
                _ if part.is_empty() => continue,
                _ => (None, &part[..]),
            };
            let value = settled_text(value, cx.env).ok_or_else(|| TsqlError::unsupported("INSERT … EXEC with an expression as an argument"))?;
            args.push((named, value));
        }
        if let Some(select) = catalog::help_batch(name, &args).filter(|b| !b.contains("; ")) {
            let text = format!("{} {select}", render_text(&tokens[..j]));
            let again = super::lex::lex(&text).map_err(|e| TsqlError::syntax(e.0))?;
            cx.mentions = None;
            return rewrite_insert(&text, again, cx);
        }
        return Err(TsqlError::unsupported("INSERT … EXEC"));
    } else {
        // INSERT … SELECT into a column keeping a 100 ns digit: its digit
        // is not carried yet; refused rather than written to the
        // microsecond.
        let ticks = tick_columns(cx.env, &table);
        let hit = ticks.iter().find(|(c, _)| {
            explicit_columns.is_empty() || explicit_columns.iter().any(|e| e.trim_matches('"').eq_ignore_ascii_case(c))
        });
        let select = match hit {
            None => cut_selected(tokens[j..].to_vec(), &table, &explicit_columns, cx),
            Some((c, _)) => {
                let Some((columns, select)) = one_row_with_ticks(&tokens[j..], &table, &explicit_columns, cx)? else {
                    return Err(tick_refused(c, "INSERT … SELECT"));
                };
                if let Some(at) = column_list_at {
                    out[at] = Token::raw(format!("({})", columns.join(", ")));
                }
                select
            }
        };
        out.extend(rewrite_select(sql, select, cx, false)?);
    }
    let database = cx.env.database().clone();
    let kind = match returning {
        Some(r) => {
            out.extend(r);
            Kind::Query
        }
        None => match identity_column(&database, &table) {
            Some(col) => {
                out.push(Token::raw(format!("RETURNING {}", ident_sql(&col))));
                Kind::Insert {
                    identity: Some(col),
                    written: None,
                }
            }
            None => Kind::Insert { identity: None, written: None },
        },
    };
    let kind = match kind {
        Kind::Insert { identity: Some(col), .. } => {
            let written = explicit_columns
                .iter()
                .any(|c| c.eq_ignore_ascii_case(&ident_sql(&col)))
                .then(|| (table.clone(), col.clone()));
            Kind::Insert { identity: Some(col), written }
        }
        other => other,
    };
    Ok(Forward {
        statements: vec![render_text(&out)],
        kind,
        extra_column: None,
        aliases: Vec::new(),
        database: None,
        ticks: Vec::new(),
        binary_lengths: Vec::new(),
        system: Vec::new(),
    })
}

/// The FROM naming an UPDATE's or a DELETE's sources, from `at` on and before
/// its WHERE: not the one of `IS DISTINCT FROM`.
fn sources_at(tokens: &[Token], at: usize, where_at: Option<usize>) -> Option<usize> {
    let mut from = find_top(tokens, at, &["FROM"])?;
    while from > 0 && tokens[from - 1].is_word("DISTINCT") {
        from = find_top(tokens, from + 1, &["FROM"])?;
    }
    where_at.is_none_or(|w| from < w).then_some(from)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Join {
    /// The first relation, or one after a comma.
    Comma,
    Inner,
    Cross,
    Outer,
    /// CROSS or OUTER APPLY.
    Apply,
}

/// A relation of a FROM clause.
struct Related {
    /// Where it starts in the FROM clause.
    at: usize,
    /// As written, with its alias and hints.
    written: Vec<Token>,
    /// A table's or a CTE's name, in lower case; `None` for a derived
    /// table's or a function's rows.
    name: Option<String>,
    /// Its name stands alone, with no schema: a CTE's can only.
    bare: bool,
    alias: Option<String>,
    /// What its columns are called by: the alias, else the name.
    label: String,
    join: Join,
    on: Vec<Token>,
    /// Something follows its name, alias and hints (TABLESAMPLE, an OPENJSON
    /// read row by row).
    more: bool,
}

/// Whether the parenthesis at `open` holds a statement's rows (`(SELECT …)`,
/// `(VALUES …)`, `((SELECT …) UNION …)`), not joined relations.
fn holds_rows(tokens: &[Token], open: usize) -> bool {
    const ROWS: &[&str] = &["SELECT", "VALUES", "WITH", "INSERT", "UPDATE", "DELETE", "MERGE"];
    let mut k = open + 1;
    while tokens.get(k).is_some_and(|t| t.is_op("(")) {
        let Some(close) = matching_paren(tokens, k) else { return false };
        // `((SELECT …) AS x JOIN …)` is a join.
        let whole = tokens.get(close + 1).is_some_and(|t| t.is_op(")"))
            || ["UNION", "EXCEPT", "INTERSECT", "ORDER"].iter().any(|w| kw(tokens, close + 1, w));
        if !whole {
            return false;
        }
        k += 1;
    }
    ROWS.iter().any(|w| kw(tokens, k, w))
}

/// The relations of the FROM clause of an UPDATE, a DELETE or a CTE written
/// to, inside `from` (without its FROM). Those of a join in parentheses are
/// among them: taken for one derived table, it hid the target, and every row
/// was written.
fn relations_of(from: &[Token]) -> Result<Vec<Related>, TsqlError> {
    crate::core::stack_limit::must();
    // `LEFT(a, 1)` is a call.
    let joins = |k: usize| {
        from[k].is_op(",")
            || ["JOIN", "INNER", "CROSS", "FULL", "OUTER"].iter().any(|w| from[k].is_word(w))
            || (from[k].is_word("LEFT") || from[k].is_word("RIGHT")) && !from.get(k + 1).is_some_and(|p| p.is_op("("))
    };
    // The end of what starts at `at`: the next join or comma, or its ON.
    let end_of = |at: usize, on: bool| {
        let mut depth = 0i32;
        (at..from.len())
            .find(|&k| {
                if from[k].is_op("(") {
                    depth += 1;
                } else if from[k].is_op(")") {
                    depth -= 1;
                }
                let part = k > 0 && from[k - 1].is_op(".");
                depth == 0 && !part && (joins(k) || on && from[k].is_word("ON"))
            })
            .unwrap_or(from.len())
    };
    let mut out = Vec::new();
    let mut join = Join::Comma;
    let mut k = 0;
    loop {
        let end = end_of(k, true);
        let at = k;
        let written = from[at..end].to_vec();
        if written.is_empty() {
            return Err(TsqlError::syntax("FROM needs a table"));
        }
        k = end;
        let mut on = Vec::new();
        if kw(from, k, "ON") {
            let end = end_of(k + 1, false);
            on = from[k + 1..end].to_vec();
            k = end;
        } else if matches!(join, Join::Inner | Join::Outer) {
            return Err(TsqlError::syntax("JOIN needs ON"));
        }
        if written[0].is_op("(") && !holds_rows(&written, 0) {
            let close = matching_paren(&written, 0)
                .filter(|c| c + 1 == written.len())
                .ok_or_else(|| TsqlError::syntax("a join in parentheses takes no name"))?;
            let mut inside = relations_of(&written[1..close])?;
            for r in inside.iter_mut() {
                r.at += at + 1;
            }
            // Joined as the whole of it is, on its condition too.
            if let Some(first) = inside.first_mut() {
                first.join = join;
            }
            if let Some(last) = inside.last_mut().filter(|_| !on.is_empty()) {
                if !last.on.is_empty() {
                    let own = wrap(std::mem::take(&mut last.on));
                    last.on.extend(own);
                    last.on.push(Token::word("AND"));
                    on = wrap(on);
                }
                last.on.extend(on);
            }
            out.extend(inside);
        } else {
            out.push(related(at, written, join, on));
        }
        if k >= from.len() {
            return Ok(out);
        }
        if from[k].is_op(",") {
            join = Join::Comma;
            k += 1;
            continue;
        }
        join = Join::Inner;
        loop {
            match from.get(k).and_then(|t| t.upper()).as_deref() {
                Some("JOIN") => break,
                Some("APPLY") => {
                    join = Join::Apply;
                    break;
                }
                Some("LEFT" | "RIGHT" | "FULL" | "OUTER") => join = Join::Outer,
                Some("CROSS") => join = Join::Cross,
                Some("INNER" | "HASH" | "LOOP" | "MERGE" | "REMOTE") => {}
                _ => return Err(TsqlError::syntax("JOIN was expected")),
            }
            k += 1;
        }
        k += 1;
    }
}

/// The alias of a table whose name ends before `at`, and where what is no
/// alias, hint or OPTION (…) starts.
fn alias_at(tokens: &[Token], at: usize) -> (Option<String>, usize) {
    let past = |open: usize| matching_paren(tokens, open).map_or(tokens.len(), |c| c + 1);
    let opens = |k: usize| tokens.get(k).is_some_and(|t| t.is_op("("));
    let hints = |mut k: usize| loop {
        if with_write::old_hint(tokens, k) {
            k = past(k);
        } else if kw(tokens, k, "WITH") && opens(k + 1) {
            k = past(k + 1);
        } else {
            return k;
        }
    };
    let mut k = hints(at);
    if kw(tokens, k, "AS") {
        k += 1;
    }
    let alias = tokens.get(k).filter(|t| !is_clause_word(t)).and_then(|t| t.ident()).map(str::to_lowercase);
    if alias.is_some() {
        k = hints(k + 1);
    }
    if kw(tokens, k, "OPTION") && opens(k + 1) {
        k = past(k + 1);
    }
    (alias, k)
}

fn related(at: usize, written: Vec<Token>, join: Join, on: Vec<Token>) -> Related {
    let past = |open: usize| matching_paren(&written, open).map_or(written.len(), |c| c + 1);
    let opens = |k: usize| written.get(k).is_some_and(|t| t.is_op("("));
    let (name, bare, k) = match table_name_at(&written, 0) {
        // `f(…)`; `t (NOLOCK)` is a table under a hint.
        Some((_, after)) if opens(after) && !with_write::old_hint(&written, after) => (None, false, past(after)),
        Some((name, after)) => (Some(name), after == 1, after),
        None if opens(0) => (None, false, past(0)),
        None => (None, false, 1),
    };
    let (alias, end) = alias_at(&written, k);
    let more = end < written.len();
    let label = alias.clone().or_else(|| name.clone()).unwrap_or_default();
    Related { at, written, name, bare, alias, label, join, on, more }
}

/// `related` among the relations whose columns may keep a 100 ns digit:
/// [`from_relations`] passes over a join in parentheses.
fn with_related(relations: &mut Vec<(String, Option<String>)>, related: &[Related]) {
    for r in related {
        if !relations.iter().any(|(label, _)| *label == r.label) {
            relations.push((r.label.clone(), r.name.clone()));
        }
    }
}

/// Which of `related` an UPDATE or a DELETE of `target` writes: the one
/// called so, else the one table of that name. A target written with a
/// schema (not `bare`) is a table's name, never an alias. Two that it may be
/// are refused.
fn target_of(related: &[Related], target: &str, bare: bool) -> Result<Option<usize>, TsqlError> {
    let ambiguous = || TsqlError::new(8154, format!("The table '{target}' is ambiguous."));
    let called = related.iter().filter(|r| r.label == target).count();
    if called > 1 {
        return Err(ambiguous());
    }
    if let Some(k) = related.iter().position(|r| r.label == target && (bare || r.alias.is_none())) {
        return Ok(Some(k));
    }
    let mut named = related.iter().enumerate().filter(|(_, r)| r.name.as_deref() == Some(target)).map(|(k, _)| k);
    let first = named.next();
    // One table under the name another relation is called by.
    if named.next().is_some() || (called > 0 && first.is_none()) {
        return Err(ambiguous());
    }
    Ok(first)
}

/// Whether `tokens` hold, in no parentheses, an APPLY of an OPENJSON over a
/// row (`openjson::pass`): it is a join, and no word of one is left.
fn applies_openjson(tokens: &[Token]) -> bool {
    let mut depth = 0i32;
    tokens.iter().any(|t| {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        }
        depth == 0
            && matches!(&t.tok, Tok::Raw(r) if r.starts_with("CROSS JOIN LATERAL ") || r.starts_with("LEFT JOIN LATERAL "))
    })
}

/// What follows the target in a FROM clause and has no place in the write
/// (TABLESAMPLE, an APPLY's rows) is refused, not dropped.
fn nothing_more(own: &Related) -> Result<(), TsqlError> {
    if own.more {
        return Err(TsqlError::unsupported("a clause after the table that an UPDATE or a DELETE writes"));
    }
    Ok(())
}

/// Refuses what stands between a write's target and its next clause and is
/// no alias or hint (`DELETE FROM t JOIN n ON …`, `DELETE FROM t WHER id =
/// 1`): it is not sent on, so the engine could not refuse it.
fn only_a_target(rest: &[Token]) -> Result<(), TsqlError> {
    match rest.get(alias_at(rest, 0).1) {
        Some(t) => Err(TsqlError::syntax(format!("Incorrect syntax near '{}'.", render_text(std::slice::from_ref(t))))),
        None => Ok(()),
    }
}

/// Refuses `SET b.x = …` in a write of `a`: the qualifier (`column` is what
/// stands before the `=`) is none of `names`.
fn own_column(column: &[Token], names: &[Option<&str>]) -> Result<(), TsqlError> {
    let [.., of, dot, _] = column else { return Ok(()) };
    match of.ident().filter(|_| dot.is_op(".")).map(str::to_lowercase) {
        Some(of) if !names.contains(&Some(of.as_str())) => {
            let written = render_text(column);
            Err(TsqlError::new(4104, format!("The multi-part identifier \"{written}\" could not be bound.")))
        }
        _ => Ok(()),
    }
}

/// The columns telling one row of `table` from every other: its primary key,
/// else a unique key of NOT NULL columns.
fn key_columns(env: &dyn Env, table: &str) -> Option<Vec<String>> {
    let view = env.database().schema_view(&name_key(table))?;
    let ticks = tick_columns(env, table);
    // A time's 100 ns digit is not in the column alone.
    crate::sqlcompat::key_columns(view.schema(), |c| ticks.iter().any(|(t, _)| t == c))
}

/// `… TOP (n)` on UPDATE / DELETE: the rows chosen by primary key.
fn limited(
    table: &str,
    alias: Option<&str>,
    where_sql: Option<String>,
    count: Vec<Token>,
    cx: &mut Cx,
) -> Result<String, TsqlError> {
    let key = primary_key(cx.env.database(), table).ok_or_else(|| {
        TsqlError::unsupported("UPDATE/DELETE TOP on a table without a primary key")
    })?;
    // Under the alias the WHERE names the table by.
    let (key, named) = match alias {
        Some(a) => (format!("{}.{}", ident_sql(a), ident_sql(&key)), format!(" AS {}", ident_sql(a))),
        None => (ident_sql(&key), String::new()),
    };
    Ok(format!(
        "{key} IN (SELECT {key} FROM {}{named}{} LIMIT {})",
        ident_sql(table),
        where_sql.map(|w| format!(" WHERE {w}")).unwrap_or_default(),
        render_text(&count)
    ))
}

fn rewrite_update(tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, TsqlError> {
    let mut tokens = tokens;
    let top = take_top(&mut tokens, 1, cx)?;
    let set_at =
        find_top(&tokens, 1, &["SET"]).ok_or_else(|| TsqlError::syntax("UPDATE needs SET"))?;
    let target = tokens[1..set_at].to_vec();
    let (target_name, target_end) =
        table_name_at(&target, 0).ok_or_else(|| TsqlError::syntax("UPDATE needs a table"))?;
    only_a_target(&target[target_end..])?;
    // `UPDATE t AS x SET x.a = 1`
    let written_alias = alias_at(&target, target_end).0;
    let output_at = find_top(&tokens, set_at, &["OUTPUT"]);
    let where_at = find_top(&tokens, set_at, &["WHERE"]);
    let from_at = sources_at(&tokens, set_at, where_at);
    let assign_end = [output_at, from_at, where_at]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(tokens.len());

    // The relations whose columns keep a 100 ns digit: its FROM's, and the
    // target.
    let mut tick_relations = from_at.map(|f| from_relations(&tokens, f)).unwrap_or_default();
    let related = match from_at {
        Some(f) => {
            // `FROM … OUTPUT …` too: OUTPUT was read as an alias.
            let end = [where_at, output_at.filter(|&o| o > f)].into_iter().flatten().min().unwrap_or(tokens.len());
            relations_of(&tokens[f + 1..end])?
        }
        None => Vec::new(),
    };
    with_related(&mut tick_relations, &related);
    if !tick_relations.iter().any(|(l, _)| *l == target_name) {
        tick_relations.push((target_name.clone(), Some(target_name.clone())));
    }
    let scope = tick_scope(&tick_relations, cx);
    let written = vec![(target_name.clone(), target_name.clone())];
    cx.level = Some(whole::Level::of_from(&tokens, from_at.unwrap_or(tokens.len()), written, cx.level.as_ref()));
    // `UPDATE a SET … FROM t a JOIN b ON …`: the target is an alias.
    let mut table = target_name.clone();
    let mut alias: Option<String> = None;
    let mut from_items: Vec<Token> = Vec::new();
    let mut conditions: Vec<Vec<Token>> = Vec::new();
    if from_at.is_some() {
        if related.iter().any(|r| matches!(r.join, Join::Outer | Join::Apply) || applies_openjson(&r.on)) {
            return Err(TsqlError::unsupported("an outer join in UPDATE … FROM"));
        }
        // The target wherever it stands: read as one relation more, `UPDATE
        // t … FROM n JOIN t ON …` wrote every row.
        let own = target_of(&related, &target_name, target_end == 1)?;
        if let Some(k) = own {
            nothing_more(&related[k])?;
        }
        // The others to FROM, each ON to WHERE (inner joins only).
        let mut others: Vec<Vec<Token>> = Vec::new();
        for (k, r) in related.into_iter().enumerate() {
            if own == Some(k) {
                table = r.name.ok_or_else(|| TsqlError::unsupported("an UPDATE of a derived table"))?;
                alias = r.alias.filter(|a| *a != table);
            } else {
                others.push(r.written);
            }
            if !r.on.is_empty() {
                conditions.push(rewrite_expr(tick_pass(r.on, &scope, cx)?, cx)?);
            }
        }
        for (n, o) in others.into_iter().enumerate() {
            if n > 0 {
                from_items.push(Token::op(","));
            }
            from_items.extend(rewrite_expr(o, cx)?);
        }
    }
    let mut out = vec![Token::word("UPDATE"), Token::raw(ident_sql(&table))];
    if let Some(a) = &alias {
        out.push(Token::word("AS"));
        out.push(Token::raw(ident_sql(a)));
    }
    out.push(Token::word("SET"));
    for (n, part) in split_commas(&tokens[set_at + 1..assign_end])
        .into_iter()
        .enumerate()
    {
        let eq = part
            .iter()
            .position(|t| t.is_op("=") || t.is_op("+=") || t.is_op("-="))
            .ok_or_else(|| TsqlError::syntax("SET needs col = value"))?;
        if part
            .first()
            .is_some_and(|t| matches!(t.tok, Tok::UserVar(_)))
        {
            return Err(TsqlError::unsupported("assigning a variable in UPDATE"));
        }
        let name = part[..eq]
            .last()
            .and_then(|t| t.ident())
            .ok_or_else(|| TsqlError::syntax("a column name was expected"))?;
        let names = [Some(target_name.as_str()), Some(table.as_str()), alias.as_deref(), written_alias.as_deref()];
        own_column(&part[..eq], &names)?;
        if n > 0 {
            out.push(Token::op(","));
        }
        // A column keeping a 100 ns digit: the value split into its own and
        // the digit's (`tick_value`).
        let tick = (part[eq].is_op("="))
            .then(|| tick_columns(cx.env, &table).into_iter().find(|(c, _)| c.eq_ignore_ascii_case(name)))
            .flatten();
        if let Some((column, ty)) = tick {
            let v_tokens = part[eq + 1..].to_vec();
            let sql = |q: &Option<String>, c: &str| match q {
                Some(q) => format!("{}.{}", ident_sql(q), ident_sql(c)),
                None => ident_sql(c),
            };
            let (value, digit) = match tick_operand(&v_tokens, 0, &scope).filter(|(e, ..)| *e == v_tokens.len()) {
                // Another such column: its value and its digit.
                Some((_, q, c, _)) => (sql(&q, &c), format!("coalesce({}, 0)", sql(&q, &tick_column(&c)))),
                None => match whole_time_item(&v_tokens, &scope) {
                    // A time computed from one (`DATEADD(day, 1, c)`): from
                    // its seven digits.
                    Some((text, _)) => {
                        let t = render_text(&rewrite_expr(text, cx)?);
                        (t.clone(), format!("CAST(__rdb_t7_digit({t}) AS smallint)"))
                    }
                    None => {
                        let v = render_text(&rewrite_expr(tick_pass(v_tokens, &scope, cx)?, cx)?);
                        tick_value(&v, ty)
                    }
                },
            };
            out.push(Token::raw(format!("{} = {value}, {} = {digit}", ident_sql(name), ident_sql(&tick_column(&column)))));
            continue;
        }
        out.push(Token::raw(ident_sql(name)));
        out.push(Token::op("="));
        let value = tick_pass(part[eq + 1..].to_vec(), &scope, cx)?;
        let whole = whole_columns(&table, &[name.to_string()], 1, cx.env) == [true];
        if part[eq].is_op("+=") || part[eq].is_op("-=") {
            // Another relation may have a column of that name.
            let own = alias.as_ref().unwrap_or(&table);
            let sort = if whole { whole::sort_of(&value, cx.level.as_ref(), cx.env) } else { whole::Sort::Whole };
            let mut sum = vec![Token::raw(if from_items.is_empty() {
                ident_sql(name)
            } else {
                format!("{}.{}", ident_sql(own), ident_sql(name))
            })];
            sum.push(Token::op(if part[eq].is_op("+=") { "+" } else { "-" }));
            sum.extend(wrap(rewrite_expr(value, cx)?));
            out.extend(whole::cut(sum, sort));
        } else {
            out.extend(stored_value(value, whole, cx)?);
        }
    }
    if top.is_some() && !from_items.is_empty() {
        return Err(TsqlError::unsupported("UPDATE/DELETE TOP over a join"));
    }
    if !from_items.is_empty() {
        out.push(Token::word("FROM"));
        out.extend(from_items);
    }
    let where_sql = match where_at {
        Some(w) => {
            let end = output_at.filter(|&o| o > w).unwrap_or(tokens.len());
            let condition = tick_pass(tokens[w + 1..end].to_vec(), &scope, cx)?;
            Some(render_text(&rewrite_expr(condition, cx)?))
        }
        None => None,
    };
    if let Some(count) = top {
        conditions.push(vec![Token::raw(limited(
            &table,
            alias.as_deref(),
            where_sql.clone(),
            count,
            cx,
        )?)]);
    } else if let Some(w) = where_sql {
        conditions.push(vec![Token::raw(w)]);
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
    let mut kind = Kind::Write;
    if let Some(o) = output_at {
        let end = [from_at, where_at]
            .into_iter()
            .flatten()
            .filter(|x| *x > o)
            .min()
            .unwrap_or(tokens.len());
        out.extend(output_clause(&tokens, o, end, false, cx)?);
        kind = Kind::Query;
    }
    Ok(Forward {
        statements: vec![render_text(&out)],
        kind,
        extra_column: None,
        aliases: Vec::new(),
        database: None,
        ticks: Vec::new(),
        binary_lengths: Vec::new(),
        system: Vec::new(),
    })
}

fn rewrite_delete(tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, TsqlError> {
    let mut tokens = tokens;
    let top = take_top(&mut tokens, 1, cx)?;
    let mut i = 1;
    if kw(&tokens, i, "FROM") {
        i += 1;
    }
    let (target, after) =
        table_name_at(&tokens, i).ok_or_else(|| TsqlError::syntax("DELETE needs a table"))?;
    let output_at = find_top(&tokens, after, &["OUTPUT"]);
    let where_at = find_top(&tokens, after, &["WHERE"]);
    let from_at = sources_at(&tokens, after, where_at);
    let target_end = [output_at, from_at, where_at].into_iter().flatten().min().unwrap_or(tokens.len());
    only_a_target(&tokens[after..target_end])?;
    // The relations whose columns keep a 100 ns digit: its FROM's, and the
    // target (`DELETE FROM t [AS] x`).
    let mut tick_relations = from_at.map(|f| from_relations(&tokens, f)).unwrap_or_default();
    let related = match from_at {
        Some(f) => {
            // `FROM … OUTPUT …` too: OUTPUT was read as an alias.
            let end = [where_at, output_at.filter(|&o| o > f)].into_iter().flatten().min().unwrap_or(tokens.len());
            relations_of(&tokens[f + 1..end])?
        }
        None => Vec::new(),
    };
    with_related(&mut tick_relations, &related);
    tick_relations.push((target.clone(), Some(target.clone())));
    let own_alias = if kw(&tokens, after, "AS") { tokens.get(after + 1) } else { tokens.get(after) }
        .filter(|t| t.ident().is_some() && !is_clause_word(t) && !t.is_word("OUTPUT"))
        .and_then(|t| t.ident())
        .map(str::to_lowercase);
    let mut written = vec![(target.clone(), target.clone())];
    if let Some(a) = own_alias {
        tick_relations.push((a.clone(), Some(target.clone())));
        written = vec![(a, target.clone())];
    }
    let scope = tick_scope(&tick_relations, cx);
    cx.level = Some(whole::Level::of_from(&tokens, from_at.unwrap_or(tokens.len()), written, cx.level.as_ref()));
    let mut table = target.clone();
    let mut alias: Option<String> = None;
    let mut using: Vec<Vec<Token>> = Vec::new();
    let mut conditions: Vec<Vec<Token>> = Vec::new();
    if let Some(f) = from_at {
        // DELETE p FROM t AS p JOIN u ON … → DELETE FROM t AS p USING u WHERE …
        let own = target_of(&related, &target, after == i + 1)?;
        let applied = own.is_some_and(|k| applies_openjson(&related[k].written));
        if let Some(k) = own.filter(|_| !applied) {
            nothing_more(&related[k])?;
        }
        if applied || related.iter().any(|r| matches!(r.join, Join::Outer | Join::Apply) || applies_openjson(&r.on)) {
            // USING joins as an inner join does, and `LEFT JOIN u … WHERE
            // u.id IS NULL` took no row. The rows by their key instead.
            let own = own
                .and_then(|k| related.get(k))
                .and_then(|r| Some((r.name.clone()?, r.label.clone())))
                .ok_or_else(|| TsqlError::unsupported("a DELETE over an outer join that does not name its table"))?;
            if top.is_some() {
                return Err(TsqlError::unsupported("UPDATE/DELETE TOP over a join"));
            }
            let output = output_at.map(|o| {
                let end = [from_at, where_at].into_iter().flatten().filter(|x| *x > o).min().unwrap_or(tokens.len());
                (o, end)
            });
            return delete_by_key(&tokens, own, f, output, cx);
        }
        for (k, r) in related.into_iter().enumerate() {
            if own == Some(k) {
                table = r.name.ok_or_else(|| TsqlError::unsupported("a DELETE from a derived table"))?;
                alias = r.alias.filter(|a| *a != table);
            } else {
                using.push(r.written);
            }
            if !r.on.is_empty() {
                conditions.push(rewrite_expr(tick_pass(r.on, &scope, cx)?, cx)?);
            }
        }
    }
    if top.is_some() && !using.is_empty() {
        return Err(TsqlError::unsupported("UPDATE/DELETE TOP over a join"));
    }
    let mut out = vec![
        Token::word("DELETE"),
        Token::word("FROM"),
        Token::raw(ident_sql(&table)),
    ];
    if let Some(a) = &alias {
        out.push(Token::word("AS"));
        out.push(Token::raw(ident_sql(a)));
    }
    for (n, u) in using.into_iter().enumerate() {
        out.push(if n == 0 { Token::word("USING") } else { Token::op(",") });
        out.extend(rewrite_expr(u, cx)?);
    }
    let where_sql = match where_at {
        Some(w) => {
            let end = output_at.filter(|&o| o > w).unwrap_or(tokens.len());
            let condition = tick_pass(tokens[w + 1..end].to_vec(), &scope, cx)?;
            Some(render_text(&rewrite_expr(condition, cx)?))
        }
        None => None,
    };
    if let Some(count) = top {
        conditions.push(vec![Token::raw(limited(
            &table,
            alias.as_deref(),
            where_sql.clone(),
            count,
            cx,
        )?)]);
    } else if let Some(w) = where_sql {
        conditions.push(vec![Token::raw(w)]);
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
    let mut kind = Kind::Write;
    if let Some(o) = output_at {
        let end = [from_at, where_at]
            .into_iter()
            .flatten()
            .filter(|x| *x > o)
            .min()
            .unwrap_or(tokens.len());
        out.extend(output_clause(&tokens, o, end, true, cx)?);
        kind = Kind::Query;
    }
    Ok(Forward {
        statements: vec![render_text(&out)],
        kind,
        extra_column: None,
        aliases: Vec::new(),
        database: None,
        ticks: Vec::new(),
        binary_lengths: Vec::new(),
        system: Vec::new(),
    })
}

/// `DELETE a FROM t a LEFT JOIN u b ON … WHERE …`: the rows of `own` (its
/// table and what the FROM clause at `from` calls it) whose key is among
/// those the join answers. `output` is where the OUTPUT clause stands.
fn delete_by_key(
    tokens: &[Token],
    own: (String, String),
    from: usize,
    output: Option<(usize, usize)>,
    cx: &mut Cx,
) -> Result<Forward, TsqlError> {
    let (table, label) = own;
    let keys = key_columns(cx.env, &table)
        .ok_or_else(|| TsqlError::unsupported("a DELETE over an outer join from a table without a key"))?;
    let mut select = vec![Token::word("SELECT")];
    select.extend(key_items(&label, &keys));
    match output {
        // `FROM … OUTPUT … WHERE …`
        Some((at, end)) if at > from => {
            select.extend(tokens[from..at].iter().cloned());
            select.extend(tokens[end..].iter().cloned());
        }
        _ => select.extend(tokens[from..].iter().cloned()),
    }
    let rows = render_text(&rewrite_select("", select, cx, false)?);
    let mut statement = format!("DELETE FROM {} WHERE {} IN ({rows})", ident_sql(&table), key_operand(&keys));
    let mut kind = Kind::Write;
    if let Some((at, end)) = output {
        statement.push(' ');
        statement.push_str(&render_text(&output_clause(tokens, at, end, true, cx)?));
        kind = Kind::Query;
    }
    Ok(Forward {
        statements: vec![statement],
        kind,
        extra_column: None,
        aliases: Vec::new(),
        database: None,
        ticks: Vec::new(),
        binary_lengths: Vec::new(),
        system: Vec::new(),
    })
}

/// A default's expression, its redundant parentheses (`((0))`) removed.
fn default_expr(tokens: &[Token], cx: &mut Cx) -> Result<String, TsqlError> {
    let mut t = tokens;
    while t.len() >= 2 && t[0].is_op("(") && matching_paren(t, 0) == Some(t.len() - 1) {
        t = &t[1..t.len() - 1];
    }
    match t {
        [w, open, close]
            if open.is_op("(")
                && close.is_op(")")
                && w.upper().is_some_and(|u| {
                    matches!(
                        u.as_str(),
                        "GETDATE"
                            | "SYSDATETIME"
                            | "GETUTCDATE"
                            | "SYSUTCDATETIME"
                            | "SYSDATETIMEOFFSET"
                    )
                }) =>
        {
            Ok("CURRENT_TIMESTAMP".into())
        }
        [w] if w.is_word("CURRENT_TIMESTAMP") => Ok("CURRENT_TIMESTAMP".into()),
        _ => Ok(render_text(&rewrite_expr(t.to_vec(), cx)?)),
    }
}

/// A column definition; returns it and any index made with it.
/// The end of the DEFAULT expression whose `DEFAULT` is at `k`.
fn default_end(def: &[Token], k: usize) -> Result<usize, TsqlError> {
    let mut e = k + 1;
    if def.get(e).is_some_and(|t| t.is_op("(")) {
        return Ok(matching_paren(def, e).ok_or_else(|| TsqlError::syntax("unbalanced DEFAULT"))? + 1);
    }
    // `DEFAULT -1`, `DEFAULT +2.5`: the sign and its number (Gitea's
    // `max_repo_creation INT DEFAULT -1`; the `1` was left behind,
    // "Incorrect syntax near '1'").
    if def.get(e).is_some_and(|t| t.is_op("-") || t.is_op("+")) && def.get(e + 1).is_some_and(|t| matches!(t.tok, Tok::Num(_))) {
        e += 1;
    }
    e += 1;
    if def.get(e).is_some_and(|t| t.is_op("(")) {
        e = matching_paren(def, e).ok_or_else(|| TsqlError::syntax("unbalanced DEFAULT"))? + 1;
    }
    Ok(e)
}

/// A column definition's DEFAULT: the range of its tokens (with a
/// `CONSTRAINT name` before it), the name, and the expression's tokens.
fn column_default(def: &[Token]) -> Result<Option<(std::ops::Range<usize>, Option<String>, Vec<Token>)>, TsqlError> {
    let Some(k) = def.iter().position(|t| t.is_word("DEFAULT")) else { return Ok(None) };
    let e = default_end(def, k)?;
    let named = k >= 2 && def[k - 2].is_word("CONSTRAINT");
    let name = named.then(|| def[k - 1].ident().map(str::to_string)).flatten();
    let start = if named { k - 2 } else { k };
    Ok(Some((start..e, name, def[k + 1..e].to_vec())))
}

/// Marks a column's DEFAULT constraint name in `NAMES_TABLE`'s `col`
/// (`DEFAULT_MARK` + the column's key): `sys.default_constraints` lists
/// it, and `DROP CONSTRAINT` of it drops the column's default.
pub(crate) const DEFAULT_MARK: &str = "\u{1}df:";

/// The statements recording (or, with `None`, forgetting) the name of
/// `column`'s DEFAULT. After `record_names`, which makes the table.
fn default_records(relation: &str, column: &str, name: Option<&str>) -> Vec<String> {
    marked_records(DEFAULT_MARK, relation, column, name)
}

/// Marks a column's declared collation name (`COLLATE Latin1_General_CS_AS`)
/// in `NAMES_TABLE`: the catalogue shows it as declared.
pub(crate) const COLLATION_MARK: &str = "\u{1}collate:";

/// Marks a column declared non-Unicode (VARCHAR / CHAR / TEXT) in
/// `NAMES_TABLE`: the engine keeps one text type, and DATALENGTH counts such
/// a column a byte a character, as SQL Server's single-byte code pages do.
pub(crate) const VARCHAR_MARK: &str = "\u{1}varchar:";

/// Whether a column definition declares a non-Unicode string type.
fn declares_varchar(def: &[Token]) -> bool {
    def.get(1).is_some_and(|t| t.is_word("VARCHAR") || t.is_word("CHAR") || t.is_word("TEXT") || t.is_word("CHARACTER"))
}

/// A column definition's `COLLATE` name, as written.
fn declared_collation(def: &[Token]) -> Option<String> {
    let at = def.iter().position(|t| t.is_word("COLLATE"))?;
    def.get(at + 1)?.ident().map(str::to_string)
}

/// The collation `column` reports: the one declared, else the server's for a
/// case-insensitive column and BIN2 for one compared by its bytes.
fn shown_collation(env: &dyn Env, table: &str, column: &str, binary: bool) -> String {
    env.shown(table, Some(&format!("{COLLATION_MARK}{}", name_key(column))))
        .filter(|declared| engine_collation(declared).is_some() != binary)
        .unwrap_or_else(|| if binary { "Latin1_General_BIN2".into() } else { "SQL_Latin1_General_CP1_CI_AS".into() })
}

/// Refuses a DEFAULT's name another constraint already has (Msg 2714):
/// SQL Server's constraint names share one namespace per schema. A column's
/// default and the keys, checks and indexes recorded by their declared
/// names are compared; `except` is the column being redefined.
fn refuse_taken_default_name(env: &dyn Env, name: &str, except: Option<(&str, &str)>) -> Result<(), TsqlError> {
    let taken = || TsqlError::new(2714, format!("There is already an object named '{name}' in the database."));
    if env.shown_object(&name_key(name)).is_some() {
        return Err(taken());
    }
    let database = env.database();
    for table in database.table_names() {
        let Some(view) = database.schema_view(&table) else { continue };
        let schema = view.schema();
        for d in schema.defaults.iter().filter(|d| !d.is_deleted) {
            if except.is_some_and(|(t, c)| t.eq_ignore_ascii_case(&table) && c.eq_ignore_ascii_case(&d.column)) {
                continue;
            }
            if default_constraint_name(env, &table, &d.column).eq_ignore_ascii_case(name) {
                return Err(taken());
            }
        }
    }
    Ok(())
}

/// The statements recording (or, with `None`, forgetting) a name under
/// `mark` for `column`. After `record_names`, which makes the table.
fn marked_records(mark: &str, relation: &str, column: &str, name: Option<&str>) -> Vec<String> {
    let rel = sql_str(&name_key(relation));
    let col = sql_str(&format!("{mark}{}", name_key(column)));
    let mut out = record_names(relation, None, &[], &[], false);
    match name {
        Some(name) => out.push(format!(
            "INSERT INTO {NAMES_TABLE} (rel, col, shown) VALUES ({rel}, {col}, {}) ON CONFLICT (rel, col) DO UPDATE SET shown = excluded.shown",
            sql_str(name)
        )),
        None => out.push(format!("DELETE FROM {NAMES_TABLE} WHERE rel = {rel} AND col = {col}")),
    }
    out
}

/// The name SQL Server shows for a column's DEFAULT: the declared one, or
/// one in the form it makes (`DF__table__column__1A2B3C4D`).
fn default_constraint_name(env: &dyn Env, table: &str, column: &str) -> String {
    env.shown(table, Some(&format!("{DEFAULT_MARK}{}", name_key(column)))).unwrap_or_else(|| {
        let t = env.shown(table, None).unwrap_or_else(|| super::lex::decode_dots(table).into_owned());
        let c = env.shown(table, Some(column)).unwrap_or_else(|| column.to_string());
        let short = |s: &str| s.chars().take(9).collect::<String>();
        format!("DF__{}__{}__{:08X}", short(&t), short(&c), object_id(&format!("{table}\u{1}{column}")))
    })
}

fn column_definition(def: &[Token], cx: &mut Cx) -> Result<String, TsqlError> {
    let name = def
        .first()
        .and_then(|t| t.ident())
        .ok_or_else(|| TsqlError::syntax("a column name was expected"))?;
    const ATTRS: &[&str] = &[
        "NOT",
        "NULL",
        "DEFAULT",
        "IDENTITY",
        "PRIMARY",
        "UNIQUE",
        "CONSTRAINT",
        "COLLATE",
        "REFERENCES",
        "CHECK",
        "ROWGUIDCOL",
        "SPARSE",
        "FOREIGN",
        "INDEX",
        "AS",
        "FILESTREAM",
        "MASKED",
        "ENCRYPTED",
        "GENERATED",
    ];
    let mut k = 1;
    let mut type_end = def.len();
    while k < def.len() {
        if def[k].is_op("(") {
            k = matching_paren(def, k).ok_or_else(|| TsqlError::syntax("unbalanced type"))? + 1;
            continue;
        }
        if ATTRS.iter().any(|a| def[k].is_word(a)) {
            type_end = k;
            break;
        }
        k += 1;
    }
    if type_end == 1 && kw(def, 1, "AS") {
        return Err(TsqlError::unsupported("computed columns"));
    }
    let mut ty = map_type(&def[1..type_end])?;
    let mut attrs: Vec<String> = Vec::new();
    let mut identity = false;
    let mut explicit_collation = false;
    let mut k = type_end;
    while k < def.len() {
        let w = def[k].upper().unwrap_or_default();
        match w.as_str() {
            "NOT" if kw(def, k + 1, "NULL") => {
                attrs.push("NOT NULL".into());
                k += 2;
            }
            "NULL" => {
                attrs.push("NULL".into());
                k += 1;
            }
            // A key's or check's name is kept: `[nodeId] int CONSTRAINT
            // [FK_child_node] REFERENCES …` made the engine's own name, so
            // the catalogue views and a later DROP CONSTRAINT missed it. A
            // DEFAULT's is not an object here, and goes.
            "CONSTRAINT" => {
                let name = def.get(k + 1).and_then(|t| t.ident());
                let keyed = def.get(k + 2).is_some_and(|t| ["PRIMARY", "UNIQUE", "REFERENCES", "CHECK", "FOREIGN"].iter().any(|w| t.is_word(w)));
                if let (Some(name), true) = (name, keyed) {
                    attrs.push(format!("CONSTRAINT {}", ident_sql(name)));
                }
                k += 2;
            }
            "DEFAULT" => {
                let mut e = k + 1;
                if def.get(e).is_some_and(|t| t.is_op("(")) {
                    e = matching_paren(def, e)
                        .ok_or_else(|| TsqlError::syntax("unbalanced DEFAULT"))?
                        + 1;
                } else {
                    // `DEFAULT -1`, `DEFAULT +2.5`: the sign and its number
                    // (Gitea's `max_repo_creation INT DEFAULT -1`; the `1`
                    // was left behind, "Incorrect syntax near '1'").
                    if def.get(e).is_some_and(|t| t.is_op("-") || t.is_op("+"))
                        && def.get(e + 1).is_some_and(|t| matches!(t.tok, Tok::Num(_)))
                    {
                        e += 1;
                    }
                    e += 1;
                    if def.get(e).is_some_and(|t| t.is_op("(")) {
                        e = matching_paren(def, e)
                            .ok_or_else(|| TsqlError::syntax("unbalanced DEFAULT"))?
                            + 1;
                    }
                }
                attrs.push(format!("DEFAULT {}", default_expr(&def[k + 1..e], cx)?));
                k = e;
            }
            "IDENTITY" => {
                identity = true;
                k += 1;
                if def.get(k).is_some_and(|t| t.is_op("(")) {
                    k = matching_paren(def, k)
                        .ok_or_else(|| TsqlError::syntax("unbalanced IDENTITY"))?
                        + 1;
                }
            }
            "PRIMARY" => {
                attrs.push("PRIMARY KEY".into());
                k += 2;
                while kw(def, k, "CLUSTERED") || kw(def, k, "NONCLUSTERED") {
                    k += 1;
                }
            }
            "UNIQUE" => {
                attrs.push("UNIQUE".into());
                k += 1;
                while kw(def, k, "CLUSTERED") || kw(def, k, "NONCLUSTERED") {
                    k += 1;
                }
            }
            "COLLATE" => {
                explicit_collation = true;
                // A case-insensitive collation is the engine's own (the
                // column gets its key companion); a case-sensitive or binary
                // one is the bytes, which is what a column compares by.
                if cx.collations
                    && let Some(engine) = def.get(k + 1).and_then(|t| t.ident()).and_then(engine_collation)
                {
                    // Right after the type: after a DEFAULT it would read
                    // as part of the default's expression.
                    attrs.insert(0, format!("COLLATE {engine}"));
                }
                k += 2;
            }
            "ROWGUIDCOL" | "SPARSE" => k += 1,
            "REFERENCES" | "CHECK" | "FOREIGN" => {
                // A column's `FOREIGN KEY REFERENCES p (id)` is PostgreSQL's
                // `REFERENCES p (id)`: kept whole, its name (the CONSTRAINT
                // before it) was lost with it.
                let from = if w == "FOREIGN" && kw(def, k + 1, "KEY") { k + 2 } else { k };
                no_deferred_key(&def[from..])?;
                attrs.push(render_text(&rewrite_expr(def[from..].to_vec(), cx)?));
                k = def.len();
            }
            _ => {
                return Err(TsqlError::syntax(format!(
                    "Incorrect syntax near '{}'.",
                    render_text(std::slice::from_ref(&def[k]))
                )));
            }
        }
    }
    // A `uniqueidentifier` orders as SQL Server's does (its last six bytes
    // first): the engine's `rdb_guid_order` (`MsConfig::guid_order`).
    if cx.collations && cx.env.guid_order() && ty == "uuid" {
        attrs.insert(0, format!("COLLATE {}", crate::core::rql::collation::GUID_NAME));
    }
    // SQL Server's default collation compares text without case: a text
    // column that names no collation is given the engine's.
    if cx.collations
        && !explicit_collation
        && cx.env.case_insensitive()
        && is_string_type(&def[1..type_end])
        && !kw(def, 1, "XML")
    {
        attrs.insert(0, format!("COLLATE {}", crate::core::rql::collation::CI_NAME));
    }
    if identity {
        ty = match ty.as_str() {
            "smallint" => "smallserial".into(),
            "integer" => "serial".into(),
            "bigint" | "numeric(18,0)" | "numeric(19,0)" | "numeric(38,0)" => "bigserial".into(),
            other => {
                return Err(TsqlError::unsupported(format!(
                    "IDENTITY on a {other} column"
                )));
            }
        };
        attrs.retain(|a| !a.starts_with("DEFAULT"));
    }
    let mut out = format!("{} {ty}", ident_sql(name));
    for a in attrs {
        out.push(' ');
        out.push_str(&a);
    }
    Ok(out)
}

fn index_columns(tokens: &[Token]) -> Result<Vec<String>, TsqlError> {
    let mut out = Vec::new();
    for part in split_commas(tokens) {
        let name = part
            .first()
            .and_then(|t| t.ident())
            .ok_or_else(|| TsqlError::unsupported("an index on an expression"))?;
        let mut c = ident_sql(name);
        if part.last().is_some_and(|t| t.is_word("DESC")) {
            c.push_str(" DESC");
        }
        out.push(c);
    }
    Ok(out)
}

/// Refuses `[NOT] DEFERRABLE` and `INITIALLY …` among `tokens`, what stands
/// after a key's columns: T-SQL has no such clause (102), and a key made
/// without it is checked at once, not when the client asked. An index's
/// filter may read columns of those names.
fn no_deferral(tokens: &[Token]) -> Result<(), TsqlError> {
    match find_top(tokens, 0, &["DEFERRABLE", "INITIALLY", "WHERE"]) {
        Some(at) if !tokens[at].is_word("WHERE") => {
            Err(TsqlError::syntax(format!("Incorrect syntax near '{}'.", render_text(&tokens[at..=at]))))
        }
        _ => Ok(()),
    }
}

/// [`no_deferral`] for a column's constraints from its CHECK or REFERENCES
/// on, which the engine reads as written: only a foreign key's may be
/// deferred.
fn no_deferred_key(tokens: &[Token]) -> Result<(), TsqlError> {
    let mut from = 0;
    loop {
        let foreign = find_top(tokens, from, &["REFERENCES"]).unwrap_or(tokens.len());
        no_deferral(&tokens[from..foreign])?;
        match find_top(tokens, foreign, &["PRIMARY", "UNIQUE", "CHECK"]) {
            Some(next) => from = next,
            None => return Ok(()),
        }
    }
}

/// A table constraint (PRIMARY KEY, UNIQUE, FOREIGN KEY, CHECK) or inline
/// INDEX. Returns the definition, or the statement an index becomes.
fn table_constraint(
    part: &[Token],
    table: &str,
    cx: &mut Cx,
) -> Result<(Option<String>, Option<String>), TsqlError> {
    let mut p = 0;
    let mut name = None;
    if part[0].is_word("CONSTRAINT") {
        name = part.get(1).and_then(|t| t.ident()).map(str::to_string);
        p = 2;
    }
    let head = part.get(p).and_then(|t| t.upper()).unwrap_or_default();
    let named = name
        .as_ref()
        .map(|n| format!("CONSTRAINT {} ", ident_sql(n)))
        .unwrap_or_default();
    let paren = part.iter().position(|t| t.is_op("("));
    match head.as_str() {
        "PRIMARY" | "UNIQUE" => {
            let open = paren.ok_or_else(|| TsqlError::syntax("a key needs columns"))?;
            let close =
                matching_paren(part, open).ok_or_else(|| TsqlError::syntax("unbalanced key"))?;
            no_deferral(&part[close + 1..])?;
            let cols = index_columns(&part[open + 1..close])?;
            let kind = if head == "PRIMARY" {
                "PRIMARY KEY"
            } else {
                "UNIQUE"
            };
            Ok((Some(format!("{named}{kind} ({})", cols.join(", "))), None))
        }
        "FOREIGN" => {
            let open = paren.ok_or_else(|| TsqlError::syntax("a key needs columns"))?;
            let close =
                matching_paren(part, open).ok_or_else(|| TsqlError::syntax("unbalanced key"))?;
            let cols = index_columns(&part[open + 1..close])?;
            let mut rest = part[close + 1..].to_vec();
            // NOT FOR REPLICATION
            if let Some(at) = rest.iter().position(|t| t.is_word("NOT")) {
                if kw(&rest, at + 1, "FOR") {
                    rest.truncate(at);
                }
            }
            let rest = render_text(&rewrite_expr(rest, cx)?);
            Ok((
                Some(format!("{named}FOREIGN KEY ({}) {rest}", cols.join(", "))),
                None,
            ))
        }
        "CHECK" => Ok((
            Some(format!(
                "{named}{}",
                render_text(&rewrite_expr(part[p..].to_vec(), cx)?)
            )),
            None,
        )),
        "INDEX" => {
            let index = part
                .get(p + 1)
                .and_then(|t| t.ident())
                .ok_or_else(|| TsqlError::syntax("INDEX needs a name"))?;
            let open = paren.ok_or_else(|| TsqlError::syntax("an index needs columns"))?;
            let close =
                matching_paren(part, open).ok_or_else(|| TsqlError::syntax("unbalanced index"))?;
            no_deferral(&part[close + 1..])?;
            let unique = part[p..open].iter().any(|t| t.is_word("UNIQUE"));
            if unique {
                only_a_filter_of_nulls(part, open, close)?;
            }
            let cols = index_columns(&part[open + 1..close])?;
            Ok((
                None,
                Some(format!(
                    "CREATE {}INDEX {} ON {} ({})",
                    if unique { "UNIQUE " } else { "" },
                    ident_sql(&crate::sqlcompat::index_name(table, index)),
                    ident_sql(table),
                    cols.join(", ")
                )),
            ))
        }
        _ => Err(TsqlError::syntax(format!(
            "Incorrect syntax near '{head}'."
        ))),
    }
}

fn is_constraint_start(part: &[Token]) -> bool {
    part.first().is_some_and(|t| {
        matches!(t.tok, Tok::Word(_))
            && t.upper().is_some_and(|w| {
                matches!(
                    w.as_str(),
                    "CONSTRAINT" | "PRIMARY" | "UNIQUE" | "FOREIGN" | "CHECK" | "INDEX"
                )
            })
    })
}

/// The engine's `PARTITION BY HASH (columns) [PARTITIONS n]` among the
/// clauses after a table's column list (or after `ALTER TABLE t`), in the
/// engine's spelling, and the clauses without it. `None` when there is no
/// `PARTITION`. Any other partitioning is refused: dropped with the storage
/// clauses, `CREATE TABLE … PARTITION BY HASH (…)` made a plain table and
/// reported success.
fn partition_clause(tokens: &[Token]) -> Result<(Option<String>, Vec<Token>), TsqlError> {
    let mut depth = 0i32;
    let mut at = None;
    for (k, t) in tokens.iter().enumerate() {
        if t.is_op("(") {
            depth += 1;
        } else if t.is_op(")") {
            depth -= 1;
        } else if depth == 0 && t.is_word("PARTITION") {
            at = Some(k);
            break;
        }
    }
    let Some(at) = at else { return Ok((None, tokens.to_vec())) };
    let hash = kw(tokens, at + 1, "BY") && kw(tokens, at + 2, "HASH") && tokens.get(at + 3).is_some_and(|t| t.is_op("("));
    if !hash {
        return Err(TsqlError::unsupported("PARTITION BY RANGE or LIST; RasterizedDB partitions tables only by HASH (columns)"));
    }
    let close = matching_paren(tokens, at + 3).ok_or_else(|| TsqlError::syntax("unbalanced PARTITION BY HASH"))?;
    let mut columns = Vec::new();
    for part in split_commas(&tokens[at + 4..close]) {
        match part.as_slice() {
            [column] if column.ident().is_some() => columns.push(ident_sql(&column.ident().expect("checked").to_lowercase())),
            _ => return Err(TsqlError::syntax("PARTITION BY HASH takes column names")),
        }
    }
    if columns.is_empty() {
        return Err(TsqlError::syntax("PARTITION BY HASH takes column names"));
    }
    let mut clause = format!("PARTITION BY HASH ({})", columns.join(", "));
    let mut end = close + 1;
    if kw(tokens, end, "PARTITIONS") {
        match tokens.get(end + 1).map(|t| &t.tok) {
            Some(Tok::Num(n)) if n.bytes().all(|b| b.is_ascii_digit()) => clause.push_str(&format!(" PARTITIONS {n}")),
            _ => return Err(TsqlError::syntax("PARTITIONS takes a number")),
        }
        end += 2;
    }
    let mut rest = tokens[..at].to_vec();
    rest.extend(tokens[end..].iter().cloned());
    Ok((Some(clause), rest))
}

/// Storage clauses after a table or index: `ON [PRIMARY]`, `WITH (…)`,
/// `TEXTIMAGE_ON …`, dropped.
fn strip_storage(tokens: &[Token]) -> Result<(), TsqlError> {
    let mut k = 0;
    while k < tokens.len() {
        let w = tokens[k].upper().unwrap_or_default();
        match w.as_str() {
            // `ON scheme(column)`: a partition scheme, which there is none
            // of (CREATE PARTITION SCHEME is refused). Dropped with the
            // filegroup clauses, the table was made unpartitioned and the
            // statement reported success.
            "ON" if tokens.get(k + 2).is_some_and(|t| t.is_op("(")) => {
                return Err(TsqlError::unsupported("ON <partition scheme>(column); partition a table with PARTITION BY HASH (columns)"));
            }
            "ON" | "TEXTIMAGE_ON" | "FILESTREAM_ON" => k += 2,
            "WITH" => {
                if tokens.get(k + 1).is_some_and(|t| t.is_op("(")) {
                    k = matching_paren(tokens, k + 1)
                        .ok_or_else(|| TsqlError::syntax("unbalanced WITH"))?
                        + 1;
                } else {
                    k += 1;
                }
            }
            "INCLUDE" => {
                k = matching_paren(tokens, k + 1)
                    .ok_or_else(|| TsqlError::syntax("unbalanced INCLUDE"))?
                    + 1;
            }
            _ if tokens[k].is_op("(") || tokens[k].is_op(")") || tokens[k].is_op(",") => k += 1,
            _ => k += 1,
        }
    }
    Ok(())
}

/// The engine collation a SQL Server collation means, `None` for the bytes:
/// `…_CI_AI` ignores case and accents, any other `…_CI…` case only;
/// `…_CS…` and `…_BIN`/`…_BIN2` compare by the bytes.
pub(crate) fn engine_collation(name: &str) -> Option<&'static str> {
    let n = name.to_ascii_uppercase();
    if !n.contains("_CI") {
        None
    } else if n.contains("_CI_AI") {
        Some(crate::core::rql::collation::CIA_NAME)
    } else {
        Some(crate::core::rql::collation::CI_NAME)
    }
}

/// Where the SQL Server front end keeps the spellings tables and columns
/// were declared with: names are folded to lower case for the engine (SQL
/// Server compares them without case), and shown as declared, which
/// SqlBulkCopy's column mappings match exactly.
pub(crate) const NAMES_TABLE: &str = "__rdb_tds_names";
/// `col` of a view's text as CREATE VIEW gave it, and of the engine's text of
/// it then (`record_definition`). Read with the views, not with the names.
pub(crate) const DEFINITION_MARK: &str = "!definition";
pub(crate) const STORED_MARK: &str = "!stored";
/// How the statement making [`NAMES_TABLE`] starts, and the whole of it.
pub(crate) const CREATE_NAMES_TABLE: &str = "CREATE TABLE IF NOT EXISTS __rdb_tds_names ";
pub(crate) const CREATE_NAMES_TABLE_IN_FULL: &str = "CREATE TABLE IF NOT EXISTS __rdb_tds_names (rel text NOT NULL, col text NOT NULL, shown text NOT NULL, PRIMARY KEY (rel, col))";

/// The engine's key for a declared name: folded and fitted as `ident_sql`
/// stores it.
fn name_key(name: &str) -> String {
    crate::sqlcompat::fit_name(name.to_lowercase())
}

/// The statements recording `relation`'s declared spellings: its own
/// (`shown`, when given) and its columns'. With `replace`, what was
/// recorded for the relation before goes first (a CREATE TABLE).
pub(crate) fn record_names(
    relation: &str,
    shown: Option<&str>,
    columns: &[String],
    objects: &[(String, String)],
    replace: bool,
) -> Vec<String> {
    let lit = |s: &str| sql_str(&super::lex::decode_dots(s));
    let key = |s: &str| sql_str(s);
    let relation = &name_key(relation);
    let mut rows: Vec<String> = Vec::new();
    if let Some(shown) = shown {
        rows.push(format!("({}, '', {})", key(relation), lit(shown)));
    }
    for c in columns {
        rows.push(format!("({}, {}, {})", key(relation), key(&name_key(c)), lit(c)));
    }
    // Constraints and indexes, by the name the engine holds them under
    // (`OBJECT_MARK` + it): the names its errors quote.
    for (engine, shown) in objects {
        rows.push(format!("({}, {}, {})", key(relation), key(&format!("{OBJECT_MARK}{}", name_key(engine))), lit(shown)));
    }
    let mut out = vec![CREATE_NAMES_TABLE_IN_FULL.to_string()];
    if replace {
        out.push(format!("DELETE FROM {NAMES_TABLE} WHERE rel = {}", key(relation)));
    }
    if !rows.is_empty() {
        out.push(format!(
            "INSERT INTO {NAMES_TABLE} (rel, col, shown) VALUES {} ON CONFLICT (rel, col) DO UPDATE SET shown = excluded.shown",
            rows.join(", ")
        ));
    }
    out
}

/// The statements keeping `NAMES_TABLE` in step with an sp_rename of
/// `parts` (the old name's parts, folded, `dbo` left out) to `new` (dots
/// encoded): a column's, an index's or a table's (`kind` empty or OBJECT).
pub(crate) fn rename_records(parts: &[String], new: &str, kind: &str) -> Vec<String> {
    let names = NAMES_TABLE;
    // No `#` name is recorded: the databases' own names are kept under one
    // (`mssql::conn`, `DATABASES_REL`), which are no table's to write.
    let object = kind.is_empty() || kind == "OBJECT";
    let of = parts.len().checked_sub(if object { 1 } else { 2 }).and_then(|i| parts.get(i));
    if of.is_some_and(|table| table.starts_with('#')) {
        return Vec::new();
    }
    if object && new.starts_with('#') {
        return of.map_or_else(Vec::new, |old| record_names(old, None, &[], &[], true));
    }
    if kind == "COLUMN" && parts.len() >= 2 {
        let table = &parts[parts.len() - 2];
        // The old spelling goes first: a rename in case only
        // keeps its key.
        let mut r = record_names(table, None, &[], &[], false);
        r.push(format!(
            "DELETE FROM {names} WHERE rel = {} AND col = {}",
            sql_str(table),
            sql_str(&parts[parts.len() - 1])
        ));
        r.extend(record_names(table, None, &[new.to_string()], &[], false));
        r
    } else if kind == "INDEX" && parts.len() >= 2 {
        let table = &parts[parts.len() - 2];
        let object = (crate::sqlcompat::index_name(table, new), new.to_string());
        record_names(table, None, &[], &[object], false)
    } else if kind.is_empty() || kind == "OBJECT" {
        let old = parts.last().cloned().unwrap_or_default();
        let mut r = record_names(new, None, &[], &[], false);
        r.push(format!(
            "UPDATE {names} SET rel = {} WHERE rel = {}",
            sql_str(&name_key(new)),
            sql_str(&old)
        ));
        r.extend(record_names(new, Some(new), &[], &[], false));
        r
    } else {
        Vec::new()
    }
}

/// The statements recording the declared names a T-SQL script would make
/// (`EXEC sp_rdb_record_names @script = N'…'`), none of its statements
/// run: for databases made before names were recorded, from the script
/// that made them (`dotnet ef migrations script --idempotent`). Its CREATE
/// TABLE, ALTER TABLE … ADD, CREATE INDEX and sp_rename, in order, also
/// inside IF / BEGIN … END and `EXEC(N'…')`.
pub(crate) fn names_from_script(script: &str, env: &dyn Env) -> Result<Vec<String>, TsqlError> {
    // `GO` separates a script's batches for its client.
    let text: String = script
        .lines()
        .filter(|l| !l.trim().eq_ignore_ascii_case("GO"))
        .collect::<Vec<_>>()
        .join("\n");
    let tokens = super::lex::lex(&text).map_err(|e| TsqlError::syntax(e.0))?;
    let mut out = Vec::new();
    fn walk(stmts: &[Stmt], env: &dyn Env, out: &mut Vec<String>) -> Result<(), TsqlError> {
        if crate::core::stack_limit::low() {
            return Err(TsqlError::too_deep());
        }
        for stmt in stmts {
            match stmt {
                Stmt::Simple(tokens) => simple(tokens, env, out)?,
                Stmt::Block(b) => walk(b, env, out)?,
                Stmt::If { then, otherwise, .. } => {
                    walk(std::slice::from_ref(then.as_ref()), env, out)?;
                    if let Some(o) = otherwise {
                        walk(std::slice::from_ref(o.as_ref()), env, out)?;
                    }
                }
                Stmt::While { body, .. } => walk(std::slice::from_ref(body.as_ref()), env, out)?,
                Stmt::Try { body, catch } => {
                    walk(body, env, out)?;
                    walk(catch, env, out)?;
                }
            }
        }
        Ok(())
    }
    fn simple(tokens: &[Token], env: &dyn Env, out: &mut Vec<String>) -> Result<(), TsqlError> {
        let head = tokens.first().and_then(|t| t.upper()).unwrap_or_default();
        let second = tokens.get(1).and_then(|t| t.upper()).unwrap_or_default();
        let strings = |from: usize| -> Vec<String> {
            tokens[from..]
                .iter()
                .filter_map(|t| match &t.tok {
                    Tok::Str(b) => Some(String::from_utf8_lossy(b).into_owned()),
                    _ => None,
                })
                .collect()
        };
        match (head.as_str(), second.as_str()) {
            ("CREATE", "TABLE") | ("CREATE", "INDEX" | "UNIQUE" | "CLUSTERED" | "NONCLUSTERED") | ("ALTER", "TABLE") => {
                // What the statement would record, not the statement.
                if let Ok(f) = translate(&render_text(tokens), tokens.to_vec(), env) {
                    out.extend(f.system);
                }
            }
            ("EXEC" | "EXECUTE", _) => {
                let name = tokens.get(1).and_then(|t| t.ident()).unwrap_or("").to_ascii_lowercase();
                if name == "sp_rename" {
                    let args = strings(2);
                    if args.len() >= 2 {
                        let parts: Vec<String> = super::lex::name_parts(&args[0])
                            .into_iter()
                            .map(|p| p.to_lowercase())
                            .filter(|p| p != "dbo")
                            .collect();
                        let new = super::lex::encode_dots(args[1].trim_matches(['[', ']']).to_string());
                        let kind = args.get(2).map(|k| k.to_ascii_uppercase()).unwrap_or_default();
                        out.extend(rename_records(&parts, &new, &kind));
                    }
                } else if name.is_empty() || name == "sp_executesql" {
                    // `EXEC(N'…')`, `EXEC sp_executesql N'…'`: the text run.
                    if let Some(inner) = strings(1).into_iter().next() {
                        let inner_tokens = super::lex::lex(&inner).map_err(|e| TsqlError::syntax(e.0))?;
                        walk(&parse_batch(&inner_tokens)?, env, out)?;
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
    walk(&parse_batch(&tokens)?, env, &mut out)?;
    Ok(out)
}

/// The statement forgetting every name recorded for `relation`.
pub(crate) fn forget_names(relation: &str) -> String {
    format!("DELETE FROM {NAMES_TABLE} WHERE rel = {}", sql_str(relation))
}

/// The relations whose names `statements`, as [`names_from_script`] gives
/// them, write; `None` when one is not read.
pub(crate) fn recorded_relations(statements: &[String]) -> Option<Vec<String>> {
    // A [`sql_str`] at the head of `text`, and what follows it.
    fn string(text: &str) -> Option<(String, &str)> {
        let body = text.strip_prefix('\'')?;
        let mut from = 0;
        loop {
            let at = from + body[from..].find('\'')?;
            if !body[at + 1..].starts_with('\'') {
                return Some((body[..at].replace("''", "'"), &body[at + 1..]));
            }
            from = at + 2;
        }
    }
    let mut out: Vec<String> = Vec::new();
    for statement in statements {
        if statement.starts_with(&format!("CREATE TABLE IF NOT EXISTS {NAMES_TABLE} ")) {
            continue;
        }
        if let Some(rows) = statement.strip_prefix(&format!("INSERT INTO {NAMES_TABLE} (rel, col, shown) VALUES ")) {
            let mut rest = rows;
            loop {
                let (rel, after) = string(rest.strip_prefix('(')?)?;
                let (_, after) = string(after.strip_prefix(", ")?)?;
                let (_, after) = string(after.strip_prefix(", ")?)?;
                out.push(rel);
                let after = after.strip_prefix(')')?;
                match after.strip_prefix(", ") {
                    Some(next) => rest = next,
                    None if after.starts_with(" ON CONFLICT ") => break,
                    None => return None,
                }
            }
        } else if let Some(rest) = statement.strip_prefix(&format!("DELETE FROM {NAMES_TABLE} WHERE rel = ")) {
            out.push(string(rest)?.0);
        } else {
            let (new, rest) = string(statement.strip_prefix(&format!("UPDATE {NAMES_TABLE} SET rel = "))?)?;
            out.push(new);
            out.push(string(rest.strip_prefix(" WHERE rel = ")?)?.0);
        }
    }
    out.sort();
    out.dedup();
    Some(out)
}

/// Marks a recorded constraint's or index's name in `NAMES_TABLE`'s `col`.
pub(crate) const OBJECT_MARK: char = '#';

/// A table constraint's or inline index's name: the engine's and as
/// written.
fn constraint_object(part: &[Token], table: &str) -> Option<(String, String)> {
    if part.first()?.is_word("CONSTRAINT") {
        let name = part.get(1)?.ident()?;
        return Some((name.to_string(), name.to_string()));
    }
    if part.first()?.is_word("INDEX") {
        let name = part.get(1)?.ident()?;
        return Some((crate::sqlcompat::index_name(table, name), name.to_string()));
    }
    None
}

/// The last part of the name at `i`, as written.
fn shown_name_at(tokens: &[Token], i: usize) -> Option<String> {
    let mut j = i;
    let mut name = tokens.get(j)?.ident()?.to_string();
    while tokens.get(j + 1).is_some_and(|t| t.is_op(".")) {
        match tokens.get(j + 2).and_then(|t| t.ident()) {
            Some(next) => {
                name = next.to_string();
                j += 2;
            }
            None => j += 1,
        }
    }
    Some(name)
}

fn rewrite_create_table(tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, TsqlError> {
    cx.collations = true;
    let (table, after) =
        table_name_at(&tokens, 2).ok_or_else(|| TsqlError::syntax("CREATE TABLE needs a name"))?;
    let temporary = table.starts_with('#');
    if !tokens.get(after).is_some_and(|t| t.is_op("(")) {
        return Err(TsqlError::syntax("CREATE TABLE needs a column list"));
    }
    let close = matching_paren(&tokens, after)
        .ok_or_else(|| TsqlError::syntax("unbalanced column list"))?;
    let (partition, storage) = partition_clause(&tokens[close + 1..])?;
    strip_storage(&storage)?;
    let mut defs = Vec::new();
    let mut later = Vec::new();
    let mut declared: Vec<String> = Vec::new();
    // The columns' DEFAULT constraint names (`default_records`).
    let mut default_names: Vec<(String, String)> = Vec::new();
    // And their declared collations (`COLLATION_MARK`).
    let mut collation_names: Vec<(String, String)> = Vec::new();
    // And the columns declared non-Unicode (`VARCHAR_MARK`).
    let mut varchar_columns: Vec<String> = Vec::new();
    let mut objects: Vec<(String, String)> = Vec::new();
    let parts = split_commas(&tokens[after + 1..close]);
    cx.level = Some(whole::Level::of_definitions(&parts, None));
    for part in parts {
        if part.is_empty() {
            continue;
        }
        if is_constraint_start(&part) {
            objects.extend(constraint_object(&part, &table));
            let (def, statement) = table_constraint(&part, &table, cx)?;
            defs.extend(def);
            later.extend(statement);
        } else {
            if let Some(name) = part.first().and_then(|t| t.ident()) {
                declared.push(name.to_string());
            }
            // A column's named key or check, as a table's.
            objects.extend(
                part.iter()
                    .enumerate()
                    .filter(|(_, t)| t.is_word("CONSTRAINT"))
                    .filter(|(at, _)| !kw(&part, at + 2, "DEFAULT"))
                    .filter_map(|(at, _)| constraint_object(&part[at..], &table)),
            );
            // A column's `CONSTRAINT n UNIQUE` is kept under the key name
            // the engine gives a column's UNIQUE (`<table>_<column>_key`):
            // its declared name recorded under that too.
            if let Some(column) = part.first().and_then(|t| t.ident()) {
                for (at, _) in part.iter().enumerate().filter(|(_, t)| t.is_word("CONSTRAINT")) {
                    if kw(&part, at + 2, "UNIQUE")
                        && let Some(n) = part.get(at + 1).and_then(|t| t.ident())
                    {
                        let engine = crate::core::rql::unique_key::implicit_key_name(&name_key(&table), &name_key(column));
                        objects.push((engine, n.to_string()));
                    }
                }
            }
            if let (Some((_, Some(name), _)), Some(column)) = (column_default(&part)?, part.first().and_then(|t| t.ident())) {
                if !temporary {
                    refuse_taken_default_name(cx.env, &name, None)?;
                    if default_names.iter().any(|(_, n): &(String, String)| n.eq_ignore_ascii_case(&name)) {
                        return Err(TsqlError::new(2714, format!("There is already an object named '{name}' in the database.")));
                    }
                }
                default_names.push((column.to_string(), name));
            }
            if let (Some(collation), Some(column)) = (declared_collation(&part), part.first().and_then(|t| t.ident())) {
                collation_names.push((column.to_string(), collation));
            }
            if declares_varchar(&part) && let Some(column) = part.first().and_then(|t| t.ident()) {
                varchar_columns.push(column.to_string());
            }
            defs.push(column_definition(&part, cx)?);
            // SQL Server's seventh fractional digit, beside the column.
            if !temporary && part.len() > 1 && keeps_ticks(&part[1..]) {
                if let Some(name) = part.first().and_then(|t| t.ident()) {
                    defs.push(format!("{} smallint NULL", ident_sql(&tick_column(&name.to_lowercase()))));
                }
            }
        }
    }
    let mut statements = vec![format!(
        "CREATE {}TABLE {} ({})",
        if temporary { "TEMPORARY " } else { "" },
        ident_sql(&table),
        defs.join(", ")
    )];
    statements.extend(later);
    // Partitioned by converting the table just made, which is empty: the
    // engine's CREATE refuses a partitioned table with a collated column
    // (every text and uniqueidentifier column here has one), and its
    // conversion carries them.
    if let Some(clause) = partition {
        statements.push(format!("ALTER TABLE {} {clause}", ident_sql(&table)));
    }
    let mut system = Vec::new();
    if !temporary {
        let shown = shown_name_at(&tokens, 2);
        system.extend(record_names(&table, shown.as_deref(), &declared, &objects, true));
        for (column, name) in &default_names {
            system.extend(default_records(&table, column, Some(name)));
        }
        for (column, name) in &collation_names {
            system.extend(marked_records(COLLATION_MARK, &table, column, Some(name)));
        }
        for column in &varchar_columns {
            system.extend(marked_records(VARCHAR_MARK, &table, column, Some("1")));
        }
    }
    Ok(Forward {
        statements,
        kind: Kind::Ddl,
        extra_column: None,
        aliases: Vec::new(),
        database: None,
        ticks: Vec::new(),
        binary_lengths: Vec::new(),
        system,
    })
}

fn rewrite_alter_table(tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, TsqlError> {
    let (table, after) =
        table_name_at(&tokens, 2).ok_or_else(|| TsqlError::syntax("ALTER TABLE needs a name"))?;
    let t = ident_sql(&table);
    let mut statements = Vec::new();
    // The declared names it records (`Forward::system`).
    let mut system: Vec<String> = Vec::new();
    let mut k = after;
    // WITH CHECK / WITH NOCHECK before ADD CONSTRAINT.
    if kw(&tokens, k, "WITH") && (kw(&tokens, k + 1, "CHECK") || kw(&tokens, k + 1, "NOCHECK")) {
        k += 2;
    }
    let verb = tokens.get(k).and_then(|x| x.upper()).unwrap_or_default();
    match verb.as_str() {
        // The engine's conversion of a table to a partitioned one, which
        // SQL Server has no statement for.
        "PARTITION" => {
            let (partition, rest) = partition_clause(&tokens[k..])?;
            if let Some(extra) = rest.first() {
                return Err(TsqlError::syntax(format!("unexpected {} after PARTITION BY HASH", render_text(std::slice::from_ref(extra)))));
            }
            statements.push(format!("ALTER TABLE {t} {}", partition.expect("PARTITION was read")));
        }
        "ADD" => {
            // A column added takes collations as a created one does.
            cx.collations = true;
            let parts = split_commas(&tokens[k + 1..]);
            cx.level = Some(whole::Level::of_definitions(&parts, Some(&table)));
            for mut part in parts {
                if part.is_empty() {
                    continue;
                }
                // `… DEFAULT 0 WITH VALUES`: the existing rows take the
                // default too (without it a NULL column leaves them NULL).
                // It belongs to the DEFAULT, and other column constraints may
                // follow it: `DEFAULT 0 WITH VALUES NOT NULL` (Keycloak 26.8.0).
                let at_values = (1..part.len()).find(|&i| kw(&part, i - 1, "WITH") && kw(&part, i, "VALUES"));
                let with_values = at_values.is_some();
                if let Some(i) = at_values {
                    part.drain(i - 1..=i);
                }
                // `ADD [CONSTRAINT df] DEFAULT expr FOR column`: the
                // column's default, its name recorded.
                let at = if kw(&part, 0, "CONSTRAINT") { 2 } else { 0 };
                if kw(&part, at, "DEFAULT") {
                    let e = default_end(&part, at)?;
                    if !kw(&part, e, "FOR") || part.len() != e + 2 {
                        return Err(TsqlError::syntax("a DEFAULT constraint needs FOR and a column"));
                    }
                    let column = part[e + 1].ident().ok_or_else(|| TsqlError::syntax("a column name was expected"))?;
                    if let Some(name) = (at == 2).then(|| part[1].ident()).flatten() {
                        refuse_taken_default_name(cx.env, name, None)?;
                    }
                    statements.push(format!(
                        "ALTER TABLE {t} ALTER COLUMN {} SET DEFAULT {}",
                        ident_sql(column),
                        default_expr(&part[at + 1..e], cx)?
                    ));
                    if !table.starts_with('#') {
                        let name = (at == 2).then(|| part[1].ident()).flatten();
                        system.extend(default_records(&table, column, name));
                    }
                    continue;
                }
                if is_constraint_start(&part) {
                    let (def, statement) = table_constraint(&part, &table, cx)?;
                    if let Some(d) = def {
                        statements.push(format!("ALTER TABLE {t} ADD {d}"));
                    }
                    statements.extend(statement);
                    if !table.starts_with('#') {
                        if let Some(object) = constraint_object(&part, &table) {
                            system.extend(record_names(&table, None, &[], &[object], false));
                        }
                    }
                } else {
                    let mut p = part;
                    if p.first().is_some_and(|x| x.is_word("COLUMN")) {
                        p.remove(0);
                    }
                    // SQL Server gives the rows already there a NULL
                    // column's default only `WITH VALUES`; the engine's ADD
                    // COLUMN, as PostgreSQL's, gives it them. So such a
                    // column is added bare and given its default after.
                    let default = column_default(&p)?;
                    if let Some((_, Some(name), _)) = &default {
                        refuse_taken_default_name(cx.env, name, None)?;
                    }
                    let not_null = p.windows(2).any(|w| w[0].is_word("NOT") && w[1].is_word("NULL"));
                    let identity = p.iter().any(|x| x.is_word("IDENTITY"));
                    let mut later_default = None;
                    if let Some((range, _, expr)) = &default {
                        if !with_values && !not_null && !identity {
                            later_default = Some(default_expr(expr, cx)?);
                            p.drain(range.clone());
                        }
                    }
                    statements.push(format!(
                        "ALTER TABLE {t} ADD COLUMN {}",
                        column_definition(&p, cx)?
                    ));
                    if let (Some(expr), Some(name)) = (later_default, p.first().and_then(|x| x.ident())) {
                        statements.push(format!("ALTER TABLE {t} ALTER COLUMN {} SET DEFAULT {expr}", ident_sql(name)));
                    }
                    if !table.starts_with('#') {
                        if let (Some((_, name, _)), Some(column)) = (&default, p.first().and_then(|x| x.ident())) {
                            system.extend(default_records(&table, column, name.as_deref()));
                        }
                        if let Some(column) = p.first().and_then(|x| x.ident()) {
                            system.extend(marked_records(COLLATION_MARK, &table, column, declared_collation(&p).as_deref()));
                            system.extend(marked_records(VARCHAR_MARK, &table, column, declares_varchar(&p).then_some("1")));
                        }
                    }
                    if !table.starts_with('#') && p.len() > 1 && keeps_ticks(&p[1..]) {
                        if let Some(name) = p.first().and_then(|x| x.ident()) {
                            statements.push(format!(
                                "ALTER TABLE {t} ADD COLUMN {} smallint NULL",
                                ident_sql(&tick_column(&name.to_lowercase()))
                            ));
                        }
                    }
                    if !table.starts_with('#') {
                        if let Some(name) = p.first().and_then(|x| x.ident()) {
                            system.extend(record_names(&table, None, &[name.to_string()], &[], false));
                        }
                    }
                }
            }
        }
        "DROP" => {
            let mut rest = tokens[k + 1..].to_vec();
            let what = rest.first().and_then(|x| x.upper()).unwrap_or_default();
            let constraint = what == "CONSTRAINT";
            if what == "COLUMN" || constraint {
                rest.remove(0);
            }
            let mut if_exists = false;
            if kw(&rest, 0, "IF") && kw(&rest, 1, "EXISTS") {
                if_exists = true;
                rest.drain(..2);
            }
            for part in split_commas(&rest) {
                let name = part
                    .first()
                    .and_then(|x| x.ident())
                    .ok_or_else(|| TsqlError::syntax("a name was expected"))?;
                // A column's DEFAULT, by the name `sys.default_constraints`
                // gives it: the column loses its default (EF Core and
                // Liquibase drop it so before they alter the column).
                if constraint {
                    let column = cx.env.database().schema_view(&table).and_then(|view| {
                        let schema = view.schema();
                        schema
                            .fields
                            .iter()
                            .filter(|f| !f.is_deleted)
                            .filter(|f| schema.defaults.iter().any(|d| !d.is_deleted && d.column == f.name))
                            .find(|f| default_constraint_name(cx.env, &table, &f.name).eq_ignore_ascii_case(name))
                            .map(|f| f.name.clone())
                    });
                    if let Some(column) = column {
                        statements.push(format!("ALTER TABLE {t} ALTER COLUMN {} DROP DEFAULT", ident_sql(&column)));
                        if !table.starts_with('#') {
                            system.extend(default_records(&table, &column, None));
                        }
                        continue;
                    }
                }
                statements.push(format!(
                    "ALTER TABLE {t} DROP {} {}{}",
                    if constraint { "CONSTRAINT" } else { "COLUMN" },
                    if if_exists { "IF EXISTS " } else { "" },
                    ident_sql(name)
                ));
            }
        }
        "ALTER" => {
            // ALTER COLUMN c type [NULL | NOT NULL]
            let def = &tokens[k + 2..];
            let name = def
                .first()
                .and_then(|x| x.ident())
                .ok_or_else(|| TsqlError::syntax("a column name was expected"))?;
            let null_at = def
                .iter()
                .position(|x| x.is_word("NULL") || x.is_word("NOT") || x.is_word("COLLATE"))
                .unwrap_or(def.len());
            let ty = map_type(&def[1..null_at])?;
            // `ALTER COLUMN v nvarchar(10) COLLATE …` that changes whether
            // the column compares with case: refused (0A000) rather than
            // reported done and ignored (a CI column stayed CI, and `v =
            // N'x'` kept matching 'X').
            if let Some(at) = def.iter().position(|x| x.is_word("COLLATE")) {
                let wanted = def.get(at + 1).and_then(|n| n.ident()).unwrap_or("");
                let wanted_ci = engine_collation(wanted).is_some();
                let current_ci = cx.env.database().schema_view(&table).is_some_and(|view| {
                    let fields = &view.schema().fields;
                    fields
                        .iter()
                        .find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(name))
                        .is_some_and(|f| !crate::core::rql::collation::of(&f.name, fields).is_binary())
                });
                if wanted_ci != current_ci {
                    return Err(TsqlError::unsupported("ALTER COLUMN changing a column's collation"));
                }
            }
            // SQL Server converts the values implicitly (`nvarchar` to
            // `tinyint`, Keycloak 21.1.0); PostgreSQL wants the USING it
            // means. A text target keeps the column's own path.
            let text = ["text", "varchar", "char", "character", "bpchar"].iter().any(|p| ty.to_ascii_lowercase().starts_with(p));
            // A case-insensitive column retyped to a type with no collation
            // (Keycloak 21.1.0: nvarchar to tinyint) is refused by the engine
            // (its key companion). Rebuilding it as a new column moved it to
            // the end of the table, left the new column behind when the
            // conversion failed and dropped its DEFAULT: worse than the
            // refusal, which stands until the retype keeps the column in place.
            // Only a text column needs it: on a time column (datetime2 to
            // datetime) the USING took the full rewrite, which left the
            // column labelled datetime2 and its new values unrounded.
            let from_text = cx.env.database().schema_view(&table).is_some_and(|view| {
                view.schema().fields.iter().any(|f| {
                    !f.is_deleted
                        && f.name.eq_ignore_ascii_case(name)
                        && f.db_type == crate::core::db_type::DbType::STRING
                })
            });
            let using = if text || !from_text { String::new() } else { format!(" USING {}::{ty}", ident_sql(name)) };
            if !table.starts_with('#') && text {
                system.extend(marked_records(COLLATION_MARK, &table, name, declared_collation(def).as_deref()));
            }
            statements.push(format!(
                "ALTER TABLE {t} ALTER COLUMN {} TYPE {ty}{using}",
                ident_sql(name)
            ));
            if def[null_at..].iter().any(|x| x.is_word("NOT")) {
                statements.push(format!(
                    "ALTER TABLE {t} ALTER COLUMN {} SET NOT NULL",
                    ident_sql(name)
                ));
            } else if def[null_at..].iter().any(|x| x.is_word("NULL")) {
                statements.push(format!(
                    "ALTER TABLE {t} ALTER COLUMN {} DROP NOT NULL",
                    ident_sql(name)
                ));
            } else {
                // Neither: SQL Server makes the column nullable again
                // (ANSI_NULL_DFLT_ON, every SqlClient and ODBC session's),
                // where it kept a NOT NULL here. A key column stays as it is.
                let keyed = cx.env.database().schema_view(&table).is_some_and(|view| {
                    let schema = view.schema();
                    schema.primary_key.as_deref().is_some_and(|pk| pk.eq_ignore_ascii_case(name))
                        || crate::core::rql::unique_key::primary_key_of(schema)
                            .is_some_and(|pk| pk.columns.iter().any(|c| c.eq_ignore_ascii_case(name)))
                });
                if !keyed {
                    statements.push(format!(
                        "ALTER TABLE {t} ALTER COLUMN {} DROP NOT NULL",
                        ident_sql(name)
                    ));
                }
            }
        }
        "CHECK" | "NOCHECK" | "ENABLE" | "DISABLE" | "SET" | "REBUILD" | "SWITCH" => {}
        other => return Err(TsqlError::unsupported(format!("ALTER TABLE … {other}"))),
    }
    if statements.is_empty() {
        statements.push(String::new());
    }
    Ok(Forward {
        statements,
        kind: Kind::Ddl,
        extra_column: None,
        aliases: Vec::new(),
        database: None,
        ticks: Vec::new(),
        binary_lengths: Vec::new(),
        system,
    })
}

/// The columns of a filter made only of `col IS NOT NULL` joined by `AND`
/// (parentheses allowed), lower-cased; `None` for any other filter.
fn not_null_filter(tokens: &[Token]) -> Option<Vec<String>> {
    let body: Vec<&Token> = tokens
        .iter()
        .filter(|t| !t.is_op("(") && !t.is_op(")"))
        .collect();
    let mut out = Vec::new();
    let mut i = 0;
    loop {
        let col = body.get(i)?.ident()?.to_lowercase();
        if !(body.get(i + 1)?.is_word("IS")
            && body.get(i + 2)?.is_word("NOT")
            && body.get(i + 3)?.is_word("NULL"))
        {
            return None;
        }
        out.push(col);
        i += 4;
        match body.get(i) {
            None => return Some(out),
            Some(t) if t.is_word("AND") => i += 1,
            Some(_) => return None,
        }
    }
}

/// A filter only narrows which rows an index holds. Not unique, the index
/// over every row answers the same queries. Unique, a filter of
/// `k IS NOT NULL [AND …]` over key columns leaves out only rows whose key
/// holds a NULL, which a unique key here never compares equal anyway (EF Core
/// puts one on every unique index over a nullable column). Any other filter
/// would constrain different rows and is refused. `open` and `close` are the
/// parentheses of the index's columns in `tokens`.
fn only_a_filter_of_nulls(tokens: &[Token], open: usize, close: usize) -> Result<(), TsqlError> {
    // From past the column list: started on its `)`, the search ran at
    // depth -1 and never found the WHERE.
    let Some(w) = find_top(tokens, close + 1, &["WHERE"]) else { return Ok(()) };
    let keys: Vec<String> = split_commas(&tokens[open + 1..close])
        .iter()
        .filter_map(|p| p.first().and_then(|t| t.ident()).map(str::to_lowercase))
        .collect();
    let end = find_top(tokens, w + 1, &["WITH", "ON"]).unwrap_or(tokens.len());
    match not_null_filter(&tokens[w + 1..end]) {
        Some(filtered) if filtered.iter().all(|c| keys.contains(c)) => Ok(()),
        _ => Err(TsqlError::unsupported("a filtered unique index other than `key IS NOT NULL [AND …]`")),
    }
}

fn rewrite_create_index(tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, TsqlError> {
    let _ = cx;
    let unique = tokens.iter().take(4).any(|t| t.is_word("UNIQUE"));
    let at = tokens
        .iter()
        .position(|t| t.is_word("INDEX"))
        .ok_or_else(|| TsqlError::syntax("CREATE INDEX was expected"))?;
    let name = tokens
        .get(at + 1)
        .and_then(|t| t.ident())
        .ok_or_else(|| TsqlError::syntax("CREATE INDEX needs a name"))?;
    let on =
        find_top(&tokens, at, &["ON"]).ok_or_else(|| TsqlError::syntax("CREATE INDEX needs ON"))?;
    let (table, after) = table_name_at(&tokens, on + 1)
        .ok_or_else(|| TsqlError::syntax("CREATE INDEX needs a table"))?;
    let open = (after..tokens.len())
        .find(|&k| tokens[k].is_op("("))
        .ok_or_else(|| TsqlError::syntax("CREATE INDEX needs columns"))?;
    let close =
        matching_paren(&tokens, open).ok_or_else(|| TsqlError::syntax("unbalanced column list"))?;
    no_deferral(&tokens[close + 1..])?;
    let cols = index_columns(&tokens[open + 1..close])?;
    if unique {
        only_a_filter_of_nulls(&tokens, open, close)?;
    }
    let statements = vec![format!(
        "CREATE {}INDEX {} ON {} ({})",
        if unique { "UNIQUE " } else { "" },
        ident_sql(&crate::sqlcompat::index_name(&table, name)),
        ident_sql(&table),
        cols.join(", ")
    )];
    let mut system = Vec::new();
    if !table.starts_with('#') {
        let object = (crate::sqlcompat::index_name(&table, name), name.to_string());
        system.extend(record_names(&table, None, &[], &[object], false));
    }
    Ok(Forward {
        statements,
        kind: Kind::Ddl,
        extra_column: None,
        aliases: Vec::new(),
        database: None,
        ticks: Vec::new(),
        binary_lengths: Vec::new(),
        system,
    })
}

fn rewrite_drop(tokens: Vec<Token>) -> Result<Forward, TsqlError> {
    let mut dropped_database = None;
    let what = tokens.get(1).and_then(|t| t.upper()).unwrap_or_default();
    let mut i = 2;
    let mut if_exists = false;
    if kw(&tokens, i, "IF") && kw(&tokens, i + 1, "EXISTS") {
        if_exists = true;
        i += 2;
    }
    let ie = if if_exists { "IF EXISTS " } else { "" };
    let statements = match what.as_str() {
        "TABLE" => split_commas(&tokens[i..])
            .iter()
            .map(|p| {
                table_name_at(p, 0)
                    .map(|(n, _)| format!("DROP TABLE {ie}{}", ident_sql(&n)))
                    .ok_or_else(|| TsqlError::syntax("a table name was expected"))
            })
            .collect::<Result<Vec<_>, _>>()?,
        "INDEX" => {
            // DROP INDEX ix ON t, or DROP INDEX t.ix
            let mut out = Vec::new();
            for part in split_commas(&tokens[i..]) {
                let (table, name) = if let Some(on) = part.iter().position(|t| t.is_word("ON")) {
                    let n = part
                        .first()
                        .and_then(|t| t.ident())
                        .unwrap_or("")
                        .to_string();
                    let (t, _) = table_name_at(&part, on + 1)
                        .ok_or_else(|| TsqlError::syntax("a table name was expected"))?;
                    (t, n)
                } else {
                    let idents: Vec<&str> = part.iter().filter_map(|t| t.ident()).collect();
                    if idents.len() < 2 {
                        return Err(TsqlError::syntax("DROP INDEX needs ON table"));
                    }
                    (
                        idents[idents.len() - 2].to_lowercase(),
                        idents[idents.len() - 1].to_string(),
                    )
                };
                out.push(format!(
                    "DROP INDEX {ie}{}",
                    ident_sql(&crate::sqlcompat::index_name(&table, &name))
                ));
            }
            out
        }
        "DATABASE" => {
            let name = tokens
                .get(i)
                .and_then(|t| t.ident())
                .ok_or_else(|| TsqlError::syntax("a database name was expected"))?;
            dropped_database = Some((name.to_string(), false));
            vec![format!("DROP DATABASE {ie}{}", ident_sql(name))]
        }
        // Its name folded, as CREATE VIEW stores it.
        "VIEW" => split_commas(&tokens[i..])
            .iter()
            .map(|p| {
                table_name_at(p, 0)
                    .map(|(n, _)| format!("DROP VIEW {ie}{}", ident_sql(&n)))
                    .ok_or_else(|| TsqlError::syntax("a view name was expected"))
            })
            .collect::<Result<Vec<_>, _>>()?,
        other => return Err(TsqlError::unsupported(format!("DROP {other}"))),
    };
    Ok(Forward {
        statements,
        kind: Kind::Ddl,
        extra_column: None,
        aliases: Vec::new(),
        database: dropped_database,
        ticks: Vec::new(),
        binary_lengths: Vec::new(),
        system: Vec::new(),
    })
}

/// The one MERGE drivers write to insert several rows and learn their keys
/// (EF Core's batched insert):
///
/// ```sql
/// MERGE t USING (VALUES (…, 0), (…, 1)) AS i (a, b, _Position) ON 1=0
/// WHEN NOT MATCHED THEN INSERT (a, b) VALUES (i.a, i.b)
/// OUTPUT INSERTED.Id, i._Position;
/// ```
///
/// It is an INSERT of those rows. The source columns OUTPUT names cannot
/// be RETURNED, so each row's are put back by position: the engine returns
/// an INSERT's rows in the order of its VALUES.
/// `CREATE | DROP | ALTER FULLTEXT CATALOG | INDEX …` ([`super::fulltext`]).
fn fulltext_ddl(tokens: Vec<Token>, _cx: &mut Cx) -> Result<Forward, TsqlError> {
    let verb = tokens[0].upper().unwrap_or_default();
    let nothing = || Forward {
        statements: vec![String::new()],
        kind: Kind::Ddl,
        extra_column: None,
        aliases: Vec::new(),
        database: None,
        ticks: Vec::new(),
        binary_lengths: Vec::new(),
        system: Vec::new(),
    };
    if kw(&tokens, 2, "CATALOG") || kw(&tokens, 2, "STOPLIST") {
        // A catalog groups indexes for SQL Server's own administration; there
        // is nothing to keep for one here.
        return Ok(nothing());
    }
    if !kw(&tokens, 2, "INDEX") || !kw(&tokens, 3, "ON") {
        return Err(TsqlError::syntax(format!("{verb} FULLTEXT INDEX ON table …")));
    }
    let (table, after) =
        table_name_at(&tokens, 4).ok_or_else(|| TsqlError::syntax("a full-text index needs a table"))?;
    let table = table.to_lowercase();
    let statements = match verb.as_str() {
        "CREATE" => {
            if !tokens.get(after).is_some_and(|t| t.is_op("(")) {
                return Err(TsqlError::syntax("CREATE FULLTEXT INDEX ON table (columns) KEY INDEX name"));
            }
            let close = matching_paren(&tokens, after).ok_or_else(|| TsqlError::syntax("unbalanced column list"))?;
            if !kw(&tokens, close + 1, "KEY") {
                return Err(TsqlError::syntax("CREATE FULLTEXT INDEX needs KEY INDEX"));
            }
            let columns = super::fulltext::index_columns(&tokens[after + 1..close])?;
            super::fulltext::index_statements(&table, &columns)
        }
        "DROP" => super::fulltext::drop_statements(&table),
        _ => {
            // ENABLE, DISABLE, SET CHANGE_TRACKING, START/STOP … POPULATION:
            // the index is kept current with every write.
            if tokens[after..].iter().any(|t| t.is_word("ADD") || t.is_word("DROP")) {
                return Err(TsqlError::unsupported(
                    "ALTER FULLTEXT INDEX … ADD / DROP (drop the full-text index and create it again)",
                ));
            }
            return Ok(nothing());
        }
    };
    Ok(Forward {
        statements,
        kind: Kind::Ddl,
        extra_column: None,
        aliases: Vec::new(),
        database: None,
        ticks: Vec::new(),
        binary_lengths: Vec::new(),
        system: Vec::new(),
    })
}

fn merge_refused() -> TsqlError {
    TsqlError::unsupported("MERGE (only the insert-only form with ON 1 = 0 is translated)")
}

fn rewrite_merge_insert(tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, TsqlError> {
    let mut i = 1;
    if kw(&tokens, i, "INTO") {
        i += 1;
    }
    let (table, mut j) = table_name_at(&tokens, i).ok_or_else(merge_refused)?;
    if kw(&tokens, j, "WITH") && tokens.get(j + 1).is_some_and(|t| t.is_op("(")) {
        j = matching_paren(&tokens, j + 1).ok_or_else(merge_refused)? + 1;
    }
    if kw(&tokens, j, "AS") {
        j += 2;
    } else if tokens
        .get(j)
        .is_some_and(|t| t.ident().is_some() && !t.is_word("USING"))
    {
        j += 1;
    }
    if !kw(&tokens, j, "USING")
        || !tokens.get(j + 1).is_some_and(|t| t.is_op("("))
        || !kw(&tokens, j + 2, "VALUES")
    {
        return Err(merge_refused());
    }
    let close = matching_paren(&tokens, j + 1).ok_or_else(merge_refused)?;
    let rows: Vec<Vec<Vec<Token>>> = split_commas(&tokens[j + 3..close])
        .into_iter()
        .map(|row| {
            let inner = if row.first().is_some_and(|t| t.is_op("("))
                && row.last().is_some_and(|t| t.is_op(")"))
            {
                row[1..row.len() - 1].to_vec()
            } else {
                row
            };
            split_commas(&inner)
        })
        .collect();
    let mut k = close + 1;
    if kw(&tokens, k, "AS") {
        k += 1;
    }
    let alias = tokens
        .get(k)
        .and_then(|t| t.ident())
        .ok_or_else(merge_refused)?
        .to_lowercase();
    k += 1;
    let source_close = matching_paren(&tokens, k).ok_or_else(merge_refused)?;
    let source_cols: Vec<String> = split_commas(&tokens[k + 1..source_close])
        .iter()
        .map(|c| {
            c.first()
                .and_then(|t| t.ident())
                .unwrap_or("")
                .to_lowercase()
        })
        .collect();
    let on = source_close + 1;
    let always_false = kw(&tokens, on, "ON")
        && matches!((tokens.get(on + 1), tokens.get(on + 2), tokens.get(on + 3)), (Some(a), Some(eq), Some(b)) if eq.is_op("=") && matches!((&a.tok, &b.tok), (Tok::Num(x), Tok::Num(y)) if x != y));
    if !always_false {
        return Err(merge_refused());
    }
    // WHEN NOT MATCHED [BY TARGET] THEN INSERT and nothing else: an AND
    // there, or another clause, has no place in an INSERT.
    let mut insert = on + 4;
    for word in ["WHEN", "NOT", "MATCHED"] {
        if !kw(&tokens, insert, word) {
            return Err(merge_refused());
        }
        insert += 1;
    }
    if kw(&tokens, insert, "BY") && kw(&tokens, insert + 1, "TARGET") {
        insert += 2;
    }
    if !kw(&tokens, insert, "THEN") || !kw(&tokens, insert + 1, "INSERT") {
        return Err(merge_refused());
    }
    insert += 1;
    let cols_open = insert + 1;
    let cols_close = matching_paren(&tokens, cols_open).ok_or_else(merge_refused)?;
    let target_cols: Vec<String> = split_commas(&tokens[cols_open + 1..cols_close])
        .iter()
        .map(|c| {
            c.last()
                .and_then(|t| t.ident())
                .unwrap_or("")
                .to_lowercase()
        })
        .collect();
    if !kw(&tokens, cols_close + 1, "VALUES") {
        return Err(merge_refused());
    }
    let values_close = matching_paren(&tokens, cols_close + 2).ok_or_else(merge_refused)?;
    // Each inserted value is a source column: which one.
    let mut picks = Vec::new();
    for v in split_commas(&tokens[cols_close + 3..values_close]) {
        // `i.a + i.b` is no column.
        if !(v.len() == 1 || v.len() == 3 && v[1].is_op(".")) {
            return Err(merge_refused());
        }
        let name = v
            .last()
            .and_then(|t| t.ident())
            .unwrap_or("")
            .to_lowercase();
        let at = source_cols
            .iter()
            .position(|c| *c == name)
            .ok_or_else(merge_refused)?;
        picks.push(at);
    }
    // OUTPUT: inserted columns, then source columns put back by position.
    let output = values_close + 1;
    if !kw(&tokens, output, "OUTPUT") {
        return Err(merge_refused());
    }
    let mut returning = Vec::new();
    let mut extra: Option<(String, usize)> = None;
    for part in split_commas(&tokens[output + 1..]) {
        let names: Vec<String> = part
            .iter()
            .filter_map(|t| t.ident().map(|s| s.to_lowercase()))
            .collect();
        if names.first().map(String::as_str) == Some(alias.as_str()) {
            if extra.is_some() {
                return Err(merge_refused());
            }
            let col = names.get(1).cloned().unwrap_or_default();
            let at = source_cols
                .iter()
                .position(|c| *c == col)
                .ok_or_else(merge_refused)?;
            let written = part
                .last()
                .and_then(|t| t.ident())
                .unwrap_or(&col)
                .to_string();
            extra = Some((written, at));
        } else if extra.is_some() {
            return Err(merge_refused());
        } else {
            let written = part
                .last()
                .and_then(|t| t.ident())
                .unwrap_or("")
                .to_string();
            let col = names.last().cloned().unwrap_or_default();
            returning.push(format!("{} AS {}", ident_sql(&col), quote_ident(&written)));
        }
    }
    let target: Vec<String> = target_cols.iter().map(|c| ident_sql(c)).collect();
    let whole = whole_columns(&table, &target, target.len(), cx.env);
    let mut value_rows = Vec::new();
    let mut value_texts = Vec::new();
    let mut positions = Vec::new();
    for row in &rows {
        let mut vals = Vec::new();
        let mut known = Vec::new();
        for (k, &p) in picks.iter().enumerate() {
            let v = row.get(p).cloned().ok_or_else(merge_refused)?;
            known.push(known_text(&v, cx.env));
            vals.push(render_text(&stored_value(v, whole.get(k) == Some(&true), cx)?));
        }
        value_rows.push(vals);
        value_texts.push(known);
        if let Some((_, at)) = &extra {
            let v = row.get(*at).cloned().ok_or_else(merge_refused)?;
            positions.push(render_text(&rewrite_expr(v, cx)?));
        }
    }
    let (target, value_rows) = with_ticks(cx.env, &table, &target, value_rows, &value_texts);
    let row_sql: Vec<String> = value_rows.iter().map(|r| format!("({})", r.join(", "))).collect();
    let sql = format!(
        "INSERT INTO {} ({}) VALUES {}{}",
        ident_sql(&table),
        target.join(", "),
        row_sql.join(", "),
        if returning.is_empty() {
            String::new()
        } else {
            format!(" RETURNING {}", returning.join(", "))
        }
    );
    Ok(Forward {
        statements: vec![sql],
        kind: if returning.is_empty() && extra.is_none() {
            Kind::Insert { identity: None, written: None }
        } else {
            Kind::Query
        },
        extra_column: extra.map(|(name, _)| (name, positions)),
        aliases: Vec::new(),
        database: None,
        ticks: Vec::new(),
        binary_lengths: Vec::new(),
        system: Vec::new(),
    })
}

/// Translates one data statement.
/// `LIKE` with a literal pattern holding T-SQL's bracket wildcards (`[abc]`,
/// `[^a-c]`, and the escapes `[%]`, `[_]`, `[[]`) as the `SIMILAR TO` it
/// means: the sets kept, `%` and `_` as they are, every other regular
/// expression metacharacter escaped. The engine's LIKE reads `[` as itself,
/// so `N'%post 1[123] %'` matched nothing (Orchard's search) and EF Core's
/// escaped `[%]` / `[_]` missed every row with the character. A pattern with
/// an `ESCAPE` clause, or without a bracket, is left as written.
fn bracket_like_patterns(tokens: Vec<Token>) -> Vec<Token> {
    let brackets = |b: &[u8]| b.contains(&b'[');
    if !tokens.windows(2).any(|w| w[0].is_word("LIKE") && matches!(&w[1].tok, Tok::Str(b) if brackets(b))) {
        return tokens;
    }
    let mut out = Vec::with_capacity(tokens.len());
    let mut i = 0;
    while i < tokens.len() {
        let t = &tokens[i];
        if t.is_word("LIKE")
            && let Some(Tok::Str(pattern)) = tokens.get(i + 1).map(|p| &p.tok)
            && brackets(pattern)
            && !tokens.get(i + 2).is_some_and(|e| e.is_word("ESCAPE"))
            && let Some(similar) = similar_from_tsql(pattern)
        {
            out.push(Token { tok: Tok::Raw("SIMILAR TO".into()), ..t.clone() });
            out.push(Token { tok: Tok::Str(similar), ..tokens[i + 1].clone() });
            i += 2;
            continue;
        }
        out.push(t.clone());
        i += 1;
    }
    out
}

/// A T-SQL LIKE pattern as a SIMILAR TO pattern; `None` for an unclosed
/// bracket, which SQL Server reads as no match and is left as written.
fn similar_from_tsql(pattern: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(pattern.len() + 8);
    let mut i = 0;
    while i < pattern.len() {
        let c = pattern[i];
        match c {
            b'[' => {
                // The set runs to the next `]` after its first character
                // (`[]]` is a set holding `]`, as in SQL Server).
                let close = pattern[i + 2.min(pattern.len() - i)..].iter().position(|&b| b == b']').map(|p| p + i + 2)?;
                let set = &pattern[i + 1..close];
                // One character alone is that character (`[%]`, `[_]`, `[[]`).
                if set.len() == 1 && set[0] != b'^' {
                    if matches!(set[0], b'%' | b'_' | b'\\' | b'|' | b'*' | b'+' | b'?' | b'{' | b'}' | b'(' | b')' | b'[' | b']') {
                        out.push(b'\\');
                    }
                    out.push(set[0]);
                } else {
                    out.push(b'[');
                    for &b in set {
                        if b == b'\\' {
                            out.push(b'\\');
                        }
                        out.push(b);
                    }
                    out.push(b']');
                }
                i = close + 1;
                continue;
            }
            b'|' | b'*' | b'+' | b'?' | b'{' | b'}' | b'(' | b')' | b'\\' => {
                out.push(b'\\');
                out.push(c);
            }
            _ => out.push(c),
        }
        i += 1;
    }
    Some(out)
}

pub(crate) fn translate(
    sql: &str,
    tokens: Vec<Token>,
    env: &dyn Env,
) -> Result<Forward, TsqlError> {
    let mut cx = Cx::new(env);
    let mut forward = translate_in(sql, tokens, &mut cx)?;
    forward.aliases = std::mem::take(&mut cx.top_aliases);
    forward.ticks = std::mem::take(&mut cx.tick_outputs);
    forward.binary_lengths = std::mem::take(&mut cx.binary_outputs);
    Ok(forward)
}

/// `sys.schemas.name`, `INFORMATION_SCHEMA.COLUMNS.COLUMN_NAME`: a column of
/// a catalogue view named in the FROM list, read as `schemas.name`. The view
/// is aliased by its own name there, and with the schema left on, the view's
/// body was put in the column's place (mssql-jdbc's getSchemas: "a subquery
/// used as a value returned 2 rows") or a comparison read `sys.lower(…)`.
fn catalog_column_references(tokens: Vec<Token>) -> Vec<Token> {
    let n = tokens.len();
    let mut out = Vec::with_capacity(n);
    let mut i = 0;
    while i < n {
        let t = &tokens[i];
        let catalogue = t.ident().is_some_and(|w| w.eq_ignore_ascii_case("sys") || w.eq_ignore_ascii_case("information_schema"));
        if catalogue
            && !out.last().is_some_and(|p: &Token| p.is_op("."))
            && tokens.get(i + 1).is_some_and(|d| d.is_op("."))
            && tokens.get(i + 2).is_some_and(|x| x.ident().is_some())
            && tokens.get(i + 3).is_some_and(|d| d.is_op("."))
            && tokens.get(i + 4).is_some_and(|x| x.ident().is_some() || x.is_op("*"))
            && !tokens.get(i + 5).is_some_and(|p| p.is_op("("))
        {
            let mut view = tokens[i + 2].clone();
            view.space = t.space;
            out.push(view);
            i += 3;
            continue;
        }
        out.push(t.clone());
        i += 1;
    }
    out
}

fn translate_in(sql: &str, tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, TsqlError> {
    // A vault or ledger statement (`ledger_hooks`) is the engine's own, as it
    // was written: none of the T-SQL rewrites apply, and `ALTER LEDGER
    // TABLE` is no T-SQL ALTER.
    let first = tokens.first().and_then(|t| t.upper()).unwrap_or_default();
    if matches!(first.as_str(), "VAULT" | "VERIFY" | "SHOW" | "ALTER" | "ACKNOWLEDGE")
        && crate::core::ledger_hooks::is_ledger_statement(&render_text(&tokens))
    {
        return Ok(Forward {
            statements: vec![render_text(&tokens)],
            kind: Kind::Other,
            extra_column: None,
            aliases: Vec::new(),
            database: None,
            ticks: Vec::new(),
            binary_lengths: Vec::new(),
            system: Vec::new(),
        });
    }
    refuse_other_database(&tokens, cx.env)?;
    let head = tokens.first().and_then(|t| t.upper()).unwrap_or_default();
    // An OPENJSON is read into the statement before anything looks at its
    // FROM list (`openjson`). Not in a definition, whose body is translated
    // when it runs, with its parameters.
    let tokens = if matches!(head.as_str(), "SELECT" | "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "WITH") {
        catalog_column_references(bracket_like_patterns(super::openjson::pass(tokens, cx.env)?))
    } else {
        tokens
    };
    let tokens = if reads_catalog(&tokens) { catalog_bits(tokens) } else { tokens };
    if cx.mentions.is_none() && reads_catalog(&tokens) {
        cx.mentions = Some(
            tokens
                .iter()
                .enumerate()
                .filter_map(|(k, t)| match t.ident() {
                    Some(w) => Some(w.to_lowercase()),
                    // Not COUNT(*)'s.
                    None => (t.is_op("*") && !(k > 0 && tokens[k - 1].is_op("("))).then(|| "*".to_string()),
                })
                .collect(),
        );
    }
    match head.as_str() {
        "SELECT" => {
            // SELECT … INTO t FROM …
            let into = find_top(&tokens, 1, &["INTO"]);
            let tokens = if into.is_some() { typed_parameters(tokens, cx.env, false)? } else { tokens };
            if let Some(into) = into.and_then(|_| find_top(&tokens, 1, &["INTO"])) {
                let (table, after) = table_name_at(&tokens, into + 1)
                    .ok_or_else(|| TsqlError::syntax("INTO needs a table"))?;
                let mut select = tokens[..into].to_vec();
                select.extend(tokens[after..].iter().cloned());
                let body = rewrite_select(sql, select, cx, false)?;
                return Ok(Forward {
                    statements: vec![format!(
                        "CREATE {}TABLE {} AS {}",
                        if table.starts_with('#') {
                            "TEMPORARY "
                        } else {
                            ""
                        },
                        ident_sql(&table),
                        render_text(&body)
                    )],
                    kind: Kind::Write,
                    extra_column: None,
                    aliases: Vec::new(),
                    database: None,
                    ticks: Vec::new(),
                    binary_lengths: Vec::new(),
                    system: Vec::new(),
                });
            }
            cx.row_lock = None;
            let mut text = render_text(&rewrite_select(sql, tokens.clone(), cx, true)?);
            if let Some(lock) = cx.row_lock.take().filter(|_| lockable(&tokens)) {
                text.push(' ');
                text.push_str(lock);
            }
            Ok(Forward {
                statements: vec![text],
                kind: Kind::Query,
                extra_column: None,
                aliases: Vec::new(),
                database: None,
                ticks: Vec::new(),
                binary_lengths: Vec::new(),
                system: Vec::new(),
            })
        }
        _ if tokens.first().is_some_and(|t| t.is_op("(")) => Ok(Forward {
            statements: vec![render_text(&rewrite_select(sql, tokens, cx, true)?)],
            kind: Kind::Query,
            extra_column: None,
            aliases: Vec::new(),
            database: None,
            ticks: Vec::new(),
            binary_lengths: Vec::new(),
            system: Vec::new(),
        }),
        "WITH" => {
            let tokens = recursive_with(tokens);
            if with_write::verb(&tokens).is_some() {
                return with_write::rewrite(sql, &tokens, cx);
            }
            let main = find_top(&tokens, 1, &["SELECT", "INSERT", "UPDATE", "DELETE"]);
            let kind = match main.and_then(|m| tokens[m].upper()).as_deref() {
                Some("SELECT") => Kind::Query,
                _ => Kind::Write,
            };
            let makes = kind == Kind::Query && main.is_some_and(|m| find_top(&tokens, m + 1, &["INTO"]).is_some());
            let tokens = if makes { typed_parameters(tokens, cx.env, false)? } else { tokens };
            cx.level = Some(whole::Level::of_query(&tokens, None));
            Ok(Forward {
                statements: vec![render_text(&rewrite_expr(tokens, cx)?)],
                kind,
                extra_column: None,
                aliases: Vec::new(),
                database: None,
                ticks: Vec::new(),
                binary_lengths: Vec::new(),
                system: Vec::new(),
            })
        }
        "INSERT" => rewrite_insert(sql, tokens, cx),
        "UPDATE" => rewrite_update(tokens, cx),
        "DELETE" => rewrite_delete(tokens, cx),
        "MERGE" => rewrite_merge_insert(tokens, cx),
        "CREATE" | "DROP" | "ALTER" if kw(&tokens, 1, "FULLTEXT") => fulltext_ddl(tokens, cx),
        "CREATE" => {
            let second = tokens.get(1).and_then(|t| t.upper()).unwrap_or_default();
            match second.as_str() {
                "TABLE" => rewrite_create_table(tokens, cx),
                "INDEX" | "UNIQUE" | "CLUSTERED" | "NONCLUSTERED" => {
                    rewrite_create_index(tokens, cx)
                }
                "DATABASE" => {
                    let name = tokens
                        .get(2)
                        .and_then(|t| t.ident())
                        .ok_or_else(|| TsqlError::syntax("a database name was expected"))?;
                    Ok(Forward {
                        statements: vec![format!("CREATE DATABASE {}", ident_sql(name))],
                        kind: Kind::Ddl,
                        extra_column: None,
                        aliases: Vec::new(),
                        database: Some((name.to_string(), true)),
                        ticks: Vec::new(),
                        binary_lengths: Vec::new(),
                        system: Vec::new(),
                    })
                }
                "SCHEMA" => {
                    let name = tokens.get(2).and_then(|t| t.ident()).unwrap_or("");
                    if name.eq_ignore_ascii_case("dbo") {
                        Ok(Forward {
                            statements: vec![String::new()],
                            kind: Kind::Ddl,
                            extra_column: None,
                            aliases: Vec::new(),
                            database: None,
                            ticks: Vec::new(),
                            binary_lengths: Vec::new(),
                            system: Vec::new(),
                        })
                    } else {
                        Err(TsqlError::unsupported("schemas other than dbo"))
                    }
                }
                "VIEW" | "OR" => rewrite_create_view(sql, tokens, cx),
                other => Err(TsqlError::unsupported(format!("CREATE {other}"))),
            }
        }
        "ALTER" => {
            if kw(&tokens, 1, "TABLE") {
                rewrite_alter_table(tokens, cx)
            } else if kw(&tokens, 1, "VIEW") {
                rewrite_create_view(sql, tokens, cx)
            } else if kw(&tokens, 1, "DATABASE") && kw(&tokens, 3, "SET") {
                // Options that tune SQL Server itself, which change no answer
                // here: user access (EnsureDeleted's SINGLE_USER WITH
                // ROLLBACK IMMEDIATE before DROP DATABASE), snapshot reads
                // (MVCC already reads committed snapshots), statistics,
                // recovery. Any other option is refused.
                let option = tokens.get(4).and_then(|t| t.upper()).unwrap_or_default();
                if matches!(
                    option.as_str(),
                    "SINGLE_USER" | "MULTI_USER" | "RESTRICTED_USER" | "READ_COMMITTED_SNAPSHOT"
                        | "ALLOW_SNAPSHOT_ISOLATION" | "COMPATIBILITY_LEVEL" | "RECOVERY"
                        | "AUTO_CLOSE" | "AUTO_SHRINK" | "AUTO_UPDATE_STATISTICS"
                        | "AUTO_UPDATE_STATISTICS_ASYNC" | "AUTO_CREATE_STATISTICS" | "PAGE_VERIFY"
                        | "QUERY_STORE" | "TARGET_RECOVERY_TIME"
                ) {
                    Ok(Forward {
                        statements: vec![String::new()],
                        kind: Kind::Ddl,
                        extra_column: None,
                        aliases: Vec::new(),
                        database: None,
                        ticks: Vec::new(),
                        binary_lengths: Vec::new(),
                        system: Vec::new(),
                    })
                } else {
                    Err(TsqlError::unsupported(format!("ALTER DATABASE … SET {option}")))
                }
            } else {
                Err(TsqlError::unsupported(format!(
                    "ALTER {}",
                    tokens.get(1).and_then(|t| t.upper()).unwrap_or_default()
                )))
            }
        }
        "DROP" => rewrite_drop(tokens),
        "TRUNCATE" => {
            let (table, end) = table_name_at(&tokens, 2)
                .ok_or_else(|| TsqlError::syntax("TRUNCATE TABLE needs a table"))?;
            // `WITH (PARTITIONS (2))`: not every row.
            if end < tokens.len() {
                return Err(TsqlError::unsupported("TRUNCATE TABLE with anything after the table"));
            }
            Ok(Forward {
                statements: vec![format!("TRUNCATE TABLE {}", ident_sql(&table))],
                kind: Kind::Ddl,
                extra_column: None,
                aliases: Vec::new(),
                database: None,
                ticks: Vec::new(),
                binary_lengths: Vec::new(),
                system: Vec::new(),
            })
        }
        _ => Ok(Forward {
            statements: vec![render_text(&rewrite_expr(tokens, cx)?)],
            kind: Kind::Other,
            extra_column: None,
            aliases: Vec::new(),
            database: None,
            ticks: Vec::new(),
            binary_lengths: Vec::new(),
            system: Vec::new(),
        }),
    }
}

/// `CREATE [OR ALTER] VIEW v [(a, b)] [WITH SCHEMABINDING] AS SELECT …` and
/// `ALTER VIEW v …`: the view's name folded as a table's is, its declared
/// spelling and its columns' recorded (`record_names`). Quoted as written, a
/// mixed-case name made a view no statement could read.
fn rewrite_create_view(sql: &str, tokens: Vec<Token>, cx: &mut Cx) -> Result<Forward, TsqlError> {
    let alter = kw(&tokens, 0, "ALTER");
    let or_alter = kw(&tokens, 1, "OR") && kw(&tokens, 2, "ALTER");
    let at = if or_alter { 3 } else { 1 };
    if !kw(&tokens, at, "VIEW") {
        return Err(TsqlError::unsupported(format!(
            "CREATE {}",
            tokens.get(at).and_then(|t| t.upper()).unwrap_or_default()
        )));
    }
    let (name, mut i) = table_name_at(&tokens, at + 1).ok_or_else(|| TsqlError::syntax("a view name was expected"))?;
    let shown = tokens[i - 1].ident().unwrap_or(&name).to_string();
    if alter && !cx.env.database().views.contains(&crate::core::sql_scan::stored_identifier(&name_key(&name))) {
        return Err(TsqlError::new(208, format!("Invalid object name '{}'.", super::lex::decode_dots(&shown))));
    }
    let mut columns: Vec<String> = Vec::new();
    if tokens.get(i).is_some_and(|t| t.is_op("(")) {
        let close = matching_paren(&tokens, i).ok_or_else(|| TsqlError::syntax("unbalanced parentheses"))?;
        for c in split_commas(&tokens[i + 1..close]) {
            match c.as_slice() {
                [t] if t.ident().is_some() => columns.extend(t.ident().map(str::to_string)),
                _ => return Err(TsqlError::syntax("a view's column list takes names")),
            }
        }
        i = close + 1;
    }
    // Their case kept, as an alias' is.
    let list = columns.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", ");
    let body_at = find_top(&tokens, i, &["AS"]).ok_or_else(|| TsqlError::syntax("CREATE VIEW needs AS"))? + 1;
    // SCHEMABINDING (a table a view reads is not dropped under it, the
    // engine's own rule) and VIEW_METADATA change no answer here.
    for t in &tokens[i..body_at - 1] {
        if !(t.is_op(",") || ["WITH", "SCHEMABINDING", "VIEW_METADATA"].iter().any(|w| t.is_word(w))) {
            return Err(TsqlError::unsupported(format!("CREATE VIEW … WITH {}", render_text(std::slice::from_ref(t)))));
        }
    }
    // T-SQL has no hints there: the limit is that of the statement reading
    // the view.
    if find_top(&tokens, body_at, &["OPTION"]).is_some_and(|o| tokens.get(o + 1).is_some_and(|t| t.is_op("("))) {
        return Err(TsqlError::new(156, "Incorrect syntax near the keyword 'OPTION'."));
    }
    if columns.is_empty() {
        columns = view_column_names(&tokens[body_at..]);
    }
    let body = rewrite_select(sql, recursive_with(tokens[body_at..].to_vec()), cx, false)?;
    let mut system = record_names(&name, Some(&shown), &columns, &[], true);
    system.extend(record_definition(&name, &definition_text(sql, &tokens[at..])));
    Ok(Forward {
        statements: vec![format!(
            "CREATE {}VIEW {}{} AS {}",
            if alter || or_alter { "OR REPLACE " } else { "" },
            ident_sql(&name),
            if list.is_empty() { String::new() } else { format!(" ({list})") },
            render_text(&body)
        )],
        kind: Kind::Ddl,
        extra_column: None,
        aliases: Vec::new(),
        database: None,
        ticks: Vec::new(),
        binary_lengths: Vec::new(),
        system,
    })
}

/// `CREATE ` and `tokens` as they stand in `sql`, comments and all; written
/// from the tokens when they were not read from it.
fn definition_text(sql: &str, tokens: &[Token]) -> String {
    let rendered = render_text(tokens);
    let written = match (tokens.first(), tokens.last()) {
        (Some(a), Some(b)) => sql.get(a.span.0..b.span.1).unwrap_or_default(),
        _ => "",
    };
    let same = super::lex::lex(written).is_ok_and(|t| render_text(&t) == rendered);
    format!("CREATE {}", (if same { written } else { rendered.as_str() }).trim_end_matches([';', ' ', '\n', '\r', '\t']))
}

/// The statements recording a view's T-SQL text, and the engine's text of it
/// beside it: where the two part (the view was made again over another
/// protocol) the recorded one is not shown.
fn record_definition(view: &str, text: &str) -> [String; 2] {
    let rel = sql_str(&name_key(view));
    let engine = sql_str(&crate::core::sql_scan::stored_identifier(&name_key(view)));
    [
        format!("INSERT INTO {NAMES_TABLE} (rel, col, shown) VALUES ({rel}, '{DEFINITION_MARK}', {})", sql_str(&super::lex::decode_dots(text))),
        format!(
            "INSERT INTO {NAMES_TABLE} (rel, col, shown) SELECT {rel}, '{STORED_MARK}', definition FROM {} WHERE name = {engine}",
            crate::core::rql::views::VIEW_TABLE
        ),
    ]
}

/// The names a view's select list gives its columns, as written: an alias,
/// or the column an item is. An item with neither (`*`, an expression) is
/// left out.
fn view_column_names(body: &[Token]) -> Vec<String> {
    if !kw(body, 0, "SELECT") {
        return Vec::new();
    }
    let mut at = 1;
    if kw(body, at, "DISTINCT") || kw(body, at, "ALL") {
        at += 1;
    }
    if kw(body, at, "TOP") {
        at = match body.get(at + 1) {
            Some(t) if t.is_op("(") => matching_paren(body, at + 1).map_or(body.len(), |c| c + 1),
            _ => (at + 2).min(body.len()),
        };
    }
    let end = find_top(body, at, &["FROM", "WHERE", "UNION", "EXCEPT", "INTERSECT", "ORDER", "GROUP"]).unwrap_or(body.len());
    split_commas(&body[at..end])
        .iter()
        .filter_map(|item| {
            let (expr, alias) = split_alias(item);
            alias.or_else(|| {
                is_column_reference(&expr).then(|| expr.last().and_then(|t| t.ident()).map(str::to_string)).flatten()
            })
        })
        .collect()
}

/// Rewrites a condition (IF, WHILE) as a query answering 1 or 0.
pub(crate) fn condition_query(tokens: Vec<Token>, env: &dyn Env) -> Result<String, TsqlError> {
    let mut cx = Cx::new(env);
    let cond = render_text(&rewrite_expr(tokens, &mut cx)?);
    Ok(format!("SELECT CASE WHEN {cond} THEN 1 ELSE 0 END"))
}

/// Rewrites an expression (a variable's value) as a query of one value.
pub(crate) fn value_query(tokens: Vec<Token>, env: &dyn Env) -> Result<String, TsqlError> {
    let mut cx = Cx::new(env);
    let tokens = blanks_as_numbers(tokens, &cx);
    cx.type_read = !tokens.iter().any(blank);
    let value = render_text(&rewrite_expr(tokens, &mut cx)?);
    Ok(format!("SELECT {value} AS v"))
}

/// A `SELECT @a = x, @b = y FROM …` as a query of the values, and the
/// variables in order; `None` when the select assigns nothing.
pub(crate) fn assignment_select(
    sql: &str,
    tokens: &[Token],
    env: &dyn Env,
) -> Result<Option<(String, Vec<String>, bool)>, TsqlError> {
    let mut i = 1;
    if kw(tokens, i, "TOP") {
        return Ok(None);
    }
    if kw(tokens, i, "DISTINCT") {
        i += 1;
    }
    if !matches!(tokens.get(i).map(|t| &t.tok), Some(Tok::UserVar(_)))
        || !tokens.get(i + 1).is_some_and(|t| t.is_op("="))
    {
        return Ok(None);
    }
    let end = find_top(
        tokens,
        i,
        &[
            "FROM", "WHERE", "GROUP", "HAVING", "ORDER", "UNION", "OPTION",
        ],
    )
    .unwrap_or(tokens.len());
    let mut names = Vec::new();
    let mut select = vec![tokens[0].clone()];
    let parts = split_commas(&tokens[i..end]);
    let assigned: Vec<&str> = parts
        .iter()
        .filter_map(|p| match p.first().map(|t| &t.tok) {
            Some(Tok::UserVar(n)) => Some(n.as_str()),
            _ => None,
        })
        .collect();
    // `SELECT @s = @s + x FROM t`: folded row by row in SQL Server.
    let accumulates = end < tokens.len()
        && parts.iter().any(|p| {
            p.iter()
                .skip(2)
                .any(|t| matches!(&t.tok, Tok::UserVar(n) if assigned.contains(&n.as_str())))
        });
    for (k, part) in parts.into_iter().enumerate() {
        let Some(Tok::UserVar(name)) = part.first().map(|t| &t.tok) else {
            return Err(TsqlError::new(
                141,
                "A SELECT statement that assigns a value to a variable must not be combined with data-retrieval operations.",
            ));
        };
        names.push(name.clone());
        if k > 0 {
            select.push(Token::op(","));
        }
        select.extend(part[2..].iter().cloned());
    }
    select.extend(tokens[end..].iter().cloned());
    let mut cx = Cx::new(env);
    let body = rewrite_select(sql, select, &mut cx, false)?;
    Ok(Some((render_text(&body), names, accumulates)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mssql::lex::lex;

    struct TestEnv {
        database: Arc<Database>,
    }

    #[test]
    fn the_relations_recorded_are_read_back() {
        let mut statements = record_names("O'ne", Some("O'ne"), &["A".to_string(), "b, ('x'".to_string()], &[], true);
        statements.extend(marked_records(DEFAULT_MARK, "two", "c", Some("df")));
        statements.extend(marked_records(DEFAULT_MARK, "three", "c", None));
        statements.extend(rename_records(&["four".to_string()], "Five", ""));
        assert_eq!(
            recorded_relations(&statements).unwrap(),
            ["five", "four", "o'ne", "three", "two"].map(String::from)
        );
        assert_eq!(recorded_relations(&["DROP TABLE t".to_string()]), None);
        // Nothing under a `#` name, where the databases' names are.
        let to = |from: &str, to: &str| recorded_relations(&rename_records(&[from.to_string()], to, "")).unwrap();
        assert_eq!(to("mine", "#databases"), ["mine"]);
        assert!(to("#databases", "mine").is_empty());
        assert!(rename_records(&["#databases".to_string(), "c".to_string()], "d", "COLUMN").is_empty());
    }

    impl Env for TestEnv {
        fn database(&self) -> &Arc<Database> {
            &self.database
        }
        fn database_name(&self) -> &str {
            "app"
        }
        fn user(&self) -> &str {
            "sa"
        }
        fn variable(&self, name: &str) -> Option<Value> {
            match name {
                "n" | "i" => Some(Value::Int(5)),
                "big" => Some(Value::Int(5_000_000)),
                "neg" => Some(Value::Int(-7)),
                "f" => Some(Value::Num("5".into())),
                "huge" => Some(Value::Num("1e+300".into())),
                "nul" => Some(Value::Null),
                "s" => Some(Value::Str("x".into())),
                _ => None,
            }
        }
        fn declared_type(&self, name: &str) -> Option<std::sync::Arc<[Token]>> {
            let ty = match name {
                "p0" | "whole" => "int",
                "p2" => "tinyint",
                "p1" | "digits" => "nvarchar(20)",
                "n" => "decimal(9, 2)",
                "i" => "int",
                "big" | "neg" => "bigint",
                "f" | "huge" | "nul" => "float",
                "none" | "finer" => "datetime2",
                "s" => "varchar",
                _ => return None,
            };
            Some(type_tokens(&lex(ty).unwrap()))
        }
        fn param_text(&self, name: &str) -> Option<Option<String>> {
            match name {
                "digits" => Some(Some("007".into())),
                "none" | "whole" => Some(None),
                "finer" => Some(Some("2024-01-01 10:00:00.1234567".into())),
                _ => None,
            }
        }
        fn param(&self, name: &str) -> Option<ParamSlot> {
            match name {
                "p0" | "whole" => Some(ParamSlot {
                    index: 0,
                    string: false,
                    ansi: false,
                }),
                "p1" => Some(ParamSlot {
                    index: 1,
                    string: true,
                    ansi: false,
                }),
                "p2" => Some(ParamSlot {
                    index: 0,
                    string: false,
                    ansi: false,
                }),
                _ => None,
            }
        }
        fn system(&self, name: &str) -> Option<Value> {
            match name {
                "version" => Some(Value::Str("Microsoft SQL Server 2022".into())),
                "rowcount" => Some(Value::Int(1)),
                _ => None,
            }
        }
        fn function(&self, name: &str) -> Option<Value> {
            match name {
                "SCOPE_IDENTITY" => Some(Value::Num("7".into())),
                _ => None,
            }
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
        }
    }

    fn tr(e: &TestEnv, sql: &str) -> String {
        tr_named(e, sql).replace(r#" AS "?column?""#, "")
    }

    /// SUM and AVG of a parameter are of SQL Server's type, and a tinyint one
    /// alone is a tinyint.
    #[test]
    fn a_whole_number_parameter_keeps_its_width() {
        let e = env();
        let spaces = |s: &str| s.replace(' ', "");
        assert_eq!(spaces(&tr(&e, "SELECT SUM(@p0)")), "SELECT((sum($1)))::integer");
        assert_eq!(spaces(&tr(&e, "SELECT AVG(@p0)")), "SELECT(trunc(avg($1)))::integer");
        // So is one of a value converted to a whole number.
        for (sql, want) in [
            ("SELECT SUM(TRY_CAST(a AS int)) FROM t", "SELECT((sum("),
            ("SELECT AVG(CONVERT(smallint, a)) FROM t", "SELECT(trunc(avg("),
        ] {
            let got = spaces(&tr(&e, sql));
            assert!(got.starts_with(want) && got.contains("))::integer"), "{sql}: {got}");
        }
        assert!(spaces(&tr(&e, "SELECT SUM(CAST(a AS bigint)) FROM t")).contains("))::bigint"));
        assert!(!tr(&e, "SELECT SUM(CAST(a AS float)) FROM t").contains("::"));
        assert_eq!(spaces(&tr(&e, "SELECT @p2")), "SELECTCAST($1ASutinyint)");
        // Beside anything else, and in a condition, as it is.
        assert_eq!(spaces(&tr(&e, "SELECT @p2 + 1")), "SELECT$1+1");
        assert_eq!(spaces(&tr(&e, "SELECT @p0")), "SELECT$1");
        assert!(tr(&e, "SELECT a FROM t WHERE a = @p2").ends_with("= $1"));
    }

    /// A variable is a constant of its declared type, bare where a column
    /// gives the type or a plain count is wanted.
    #[test]
    fn a_variable_keeps_its_declared_type() {
        let e = env();
        let spaces = |s: &str| s.replace(' ', "");
        for (sql, want) in [
            ("SELECT @f / 2", "SELECT '5'::float8 / 2"),
            ("SELECT a FROM t WHERE f = @f / 2", "SELECT a FROM t WHERE f = '5'::float8 / 2"),
            ("SELECT a FROM t WHERE f = @f", "SELECT a FROM t WHERE f = 5"),
            ("SELECT a FROM t WHERE b = @big * 100000", "SELECT a FROM t WHERE b = 5000000::bigint * 100000"),
            ("SELECT a FROM t WHERE b IN (1, @big)", "SELECT a FROM t WHERE b IN (1, 5000000)"),
            ("SELECT a FROM t WHERE b BETWEEN @big AND @big", "SELECT a FROM t WHERE b BETWEEN 5000000 AND 5000000"),
            ("SELECT @n / 2", "SELECT 5::numeric / 2"),
            ("SELECT @i / 2", "SELECT 5 / 2"),
            ("SELECT 1 - @neg", "SELECT 1 - (-7)::bigint"),
            ("SELECT @huge * 2", "SELECT '1e+300'::float8 * 2"),
            ("SELECT @nul", "SELECT NULL::float8"),
            ("SELECT a FROM t WHERE f = @nul", "SELECT a FROM t WHERE f = NULL"),
            ("SELECT ISNULL(@nul, 5) / 2", "SELECT coalesce(NULL::float8, 5) / 2"),
            ("SELECT ISNULL(@nul, '')", "SELECT coalesce(NULL::float8, 0)"),
            ("SELECT a FROM t WHERE ISNULL(@nul, '') = ''", "SELECT a FROM t WHERE coalesce(NULL, '') = ''"),
            ("SELECT CASE WHEN a = @f THEN @f ELSE 0 END FROM t", "SELECT CASE WHEN a = 5 THEN '5'::float8 ELSE 0 END FROM t"),
            ("SELECT TOP (@big) a FROM t", "SELECT a FROM t LIMIT 5000000"),
            ("SELECT a FROM t ORDER BY a OFFSET (@big - 1) ROWS", "SELECT a FROM t ORDER BY a NULLS FIRST OFFSET (5000000 - 1)"),
            ("SELECT LEFT(a, @f) FROM t", "SELECT left(a, CAST(trunc('5'::float8) AS integer)) FROM t"),
            ("SELECT LEFT(a, @n / 2) FROM t", "SELECT left(a, CAST(trunc(5::numeric / 2) AS integer)) FROM t"),
            ("SELECT LEFT(a, @i / 2) FROM t", "SELECT LEFT(a, 5 / 2) FROM t"),
            ("SELECT CAST(@n / 2 AS int)", "SELECT CAST(trunc(5::numeric / 2) AS integer)"),
            ("SELECT CONVERT(bigint, 2.7)", "SELECT CAST(trunc(2.7) AS bigint)"),
            ("SELECT CAST(@i / 2 AS int)", "SELECT CAST(5 / 2 AS integer)"),
            ("SELECT CAST(@f AS varchar(9))", "SELECT CAST('5'::float8 AS varchar(9))"),
            ("SELECT NTILE(@big) OVER (ORDER BY a) FROM t", "SELECT NTILE(5000000) OVER (ORDER BY a NULLS FIRST) FROM t"),
            ("SELECT LAG(a, @neg, @big) OVER (ORDER BY a) FROM t", "SELECT LAG(a, -7, 5000000) OVER (ORDER BY a NULLS FIRST) FROM t"),
            ("SELECT LEAD(@f, @big) OVER (ORDER BY a) FROM t", "SELECT LEAD('5'::float8, 5000000) OVER (ORDER BY a NULLS FIRST) FROM t"),
            (
                "SELECT ISNULL(@nul, f), COUNT(b) OVER () FROM t GROUP BY ISNULL(@nul, f), a HAVING COALESCE(f, @nul) > 1",
                "SELECT coalesce(NULL::float8, f), COUNT(b) OVER () FROM t GROUP BY coalesce(NULL::float8, f), a HAVING coalesce(f, NULL::float8) > 1",
            ),
            (
                "SELECT ISNULL(@nul, '') FROM t WHERE ISNULL(@nul, '') = '' GROUP BY ISNULL(@nul, '')",
                "SELECT coalesce(NULL::float8, 0) FROM t WHERE coalesce(NULL, '') = '' GROUP BY coalesce(NULL::float8, 0)",
            ),
            ("SELECT SCOPE_IDENTITY() * 2", "SELECT 7::numeric * 2"),
            ("UPDATE t SET f = @f / 2, b = @big, d = @f", "UPDATE t SET f = '5'::float8 / 2, b = 5000000, d = 5"),
            ("INSERT INTO t (a, b) VALUES (@big, @f), (@f / 2, @big)", "INSERT INTO t (a, b) VALUES (5000000, 5), ('5'::float8 / 2, 5000000)"),
        ] {
            assert_eq!(spaces(&tr(&e, sql)), spaces(want), "{sql}");
        }
        assert_eq!(spaces(&value_query(lex("@big * 2").unwrap(), &e).unwrap()), "SELECT5000000::bigint*2ASv");
    }

    /// A number that may have a fraction is cut for a whole-number column, as
    /// SQL Server cuts it, and any other is written as it was.
    #[test]
    fn a_fraction_is_cut_for_a_whole_column() {
        let e = env_with_tables();
        let got = |sql: &str| squashed(&tr(&e, sql));
        for (sql, want) in [
            ("UPDATE d SET v = @n / 2", "updatedsetv=trunc(5::numeric/2)"),
            ("UPDATE d SET v += @f / 2", "updatedsetv=trunc(v+('5'::float8/2))"),
            ("UPDATE d SET v = @i / 2, email = @n / 2", "updatedsetv=5/2,email=5::numeric/2"),
            ("UPDATE d SET v = v + 1", "updatedsetv=v+1"),
            ("INSERT INTO heap VALUES (@i, 5), (1, @n / 2)", "insertintoheapvalues(5,5),(1,trunc(5::numeric/2))"),
            ("INSERT INTO heap (v, id) VALUES (2.7, DEFAULT)", "insertintoheap(v,id)values(trunc(2.7),default)"),
            ("INSERT INTO heap SELECT id, @n / 2 FROM d", "insertintoheapselectid,trunc(5::numeric/2)fromd"),
            ("INSERT INTO heap SELECT id, v FROM d", "insertintoheapselectid,vfromd"),
            (
                "INSERT INTO heap SELECT DISTINCT id, @n / 2 FROM d",
                "insertintoheapselectrdb_v0,trunc(rdb_v1)from(selectdistinctid,5::numeric/2fromd)asrdb_rows(rdb_v0,rdb_v1)",
            ),
        ] {
            assert_eq!(got(sql), want, "{sql}");
        }
    }

    /// What a value is gets read through what it is a column of; where that
    /// is not known, the text asks its type. Mutations: a table's column read
    /// for a CTE's or a derived table's of that name; `trunc` of a bigint,
    /// whose digits past 2^53 it loses; a SUM taken for a whole type's.
    #[test]
    fn a_cut_follows_a_column_to_its_query() {
        let e = env_with_tables();
        let got = |sql: &str| squashed(&tr(&e, sql));
        let through_text = |v: &str| format!("trunc(cast(replace(replace(cast(({v})astext),'true','1'),'false','0')asnumeric))");
        let asked = |v: &str| {
            format!(
                "casewhenpg_typeof({v})in('numeric','real','doubleprecision','boolean')thencast({}asbigint)elsecast(cast(({v})astext)asbigint)end",
                through_text(v)
            )
        };
        let cast = |v: &str| format!("cast({v}asinteger)");
        for (sql, want) in [
            // Known whole, or a text: bare.
            ("SELECT CAST(v AS int) FROM d", cast("v")),
            ("SELECT CAST(email AS int) FROM d", cast("email")),
            ("SELECT CAST(q.v AS int) FROM (SELECT v FROM d) q", cast("q.v")),
            ("SELECT CAST(q.v AS int) FROM (SELECT * FROM d) q", cast("q.v")),
            ("SELECT CAST(x AS int) FROM (VALUES (1), (2)) q(x)", cast("x")),
            ("SELECT CAST(COUNT(*) AS int) FROM d", "::integer".to_string()),
            ("SELECT CAST(CASE WHEN v > 2.5 THEN 1 ELSE 0 END AS int) FROM d", cast("casewhenv>2.5then1else0end")),
            // Known to have a fraction.
            ("SELECT CAST(q.v AS int) FROM (SELECT v / 2.0 AS v FROM d) q", cast("trunc(q.v)")),
            ("SELECT CAST(q.v AS int) FROM (SELECT v FROM d UNION ALL SELECT 2.5) q", cast("trunc(q.v)")),
            ("SELECT CAST(x AS int) FROM (VALUES (1), (2.5)) q(x)", cast("trunc(x)")),
            ("WITH d AS (SELECT 2.5 AS v) SELECT CAST(v AS int) FROM d", cast("trunc(v)")),
            ("WITH a (v) AS (SELECT 2.5), b AS (SELECT * FROM a) SELECT CAST(b.v AS int) FROM b", cast("trunc(b.v)")),
            ("SELECT id FROM d WHERE CAST(v * 1.5 AS int) = 3", cast("trunc(v*1.5)")),
            ("SELECT CAST((SELECT v FROM (SELECT 2.5 AS v) q) AS int) FROM d", "castastrunc".to_string()),
            // Not known: a view's, a table's that is not there.
            ("SELECT CAST(s.x AS int) FROM some_view s", cast(&asked("s.x"))),
            ("SELECT CAST(AVG(v + 1) AS int) FROM d", cast(&through_text("avg(v+1)"))),
            // A SUM is whole, and a quotient of it may not be: the engine's
            // SUM of a bigint is a numeric.
            ("SELECT CAST(SUM(q.v) AS int) FROM (SELECT v FROM d) q", cast("sum(q.v)")),
            ("SELECT CAST(SUM(v * 2) / 4 AS int) FROM d", cast(&through_text("sum(v*2)/4"))),
            ("SELECT CAST(q.s / 2 AS int) FROM (SELECT SUM(v * 2) AS s FROM d) q", cast(&through_text("q.s/2"))),
            ("SELECT CAST(CEILING(v) / 2 AS int) FROM d", cast(&through_text("ceiling(v)/2"))),
            // A NULL parameter has no type.
            ("UPDATE d SET v = @nul / 2", format!("setv={}", through_text("null::float8/2"))),
            // (A whole number alone in a list is an int.)
            ("INSERT INTO heap (id, v) SELECT s.x, 1 FROM some_view s", format!("select{},{}from", asked("s.x"), cast("1"))),
        ] {
            let got = got(sql);
            // A subquery's text is its own matter: only that it is cut.
            if want == "castastrunc" {
                assert!(got.contains("cast(trunc(") && got.ends_with("asinteger)fromd"), "{sql}: {got}");
            } else {
                assert!(got.contains(&want), "{sql}: {got} has no {want}");
            }
            assert!(!got.contains("__rdb_"), "{sql}: {got}");
        }
        // Of an unknown type only a number is cut: a text is tried as it is.
        let tried = got("SELECT TRY_CAST(s.x AS int) FROM some_view s");
        let bare = "elsecasewhenpg_input_is_valid(cast((cast((s.x)astext))astext),'integer')thencast((cast((s.x)astext))asinteger)endend";
        assert!(tried.contains("casewhenpg_typeof(s.x)in(") && tried.contains(bare), "{tried}");
        assert!(got("SELECT TRY_CAST(value AS int) FROM OPENJSON('[\"1.5\",\"2\"]')").contains("casewhenpg_typeof("));
        assert!(!got("SELECT TRY_CAST(email AS int) FROM d").contains("trunc"));
        // A CHECK's columns are those its table declares, or has.
        for (sql, want) in [
            ("CREATE TABLE made (code VARCHAR(9), CHECK (TRY_CAST(code AS int) IS NOT NULL))", "check(casewhenpg_input_is_valid(cast((code)astext),'integer')thencast((code)asinteger)endisnotnull)"),
            ("CREATE TABLE made (b DECIMAL(9, 2) CHECK (CAST(b AS int) > 1))", "check(cast(trunc(b)asinteger)>1)"),
            ("CREATE TABLE made (b DECIMAL(18, 0) IDENTITY, CHECK (CAST(b AS bigint) > 1))", "check(cast(basbigint)>1)"),
            ("ALTER TABLE d ADD CHECK (CAST(v AS int) > 1)", "check(cast(vasinteger)>1)"),
            ("ALTER TABLE d ADD c FLOAT CHECK (CAST(c AS int) > 1)", "check(cast(trunc(c)asinteger)>1)"),
        ] {
            assert!(got(sql).contains(want), "{sql}: {}", got(sql));
        }
    }

    /// A definition is kept, dumped and read by older releases.
    #[test]
    fn a_stored_definition_cuts_with_public_functions() {
        let e = env_with_tables();
        for sql in [
            "CREATE VIEW w AS SELECT CAST(v / 2.0 AS int) AS half, CAST(s.x AS int) AS x FROM d, some_view s",
            "CREATE TABLE made (a INT DEFAULT (CAST(2.7 AS int)), b DECIMAL(9, 2), CHECK (CAST(b AS int) > 1))",
        ] {
            let got = tr(&e, sql);
            assert!(got.contains("trunc(") && !got.contains("__rdb_cut"), "{sql}: {got}");
        }
    }

    #[test]
    fn a_value_is_held_as_its_variable_is_declared() {
        let held = |v: Value, ty: &str| held_as(&v, &type_tokens(&lex(ty).unwrap())).unwrap().map_err(|e| e.number);
        let num = |t: &str| Value::Num(t.into());
        for (value, ty, want) in [
            (num("2.7"), "int", Ok(Value::Int(2))),
            (num("-2.7"), "bigint", Ok(Value::Int(-2))),
            (num("1e+3"), "int", Ok(Value::Int(1000))),
            (Value::Int(300), "tinyint", Err(8115)),
            (Value::Int(5), "decimal(10, 2)", Ok(num("5.00"))),
            (num("-1.005"), "decimal(10, 2)", Ok(num("-1.01"))),
            (num("5.4"), "decimal(10, 0)", Ok(num("5"))),
            (Value::Int(100), "decimal(4, 2)", Err(8115)),
            (num("0.5"), "decimal(2, 2)", Ok(num("0.50"))),
            (Value::Int(5), "money", Ok(num("5.00"))),
            (num("5.25"), "money", Ok(num("5.25"))),
            (num("-5.12345"), "smallmoney", Ok(num("-5.1235"))),
            (Value::Int(5), "float", Ok(num("5"))),
            (num("1e+300"), "float", Ok(num("1e+300"))),
            (num("1e+300"), "real", Err(8115)),
            (Value::Str(" 7 ".into()), "int", Ok(Value::Int(7))),
            (Value::Str("".into()), "float", Ok(Value::Int(0))),
            (Value::Str("".into()), "decimal", Err(8114)),
            (Value::Str("2.7".into()), "int", Err(245)),
            (Value::Str("x".into()), "float", Err(8114)),
        ] {
            assert_eq!(held(value.clone(), ty), want, "{value:?} {ty}");
        }
        assert!(held_as(&Value::Null, &type_tokens(&lex("int").unwrap())).is_none());
        assert!(held_as(&Value::Int(1), &type_tokens(&lex("bit").unwrap())).is_none());
    }

    /// A blank string that stands for a whole-number parameter is SQL
    /// Server's 0. Not one of a condition, a cast or a WHERE, where the
    /// parameter's NULL has no type, nor one beside a string.
    #[test]
    fn a_blank_for_a_whole_number_is_zero() {
        let e = env();
        let spaces = |s: &str| s.replace(' ', "").to_ascii_lowercase();
        for (sql, blanks) in [
            ("SELECT ISNULL(@whole, '')", 0),
            ("SELECT ISNULL(@whole, N' ') + 1", 0),
            ("SELECT COALESCE('', @whole, '')", 0),
            ("SELECT CASE WHEN a = '' THEN @whole ELSE '' END FROM t", 1),
            ("SELECT IIF(a = '', @whole, '') FROM t", 1),
            ("SELECT ISNULL(ISNULL(@whole, @whole), '')", 0),
            ("SELECT (SELECT ISNULL(@whole, ''))", 0),
            ("SELECT ISNULL('', @whole)", 1),
            ("SELECT ISNULL(@s, ''), @whole", 1),
            ("SELECT CASE WHEN ISNULL(@whole, '') = '' THEN 1 ELSE 2 END", 2),
            ("SELECT CAST(ISNULL(@whole, '') AS varchar(9))", 1),
            ("SELECT 'x' + ISNULL(@whole, '')", 1),
            ("SELECT ISNULL(@whole, '') + 'x'", 1),
            ("SELECT a FROM t WHERE ISNULL(@whole, '') = ''", 2),
        ] {
            let out = tr(&e, sql);
            let left = out.matches("''").count() + out.matches("' '").count();
            assert_eq!(left, blanks, "{sql}: {out}");
        }
        assert_eq!(spaces(&tr(&e, "SELECT ISNULL(@whole, '')")), "selectcoalesce($1,0)");
    }

    /// A parameter that is a column of the table a query makes has its
    /// declared type there, and is as it was where a condition reads it.
    #[test]
    fn a_made_table_has_its_parameters_declared_types() {
        let e = env();
        let spaces = |s: &str| s.replace(' ', "");
        let typed = |sql: &str, copy: bool| typed_parameters(lex(sql).unwrap(), &e, copy).map(|t| spaces(&render_text(&t)));
        for (sql, want) in [
            ("SELECT @p0 AS k", "SELECT CAST(@p0 AS int) AS k"),
            ("SELECT @p0 + 1 AS k, @digits AS s", "SELECT CAST(@p0 AS int) + 1 AS k, CAST('007' AS nvarchar(20)) AS s"),
            // What `+` means of a string is read from the parameter.
            ("SELECT @p1 + 'x' AS s", "SELECT @p1 + 'x' AS s"),
            ("SELECT @s AS s, @n AS n", "SELECT CAST(@s AS varchar(max)) AS s, CAST(@n AS decimal(9, 2)) AS n"),
            (
                "SELECT * FROM (VALUES (1, @p0), (@p0, 2)) AS v(a, b)",
                "SELECT * FROM (VALUES (1, CAST(@p0 AS int)), (CAST(@p0 AS int), 2)) AS v(a, b)",
            ),
            (
                "WITH n AS (SELECT @p0 AS i WHERE @p0 > 1 UNION ALL SELECT i + 1 FROM n WHERE i < @p0) SELECT * FROM n",
                "WITH n AS (SELECT CAST(@p0 AS int) AS i WHERE @p0 > 1 UNION ALL SELECT i + 1 FROM n WHERE i < @p0) SELECT * FROM n",
            ),
            (
                "SELECT TOP (@p0) CASE WHEN a = @p0 THEN @p0 ELSE 0 END AS c, ISNULL(@none, x) AS d, LEFT(b, @p0) AS l FROM t",
                "SELECT TOP (@p0) CASE WHEN a = @p0 THEN CAST(@p0 AS int) ELSE 0 END AS c, ISNULL(CAST(@none AS datetime2), x) AS d, LEFT(b, @p0) AS l FROM t",
            ),
            // An `=` names the column.
            ("SELECT k = @p1, d = @none FROM t", "SELECT k = CAST(@p1 AS nvarchar(20)), d = CAST(@none AS datetime2) FROM t"),
            // Beside a column a string is of the column's type.
            (
                "SELECT ISNULL(d, @digits) AS a, CASE WHEN x = 1 THEN d ELSE @p1 END AS b, (@p1) AS c FROM t",
                "SELECT ISNULL(d, @digits) AS a, CASE WHEN x = 1 THEN d ELSE @p1 END AS b, (CAST(@p1 AS nvarchar(20))) AS c FROM t",
            ),
            ("SELECT CAST(@p0 AS bigint) AS k, a IN (@p0) AS i FROM t", "SELECT CAST(@p0 AS bigint) AS k, a IN (@p0) AS i FROM t"),
        ] {
            assert_eq!(typed(sql, false).unwrap(), spaces(want), "{sql}");
        }
        // A time's seventh digit: whole in a copy, as text in every branch;
        // refused where the table is the client's.
        assert_eq!(
            typed("SELECT @finer AS d UNION ALL SELECT @none", true).unwrap(),
            spaces("SELECT CAST(@finer AS nvarchar(max)) AS d UNION ALL SELECT CAST(@none AS nvarchar(max))")
        );
        assert!(typed("SELECT @finer AS d", false).unwrap_err().message.contains("seventh digit"));
        assert!(typed("SELECT a FROM t WHERE d = @finer", false).is_ok());
        assert_eq!(tr(&e, "SELECT @p0 AS k INTO made"), "CREATE TABLE made AS SELECT CAST($1 AS integer) AS \"k\"");
        assert_eq!(tr(&e, "SELECT @p0 AS k"), "SELECT $1 AS \"k\"");
    }

    /// The statements before the declared names are recorded.
    fn before_names(sql: String) -> String {
        sql.split("; CREATE TABLE IF NOT EXISTS __rdb_tds_names").next().unwrap().to_string()
    }

    /// As translated, unaliased expressions' blank names (`BLANK_NAME`) kept.
    fn tr_named(e: &TestEnv, sql: &str) -> String {
        let tokens = lex(sql).unwrap();
        let f = translate(sql, tokens, e).unwrap();
        // Its statements, then the front end's own on its catalogue.
        f.statements.into_iter().chain(f.system).collect::<Vec<_>>().join("; ")
    }

    /// DATEPART of a part within the second keeps its parentheses whole:
    /// one short, the statement's FROM was read as inside an expression.
    #[test]
    fn datepart_within_the_second_is_balanced() {
        let e = env();
        for part in ["millisecond", "ms", "microsecond", "mcs", "second", "weekday", "year"] {
            for name in ["DATEPART", "DATENAME"] {
                let sql = tr(&e, &format!("SELECT {name}({part}, a) FROM t"));
                let (open, close) = (sql.matches('(').count(), sql.matches(')').count());
                assert_eq!(open, close, "{part}: {sql}");
                assert!(sql.ends_with("FROM t"), "{sql}");
            }
        }
        assert!(tr(&e, "SELECT DATEPART(ms, a) FROM t").contains("% 1000)::int"));
    }

    /// A vault or ledger statement from SqlClient reaches the engine as
    /// written (docs/ledger-and-vault-plan.md §4): the T-SQL rewrite leaves
    /// its words, quoted values and `=` alone, and the batch splitter keeps
    /// it one statement.
    #[test]
    fn vault_and_ledger_statements_pass_through() {
        let e = env();
        for sql in [
            "VAULT app_secrets SET SECRET 'db/pw' = 'it''s = x' EXPIRES '2027-01-01'",
            "VAULT app_secrets GET SECRET 'db/pw'",
            "VAULT app_secrets GET ALL PREFIX 'db/'",
            "VAULT app_secrets ENCRYPT KEY 'k' VALUE 'a b'",
            "VERIFY LEDGER pay",
            "SHOW LEDGER RECEIPT pay 1764100000000000",
            "ALTER LEDGER TABLE pay SET LEGAL HOLD 'case1'",
        ] {
            assert_eq!(parse_batch(&lex(sql).unwrap()).unwrap().len(), 1, "{sql}");
            let out = tr(&e, sql);
            assert!(
                crate::core::ledger_hooks::is_ledger_statement(&out),
                "{sql} became {out}"
            );
            let squash = |t: &str| t.split_whitespace().collect::<Vec<_>>().join(" ");
            assert_eq!(squash(&out), squash(sql), "{sql} became {out}");
        }
    }

    /// Many of one kind in one text are read once: the comparisons of a
    /// case-insensitive database, the SELECTs after a view's CTE, and an
    /// ORDER BY over named items.
    #[test]
    fn long_lists_are_read_once() {
        let n = 3_000;
        let tokens = lex(&format!("'a' = 'A'{}", " OR 'a' = 'b'".repeat(n))).unwrap();
        let folded = case_insensitive_comparisons(tokens, true);
        let key = crate::core::rql::collation::CI_FUNCTION;
        assert!(folded.iter().filter(|t| matches!(&t.tok, Tok::Raw(r) if r == key)).count() > n);

        let count = |sql: &str| parse_batch(&lex(sql).unwrap()).unwrap().len();
        assert_eq!(count("CREATE VIEW v AS WITH c AS (SELECT 1 AS x) SELECT x FROM c"), 1);
        assert_eq!(count("CREATE TABLE t (a int) SELECT 1"), 2);
        assert_eq!(count("CREATE TABLE t (a int) WITH (x = 1) SELECT 1"), 2, "no AS before the WITH");

        let e = env();
        let got = tr(&e, "SELECT a + 1 AS x, a + 1 AS y FROM t ORDER BY a + 1 DESC");
        let order = got.split_once("ORDER BY ").unwrap().1;
        assert!(order.contains('x') && !order.contains('y'), "{got}");
        let got = tr(&e, "SELECT 1 AS a UNION SELECT 2 UNION ALL SELECT 3");
        assert_eq!(got.matches("SELECT").count(), 3, "{got}");
    }

    #[test]
    fn a_batch_nested_too_deep_is_refused() {
        // A test's own thread has a small stack; the server's have 32 MB.
        let run = || {
            let nested = |n: usize, open: &str, close: &str| {
                parse_batch(&lex(&format!("{}SELECT 1 {}", open.repeat(n), close.repeat(n))).unwrap()).map(|_| ())
            };
            for (open, close) in [
                ("BEGIN ", "END "),
                ("BEGIN TRY ", "END TRY BEGIN CATCH SELECT 2 END CATCH "),
                ("IF 1 = 1 ", ""),
                ("IF 1 = 0 SELECT 0 ELSE ", ""),
                ("WHILE 1 = 0 ", ""),
            ] {
                assert!(nested(500, open, close).is_ok(), "{open}");
                assert_eq!(nested(5_000, open, close).unwrap_err().number, 191, "{open}");
                assert!(nested(500, open, close).is_ok(), "nothing is left behind: {open}");
            }
            // One after the other is not nested.
            assert!(nested(1, &"BEGIN SELECT 1 END ".repeat(5_000), "").is_ok());
        };
        std::thread::Builder::new().stack_size(32 << 20).spawn(run).unwrap().join().unwrap();
        // An IF with nothing after its ELSE.
        assert_eq!(parse_batch(&lex("IF 1 = 1 SELECT 1 ELSE").unwrap()).unwrap_err().number, 102);
    }

    #[test]
    fn batches_split_without_semicolons() {
        let sql = "SET NOCOUNT ON SELECT 1 INSERT INTO t (a) SELECT b FROM u UPDATE t SET a = 1 WHERE a = 2 IF @n > 1 BEGIN SELECT 2 END ELSE SELECT 3";
        let stmts = parse_batch(&lex(sql).unwrap()).unwrap();
        assert_eq!(stmts.len(), 5, "{stmts:?}");
        assert!(matches!(
            &stmts[4],
            Stmt::If {
                otherwise: Some(_),
                ..
            }
        ));
        let sql = "CREATE TABLE a (id int, b int REFERENCES c (id) ON DELETE CASCADE) SELECT CASE WHEN 1 = 1 THEN 1 ELSE 0 END";
        assert_eq!(parse_batch(&lex(sql).unwrap()).unwrap().len(), 2);
        let sql = "WITH c AS (SELECT 1 AS x) SELECT x FROM c; DROP TABLE IF EXISTS t";
        assert_eq!(parse_batch(&lex(sql).unwrap()).unwrap().len(), 2);
        // Cursor statements stand alone; `open`/`close` columns do not.
        let sql = "DECLARE c CURSOR FOR SELECT a FROM t ORDER BY a OFFSET 1 ROWS FETCH NEXT 2 ROWS ONLY OPEN c FETCH NEXT FROM c INTO @a WHILE @@FETCH_STATUS = 0 FETCH NEXT FROM c INTO @a CLOSE c DEALLOCATE c";
        let stmts = parse_batch(&lex(sql).unwrap()).unwrap();
        assert_eq!(stmts.len(), 6, "{stmts:?}");
        let sql = "UPDATE prices SET close = 1, open = 2 WHERE close > open SELECT open, close FROM prices";
        assert_eq!(parse_batch(&lex(sql).unwrap()).unwrap().len(), 2);
    }

    #[test]
    fn selects() {
        let e = env();
        assert_eq!(
            tr(
                &e,
                "SELECT TOP (5) [Name] FROM [dbo].[Users] WITH (NOLOCK) ORDER BY [Name]"
            ),
            r#"SELECT name AS "Name" FROM users ORDER BY name NULLS FIRST LIMIT 5"#
        );
        assert_eq!(
            tr(
                &e,
                "SELECT a FROM t ORDER BY a OFFSET 10 ROWS FETCH NEXT 5 ROWS ONLY"
            ),
            "SELECT a FROM t ORDER BY a NULLS FIRST LIMIT 5 OFFSET 10"
        );
        assert_eq!(
            tr(&e, "SELECT Total = COUNT(*) FROM t"),
            r#"SELECT ((count(*))::integer) AS "Total" FROM t"#
        );
        assert_eq!(
            tr(
                &e,
                "SELECT a, COUNT(*) AS n FROM t GROUP BY a HAVING COUNT(*) > 1 AND a IN (SELECT a FROM u WHERE b > (SELECT COUNT(*) FROM v))"
            ),
            r#"SELECT a, ((count(*))::integer) AS "n" FROM t GROUP BY a HAVING COUNT(*) > 1 AND a IN (SELECT a FROM u WHERE b > (SELECT ((count(*))::integer) FROM v))"#
        );
        assert_eq!(
            tr(&e, "SELECT 'a' + name + N'b' FROM t"),
            "SELECT 'a' || name || 'b' FROM t"
        );
        assert_eq!(
            tr(&e, "SELECT a + 1 FROM t WHERE x = @p0 AND y = @p1 + 'z'"),
            "SELECT a + 1 FROM t WHERE x = $1 AND y = $2 || 'z'"
        );
        assert_eq!(
            tr(&e, "SELECT ISNULL(a, 0), LEN(b), GETDATE() FROM t"),
            "SELECT coalesce(a, 0), char_length(rtrim(CAST(b AS text))), localtimestamp FROM t"
        );
        assert_eq!(
            tr(&e, "SELECT @@VERSION"),
            "SELECT 'Microsoft SQL Server 2022'"
        );
        assert_eq!(tr(&e, "SELECT SCOPE_IDENTITY()"), "SELECT 7");
        assert_eq!(
            tr(&e, "SELECT DATEADD(day, 1, d) FROM t"),
            "SELECT ((d) + ((1) * interval '1 days')) FROM t"
        );
        assert_eq!(
            tr(&e, "SELECT CONVERT(varchar(10), d, 23) FROM t"),
            "SELECT to_char((d)::timestamp, 'YYYY-MM-DD') FROM t"
        );
        assert_eq!(
            tr(&e, "SELECT IIF(a > 1, 'y', 'n') FROM t"),
            "SELECT (CASE WHEN a > 1 THEN 'y' ELSE 'n' END) FROM t"
        );
    }

    #[test]
    fn writes() {
        let e = env();
        assert_eq!(
            tr(
                &e,
                "INSERT INTO [t] ([a], [b]) OUTPUT INSERTED.[Id] VALUES (@p0, @p1)"
            ),
            r#"INSERT INTO t (a, b) VALUES ($1, $2) RETURNING id AS "Id""#
        );
        assert_eq!(
            tr(
                &e,
                "UPDATE [t] SET [a] = @p0 OUTPUT INSERTED.[v] WHERE [id] = @p1"
            ),
            r#"UPDATE t SET a = $1 WHERE (id = $2) RETURNING v AS "v""#
        );
        assert_eq!(
            tr(&e, "DELETE FROM [t] WHERE [id] = 3"),
            "DELETE FROM t WHERE (id = 3)"
        );
        assert_eq!(
            tr(
                &e,
                "UPDATE a SET a.x = b.y FROM t a INNER JOIN u b ON a.id = b.id WHERE b.z = 1"
            ),
            "UPDATE t AS a SET x = b.y FROM u b WHERE (a.id = b.id) AND (b.z = 1)"
        );
    }

    /// [`env`] with `d (id, email, v)`, keyed by `id`, `two`, keyed by two
    /// columns, and `heap`, which has no key.
    fn env_with_tables() -> TestEnv {
        let e = env();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for sql in [
            "CREATE TABLE d (id INT PRIMARY KEY, email TEXT, v INT)",
            "CREATE TABLE two (a INT, b INT, v INT, PRIMARY KEY (a, b))",
            "CREATE TABLE heap (id INT, v INT)",
        ] {
            let purpose = crate::core::rql::lexer_s1::recognize_query_purpose(sql).unwrap();
            let reply = rt.block_on(crate::core::rql::executor::execute(purpose, e.database.clone()));
            assert_ne!(reply.first(), Some(&3), "{}", String::from_utf8_lossy(&reply));
        }
        e
    }

    fn refusal(e: &TestEnv, sql: &str) -> i32 {
        translate(sql, lex(sql).unwrap(), e).unwrap_err().number
    }

    /// Mutation: `head` left at WITH cut an INSERT before its SELECT.
    #[test]
    fn a_write_behind_a_with_is_one_statement() {
        let with = "WITH n AS (SELECT 1 AS i), m (j) AS (SELECT 2)";
        for one in [
            "INSERT INTO t SELECT i FROM n",
            "INSERT t (a) OUTPUT inserted.a SELECT i FROM n UNION ALL SELECT j FROM m",
            "INSERT INTO t WITH (TABLOCK) (a) (SELECT i FROM n)",
            "INSERT INTO t VALUES (1)",
            "UPDATE t SET a = n.i FROM t WITH (NOLOCK) JOIN n ON t.a = n.i",
            "DELETE TOP (1) FROM t WHERE a IN (SELECT i FROM n)",
            "SELECT i FROM n UNION SELECT j FROM m",
            "SELECT i INTO x FROM n",
            "MERGE INTO t USING n ON t.a = n.i WHEN MATCHED THEN UPDATE SET a = 1 WHEN NOT MATCHED THEN INSERT (a) VALUES (n.i)",
        ] {
            for (next, count) in [("", 1), (" SELECT 1", 2), (" UPDATE t SET a = 2", 2), (" DELETE FROM t", 2)] {
                let sql = format!("{with} {one}{next}");
                let stmts = parse_batch(&lex(&sql).unwrap()).unwrap();
                assert_eq!(stmts.len(), count, "{sql}");
                let Stmt::Simple(first) = &stmts[0] else { panic!("{sql}") };
                assert_eq!(first.len(), lex(&format!("{with} {one}")).unwrap().len(), "{sql}");
            }
        }
        // And without one.
        let count = |sql: &str| parse_batch(&lex(sql).unwrap()).unwrap().len();
        assert_eq!(count("INSERT INTO t SELECT 1 SELECT 2"), 2);
        assert_eq!(count("INSERT INTO t (SELECT 1) SELECT 2"), 2);
        assert_eq!(count("INSERT INTO t EXEC p SELECT 2"), 2);
    }

    /// Mutation: rewriting the statement behind the CTEs as an expression
    /// alone sent T-SQL's own forms to the engine.
    #[test]
    fn a_write_behind_a_with_is_translated_as_alone() {
        let e = env_with_tables();
        let got = |sql: &str| squashed(&tr(&e, &format!("WITH n AS (SELECT 1 AS i) {sql}")));
        for (sql, end) in [
            ("INSERT d (id) SELECT i FROM n OPTION (MAXDOP 1)", "insertintod(id)selectifromn"),
            (
                "UPDATE a SET a.v = n.i FROM d a JOIN n ON a.id = n.i WHERE n.i > 0",
                "updatedasasetv=n.ifromnwhere(a.id=n.i)and(n.i>0)",
            ),
            ("UPDATE d SET v += n.i FROM n JOIN d ON d.id = n.i", "updatedsetv=d.v+(n.i)fromnwhere(d.id=n.i)"),
            ("DELETE a FROM d a JOIN n ON a.id = n.i", "deletefromdasausingnwhere(a.id=n.i)"),
            (
                "DELETE a FROM d a LEFT JOIN n ON a.id = n.i WHERE n.i IS NULL",
                "deletefromdwhereidin(selecta.idfromdaleftjoinnona.id=n.iwheren.iisnull)",
            ),
            (
                "DELETE TOP (2) FROM d WHERE v IN (SELECT i FROM n)",
                "deletefromdwhere(idin(selectidfromdwherevin(selectifromn)limit2))",
            ),
        ] {
            let got = got(sql);
            assert!(got.starts_with("withnas(select") && got.ends_with(end), "{sql}: {got}");
        }
        assert!(got("DELETE FROM d OUTPUT deleted.id WHERE id IN (SELECT i FROM n)").contains("returningidas"));
        // A join in parentheses, the target in it. Mutation: read as one
        // derived table, it left the target joined to nothing: every row.
        for (sql, end) in [
            ("UPDATE d SET v = 1 FROM (d INNER JOIN n ON d.id = n.i)", "updatedsetv=1fromnwhere(d.id=n.i)"),
            (
                "UPDATE a SET v = 1 FROM two JOIN ((d a JOIN n ON a.id = n.i)) ON two.a = a.id",
                "updatedasasetv=1fromtwo,nwhere((a.id=n.i)and(two.a=a.id))",
            ),
            ("DELETE d FROM (d JOIN n ON d.id = n.i) WHERE n.i > 0", "deletefromdusingnwhere(d.id=n.i)and(n.i>0)"),
        ] {
            let got = got(sql);
            assert!(got.ends_with(end), "{sql}: {got}");
        }
        assert_eq!(refusal(&e, "UPDATE x SET v = 1 FROM ((SELECT id, v FROM d) UNION ALL (SELECT id, v FROM d)) AS x"), 40000);
        assert_eq!(refusal(&e, "UPDATE d SET v = 1 FROM (d JOIN two ON d.id = two.a) AS x"), 102);
        // A CTE's name is not the table's.
        let sql = squashed(&tr(&e, "WITH d AS (SELECT 7 AS id) INSERT INTO heap (id) SELECT id FROM d"));
        assert!(sql.starts_with("withd__withas(") && sql.ends_with("selectidfromd__withasd"), "{sql}");
        for (sql, number) in [
            ("INSERT INTO n SELECT 1", 40000),
            ("INSERT INTO d EXEC p", 156),
            ("UPDATE a SET v = 1 FROM d a LEFT JOIN n ON a.id = n.i", 40000),
            ("DELETE a FROM heap a LEFT JOIN n ON a.id = n.i", 40000),
        ] {
            assert_eq!(refusal(&e, &format!("WITH n AS (SELECT 1 AS i) {sql}")), number, "{sql}");
        }
        assert_eq!(refusal(&e, "WITH n AS (SELECT 1 AS i), N AS (SELECT 2 AS i) DELETE FROM d"), 239);
    }

    /// Mutation: without `refuse_other_database` this database's table of the
    /// name is written, dropped or read for the other's.
    #[test]
    fn a_write_names_tables_of_its_own_database() {
        let e = env_with_tables();
        for (sql, expected) in [
            ("UPDATE app.dbo.d SET v = 9", "updatedsetv=9"),
            ("DELETE FROM [App]..d WHERE id = 1", "deletefromdwhere(id=1)"),
            ("TRUNCATE TABLE master.dbo.d", "truncatetabled"),
            ("DROP TABLE IF EXISTS app.dbo.d", "droptableifexistsd"),
        ] {
            assert_eq!(squashed(&tr(&e, sql)), expected, "{sql}");
        }
        for sql in [
            "INSERT INTO app.dbo.d (id) SELECT i FROM app..n",
            "DELETE FROM tempdb..#gone WHERE id = 1",
            "INSERT INTO d (id) SELECT object_id FROM other.sys.objects",
            "INSERT INTO d (id) SELECT x.c.value('.', 'int') FROM n CROSS APPLY n.j.nodes('/a') x(c)",
            // Columns of three parts, and a FROM that names no relation.
            "UPDATE d SET v = dbo.d.id, w = TRIM('x' FROM dbo.d.w) WHERE dbo.d.v IS DISTINCT FROM dbo.d.id",
            "INSERT INTO d (id) SELECT dbo.n.i, dbo.n.j FROM dbo.n ORDER BY i, dbo.n.j",
            // A read writes nothing.
            "SELECT i FROM other.dbo.n a INNER MERGE JOIN n b ON a.i = b.i",
            "WITH c AS (SELECT i FROM n) (SELECT i FROM other.dbo.n)",
            "WITH c AS (SELECT i FROM n) SELECT i FROM other.dbo.n",
            "DECLARE c CURSOR FOR SELECT s.i FROM n AS s WHERE NOT EXISTS (SELECT 1 FROM other.dbo.d AS t WHERE (t.id = s.i))",
        ] {
            assert!(refuse_other_database(&lex(sql).unwrap(), &e).is_ok(), "{sql}");
        }
        for (sql, number) in [
            ("UPDATE other.dbo.d SET v = 9", 208),
            ("UPDATE TOP (1) other..d SET v = 9", 208),
            ("UPDATE d SET v = 9 FROM d JOIN other.dbo.n ON d.id = n.i", 208),
            ("UPDATE d SET v = (SELECT MAX(i) FROM other.dbo.n)", 208),
            ("DELETE FROM other.dbo.d", 208),
            ("DELETE other..d WHERE id = 1", 208),
            ("DELETE TOP (1) PERCENT FROM other..d", 208),
            ("UPDATE x SET v = 9 FROM n, other.dbo.d AS x WHERE x.id = n.i", 208),
            ("DELETE x FROM (other.dbo.d x JOIN n ON x.id = n.i)", 208),
            ("DELETE FROM srv.app.dbo.d", 7202),
            ("INSERT INTO other.dbo.d (id) VALUES (1)", 208),
            ("INSERT d (id) SELECT i FROM n, other.dbo.n", 208),
            ("WITH c AS (SELECT i FROM other.dbo.n) DELETE FROM d WHERE id IN (SELECT i FROM c)", 208),
            ("WITH c AS (SELECT i FROM n) DELETE FROM other.dbo.d WHERE id IN (SELECT i FROM c)", 208),
            ("MERGE other.dbo.d USING (VALUES (1, 2, 0)) AS i (id, v, p) ON 1=0 WHEN NOT MATCHED THEN INSERT (id, v) VALUES (i.id, i.v) OUTPUT INSERTED.id, i.p", 208),
            ("SELECT * INTO other.dbo.copy FROM d", 208),
            ("TRUNCATE TABLE other.dbo.d", 208),
            ("DROP TABLE d, other.dbo.d", 208),
            ("ALTER TABLE other.dbo.d ADD w int", 208),
            ("CREATE TABLE other.dbo.d (id int)", 208),
            ("DROP VIEW other.dbo.v", 208),
            ("ALTER VIEW other.dbo.v AS SELECT 1 AS x", 208),
        ] {
            assert_eq!(refusal(&e, sql), number, "{sql}");
        }
        // The full MERGE is not translated here, but asks the same.
        let merge = lex("MERGE INTO d USING other.dbo.n AS s ON d.id = s.i WHEN MATCHED THEN DELETE").unwrap();
        assert_eq!(refuse_other_database(&merge, &e).unwrap_err().number, 208);
    }

    /// Mutation: without `only_a_target` and `Related::more`, what follows a
    /// target is dropped with the rows it leaves out.
    #[test]
    fn a_joined_write_keeps_its_conditions() {
        let e = env_with_tables();
        for (sql, expected) in [
            ("UPDATE d SET v = 1 FROM n JOIN d ON d.id = n.i", "updatedsetv=1fromnwhere(d.id=n.i)"),
            ("UPDATE a SET v = 1 FROM n CROSS JOIN d a WHERE a.id = n.i", "updatedasasetv=1fromnwhere(a.id=n.i)"),
            ("DELETE d FROM n JOIN d ON d.id = n.i", "deletefromdusingnwhere(d.id=n.i)"),
            ("DELETE dbo.d FROM dbo.d a, n WHERE a.id = n.i", "deletefromdasausingnwhere(a.id=n.i)"),
            ("DELETE a FROM d a CROSS JOIN n WHERE a.id = n.i", "deletefromdasausingnwhere(a.id=n.i)"),
            (
                "DELETE a FROM two a LEFT JOIN n ON a.a = n.i WHERE n.v = 1",
                "deletefromtwowhere(a,b)in(selecta.a,a.bfromtwoaleftjoinnona.a=n.iwheren.v=1)",
            ),
            (
                "DELETE a FROM (d a JOIN n ON a.id = n.i) LEFT JOIN m ON m.a = n.i",
                "deletefromdwhereidin(selecta.idfrom(dajoinnona.id=n.i)leftjoinmonm.a=n.i)",
            ),
            // Hints and OPTION name no rows.
            ("DELETE FROM d WITH (ROWLOCK) WHERE id = 1", "deletefromdwhere(id=1)"),
            ("DELETE FROM d (UPDLOCK, ROWLOCK) WHERE id = 1", "deletefromdwhere(id=1)"),
            ("DELETE a FROM d AS a WITH (ROWLOCK) OPTION (MAXDOP 1)", "deletefromdasa"),
            // The FROM of a comparison names no relations.
            ("DELETE FROM d WHERE v IS DISTINCT FROM 1", "deletefromdwhere(visdistinctfrom1)"),
        ] {
            assert_eq!(squashed(&tr(&e, sql)), expected, "{sql}");
        }
        // A target's alias qualifies its columns.
        let sql = squashed(&tr(&e, "UPDATE d AS x SET x.v = 1"));
        assert!(sql.starts_with("updated") && sql.ends_with("setv=1"), "{sql}");
        // The rows of an OPENJSON are a join.
        for sql in [
            "DELETE d FROM d CROSS APPLY OPENJSON(d.email) j",
            "DELETE a FROM d a OUTER APPLY OPENJSON(a.email) j WHERE a.id > 0",
            "DELETE d FROM d JOIN n ON d.id = n.i CROSS APPLY OPENJSON(n.j) j",
        ] {
            let got = squashed(&tr(&e, sql));
            assert!(got.starts_with("deletefromdwhereidin(select") && got.contains("joinlateral"), "{sql}: {got}");
        }
        for (sql, number) in [
            ("UPDATE a SET v = 1 FROM d a CROSS APPLY (SELECT 1 AS i) n", 40000),
            ("UPDATE d SET v = 1 FROM d CROSS APPLY OPENJSON(d.email) j", 40000),
            ("UPDATE d SET v = 1 FROM d a JOIN d b ON a.id = b.v", 8154),
            ("UPDATE TOP (1) d SET v = 1 FROM d JOIN n ON d.id = n.i", 40000),
            ("UPDATE d JOIN n ON d.id = n.i SET v = 1", 102),
            ("UPDATE d, n SET v = 1", 102),
            ("UPDATE d WHER id SET v = 1", 102),
            ("UPDATE d SET n.v = 1 FROM d JOIN n ON d.id = n.i", 4104),
            ("DELETE a FROM heap a LEFT JOIN n ON a.id = n.i", 40000),
            ("DELETE d FROM n LEFT JOIN m ON m.a = n.i", 40000),
            ("DELETE TOP (1) d FROM d JOIN n ON d.id = n.i", 40000),
            ("DELETE x FROM (SELECT id FROM d) x", 40000),
            ("DELETE dbo.a FROM d a JOIN n ON a.id = n.i", 8154),
            ("DELETE FROM d JOIN n ON d.id = n.i", 102),
            ("DELETE FROM d, n WHERE d.id = n.i", 102),
            ("DELETE FROM d WHER id = 1", 102),
            ("WITH n AS (SELECT 1 AS i) DELETE FROM d WHER id = 1", 102),
            ("DELETE a FROM d a TABLESAMPLE (1 PERCENT)", 40000),
            ("DELETE d FROM d TABLESAMPLE (1 PERCENT)", 40000),
            ("UPDATE a SET v = 1 FROM d a TABLESAMPLE (1 PERCENT)", 40000),
            ("TRUNCATE TABLE d WITH (PARTITIONS (2))", 40000),
        ] {
            assert_eq!(refusal(&e, sql), number, "{sql}");
        }
        // OUTPUT behind the FROM is no alias of its table.
        let sql = squashed(&tr(&e, "DELETE a FROM d a OUTPUT deleted.id WHERE a.id = 1"));
        assert!(sql.starts_with("deletefromdasawhere(a.id=1)returning"), "{sql}");
        // EF Core's MERGE is an INSERT only as it is written there.
        let merge = |when: &str, value: &str| {
            format!("MERGE d USING (VALUES (1, 2, 0)) AS i (id, v, p) ON 1=0 {when} INSERT (id, v) VALUES (i.id, {value}) OUTPUT INSERTED.id, i.p")
        };
        assert!(tr(&e, &merge("WHEN NOT MATCHED THEN", "i.v")).starts_with("INSERT INTO d"));
        assert!(tr(&e, &merge("WHEN NOT MATCHED BY TARGET THEN", "i.v")).starts_with("INSERT INTO d"));
        for (when, value) in [
            ("WHEN NOT MATCHED AND i.v > 5 THEN", "i.v"),
            ("WHEN NOT MATCHED BY SOURCE THEN DELETE WHEN NOT MATCHED THEN", "i.v"),
            ("WHEN NOT MATCHED THEN", "i.id + i.v"),
        ] {
            assert_eq!(refusal(&e, &merge(when, value)), 40000, "{when} {value}");
        }
    }

    /// Mutations: deleting by the CTE's columns, not the key; keeping the
    /// columns nothing reads.
    #[test]
    fn a_write_to_a_cte_writes_its_table_by_the_key() {
        let e = env_with_tables();
        let got = |sql: &str| squashed(&tr(&e, sql));
        let sql = got("WITH c AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY email ORDER BY id) AS rn FROM d) DELETE FROM c WHERE rn > 1");
        assert!(sql.ends_with("deletefromdasrdb_targetusingrdb_rowswhere(rdb_target.id=rdb_rows.rdb_key1)"), "{sql}");
        assert!(sql.contains("rdb_row_key1") && !sql.contains("d.email") && !sql.contains("d.v"), "{sql}");
        // Renamed and computed columns, read as the CTE has them.
        let sql = got("WITH c (k, old, new) AS (SELECT id, v, v + 1 FROM d) UPDATE c SET old = new WHERE k = 2");
        assert!(sql.contains("updatedasrdb_targetsetv=rdb_rows.rdb_value1fromrdb_rowswhere(rdb_target.id=rdb_rows.rdb_key1)"), "{sql}");
        // What reads no column is assigned as it stands.
        assert!(got("WITH c AS (SELECT * FROM d) UPDATE c SET v = NULL").contains("setv=nullfromrdb_rows"));
        // A key of two columns; one CTE over another.
        let sql = got("WITH a AS (SELECT * FROM two), c AS (SELECT TOP (3) * FROM a ORDER BY v) DELETE FROM c");
        assert!(sql.ends_with("where(rdb_target.a=rdb_rows.rdb_key1andrdb_target.b=rdb_rows.rdb_key2)"), "{sql}");
        // OUTPUT names the table's column under the CTE's.
        let sql = got("WITH c AS (SELECT id AS k FROM d) DELETE FROM c OUTPUT deleted.k");
        assert!(sql.ends_with(r#"returningidas"k""#), "{sql}");
        // What else reads the CTE reads it without the key. Mutation: the key
        // put in the CTE itself, its DISTINCT kept every row.
        let head = got("WITH c AS (SELECT email FROM d), u AS (SELECT DISTINCT * FROM c) SELECT 1 AS x");
        let (c, _) = head.split_once(",uas(").unwrap();
        let sql = got("WITH c AS (SELECT email FROM d), u AS (SELECT DISTINCT * FROM c) DELETE FROM c WHERE (SELECT COUNT(*) FROM u) > 1");
        assert!(sql.starts_with(&format!("{c},rdb_keyed1as(")) && sql.contains("fromrdb_keyed1asc"), "{sql}");
        // Read by the write alone, it is there once.
        assert!(!got("WITH c AS (SELECT * FROM d) DELETE FROM c").contains("withcas("));
        // Only the target's place reads the copy.
        let sql = got("WITH c AS (SELECT id, v FROM d) DELETE x FROM c AS y JOIN c AS x ON x.v = y.id");
        assert!(sql.contains("fromcasyjoinrdb_keyed1asxon"), "{sql}");
        // Of the table's own name.
        assert!(got("WITH d AS (SELECT * FROM dbo.d WHERE v = 1) DELETE FROM d").contains("deletefromdasrdb_target"));
        for (sql, number) in [
            ("WITH c AS (SELECT DISTINCT id FROM d) DELETE FROM c", 4403),
            ("WITH c AS (SELECT email, COUNT(*) AS n FROM d GROUP BY email) DELETE FROM c", 4403),
            ("WITH c AS (SELECT MAX(id) AS id FROM d) DELETE FROM c", 4403),
            ("WITH c AS (SELECT id FROM d UNION SELECT a FROM two) DELETE FROM c", 4426),
            ("WITH c AS (SELECT d.id FROM d JOIN two ON d.id = two.a) DELETE FROM c", 4405),
            ("WITH c AS (SELECT id, v + 1 AS w FROM d) UPDATE c SET w = 1", 4406),
            ("WITH c AS (SELECT id FROM d) UPDATE c SET nosuch = 1", 207),
            ("WITH c AS (SELECT v AS a, v AS b FROM d) UPDATE c SET a = 1, b = 2", 264),
            ("WITH c AS (SELECT id, v + 1 FROM d) DELETE FROM c", 8155),
            ("WITH c AS (SELECT id, id FROM d) DELETE FROM c", 8156),
            ("WITH c (a) AS (SELECT id, v FROM d) DELETE FROM c", 8158),
            ("WITH c (a, b) AS (SELECT id FROM d) DELETE FROM c", 8159),
            // No key tells its rows apart.
            ("WITH c AS (SELECT *, ROW_NUMBER() OVER (ORDER BY v) AS rn FROM heap) DELETE FROM c WHERE rn > 1", 40000),
            ("WITH c AS (SELECT * FROM nosuch) DELETE FROM c", 40000),
            ("WITH c AS (SELECT id, v + 1 AS w FROM d) DELETE FROM c OUTPUT deleted.w", 40000),
        ] {
            assert_eq!(refusal(&e, sql), number, "{sql}");
        }
    }

    /// Mutation: a CTE left out of the copies is no table to the MERGE's
    /// statements.
    #[test]
    fn a_merge_reads_its_ctes_from_copies() {
        let e = env_with_tables();
        let copies = |sql: &str| {
            let mut n = 0;
            with_write::merge_copies(lex(sql).unwrap(), &e, || {
                n += 1;
                format!("#m{n}")
            })
        };
        let (made, merge) = copies(
            "WITH n AS (SELECT 1 AS i), unread AS (SELECT 2 AS i), m AS (SELECT i FROM n) MERGE INTO d USING n ON d.id = n.i \
             WHEN MATCHED AND EXISTS (SELECT 1 FROM m x WHERE x.i = n.i) THEN DELETE OPTION (MAXDOP 1)",
        )
        .unwrap();
        assert_eq!(made.iter().map(|(t, _)| t.as_str()).collect::<Vec<_>>(), ["#m1", "#m2"]);
        assert!(squashed(&render_text(&made[0].1)).ends_with("select*fromnoption(maxdop1)"));
        let merge = squashed(&render_text(&merge));
        assert!(merge.contains(r##"using"#m1"asnond.id"##) && merge.contains(r##"from"#m2"xwhere"##), "{merge}");
        assert!(!merge.contains("option"), "{merge}");
        assert!(copies("WITH d AS (SELECT 1 AS i) MERGE d USING two ON d.i = two.a WHEN MATCHED THEN DELETE").is_err());
    }

    #[test]
    fn ef_core_merge_insert() {
        let e = env();
        let sql = "MERGE [Blogs] USING (VALUES (@p0, @p1, 0), (@p0, @p1, 1)) AS i ([Created], [Url], _Position) ON 1=0 \
                   WHEN NOT MATCHED THEN INSERT ([Created], [Url]) VALUES (i.[Created], i.[Url]) OUTPUT INSERTED.[Id], i._Position;";
        let tokens = lex(sql).unwrap();
        let stmts = parse_batch(&tokens).unwrap();
        let Stmt::Simple(t) = &stmts[0] else { panic!() };
        let f = translate(sql, t.clone(), &e)
            .map_err(|e| e.message)
            .unwrap();
        assert_eq!(
            f.statements[0],
            r#"INSERT INTO blogs (created, url) VALUES ($1, $2), ($1, $2) RETURNING id AS "Id""#
        );
        assert_eq!(
            f.extra_column,
            Some((
                "_Position".to_string(),
                vec!["0".to_string(), "1".to_string()]
            ))
        );
    }

    #[test]
    fn ddl() {
        let e = env();
        let sql = "CREATE TABLE [dbo].[Blogs] (
            [Id] int NOT NULL IDENTITY(1,1),
            [Url] nvarchar(max) NULL,
            [Rating] decimal(18,2) NOT NULL CONSTRAINT [DF_r] DEFAULT ((0)),
            [Created] datetime2 NOT NULL DEFAULT (getdate()),
            [Active] bit NOT NULL DEFAULT CAST(1 AS bit),
            CONSTRAINT [PK_Blogs] PRIMARY KEY CLUSTERED ([Id] ASC)
        ) ON [PRIMARY]";
        // The statement, then the spellings it was declared with
        // (`record_names`).
        let all = tr(&e, sql);
        assert!(
            all.contains("('blogs', '', 'Blogs'), ('blogs', 'id', 'Id'), ('blogs', 'url', 'Url')"),
            "{all}"
        );
        assert_eq!(
            all.split("; CREATE TABLE IF NOT EXISTS __rdb_tds_names").next().unwrap(),
            "CREATE TABLE blogs (id serial NOT NULL, url text NULL, rating numeric(18,2) NOT NULL DEFAULT 0, \
             created timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP, __t7_created smallint NULL, active boolean NOT NULL DEFAULT CAST(1 AS boolean), \
             CONSTRAINT pk_blogs PRIMARY KEY (id))"
        );
        let index = tr(&e, "CREATE NONCLUSTERED INDEX [IX_Posts_BlogId] ON [Posts] ([BlogId] ASC) WITH (ONLINE = ON)");
        assert_eq!(before_names(index.clone()), "CREATE INDEX posts__ix_posts_blogid ON posts (blogid)");
        // Its name as declared, keyed by the engine's: what errors quote.
        assert!(index.contains("('posts', '#posts__ix_posts_blogid', 'IX_Posts_BlogId')"), "{index}");
        assert_eq!(
            tr(&e, "ALTER TABLE [t] ADD [c] int NULL").split("; CREATE TABLE IF NOT EXISTS __rdb_tds_names").next().unwrap(),
            "ALTER TABLE t ADD COLUMN c integer NULL"
        );
    }

    #[test]
    fn apply_is_a_lateral_join() {
        let e = env();
        assert_eq!(
            tr(&e, "SELECT [b].[Url], [p0].[Title] FROM [Blogs] AS [b] OUTER APPLY (SELECT TOP(1) [p].[Title] FROM [Posts] AS [p] WHERE [b].[Id] = [p].[BlogId] ORDER BY [p].[Title]) AS [p0] ORDER BY [b].[Url]"),
            r#"SELECT b.url AS "Url", p0.title AS "Title" FROM blogs AS b LEFT JOIN LATERAL (SELECT p.title FROM posts AS p WHERE b.id = p.blogid ORDER BY p.title NULLS FIRST LIMIT 1) AS p0 ON 1 = 1 ORDER BY b.url NULLS FIRST"#
        );
        assert_eq!(
            tr(&e, "SELECT b.id, x.n FROM b CROSS APPLY (SELECT TOP 2 p.n FROM p WHERE p.b = b.id) x"),
            r#"SELECT b.id, x.n FROM b CROSS JOIN LATERAL (SELECT p.n FROM p WHERE p.b = b.id LIMIT 2) x"#
        );
        // An APPLY of a function is not a subquery.
        let tokens = lex("SELECT * FROM t CROSS APPLY STRING_SPLIT(t.j, ',') AS o").unwrap();
        assert!(translate("", tokens, &e).is_err());
    }

    #[test]
    fn a_derived_tables_top_is_its_limit() {
        let e = env();
        assert_eq!(
            tr(&e, "SELECT x.id FROM (SELECT TOP(1) b.id FROM blogs AS b ORDER BY b.url) AS x"),
            r#"SELECT x.id FROM (SELECT b.id FROM blogs AS b ORDER BY b.url NULLS FIRST LIMIT 1) AS x"#
        );
    }

    #[test]
    fn an_integer_literal_item_is_an_int() {
        let e = env();
        assert_eq!(tr(&e, "SELECT 1 AS [c], 5000000000 AS d"), r#"SELECT CAST(1 AS integer) AS "c", 5000000000 AS "d""#);
    }

    #[test]
    fn plus_over_a_function_result_concatenates() {
        let e = env();
        assert_eq!(
            tr(&e, "SELECT DATA_TYPE + ISNULL('(' + CAST(DATETIME_PRECISION AS varchar) + ')','') FROM t"),
            "SELECT DATA_TYPE || coalesce('(' || CAST(DATETIME_PRECISION AS varchar(30)) || ')', '') FROM t"
        );
        assert_eq!(tr(&e, "SELECT CONVERT(nvarchar, 5)"), "SELECT CAST(5 AS varchar(30))");
        assert_eq!(tr(&e, "SELECT CAST(x AS nvarchar(max)) FROM t"), "SELECT CAST(x AS text) FROM t");
    }

    #[test]
    fn names_are_read_from_a_script() {
        let e = env();
        let script = "IF NOT EXISTS (SELECT * FROM [__EFMigrationsHistory] WHERE [MigrationId] = N'1')\nBEGIN\n    CREATE TABLE [DenevCloud.ERP.Units] ([Id] int NOT NULL IDENTITY, [Old] int NULL, CONSTRAINT [PK_U] PRIMARY KEY ([Id]));\nEND;\nGO\nIF NOT EXISTS (SELECT 1)\nBEGIN\n    EXEC sp_rename N'[DenevCloud.ERP.Units].[Old]', N'Factor', 'COLUMN';\n    EXEC(N'CREATE UNIQUE INDEX [IX_Code] ON [DenevCloud.ERP.Units] ([Factor]) WHERE [Factor] IS NOT NULL');\nEND;\nGO";
        let all = names_from_script(script, &e).unwrap().join(";\n");
        // Recorded, nothing else: no CREATE TABLE of the relation itself.
        assert!(!all.contains("CREATE TABLE \""), "{all}");
        for want in ["'Id'", "'PK_U'", "'Factor'", "'IX_Code'", "'DenevCloud.ERP.Units'"] {
            assert!(all.contains(want), "{want}: {all}");
        }
    }

    #[test]
    fn a_not_null_filter_on_a_unique_key_is_the_key() {
        let e = env();
        assert_eq!(
            before_names(tr(&e, "CREATE UNIQUE INDEX [IX_U] ON [AspNetUsers] ([NormalizedUserName]) WHERE [NormalizedUserName] IS NOT NULL")),
            "CREATE UNIQUE INDEX aspnetusers__ix_u ON aspnetusers (normalizedusername)"
        );
        assert_eq!(
            before_names(tr(&e, "CREATE UNIQUE INDEX [IX_P] ON [P] ([Sku], [Name]) WHERE ([Sku] IS NOT NULL AND [Name] IS NOT NULL)")),
            "CREATE UNIQUE INDEX p__ix_p ON p (sku, name)"
        );
        // Not unique: the index over every row answers the same.
        assert_eq!(before_names(tr(&e, "CREATE INDEX [IX_D] ON [P] ([Sku]) WHERE [Deleted] = 0")), "CREATE INDEX p__ix_d ON p (sku)");
        for sql in [
            "CREATE UNIQUE INDEX [IX_D] ON [P] ([Sku]) WHERE [Deleted] = 0",
            "CREATE UNIQUE INDEX [IX_D] ON [P] ([Sku]) WHERE [Other] IS NOT NULL",
            "CREATE UNIQUE INDEX [IX_D] ON [P] ([Sku]) WHERE [Sku] IS NOT NULL OR [Name] IS NOT NULL",
            // Written inside CREATE TABLE, the filter was dropped.
            "CREATE TABLE p2 (sku int, deleted bit, INDEX ix UNIQUE (sku) WHERE deleted = 0)",
        ] {
            assert!(translate(sql, lex(sql).unwrap(), &e).is_err(), "{sql}");
        }
        let inline = "CREATE TABLE p2 (sku int, deleted bit, INDEX ix UNIQUE (sku) WHERE sku IS NOT NULL, INDEX iy (sku) WHERE deleted = 0)";
        assert!(translate(inline, lex(inline).unwrap(), &e).is_ok());
    }

    #[test]
    fn alter_database_set_is_one_statement() {
        let e = env();
        let sql = "IF SERVERPROPERTY('EngineEdition') <> 5 BEGIN ALTER DATABASE [efmig] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; END; DROP DATABASE [efmig];";
        let stmts = parse_batch(&lex(sql).unwrap()).unwrap();
        assert_eq!(stmts.len(), 2, "{stmts:?}");
        assert_eq!(tr(&e, "ALTER DATABASE [d] SET READ_COMMITTED_SNAPSHOT ON"), "");
        let sql = "ALTER DATABASE [d] SET ANSI_NULLS OFF";
        assert!(translate(sql, lex(sql).unwrap(), &e).is_err());
    }

    #[test]
    fn a_long_dotted_index_name_fits_and_is_found_again() {
        let e = env();
        let create = tr(
            &e,
            "CREATE INDEX [IX_DenevCloud.ERP.ClientSpecifics.UGCS.PublicationCategories_ContentCategoryId] \
             ON [dbo].[DenevCloud.ERP.ClientSpecifics.UGCS.PublicationCategories] ([ContentCategoryId])",
        );
        let name = create.split_whitespace().nth(2).unwrap().trim_matches('"').to_string();
        assert!(name.len() <= crate::sqlcompat::NAME_BYTES, "{name} is {} bytes", name.len());
        let drop = tr(
            &e,
            "DROP INDEX [IX_DenevCloud.ERP.ClientSpecifics.UGCS.PublicationCategories_ContentCategoryId] \
             ON [dbo].[DenevCloud.ERP.ClientSpecifics.UGCS.PublicationCategories]",
        );
        assert!(drop.contains(&name), "{drop} does not drop {name}");
        // Short names are as they were.
        assert_eq!(crate::sqlcompat::fit_name("ix_a".into()), "ix_a");
        let long = "é".repeat(100);
        let fitted = crate::sqlcompat::fit_name(long.clone());
        assert!(fitted.len() <= crate::sqlcompat::NAME_BYTES);
        assert_eq!(fitted, crate::sqlcompat::fit_name(long));
        assert_ne!(fitted, crate::sqlcompat::fit_name("é".repeat(101)));
    }

    #[test]
    fn a_subquery_after_a_keyword_is_translated() {
        let e = env();
        let sql = tr(
            &e,
            "SELECT CASE WHEN 1 = 1 THEN (SELECT TOP(1) [x].[a] FROM [t] AS [x]) ELSE (SELECT TOP(1) [y].[a] FROM [t] AS [y]) END FROM [u] WHERE [u].[k] = 1 AND (SELECT TOP(1) [z].[a] FROM [t] AS [z]) = 2",
        );
        assert!(!sql.to_ascii_uppercase().contains("TOP"), "{sql}");
        assert_eq!(sql.matches("LIMIT 1").count(), 3, "{sql}");
    }

    #[test]
    fn an_unaliased_expression_goes_unnamed() {
        let e = env();
        assert_eq!(
            tr_named(&e, "SELECT COUNT_BIG(*), [a], [t].[b], 1 + 2, [c] AS [n] FROM [t]"),
            r#"SELECT count(*) AS "?column?", a, t.b, 1 + 2 AS "?column?", c AS "n" FROM t"#
        );
        // Not inside a subquery or a derived table, whose names the outer
        // query reads.
        assert!(!tr_named(&e, "SELECT x.n FROM (SELECT COUNT(*) AS n FROM t) AS x WHERE EXISTS (SELECT 1 FROM u)").contains("?column?"));
    }
    #[test]
    fn openjson_is_read_into_the_statement() {
        let e = env();
        // EF Core's `list.Contains(x)`: the list itself.
        assert_eq!(
            tr(&e, "SELECT [d].[Id] FROM [dbo].[D] AS [d] WHERE [d].[Id] IN (SELECT [p].[value] FROM OPENJSON(N'[3, 1, null]') WITH ([value] int '$') AS [p])"),
            "SELECT d.id AS \"Id\" FROM d AS d WHERE d.id IN (3, 1, NULL)"
        );
        assert_eq!(
            tr(&e, "SELECT [d].[Id] FROM [D] AS [d] WHERE [d].[K] IN (SELECT [p].[value] FROM OPENJSON(N'[\"6f9619ff-8b86-d011-b42d-00c04fc964ff\"]') WITH ([value] uniqueidentifier '$') AS [p])"),
            "SELECT d.id AS \"Id\" FROM d AS d WHERE d.k IN ('6f9619ff-8b86-d011-b42d-00c04fc964ff')"
        );
        // No rows is no list: the relation, empty.
        assert_eq!(
            tr(&e, "SELECT [d].[Id] FROM [D] AS [d] WHERE [d].[Id] NOT IN (SELECT [p].[value] FROM OPENJSON(N'[]') WITH ([value] int '$') AS [p])"),
            "SELECT d.id AS \"Id\" FROM d AS d WHERE d.id NOT IN (SELECT p.value FROM (SELECT * FROM (VALUES (CAST(NULL AS integer))) AS openjson_none(value) WHERE 1 = 0) AS p)"
        );
        // The bare form: key, value, type.
        assert_eq!(
            tr(&e, "SELECT [p].[key], [p].[value] FROM OPENJSON(N'[\"a\", 2, null, true]') AS [p]"),
            "SELECT p.key, p.value FROM (VALUES (CAST('0' AS text), CAST('a' AS text), CAST(1 AS integer)), (CAST('1' AS text), CAST('2' AS text), CAST(2 AS integer)), (CAST('2' AS text), CAST(NULL AS text), CAST(0 AS integer)), (CAST('3' AS text), CAST('true' AS text), CAST(3 AS integer))) AS p(key, value, type)"
        );
        // Columns by path, an object as its text, and a path into the document.
        assert_eq!(
            tr(&e, "SELECT o.a, o.t, o.j FROM OPENJSON(N'{\"rows\": [{\"a\": 1, \"b\": {\"t\": \"x\"}, \"j\": [1]}, {\"a\": true}]}', '$.rows') WITH (a tinyint, t nvarchar(10) '$.b.t', j nvarchar(max) AS JSON) o"),
            "SELECT o.a, o.t, o.j FROM (VALUES (CAST(1 AS utinyint), CAST('x' AS varchar(10)), CAST('[1]' AS text)), (CAST(1 AS utinyint), CAST(NULL AS varchar(10)), CAST(NULL AS text))) AS o(a, t, j)"
        );
        // Beside a table: a plain join, since it reads nothing of the row.
        assert_eq!(
            tr(&e, "SELECT t.a, o.value FROM t CROSS APPLY OPENJSON('[1]') WITH (value int '$') AS o"),
            "SELECT t.a, o.value FROM t CROSS JOIN (VALUES (CAST(1 AS integer))) AS o(value)"
        );
        // JSON that is not, and JSON read from a row.
        let fails = |sql: &str| translate(sql, lex(sql).unwrap(), &e).unwrap_err().number;
        assert_eq!(fails("SELECT * FROM OPENJSON('[1,') AS o"), 13609);
        assert_eq!(fails("SELECT t.a FROM t INNER JOIN OPENJSON(t.j) AS o ON 1 = 1"), 40000);
        // An object's members in the order written.
        assert_eq!(
            tr(&e, r#"SELECT [key] FROM OPENJSON(N'{"zeta": 1, "alpha": {"y": 1, "b": 2}}') AS o"#),
            r#"SELECT key FROM (VALUES (CAST('zeta' AS text), CAST('1' AS text), CAST(2 AS integer)), (CAST('alpha' AS text), CAST('{"y":1,"b":2}' AS text), CAST(5 AS integer))) AS o(key, value, type)"#
        );
        // JSON read from a row: a LATERAL join over its elements, a counted
        // subquery under EXISTS and IN.
        for (sql, want) in [
            (
                "SELECT [t].[a], [o].[value] FROM [t] CROSS APPLY OPENJSON([t].[j]) WITH ([value] int '$') AS [o]",
                "SELECT t.a, o.value FROM t CROSS JOIN LATERAL (SELECT CAST(e.value AS integer) AS value FROM jsonb_array_elements_text(CAST( t.j  AS jsonb)) AS e(value)) AS o",
            ),
            (
                "SELECT t.a, o.[key], o.n FROM t OUTER APPLY OPENJSON(t.j, '$.rows') WITH ([key] nvarchar(5) '$.k[0]', n nvarchar(max) '$.\"a b\"' AS JSON, w int '$') o",
                "SELECT t.a, o.key, o.n FROM t LEFT JOIN LATERAL (SELECT CAST(e.value #>> '{k,0}' AS varchar(5)) AS key, CAST(e.value #> '{\"a b\"}' AS text) AS n, CAST(jsonb_build_array(e.value) ->> 0 AS integer) AS w FROM jsonb_array_elements(CAST( t.j  AS jsonb) #> '{rows}') AS e(value)) AS o ON 1 = 1",
            ),
            (
                "SELECT t.a FROM t CROSS APPLY OPENJSON(t.j) AS o",
                "SELECT t.a FROM t CROSS JOIN LATERAL (SELECT CAST(e.n - 1 AS text) AS key, jsonb_build_array(e.value) ->> 0 AS value, CASE jsonb_typeof(e.value) WHEN 'null' THEN 0 WHEN 'string' THEN 1 WHEN 'number' THEN 2 WHEN 'boolean' THEN 3 WHEN 'array' THEN 4 ELSE 5 END AS type FROM jsonb_array_elements(CAST( t.j  AS jsonb)) WITH ORDINALITY AS e(value, n)) AS o",
            ),
            (
                "SELECT [t].[a] FROM [t] WHERE N'x' IN (SELECT [o].[value] FROM OPENJSON([t].[j]) WITH ([value] nvarchar(max) '$') AS [o])",
                "SELECT t.a FROM t WHERE ((SELECT COUNT(*) FROM (SELECT CAST(e.value AS text) AS value FROM jsonb_array_elements_text(CAST( t.j  AS jsonb)) AS e(value)) AS o WHERE o.value = 'x' ) > 0)",
            ),
            (
                "SELECT [t].[a] FROM [t] WHERE NOT EXISTS (SELECT 1 FROM OPENJSON([t].[j]) WITH ([n] int) AS [o] WHERE [o].[n] > 2)",
                "SELECT t.a FROM t WHERE NOT ((SELECT COUNT(*) FROM (SELECT CAST(e.value #>> '{n}' AS integer) AS n FROM jsonb_array_elements(CAST( t.j  AS jsonb)) AS e(value)) AS o WHERE o.n > 2 ) > 0)",
            ),
        ] {
            assert_eq!(tr(&e, sql), want, "{sql}");
        }
        assert_eq!(fails("SELECT t.a FROM t WHERE 'x' NOT IN (SELECT o.value FROM OPENJSON(t.j) WITH (value int '$') AS o)"), 40000);
    }

    /// Without the spaces, in lower case: what a rewrite says, not how it is
    /// spaced.
    fn squashed(sql: &str) -> String {
        sql.split_whitespace().collect::<String>().to_lowercase()
    }

    /// Mutation: dropping the GRANT, `OR ALTER` or `WITH PASSWORD` arms of
    /// `statement_end` cuts these in two, and the second half runs alone.
    #[test]
    fn grants_logins_and_views_are_one_statement() {
        for sql in [
            "CREATE LOGIN x WITH PASSWORD = 'Pw_12345678'",
            "CREATE USER x WITH PASSWORD = 'Pw_12345678'",
            "GRANT SELECT ON dbo.Customers TO public",
            "GRANT SELECT, INSERT, UPDATE, DELETE ON dbo.Customers TO app WITH GRANT OPTION",
            "REVOKE GRANT OPTION FOR UPDATE ON dbo.Customers FROM app CASCADE",
            "CREATE OR ALTER VIEW dbo.v AS SELECT 7 AS a",
            "CREATE VIEW dbo.v WITH SCHEMABINDING AS SELECT a FROM dbo.t",
            "ALTER VIEW dbo.v AS WITH c AS (SELECT 1 AS a) SELECT a FROM c",
            "CREATE OR ALTER VIEW dbo.v AS WITH c AS (SELECT 1 AS a), d AS (SELECT a FROM c) SELECT a FROM d",
        ] {
            assert_eq!(parse_batch(&lex(sql).unwrap()).unwrap().len(), 1, "{sql}");
        }
        for sql in ["GRANT SELECT ON t TO app SELECT 1", "CREATE LOGIN x WITH PASSWORD = 'p' SELECT 1"] {
            assert_eq!(parse_batch(&lex(sql).unwrap()).unwrap().len(), 2, "{sql}");
        }
    }

    /// Mutation: rendering the name as written makes `"CkVw"`, which every
    /// later statement folds to `ckvw` and does not find.
    #[test]
    fn a_views_name_is_folded_and_recorded() {
        let e = env();
        for (sql, start) in [
            ("CREATE VIEW dbo.CkVw AS SELECT Id FROM dbo.Customers", "CREATE VIEW ckvw AS SELECT"),
            ("CREATE OR ALTER VIEW dbo.CkVw AS SELECT Id FROM dbo.Customers", "CREATE OR REPLACE VIEW ckvw AS SELECT"),
        ] {
            let all = tr(&e, sql);
            assert!(all.starts_with(start), "{all}");
            assert!(all.contains("('ckvw', '', 'CkVw')"), "{all}");
            // Its text is kept, always as the CREATE VIEW it is.
            assert!(all.contains("'!definition', 'CREATE VIEW dbo.CkVw AS SELECT Id FROM dbo.Customers'"), "{all}");
        }
        assert_eq!(tr(&e, "DROP VIEW IF EXISTS dbo.CkVw"), "DROP VIEW IF EXISTS ckvw");
        let sql = "ALTER VIEW dbo.NoSuch AS SELECT 1 AS a";
        assert_eq!(translate(sql, lex(sql).unwrap(), &e).unwrap_err().number, 208);
    }

    /// SQL Server: `'ab'`, `(ab)`, NULL. Mutation: ignoring the second
    /// argument answers `[ab]`.
    #[test]
    fn quotename_takes_its_quote() {
        let e = env();
        let sql = squashed(&tr(&e, "SELECT QUOTENAME(a, '''') FROM t"));
        assert!(sql.contains("(''''||replace(a,'''','''''')||'''')"), "{sql}");
        assert!(squashed(&tr(&e, "SELECT QUOTENAME(a, '(') FROM t")).contains("('('||replace(a,')','))')||')')"));
        assert!(squashed(&tr(&e, "SELECT QUOTENAME(a) FROM t")).contains("('['||replace(a,']',']]')||']')"));
        assert!(tr(&e, "SELECT QUOTENAME(a, 'x') FROM t").contains("CAST(NULL AS text)"));
    }

    /// SQL Server: 1990-01-06. Mutation: without the cast the engine is
    /// asked for text + interval.
    #[test]
    fn dateadd_reads_a_string_as_a_time() {
        let e = env();
        let sql = squashed(&tr(&e, "SELECT DATEADD(day, 5, '1990-01-01')"));
        assert!(sql.contains("('1990-01-01')::timestamp+"), "{sql}");
    }

    /// Mutation: no step for a start above the stop answers no rows where
    /// SQL Server counts down.
    #[test]
    fn generate_series_is_a_from_item() {
        let e = env();
        let sql = tr(&e, "SELECT value FROM GENERATE_SERIES(1, 3)");
        assert!(sql.contains("generate_series(1, 3) AS g(n)") && sql.ends_with(r#""generate_series""#), "{sql}");
        assert!(tr(&e, "SELECT s.value FROM GENERATE_SERIES(5, 1) AS s").contains("generate_series(5, 1, -1)"));
        let sql = "SELECT value FROM GENERATE_SERIES(1)";
        assert_eq!(translate(sql, lex(sql).unwrap(), &e).unwrap_err().number, 174);
    }

    /// PostgreSQL's spelling of the function's column beside SQL Server's.
    /// Mutation: without `series_by_alias` the item was "Column 'g' not
    /// found".
    #[test]
    fn a_series_column_is_read_by_the_alias_too() {
        let e = env();
        let from = "from(selectcast(g.nasinteger)as\"value\"fromgenerate_series(1,3)asg(n))";
        for (sql, want) in [
            ("INSERT INTO t SELECT value FROM GENERATE_SERIES(1, 3)", format!("insertintotselectvalue{from}\"generate_series\"")),
            ("INSERT INTO t SELECT g FROM generate_series(1, 3) g", format!("insertintotselectvalueas\"g\"{from}g")),
            ("INSERT INTO t SELECT g AS a, g * 2 FROM generate_series(1, 3) AS g WHERE g > 1", format!("insertintotselectvalueas\"a\",value*2{from}asgwherevalue>1")),
            ("INSERT INTO t SELECT g.value FROM generate_series(1, 3) g", format!("insertintotselectg.value{from}g")),
        ] {
            // (Whichever of the names are quoted.)
            assert_eq!(squashed(&tr(&e, sql)).replace('"', ""), want.replace('"', ""), "{sql}");
        }
        // A sort key alone is the output's name first, within an expression
        // the function's column. Mutation: `ORDER BY value` turns the rows.
        for (sql, order) in [
            ("SELECT 10 - value AS s FROM GENERATE_SERIES(1, 3) AS s ORDER BY s", "s"),
            ("SELECT 10 - value s FROM GENERATE_SERIES(1, 3) s WHERE s > 1 ORDER BY s DESC", "s"),
            ("SELECT s = 10 - value FROM GENERATE_SERIES(1, 3) s ORDER BY s OFFSET 1 ROWS", "s"),
            ("SELECT -g AS g FROM generate_series(1, 3) g ORDER BY g + 1", "value"),
            ("SELECT -g AS n FROM generate_series(1, 3) g ORDER BY g", "value"),
            ("SELECT g FROM generate_series(1, 3) g ORDER BY g", "value"),
        ] {
            let got = series_by_alias(lex(sql).unwrap(), 1);
            let at = find_top(&got, 0, &["ORDER"]).unwrap();
            assert_eq!(got[at + 2].ident(), Some(order), "{sql}");
            assert!(find_top(&got, 0, &["WHERE"]).is_none_or(|w| got[w + 1].is_word("value")), "{sql}");
        }
        // Another relation may have a column of that name.
        let sql = squashed(&tr(&e, "INSERT INTO t SELECT g FROM generate_series(1, 3) g CROSS JOIN u"));
        assert!(sql.starts_with("insertintotselectgfrom"), "{sql}");
    }

    /// Mutation: without `recursive_with` the CTE's own name was looked for
    /// among the tables.
    #[test]
    fn a_cte_that_reads_itself_is_recursive() {
        let e = env();
        let own = "WITH c AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM c WHERE n < 3)";
        for sql in [
            format!("{own} SELECT n FROM c"),
            format!("{own} INSERT INTO t SELECT n FROM c OPTION (MAXRECURSION 1000)"),
            format!("{own} SELECT n FROM c OPTION (MAXDOP 1, MAXRECURSION 0)"),
            format!("WITH a (x) AS (SELECT 1), {} SELECT n FROM c", &own[5..]),
        ] {
            let got = tr(&e, &sql);
            assert!(got.starts_with("WITH RECURSIVE "), "{got}");
        }
        for sql in [
            "WITH c AS (SELECT 1 AS n UNION ALL SELECT n FROM d) SELECT n FROM c",
            "WITH c AS (SELECT a, c FROM d UNION ALL SELECT a, c FROM d) SELECT a FROM c",
        ] {
            assert!(!tr(&e, sql).contains("RECURSIVE"), "{sql}");
        }
        // The option goes with the session (`recursion_levels`), not the text.
        let got = tr(&e, &format!("{own} INSERT INTO t SELECT n FROM c OPTION (MAXDOP 1, MAXRECURSION 10)"));
        assert!(got.starts_with("WITH RECURSIVE ") && !got.contains("OPTION") && !got.contains("MAXRECURSION"), "{got}");
        // A view's own statement has none.
        let sql = format!("CREATE VIEW v AS {own} SELECT n FROM c OPTION (MAXRECURSION 10)");
        assert_eq!(translate(&sql, lex(&sql).unwrap(), &e).unwrap_err().number, 156);
    }

    /// Mutations: the anchor's level left out (n for n + 1), a column of the
    /// name taken for the option, a subquery's text read as the statement's.
    #[test]
    fn a_statement_says_how_deep_it_recurses() {
        let of = |sql: &str| recursion_levels(&lex(sql).unwrap());
        for (sql, levels) in [
            ("SELECT n FROM v", None),
            ("SELECT n FROM v OPTION (MAXDOP 1)", None),
            ("SELECT maxrecursion FROM v OPTION (RECOMPILE)", None),
            ("SELECT n AS maxrecursion FROM v", None),
            ("SELECT n FROM v OPTION (MAXRECURSION 1)", Some(2)),
            ("SELECT n FROM v OPTION (MAXDOP 1, MAXRECURSION 100);", Some(101)),
            ("UPDATE t SET a = 1 FROM v OPTION (maxrecursion 32767)", Some(32768)),
            ("DELETE FROM t WHERE a IN (SELECT n FROM v) OPTION (MAXRECURSION 5, RECOMPILE)", Some(6)),
            ("SELECT n FROM v OPTION (MAXRECURSION 0)", Some(u32::MAX)),
        ] {
            assert_eq!(of(sql).unwrap(), levels, "{sql}");
        }
        for (n, number) in [("32768", 310), ("99999999999999999999", 310), ("-1", 102), ("1.5", 102), ("@n", 102)] {
            let e = of(&format!("SELECT n FROM v OPTION (MAXRECURSION {n})")).unwrap_err();
            assert_eq!(e.number, number, "{n}: {}", e.message);
        }
        assert!(of("SELECT 1 OPTION (MAXRECURSION 40000)").unwrap_err().message.contains("40000"));
    }

    /// Mutation: without `no_deferral` the clause was dropped and the key
    /// checked at once.
    #[test]
    fn a_deferred_key_is_refused() {
        let e = env();
        for sql in [
            "CREATE TABLE k (a int, CONSTRAINT u UNIQUE (a) DEFERRABLE INITIALLY DEFERRED)",
            "CREATE TABLE k (a int, PRIMARY KEY (a) INITIALLY DEFERRED)",
            "CREATE TABLE k (a int UNIQUE DEFERRABLE)",
            "CREATE TABLE k (a int CONSTRAINT u UNIQUE NOT DEFERRABLE)",
            "CREATE TABLE k (a int CHECK (a > 0) CONSTRAINT u UNIQUE DEFERRABLE INITIALLY DEFERRED)",
            "CREATE TABLE k (a int REFERENCES p (id) UNIQUE DEFERRABLE)",
            "CREATE TABLE k (a int REFERENCES p (id) DEFERRABLE CONSTRAINT u UNIQUE INITIALLY DEFERRED)",
            "ALTER TABLE k ADD CONSTRAINT u UNIQUE (a) DEFERRABLE",
            "CREATE UNIQUE INDEX u ON k (a) DEFERRABLE",
        ] {
            assert_eq!(translate(sql, lex(sql).unwrap(), &e).unwrap_err().number, 102, "{sql}");
        }
        let sql = "CREATE TABLE k (a int, CONSTRAINT u UNIQUE CLUSTERED (a) WITH (FILLFACTOR = 90) ON [PRIMARY])";
        assert!(tr(&e, sql).contains("UNIQUE ("), "its storage clauses go");
        // A foreign key's is the engine's to read, and a filter's a column.
        for sql in [
            "CREATE TABLE k (a int REFERENCES p (id) DEFERRABLE INITIALLY DEFERRED)",
            "CREATE TABLE k (a int CHECK (a > 0) UNIQUE REFERENCES p (id) DEFERRABLE)",
        ] {
            assert!(tr(&e, sql).contains("DEFERRABLE"), "{sql}");
        }
        assert!(tr(&e, "CREATE INDEX ix ON k (a) WHERE deferrable = 1").starts_with("CREATE INDEX"));
    }

    /// Flags in arithmetic, negated, compared from the right and as a CASE's
    /// number, as SMO and Azure Data Studio write them. Mutation: leaving any
    /// of them a boolean is "operator does not exist: integer + boolean".
    #[test]
    fn the_catalogues_bits_are_numbers_where_one_is_asked() {
        let bits = |sql: &str| squashed(&render_text(&catalog_bits(lex(sql).unwrap())));
        for (sql, want) in [
            ("a + i.is_unique", "a+cast(i.is_uniqueasinteger)"),
            ("i.is_primary_key + 2*i.is_unique_constraint", "cast(i.is_primary_keyasinteger)+2*cast(i.is_unique_constraintasinteger)"),
            ("~t.is_disabled", "(nott.is_disabled)"),
            ("1 = d.is_in_standby", "1=cast(d.is_in_standbyasinteger)"),
            ("CASE WHEN x = 1 THEN 1 ELSE d.is_distributor END", "casewhenx=1then1elsecast(d.is_distributorasinteger)end"),
            ("CASE d.state WHEN 1 THEN 0x2 ELSE 1 END", "cased.statewhen1then2else1end"),
            ("CASE WHEN n IS NULL THEN 0x200 ELSE 0 END | 1", "casewhennisnullthen512else0end|1"),
            // Bits alone stay bits.
            ("CASE WHEN x = 1 THEN i.is_unique ELSE i.is_primary_key END", "casewhenx=1theni.is_uniqueelsei.is_primary_keyend"),
            ("i.is_unique = 1 AND i.name = 'a'", "i.is_unique=1andi.name='a'"),
        ] {
            assert_eq!(bits(sql), want, "{sql}");
        }
    }

    /// `@@MICROSOFTVERSION / 0x10000 & 0xff`. Mutation: a bytea operand.
    #[test]
    fn a_binary_beside_an_operator_is_a_number() {
        let e = env();
        let sql = squashed(&tr(&e, "SELECT a / 0x10000 & 0xff FROM t"));
        assert!(sql.contains("65536") && sql.contains("255") && !sql.contains("bytea"), "{sql}");
        // Alone it is a binary.
        assert!(tr(&e, "SELECT 0x0aff").contains("bytea"));
    }

    /// Small integers are sent for a SELECT over `sys` views alone. Mutation:
    /// answering true with a user's table in the join narrows its columns.
    #[test]
    fn only_the_catalogues_own_selects_are_narrowed() {
        let only = |sql: &str| only_catalog(&lex(sql).unwrap());
        assert!(only("FROM sys.columns c JOIN sys.types AS t ON t.user_type_id = c.user_type_id WHERE c.name = 'a'"));
        assert!(only("FROM master.sys.databases"));
        assert!(!only("FROM sys.columns c JOIN mine m ON m.id = c.column_id"));
        assert!(!only("FROM mine, sys.columns"));
        assert!(!only("FROM sys.columns UNION SELECT scale FROM mine"));
        assert!(!only("FROM sys.rdb_columns"));
        assert!(!only("WHERE 1 = 1"));
        let e = env();
        let ticks = |sql: &str| translate(sql, lex(sql).unwrap(), &e).unwrap().ticks;
        assert!(ticks("SELECT c.precision, c.max_length FROM sys.columns c").contains(&("max_length".to_string(), "smallint")));
        assert!(ticks("SELECT precision FROM mine").is_empty());
    }

    /// [`TestEnv`] with what a login sees of the catalogue.
    struct Seen(TestEnv, Extras);

    impl Env for Seen {
        fn database(&self) -> &Arc<Database> {
            self.0.database()
        }
        fn database_name(&self) -> &str {
            self.0.database_name()
        }
        fn user(&self) -> &str {
            self.0.user()
        }
        fn variable(&self, name: &str) -> Option<Value> {
            self.0.variable(name)
        }
        fn param(&self, name: &str) -> Option<ParamSlot> {
            self.0.param(name)
        }
        fn system(&self, name: &str) -> Option<Value> {
            self.0.system(name)
        }
        fn function(&self, name: &str) -> Option<Value> {
            self.0.function(name)
        }
        fn extras(&self) -> std::borrow::Cow<'_, Extras> {
            std::borrow::Cow::Borrowed(&self.1)
        }
    }

    /// Mutation: showing a view's text without asking whether the login may
    /// read it (`ViewInfo::definition` is `None`).
    #[test]
    fn views_are_listed_as_the_login_sees_them() {
        let view = |definition: Option<&str>| catalog::ViewInfo {
            name: "v".into(),
            columns: vec![("a".into(), 23, -1)],
            definition: definition.map(str::to_string),
        };
        let texts = |e: &Seen| -> Vec<String> {
            ["SELECT name, type_desc FROM sys.views", "SELECT definition FROM sys.sql_modules"]
                .iter()
                .map(|q| translate(q, lex(q).unwrap(), e).unwrap().statements.join("; "))
                .collect()
        };
        let owner = Seen(env(), Extras { views: vec![view(Some("CREATE VIEW v AS SELECT 1 AS a"))], ..Extras::default() });
        let t = texts(&owner);
        assert!(t[0].contains("'VIEW'") && t[1].contains("CREATE VIEW v AS SELECT 1 AS a"), "{t:?}");
        let reader = Seen(env(), Extras { views: vec![view(None)], ..Extras::default() });
        let t = texts(&reader);
        assert!(t[0].contains("'VIEW'") && !t[1].contains("CREATE VIEW") && !t[1].contains("WHERE 1 = 0"), "{t:?}");
        // None to see: the views are empty, with their columns.
        let t = texts(&Seen(env(), Extras::default()));
        assert!(t.iter().all(|q| q.contains("WHERE 1 = 0")), "{t:?}");
    }
}

//! `CREATE FUNCTION`, `CREATE PROCEDURE`, `CALL`, and how a call is run.
//!
//! # Storage
//!
//! A routine is a row of the system table [`FUNCTION_TABLE`], written in the
//! statement's transaction as a view's is (`rql::views`). Routines are told
//! apart by name and argument count; `CREATE OR REPLACE` replaces the one
//! with the same count.
//!
//! # Running
//!
//! A `LANGUAGE sql` function is inlined where it is called, before anything
//! plans the statement ([`inline_calls`]): its arguments are put in for its
//! parameters (`$1`, or the parameter's name), each cast to the parameter's
//! type, and the call becomes
//!
//! - `CAST((<expression>) AS <type>)` for a body that is one `SELECT
//!   <expression>` with no clause after it,
//! - `CAST((<query>) AS <type>)`, a scalar subquery, for any other body, and
//! - `(<query>) AS <alias>`, a derived table, for a set-returning function
//!   called in a `FROM` list.
//!
//! A `LANGUAGE plpgsql` function whose body is `BEGIN RETURN <expression>;
//! END` is inlined the same way; any other plpgsql body is kept (a trigger's
//! function is run by `rql::triggers`) and refused if called as a value.
//!
//! A body put in is beside the statement's own relations, and has nothing to
//! do with them: a name in it is of what the body reads itself. In a body that
//! is held to other rights than the text around it, one that is not is refused
//! ([`read_apart`]).
//!
//! A procedure's body is its statements, run in order by `CALL` in the
//! caller's transaction.
//!
//! # A name the engine answers
//!
//! `lower(x)` is the engine's `lower` ([`is_engines`]), as PostgreSQL finds
//! `pg_catalog` before any other schema. A routine of such a name is called
//! where a superuser owns it, and by what its own owner wrote or runs. Text
//! is told by who wrote it: before a call is looked for, those a text's
//! writer means by a routine of its own are marked in it ([`marked_for`]),
//! and so are those of each body and each view's query put in it. A call of
//! such a name with no mark is the engine's, whoever runs the statement. A
//! word of the grammar's (`in`, `coalesce`) is held as such a name, where it
//! can be a call at all (`call_sites`); in quotes it is the routine's.

use std::sync::atomic::{AtomicU64, Ordering};

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::rql::call_scope::{self, Bound, Put, Scope, Taken};
use crate::core::rql::views::{ViewDef, ViewKind};

/// The system table routines are kept in.
pub const FUNCTION_TABLE: &str = "__rdb_functions";

const FUNCTION_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_functions (id TEXT PRIMARY KEY, name TEXT NOT NULL, \
     kind TEXT NOT NULL, arg_names TEXT NOT NULL, arg_types TEXT NOT NULL, return_type TEXT NOT NULL, \
     returns_set BOOLEAN NOT NULL, language TEXT NOT NULL, body TEXT NOT NULL)";

/// How deep calls may nest before inlining stops (a function calling
/// itself is refused here, as an infinite expansion).
const MAX_DEPTH: usize = 32;

/// A refusal: its SQLSTATE and message.
pub type Refusal = (&'static str, String);

/// A function or a procedure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoutineKind {
    Function,
    Procedure,
}

impl RoutineKind {
    fn code(self) -> &'static str {
        match self {
            RoutineKind::Function => "f",
            RoutineKind::Procedure => "p",
        }
    }
    pub fn noun(self) -> &'static str {
        match self {
            RoutineKind::Function => "function",
            RoutineKind::Procedure => "procedure",
        }
    }
}

/// A stored routine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Routine {
    pub name: String,
    pub kind: RoutineKind,
    /// Each parameter's name, "" when it has none (`$n` only).
    pub arg_names: Vec<String>,
    pub arg_types: Vec<String>,
    pub return_type: String,
    pub returns_set: bool,
    pub language: String,
    pub body: String,
    /// `STRICT` / `RETURNS NULL ON NULL INPUT`. Acted on by a JavaScript
    /// function (`core::js`); an inlined SQL body is not held to it yet.
    pub strict: bool,
    /// `i` immutable, `s` stable, `v` volatile (the default).
    pub volatility: char,
}

impl Routine {
    /// The kind and the attributes as the `kind` column keeps them: `f` or
    /// `p`, then `s` for strict and the volatility when it is not the
    /// default. A row written before the attributes were kept reads as a
    /// plain `f` or `p`, and a release from before them reads these as it
    /// read those: by the first letter.
    fn kind_code(&self) -> String {
        let mut code = self.kind.code().to_string();
        if self.strict {
            code.push('s');
        }
        match self.volatility {
            'i' => code.push('i'),
            's' => code.push('t'),
            _ => {}
        }
        code
    }

    /// The key a routine is stored under: its name and argument count.
    fn id(&self) -> String {
        format!("{}/{}", self.name, self.arg_types.len())
    }
}

/// A routine statement, parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutineStatement {
    /// `security_definer`: `SECURITY DEFINER`, kept as an ACL marker
    /// (`privileges::DEFINER`) rather than in the routine's row.
    Create { routine: Routine, or_replace: bool, security_definer: bool },
    Drop { kind: RoutineKind, targets: Vec<(String, Option<usize>)>, if_exists: bool },
    Call { name: String, args: Vec<String> },
}

/// The names of the routines a database may hold, a superset, as
/// `views::ViewRegistry` keeps view names.
#[derive(Default)]
pub struct FunctionRegistry {
    names: dashmap::DashMap<String, ()>,
    loaded_at: AtomicU64,
}

impl FunctionRegistry {
    /// Whether a routine may be named `name` (lowercased as [`ident`]
    /// reads an unquoted name): a superset, as the registry is.
    pub(crate) fn may_hold(&self, name: &str) -> bool {
        self.names.contains_key(name)
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

const RELOAD_AFTER_MS: u64 = 2_000;

// ---------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------

/// A quoted name as written, an unquoted one lowercased.
fn ident(word: &str) -> String {
    let w = word.trim();
    if w.starts_with('"') && w.ends_with('"') && w.len() >= 2 {
        w[1..w.len() - 1].replace("\"\"", "\"")
    } else {
        w.to_ascii_lowercase()
    }
}

/// The last segment of a possibly qualified name, as [`ident`] reads it.
fn routine_name(word: &str) -> String {
    ident(crate::core::sql_scan::last_name_segment(word.trim()))
}

/// A routine as `GRANT`, `REVOKE` and the privilege functions name it, with
/// its argument types or without: its name, and how many of them there are.
pub(crate) fn named_with_arguments(text: &str) -> (String, Option<usize>) {
    let text = text.trim();
    // (A quoted name may have a `(` in it.)
    let from = if text.starts_with('"') { crate::core::sql_scan::quoted_end(text.as_bytes(), 0, b'"') } else { 0 };
    match text.get(from..).and_then(|rest| rest.find('(')).map(|at| from + at) {
        Some(open) => {
            let end = crate::core::sql_scan::matching_close(text, open).unwrap_or(text.len());
            let args = crate::core::sql_scan::split_top_level(&text[open + 1..end], b',');
            (routine_name(&text[..open]), Some(args.into_iter().filter(|a| !a.trim().is_empty()).count()))
        }
        None => (routine_name(text), None),
    }
}

/// A type as written, normalised for comparison: lowercase, single spaces.
fn type_text(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_lowercase()
}

/// The words a parameter may open with that are not its name.
const ARG_MODES: &[&str] = &["in", "out", "inout", "variadic"];

/// `(a int, b text DEFAULT 'x')` read as names and types. A parameter with
/// one word is a type with no name.
fn parameters(list: &str) -> Result<(Vec<String>, Vec<String>), Refusal> {
    let mut names = Vec::new();
    let mut types = Vec::new();
    for piece in crate::core::sql_scan::split_top_level(list, b',') {
        let piece = piece.trim();
        if piece.is_empty() {
            continue;
        }
        let upper = piece.to_ascii_uppercase();
        if upper.contains(" DEFAULT ") || upper.contains('=') {
            return Err(("0A000", "parameter defaults are not supported yet".to_string()));
        }
        let mut words: Vec<&str> = piece.split_whitespace().collect();
        if words.first().is_some_and(|w| ARG_MODES.iter().any(|m| w.eq_ignore_ascii_case(m))) {
            let mode = words.remove(0).to_ascii_lowercase();
            if mode != "in" {
                return Err(("0A000", format!("{} parameters are not supported yet", mode.to_uppercase())));
            }
        }
        // `name type …` unless the first word is itself a type (`int`, or a
        // multi-word one such as `double precision`).
        let first_is_type = words.len() == 1
            || crate::core::rql::lexer_ct::column_type_span(&words).ok().flatten().is_some_and(|(_, _, used)| used == words.len());
        if first_is_type {
            names.push(String::new());
            types.push(type_text(&words.join(" ")));
        } else {
            names.push(ident(words[0]));
            types.push(type_text(&words[1..].join(" ")));
        }
    }
    Ok((names, types))
}

/// The body after `AS`: a dollar-quoted or single-quoted string's contents.
fn quoted_body(text: &str) -> Option<(String, usize)> {
    let bytes = text.as_bytes();
    if bytes.first() == Some(&b'$') {
        let tag = crate::core::sql_scan::dollar_tag_len(bytes, 0)?;
        let end = crate::core::sql_scan::dollar_quote_end(bytes, 0)?;
        if end < 2 * tag {
            return None;
        }
        return Some((text[tag..end - tag].to_string(), end));
    }
    if bytes.first() == Some(&b'\'') {
        let end = crate::core::sql_scan::string_literal_end(bytes, 0, false);
        if end < 2 {
            return None;
        }
        return Some((text[1..end - 1].replace("''", "'"), end));
    }
    None
}

/// Parses `CREATE [OR REPLACE] FUNCTION|PROCEDURE`, `DROP FUNCTION|PROCEDURE`
/// and `CALL`; `None` for any other statement.
pub fn parse_routine_statement(sql: &str) -> Option<Result<RoutineStatement, Refusal>> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    let upper = text.to_ascii_uppercase();
    // As `lock_set::tokens_spanned` cuts them: a space that is not ASCII is a
    // part of a word.
    let mut words = upper.split(|c: char| c.is_ascii_whitespace() || c == '\x0b').filter(|w| !w.is_empty());
    match words.next()? {
        "CREATE" => {
            let mut second = words.next()?;
            let mut or_replace = false;
            if second == "OR" {
                if words.next()? != "REPLACE" {
                    return None;
                }
                or_replace = true;
                second = words.next()?;
            }
            let kind = match second {
                "FUNCTION" => RoutineKind::Function,
                "PROCEDURE" => RoutineKind::Procedure,
                _ => return None,
            };
            Some(parse_create(text, kind, or_replace))
        }
        "DROP" => {
            let kind = match words.next()? {
                "FUNCTION" => RoutineKind::Function,
                "PROCEDURE" => RoutineKind::Procedure,
                _ => return None,
            };
            Some(parse_drop(text, kind))
        }
        "CALL" => {
            let rest = text[4..].trim();
            let open = rest.find('(')?;
            let name = routine_name(&rest[..open]);
            let close = crate::core::sql_scan::matching_close(rest, open)?;
            let args = crate::core::sql_scan::split_top_level(&rest[open + 1..close], b',')
                .into_iter()
                .map(|a| a.trim().to_string())
                .filter(|a| !a.is_empty())
                .collect();
            Some(Ok(RoutineStatement::Call { name, args }))
        }
        _ => None,
    }
}

fn parse_create(text: &str, kind: RoutineKind, or_replace: bool) -> Result<RoutineStatement, Refusal> {
    let syntax = |what: &str| ("42601", format!("syntax error in CREATE {}: {what}", kind.noun().to_uppercase()));
    let keyword = kind.noun().to_ascii_uppercase();
    let at = text.to_ascii_uppercase().find(&keyword).ok_or_else(|| syntax("expected a name"))? + keyword.len();
    let rest = &text[at..];
    let open = rest.find('(').ok_or_else(|| syntax("expected a parameter list"))?;
    let name = routine_name(&rest[..open]);
    if name.is_empty() {
        return Err(syntax("expected a name"));
    }
    let close = crate::core::sql_scan::matching_close(rest, open).ok_or_else(|| syntax("unbalanced parameter list"))?;
    let (arg_names, arg_types) = parameters(&rest[open + 1..close])?;
    let mut tail = rest[close + 1..].trim();

    let mut return_type = String::new();
    let mut returns_set = false;
    let mut security_definer = false;
    let mut strict = false;
    let mut volatility = 'v';
    let mut language: Option<String> = None;
    let mut body: Option<String> = None;
    while !tail.is_empty() {
        let upper = tail.to_ascii_uppercase();
        let word_end = upper.find(char::is_whitespace).unwrap_or(upper.len());
        let word = &upper[..word_end];
        match word {
            "RETURNS" if upper.starts_with("RETURNS NULL ON NULL INPUT") => {
                strict = true;
                tail = tail["RETURNS NULL ON NULL INPUT".len()..].trim_start();
            }
            "RETURNS" => {
                tail = tail[word_end..].trim_start();
                let upper = tail.to_ascii_uppercase();
                if upper.starts_with("TABLE") {
                    let open = tail.find('(').ok_or_else(|| syntax("RETURNS TABLE needs its columns"))?;
                    let close = crate::core::sql_scan::matching_close(tail, open).ok_or_else(|| syntax("unbalanced RETURNS TABLE"))?;
                    return_type = format!("table({})", type_text(&tail[open + 1..close]));
                    returns_set = true;
                    tail = tail[close + 1..].trim_start();
                } else {
                    if upper.starts_with("SETOF ") {
                        returns_set = true;
                        tail = tail[6..].trim_start();
                    }
                    // The type runs to the next clause keyword.
                    let upper = tail.to_ascii_uppercase();
                    let end = [" LANGUAGE ", " AS ", " IMMUTABLE", " STABLE", " VOLATILE", " STRICT", " RETURN ", " BEGIN ", " SECURITY ", " COST ", " PARALLEL ", " CALLED ", " LEAKPROOF", " SET ", " RETURNS NULL"]
                        .iter()
                        .filter_map(|k| upper.find(k))
                        .min()
                        .unwrap_or(tail.len());
                    return_type = type_text(&tail[..end]);
                    tail = tail[end..].trim_start();
                }
            }
            "LANGUAGE" => {
                tail = tail[word_end..].trim_start();
                let end = tail.find(char::is_whitespace).unwrap_or(tail.len());
                language = Some(tail[..end].trim_matches(['\'', '"']).to_ascii_lowercase());
                tail = tail[end..].trim_start();
            }
            "AS" => {
                tail = tail[word_end..].trim_start();
                let (text, used) = quoted_body(tail).ok_or_else(|| syntax("expected the body as a quoted string"))?;
                body = Some(text);
                tail = tail[used..].trim_start();
                // `AS 'obj_file', 'link_symbol'`: a C function.
                if tail.starts_with(',') {
                    return Err(("0A000", "functions in C are not supported".to_string()));
                }
            }
            // The SQL-standard body: `RETURN <expression>` or `BEGIN ATOMIC
            // … END`, to the end of the statement.
            "RETURN" => {
                body = Some(format!("SELECT {}", tail[word_end..].trim()));
                language.get_or_insert_with(|| "sql".to_string());
                tail = "";
            }
            "BEGIN" if upper.starts_with("BEGIN ATOMIC") => {
                let inner = tail["BEGIN ATOMIC".len()..].trim();
                let inner = inner.strip_suffix("END").or_else(|| inner.strip_suffix("end")).unwrap_or(inner);
                body = Some(inner.trim().to_string());
                language.get_or_insert_with(|| "sql".to_string());
                tail = "";
            }
            "IMMUTABLE" | "STABLE" | "VOLATILE" => {
                volatility = match word {
                    "IMMUTABLE" => 'i',
                    "STABLE" => 's',
                    _ => 'v',
                };
                tail = tail[word_end..].trim_start();
            }
            "STRICT" => {
                strict = true;
                tail = tail[word_end..].trim_start();
            }
            "LEAKPROOF" => tail = tail[word_end..].trim_start(),
            "NOT" if upper.starts_with("NOT LEAKPROOF") => tail = tail["NOT LEAKPROOF".len()..].trim_start(),
            "CALLED" if upper.starts_with("CALLED ON NULL INPUT") => {
                strict = false;
                tail = tail["CALLED ON NULL INPUT".len()..].trim_start();
            }
            "SECURITY" => {
                security_definer = upper.starts_with("SECURITY DEFINER");
                let skip = if security_definer { "SECURITY DEFINER" } else { "SECURITY INVOKER" };
                tail = tail[skip.len().min(tail.len())..].trim_start();
            }
            "PARALLEL" | "COST" | "ROWS" => {
                let after = tail[word_end..].trim_start();
                let end = after.find(char::is_whitespace).unwrap_or(after.len());
                tail = after[end..].trim_start();
            }
            "WINDOW" => return Err(("0A000", "window functions defined by CREATE FUNCTION are not supported".to_string())),
            "SET" => return Err(("0A000", "a function's SET clause is not supported yet".to_string())),
            _ => return Err(syntax(&format!("unexpected \"{}\"", &tail[..word_end]))),
        }
    }
    let language = language.ok_or_else(|| ("42P13", "no language specified".to_string()))?;
    // PREVIEW: `javascript` (or `js`), a scalar function run by `core::js`.
    let language = if crate::core::js::is_language(&language) { crate::core::js::LANGUAGE.to_string() } else { language };
    if !matches!(language.as_str(), "sql" | "plpgsql" | crate::core::js::LANGUAGE) {
        return Err(("42704", format!("language \"{language}\" does not exist")));
    }
    let body = body.ok_or_else(|| ("42P13", format!("no function body specified")))?;
    if kind == RoutineKind::Function && return_type.is_empty() {
        return Err(("42P13", "function result type must be specified".to_string()));
    }
    let routine = Routine {
        name,
        kind,
        arg_names,
        arg_types,
        return_type,
        returns_set,
        language,
        body: body.trim().to_string(),
        strict,
        volatility,
    };
    types_are_whole(&routine)?;
    Ok(RoutineStatement::Create { routine, or_replace, security_definer })
}

fn parse_drop(text: &str, kind: RoutineKind) -> Result<RoutineStatement, Refusal> {
    let keyword = kind.noun().to_ascii_uppercase();
    let at = text.to_ascii_uppercase().find(&keyword).map(|a| a + keyword.len()).unwrap_or(text.len());
    let mut rest = text[at..].trim();
    let mut if_exists = false;
    if rest.len() >= 9 && rest[..9].eq_ignore_ascii_case("IF EXISTS") {
        if_exists = true;
        rest = rest[9..].trim();
    }
    for suffix in ["CASCADE", "RESTRICT"] {
        if rest.len() >= suffix.len() && rest.as_bytes()[rest.len() - suffix.len()..].eq_ignore_ascii_case(suffix.as_bytes()) {
            rest = rest[..rest.len() - suffix.len()].trim();
        }
    }
    let mut targets = Vec::new();
    for piece in crate::core::sql_scan::split_top_level(rest, b',') {
        let piece = piece.trim();
        match piece.find('(') {
            Some(open) => {
                let close = crate::core::sql_scan::matching_close(piece, open)
                    .ok_or_else(|| ("42601", "unbalanced argument list in DROP".to_string()))?;
                let (_, types) = parameters(&piece[open + 1..close])?;
                targets.push((routine_name(&piece[..open]), Some(types.len())));
            }
            None => targets.push((routine_name(piece), None)),
        }
    }
    if targets.is_empty() {
        return Err(("42601", format!("DROP {keyword} names nothing")));
    }
    Ok(RoutineStatement::Drop { kind, targets, if_exists })
}

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------

fn run(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, String>> + Send>> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let database = database.clone();
    let sql = sql.to_string();
    Box::pin(async move {
        let purpose = recognize_query_purpose(&sql).ok_or_else(|| format!("could not parse: {sql}"))?;
        let response = match tx {
            Some(tx) => crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, executor::execute_in_txn(purpose, database, tx)).await,
            None => tokio::spawn(executor::execute_as(crate::core::mvcc::owner::OwnerKind::Statement, purpose, database))
                .await
                .map_err(|e| format!("the routine catalogue statement did not finish: {e}"))?,
        };
        if response.first() == Some(&3) {
            return Err(String::from_utf8_lossy(&response[1..]).to_string());
        }
        Ok(response)
    })
}

fn joined(items: &[String]) -> String {
    items.join("\u{1}")
}

fn split_joined(text: &str) -> Vec<String> {
    if text.is_empty() { Vec::new() } else { text.split('\u{1}').map(str::to_string).collect() }
}

/// The routines `tx` sees named `name` (every one for `None`).
pub async fn load(database: &Arc<Database>, name: Option<&str>, tx: Option<TxId>) -> Result<Vec<Routine>, String> {
    if !database.has_table(FUNCTION_TABLE) {
        return Ok(Vec::new());
    }
    let filter = name.map(|n| format!(" WHERE name = {}", crate::auth::quote(n))).unwrap_or_default();
    let sql = format!(
        "SELECT name, kind, arg_names, arg_types, return_type, returns_set, language, body FROM {FUNCTION_TABLE}{filter}"
    );
    let response = run(database, &sql, tx).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let text = |i: usize| {
                row.columns.get(i).map(|c| String::from_utf8_lossy(c.data.into_slice()).into_owned()).unwrap_or_default()
            };
            let flag = |i: usize| row.columns.get(i).is_some_and(|c| c.data.into_slice().first().copied().unwrap_or(0) != 0);
            // `Routine::kind_code`.
            let code = text(1);
            let attributes = code.get(1..).unwrap_or_default();
            Routine {
                strict: attributes.contains('s'),
                volatility: if attributes.contains('i') {
                    'i'
                } else if attributes.contains('t') {
                    's'
                } else {
                    'v'
                },
                name: text(0),
                kind: if code.starts_with('p') { RoutineKind::Procedure } else { RoutineKind::Function },
                arg_names: split_joined(&text(2)),
                arg_types: split_joined(&text(3)),
                return_type: text(4),
                returns_set: flag(5),
                language: text(6),
                body: text(7),
            }
        })
        .collect())
}

/// Writes `routine`, replacing one of its name and argument count.
pub async fn store(database: &Arc<Database>, routine: &Routine, replace: bool, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    if !database.has_table(FUNCTION_TABLE) {
        run(database, FUNCTION_TABLE_DDL, None).await?;
    }
    if replace {
        run(database, &format!("DELETE FROM {FUNCTION_TABLE} WHERE id = {}", quote(&routine.id())), tx).await?;
    }
    let sql = format!(
        "INSERT INTO {FUNCTION_TABLE} (id, name, kind, arg_names, arg_types, return_type, returns_set, language, body) \
         VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {})",
        quote(&routine.id()),
        quote(&routine.name),
        quote(&routine.kind_code()),
        quote(&joined(&routine.arg_names)),
        quote(&joined(&routine.arg_types)),
        quote(&routine.return_type),
        routine.returns_set,
        quote(&routine.language),
        quote(&routine.body)
    );
    run(database, &sql, tx).await?;
    database.functions.names.insert(routine.name.clone(), ());
    Ok(())
}

/// Deletes `routine`'s row.
pub async fn remove(database: &Arc<Database>, routine: &Routine, tx: Option<TxId>) -> Result<(), String> {
    let sql = format!("DELETE FROM {FUNCTION_TABLE} WHERE id = {}", crate::auth::quote(&routine.id()));
    run(database, &sql, tx).await.map(|_| ())
}

/// [`may_call_a_routine`] for a caller that cannot read the catalogue or
/// wait (`core::rql::express`): `true` only when `sql` certainly calls no
/// routine, by names read within the reload interval. When the names are
/// due to be read again it is `false`, and the statement that then runs in
/// its place reads them.
pub fn calls_no_routine(database: &Database, sql: &str) -> bool {
    if !database.has_table(FUNCTION_TABLE) {
        return true;
    }
    let registry = &database.functions;
    let loaded_at = registry.loaded_at.load(Ordering::Acquire);
    loaded_at != 0
        && now_ms().saturating_sub(loaded_at) < RELOAD_AFTER_MS
        && !registry.names.iter().any(|e| crate::core::sql_scan::contains_ignore_ascii_case(sql, e.key().as_bytes()))
}

/// Whether no routine is kept by `name`, by names read within the reload
/// interval ([`read_names`]); `false` when they are due to be read again.
pub(crate) fn is_no_routine(database: &Database, name: &str) -> bool {
    if !database.has_table(FUNCTION_TABLE) {
        return true;
    }
    let registry = &database.functions;
    let loaded_at = registry.loaded_at.load(Ordering::Acquire);
    loaded_at != 0 && now_ms().saturating_sub(loaded_at) < RELOAD_AFTER_MS && !registry.names.contains_key(name)
}

/// Reads the names of `database`'s routines when they are due, for what
/// cannot wait for them ([`is_no_routine`]).
pub(crate) async fn read_names(database: &Arc<Database>) {
    let due = database.has_table(FUNCTION_TABLE) && {
        let loaded_at = database.functions.loaded_at.load(Ordering::Acquire);
        loaded_at == 0 || now_ms().saturating_sub(loaded_at) >= RELOAD_AFTER_MS
    };
    if due {
        Box::pin(may_call_a_routine(database, "")).await;
    }
}

/// Adds the routines `tx` sees to the names statements are checked for
/// (`rql::applied_names`).
pub(crate) async fn add_names(database: &Arc<Database>, tx: Option<TxId>) -> Result<(), String> {
    for routine in load(database, None, tx).await? {
        // A call stored as it was rewritten (a view's text) runs
        // after a restart while its function is still this one.
        if routine.language == crate::core::js::LANGUAGE {
            crate::core::js::register(&crate::core::js::encode_source(&routine.name, &routine.arg_names, &routine.body));
        }
        database.functions.names.insert(routine.name, ());
    }
    Ok(())
}

/// Whether `sql` may call a routine of `database`, by name: the check that
/// keeps [`inline_calls`] off every statement that calls none.
pub async fn may_call_a_routine(database: &Arc<Database>, sql: &str) -> bool {
    if !database.has_table(FUNCTION_TABLE) {
        return false;
    }
    let registry = &database.functions;
    let loaded_at = registry.loaded_at.load(Ordering::Acquire);
    let now = now_ms();
    let first = loaded_at == 0;
    if first
        || now.saturating_sub(loaded_at) >= RELOAD_AFTER_MS
            && registry.loaded_at.compare_exchange(loaded_at, now, Ordering::AcqRel, Ordering::Acquire).is_ok()
    {
        if add_names(database, None).await.is_ok() && first {
            registry.loaded_at.store(now, Ordering::Release);
        }
    }
    registry
        .names
        .iter()
        .any(|e| crate::core::sql_scan::contains_ignore_ascii_case(sql, e.key().as_bytes()))
}

// ---------------------------------------------------------------------------
// Calls
// ---------------------------------------------------------------------------

/// A call of a known name in `sql`: where it is written (name to `)`), its
/// name, its argument texts and where each begins.
struct Call {
    span: std::ops::Range<usize>,
    name: String,
    args: Vec<String>,
    at: Vec<usize>,
    /// Written `public.f(…)`, or `"in"(…)` for a word of the grammar's:
    /// never the engine's own function.
    of_a_routine: bool,
}

/// After the name of a call: it is of the routine, not of the engine's own
/// function of that name ([`marked_for`]). One that a client writes calls
/// what its text may call by any other name.
const OF_ITS_WRITER: &str = "_of_its_writer";

/// A call's name without [`OF_ITS_WRITER`], and whether it had it.
pub(crate) fn unmarked(name: &str) -> (&str, bool) {
    match name.strip_suffix(OF_ITS_WRITER) {
        Some(plain) if !plain.is_empty() => (plain, true),
        _ => (name, false),
    }
}

/// Whether a routine may be kept by `name`, as a call has it.
fn is_known(database: &Database, name: &str) -> bool {
    database.functions.names.contains_key(unmarked(name).0)
}

/// Whether the engine answers calls of `name` (as [`ident`] reads it) itself,
/// or reads the word before a parenthesis as syntax (`IN (…)`, `numeric(…)`).
/// `engine_function_names.txt` has those the expression evaluator's own lists
/// do not: aggregates, the session's functions and types. So is each word that
/// PostgreSQL keeps from being a function's name, where it may be a call here
/// (`call_sites`: `both(1)`). One that is grammar in some places alone
/// (`filter`) is not: a function of the name is every role's.
pub(crate) fn is_engines(name: &str) -> bool {
    static NAMES: std::sync::OnceLock<std::collections::HashSet<&'static str>> = std::sync::OnceLock::new();
    NAMES.get_or_init(|| include_str!("engine_function_names.txt").lines().map(str::trim).collect()).contains(name)
        || super::call_sites::is_the_grammars(name)
        || name.starts_with("__rdb_")
        || !name.bytes().any(|b| b.is_ascii_uppercase())
            && (crate::core::rql::expr::is_function(name) || crate::core::rql::table_functions::is_row_function(name))
}

/// Whether `routine`, whose name is the engine's, is every role's to call by
/// it: a superuser owns it, or it was made before owners were kept.
async fn is_everyones(database: &Arc<Database>, rows: &[crate::core::rql::privileges::AclRow], routine: &Routine, tx: Option<TxId>) -> bool {
    let key = crate::core::rql::routine_rights::key_for(rows, routine);
    match crate::core::rql::privileges::owner_of(rows, &key) {
        Some(owner) => crate::auth::lookup_role_in(database, owner, tx).await.is_some_and(|r| r.is_superuser),
        None => !rows.iter().any(|r| r.privilege == "OWNER" && r.relation == key),
    }
}

/// Whether `sql` calls a function that the engine answers and a routine is
/// kept by the name of.
async fn may_be_either(database: &Arc<Database>, sql: &str) -> bool {
    may_call_a_routine(database, sql).await
        && !calls_in(sql, &|n: &str| database.functions.names.contains_key(n) && is_engines(n)).is_empty()
}

/// `sql` with a mark on each call of a routine that has a name of the
/// engine's and that one of `writers`, the roles whose text it is, owns, or
/// a superuser (module comment), or that is written `public.f(…)`; `None`
/// when there is none.
pub(crate) async fn marked_for(database: &Arc<Database>, sql: &str, writers: &[String], tx: Option<TxId>) -> Result<Option<String>, String> {
    match writers.is_empty() {
        true => Ok(None),
        false => marked_of(database, sql, writers, tx).await,
    }
}

/// [`marked_for`] of a text without its marks, which may have no writer that
/// is known: the calls of what every role calls by such a name, and of
/// `public.f(…)`, are marked all the same.
async fn marked_of(database: &Arc<Database>, sql: &str, writers: &[String], tx: Option<TxId>) -> Result<Option<String>, String> {
    if !may_call_a_routine(database, sql).await {
        return Ok(None);
    }
    let calls = calls_in(sql, &|n: &str| database.functions.names.contains_key(n) && is_engines(n));
    if calls.is_empty() {
        return Ok(None);
    }
    let rows = crate::core::rql::privileges::load_shared(database, tx).await?;
    let mut put: Vec<(usize, String)> = Vec::new();
    for call in calls {
        let routines = load(database, Some(&call.name), tx).await?;
        let Some(routine) = routines.iter().find(|r| r.kind == RoutineKind::Function && r.arg_types.len() == call.args.len()) else {
            continue;
        };
        let key = crate::core::rql::routine_rights::key_for(&rows, routine);
        let own = crate::core::rql::privileges::owner_of(&rows, &key).is_some_and(|owner| writers.iter().any(|w| w == owner));
        if call.of_a_routine || own || is_everyones(database, &rows, routine, tx).await {
            put.push((name_end(sql, &call), OF_ITS_WRITER.to_string()));
        }
    }
    Ok((!put.is_empty()).then(|| with_put_in(sql, put)))
}

/// `routine` with the marks of [`marked_for`] in its body, which its owner
/// wrote, and `callers` where it runs as who calls it; `None` where there are
/// none.
async fn body_of_its_writers(database: &Arc<Database>, routine: &Routine, callers: &[String], tx: Option<TxId>) -> Result<Option<Routine>, Refusal> {
    if routine.language == crate::core::js::LANGUAGE || !may_be_either(database, &routine.body).await {
        return Ok(None);
    }
    let rows = crate::core::rql::privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?;
    let key = crate::core::rql::routine_rights::key_for(&rows, routine);
    let owner = crate::core::rql::privileges::owner_of(&rows, &key).map(str::to_string);
    let callers: &[String] = if crate::core::rql::privileges::is_definer(&rows, &key) { &[] } else { callers };
    let names: Vec<String> = owner.into_iter().chain(callers.iter().cloned()).collect();
    let marked = Box::pin(marked_of(database, &routine.body, &names, tx)).await.map_err(|e| ("XX000", e))?;
    Ok(marked.map(|body| Routine { body, ..routine.clone() }))
}

/// [`marked_for`] of `text`, the query of the view `name` or a
/// policy's on the table `name`, for its owner.
pub(crate) async fn marked_for_relation(database: &Arc<Database>, text: String, name: &str, tx: Option<TxId>) -> Result<String, String> {
    if !may_be_either(database, &text).await {
        return Ok(text);
    }
    let rows = crate::core::rql::privileges::load_shared(database, tx).await?;
    marked_for_owner_of(database, text, &rows, name, tx).await
}

/// [`marked_for`] of `text`, the query of the object `key`, for its owner.
pub(crate) async fn marked_for_owner_of(
    database: &Arc<Database>,
    text: String,
    rows: &[crate::core::rql::privileges::AclRow],
    key: &str,
    tx: Option<TxId>,
) -> Result<String, String> {
    let Some(owner) = crate::core::rql::privileges::owner_of(rows, key) else { return Ok(text) };
    Ok(marked_for(database, &text, &[owner.to_string()], tx).await?.unwrap_or(text))
}

/// A call of `sql` ([`called_with`]).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Called {
    pub(crate) name: String,
    pub(crate) args: usize,
    /// It has a mark ([`marked_for`]), or is written `public.f(…)`.
    of_its_writer: bool,
}

/// The function of `routines`, those named as `called` is, that it is a call
/// of; `None` where it is the engine's own.
pub(crate) async fn called_function<'r>(
    database: &Arc<Database>,
    routines: &'r [Routine],
    called: &Called,
    rows: &[crate::core::rql::privileges::AclRow],
    tx: Option<TxId>,
) -> Option<&'r Routine> {
    if !is_engines(&called.name) {
        return called_one(routines, called.args);
    }
    let routine = routines.iter().find(|r| r.kind == RoutineKind::Function && r.arg_types.len() == called.args)?;
    (called.of_its_writer || is_everyones(database, rows, routine, tx).await).then_some(routine)
}

/// The calls `found` that are of the database's routines, and not of the
/// engine's own functions of the names ([`called_function`]).
async fn of_routines(database: &Arc<Database>, found: Vec<Call>, tx: Option<TxId>) -> Result<Vec<Call>, Refusal> {
    use crate::core::rql::sequence_rights::LENT;
    // (A mark of `lent_calls` stands after this one.)
    let plain = |c: &Call| c.name.rsplit_once(LENT).map_or(c.name.as_str(), |(name, _)| name).to_string();
    if !found.iter().any(|c| is_engines(unmarked(&plain(c)).0)) {
        return Ok(found);
    }
    let rows = crate::core::rql::privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?;
    let mut out = Vec::with_capacity(found.len());
    for call in found {
        let written = plain(&call);
        let (name, of_its_writer) = unmarked(&written);
        if is_engines(name) {
            let routines = load(database, Some(name), tx).await.map_err(|e| ("XX000", e))?;
            let called = Called { name: name.to_string(), args: call.args.len(), of_its_writer: of_its_writer || call.of_a_routine };
            if called_function(database, &routines, &called, &rows, tx).await.is_none() {
                continue;
            }
        }
        out.push(call);
    }
    Ok(out)
}

/// The names of the routines of `database` that `sql` calls.
pub fn called_routines(database: &Database, sql: &str) -> Vec<String> {
    let known = |n: &str| is_known(database, n);
    let mut out: Vec<String> = calls_in(sql, &known).into_iter().map(|c| unmarked(&c.name).0.to_string()).collect();
    out.sort();
    out.dedup();
    out
}

/// [`called_routines`], each with the number of arguments it is given: one
/// name may be several functions ([`called_function`]).
pub(crate) fn called_with(database: &Database, sql: &str) -> Vec<Called> {
    let known = |n: &str| is_known(database, n);
    let called = |c: Call| {
        let (name, of_its_writer) = unmarked(&c.name);
        Called { name: name.to_string(), args: c.args.len(), of_its_writer: of_its_writer || c.of_a_routine }
    };
    let mut out: Vec<Called> = calls_in(sql, &known).into_iter().map(called).collect();
    out.sort();
    out.dedup();
    out
}

/// The function of `routines`, those of one name, that a call with `args`
/// arguments is of: the one that takes as many, or the first, whose call is
/// then refused.
fn called_one(routines: &[Routine], args: usize) -> Option<&Routine> {
    let mut functions = routines.iter().filter(|r| r.kind == RoutineKind::Function);
    functions.clone().find(|r| r.arg_types.len() == args).or_else(|| functions.next())
}

/// Where the function's name in `call`, a call of `sql`, ends: inside the
/// quotes of a quoted one.
fn name_end(sql: &str, call: &Call) -> usize {
    let bytes = sql.as_bytes();
    let word = |mut at: usize| {
        while at < bytes.len() && (bytes[at].is_ascii_alphanumeric() || bytes[at] == b'_' || bytes[at] == b'$') {
            at += 1;
        }
        at
    };
    let mut start = call.span.start;
    if bytes[start] != b'"' && bytes.get(word(start)) == Some(&b'.') {
        start = word(start) + 1;
    }
    match bytes.get(start) {
        Some(b'"') => crate::core::sql_scan::quoted_end(bytes, start, b'"') - 1,
        _ => word(start),
    }
}

/// `text` with each of `put` at its place.
fn with_put_in(text: &str, mut put: Vec<(usize, String)>) -> String {
    put.sort_by_key(|(at, _)| std::cmp::Reverse(*at));
    let mut out = text.to_string();
    for (at, text) in put {
        out.insert_str(at, &text);
    }
    out
}

/// The functions that take a sequence's name (`sequence_rights`).
const SEQUENCE_CALLS: [&str; 3] = ["nextval", "currval", "setval"];

/// `body`, that of a function whose sequence calls are another's than the
/// caller's, with `mark` (`sequence_rights::Asked::lend`) on each: after its
/// arguments, and after the name of each routine called (`names`), whose own
/// body [`inline_calls`] marks in turn. A routine's rows and its column go by
/// its own name all the same. Without `sequences`, only the routines are
/// marked.
pub(crate) fn lent_calls(body: &str, mark: &str, names: &dyn Fn(&str) -> bool, sequences: bool) -> String {
    use crate::core::rql::sequence_rights::LENT;
    let mut put: Vec<(usize, String)> = Vec::new();
    for call in calls_in(body, &|n| sequences && SEQUENCE_CALLS.contains(&n)) {
        let called = match (call.name.as_str(), call.args.len()) {
            ("nextval" | "currval", 1) | ("setval", 3) => "",
            ("setval", 2) => ", true",
            _ => continue,
        };
        put.push((call.span.end - 1, format!("{called}, '{LENT}{mark}'")));
    }
    let rows = crate::core::rql::lock_set::function_references(body);
    let query = !["BEGIN", "DECLARE"].iter().any(|word| crate::core::sql_scan::starts_with_keyword(body.trim_start(), word));
    for call in calls_in(body, &|n| !SEQUENCE_CALLS.contains(&n) && names(n)) {
        if rows.iter().any(|r| r.span.start == call.span.start && !r.aliased) || (query && bare_select_item(body, &call.span)) {
            put.push((call.span.end, format!(" AS {}", crate::core::rql::views::quote_ident(unmarked(&call.name).0))));
        }
        put.push((name_end(body, &call), format!("{LENT}{mark}")));
    }
    with_put_in(body, put)
}

/// Each call in `sql` of a function that takes a sequence's name: where it
/// is, the function, the argument that names the sequence, and the mark it
/// has ([`lent_calls`]).
pub(crate) fn sequence_calls(sql: &str) -> Vec<(std::ops::Range<usize>, &'static str, String, Option<String>)> {
    use crate::core::rql::sequence_rights::LENT;
    let marked = |arg: &String| -> Option<String> {
        Some(arg.strip_prefix('\'')?.strip_prefix(LENT)?.strip_suffix('\'')?.to_string())
    };
    calls_in(sql, &|n| SEQUENCE_CALLS.contains(&n))
        .into_iter()
        .filter_map(|call| {
            let func = SEQUENCE_CALLS.into_iter().find(|f| *f == call.name)?;
            let mark = call.args.last().and_then(marked);
            Some((call.span, func, call.args.into_iter().next()?, mark))
        })
        .collect()
}

/// `sql` without the marks on its sequence calls that `made` knows, but for
/// those of the calls inside `kept`.
pub(crate) fn unlent_calls(sql: &str, made: &dyn Fn(&str) -> bool, kept: &[std::ops::Range<usize>]) -> String {
    use crate::core::rql::sequence_rights::LENT;
    let mut gone: Vec<std::ops::Range<usize>> = Vec::new();
    for (span, _, _, mark) in sequence_calls(sql) {
        let Some(mark) = mark.filter(|mark| made(mark)) else { continue };
        let written = format!(", '{LENT}{mark}'");
        let end = span.end - 1;
        if sql[..end].ends_with(&written) && !kept.iter().any(|q| q.start <= span.start && span.end <= q.end) {
            gone.push(end - written.len()..end);
        }
    }
    gone.sort_by_key(|mark| std::cmp::Reverse(mark.start));
    let mut out = sql.to_string();
    for mark in gone {
        out.replace_range(mark, "");
    }
    out
}

/// Every `name(…)` in `sql` outside literals, quoted identifiers and
/// comments, whose name is one of `names` and which is not qualified by
/// another relation (`t.f(…)` is no call here), and stands where a call can
/// (`call_sites`: not `IN (…)`, nor the `t` of `INSERT INTO t (…)`).
fn calls_in(sql: &str, names: &dyn Fn(&str) -> bool) -> Vec<Call> {
    let mut sites = None;
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            i = crate::core::sql_scan::string_literal_end(bytes, i, false);
            continue;
        }
        if b == b'$' && let Some(end) = crate::core::sql_scan::dollar_quote_end(bytes, i) {
            i = end;
            continue;
        }
        if b == b'"' || b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            let (word, end) = if b == b'"' {
                let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                (ident(&sql[start..end]), end)
            } else {
                let mut j = i;
                while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_' || bytes[j] == b'$') {
                    j += 1;
                }
                (sql[start..j].to_ascii_lowercase(), j)
            };
            i = end;
            // `public.f(…)` names the function in the one schema; `t.f(…)`
            // after any other qualifier is not a routine call.
            let qualified_by = start
                .checked_sub(1)
                .filter(|p| bytes[*p] == b'.')
                .map(|p| {
                    let mut q = p;
                    while q > 0 && (bytes[q - 1].is_ascii_alphanumeric() || bytes[q - 1] == b'_') {
                        q -= 1;
                    }
                    (q, sql[q..p].to_ascii_lowercase())
                });
            if qualified_by
                .as_ref()
                .is_some_and(|(_, q)| q != "public" && !(q == "pg_catalog" && SEQUENCE_CALLS.contains(&word.as_str())))
            {
                continue;
            }
            let mut k = end;
            while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                k += 1;
            }
            if bytes.get(k) != Some(&b'(') || !names(&word) {
                continue;
            }
            let from = qualified_by.as_ref().map_or(start, |(q, _)| *q);
            if sites.get_or_insert_with(|| super::call_sites::Sites::read(sql)).no_call(from) {
                continue;
            }
            let Some(close) = crate::core::sql_scan::matching_close(sql, k) else {
                continue;
            };
            let (at, args) = crate::core::sql_scan::split_top_level(&sql[k + 1..close], b',')
                .into_iter()
                .map(str::trim)
                .filter(|a| !a.is_empty())
                .map(|a| (a.as_ptr() as usize - sql.as_ptr() as usize, a.to_string()))
                .unzip();
            let of_a_routine = match &qualified_by {
                Some((_, q)) => q == "public",
                None => b == b'"' && super::call_sites::is_a_routines_in_quotes(&word),
            };
            let span_start = qualified_by.map_or(start, |(q, _)| q);
            out.push(Call { span: span_start..close + 1, name: word, args, at, of_a_routine });
            continue;
        }
        i += 1;
    }
    out
}

/// `body` with each parameter replaced by its argument: `$n`, and a named
/// parameter wherever it stands as a bare word outside literals and quoted
/// identifiers (not after a `.`, which makes it a column of a relation).
fn substitute(body: &str, routine: &Routine, args: &[String]) -> String {
    let typed: Vec<String> = args
        .iter()
        .zip(&routine.arg_types)
        .map(|(arg, ty)| format!("CAST(({arg}) AS {ty})"))
        .collect();
    put_for_parameters(body, routine, &typed)
}

/// `body` with each of `typed` for the parameter of `routine` it is of
/// ([`substitute`]).
fn put_for_parameters(body: &str, routine: &Routine, typed: &[String]) -> String {
    let bytes = body.as_bytes();
    let mut out = String::with_capacity(body.len() + 16);
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            let end = crate::core::sql_scan::string_literal_end(bytes, i, false);
            out.push_str(&body[i..end]);
            i = end;
            continue;
        }
        if b == b'"' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
            out.push_str(&body[i..end]);
            i = end;
            continue;
        }
        if b == b'$' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit) {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            let n: usize = body[i + 1..j].parse().unwrap_or(0);
            match typed.get(n.wrapping_sub(1)) {
                Some(arg) => out.push_str(arg),
                None => out.push_str(&body[i..j]),
            }
            i = j;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let mut j = i;
            while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                j += 1;
            }
            let word = body[i..j].to_ascii_lowercase();
            let after_dot = i > 0 && bytes[i - 1] == b'.';
            let before_dot = bytes.get(j) == Some(&b'.');
            match routine.arg_names.iter().position(|n| !n.is_empty() && *n == word) {
                Some(at) if !after_dot && !before_dot => out.push_str(&typed[at]),
                _ => out.push_str(&body[i..j]),
            }
            i = j;
            continue;
        }
        let ch = body[i..].chars().next().expect("in bounds");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// A call of a PL/pgSQL function that is run rather than inlined (its body
/// is more than one `RETURN`): where it is in the statement, the function,
/// and its arguments as written.
pub struct RunCall {
    pub span: std::ops::Range<usize>,
    /// A whole select-list item: its value is named after the function.
    pub bare: bool,
    pub routine: Routine,
    pub args: Vec<String>,
}

/// The outermost calls in `sql` of PL/pgSQL functions to run before the
/// statement does: a body other than `BEGIN RETURN <expression>; END`,
/// not a trigger function, not set-returning, and every argument a
/// constant (no column of the statement), so one run answers for every
/// row. A call with a column argument is left to [`inline_calls`], which
/// refuses it. `role` is asked for EXECUTE when given. `sql` has the marks
/// of its writer ([`marked_for`]).
pub async fn plpgsql_calls_to_run(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    role: Option<&str>,
) -> Result<Vec<RunCall>, Refusal> {
    if !may_call_a_routine(database, sql).await {
        return Ok(Vec::new());
    }
    let known = |n: &str| is_known(database, n);
    let found = calls_in(sql, &known);
    let found = Box::pin(of_routines(database, found, tx)).await?;
    let outermost: Vec<&Call> = found
        .iter()
        .filter(|c| !found.iter().any(|o| o.span != c.span && o.span.start <= c.span.start && c.span.end <= o.span.end))
        .collect();
    let mut out = Vec::new();
    let mut acl: Option<std::sync::Arc<Vec<crate::core::rql::privileges::AclRow>>> = None;
    for call in outermost {
        let routines = load(database, Some(unmarked(&call.name).0), tx).await.map_err(|e| ("XX000", e))?;
        let Some(mut routine) = routines
            .iter()
            .find(|r| r.kind == RoutineKind::Function && r.arg_types.len() == call.args.len())
            .cloned()
        else {
            continue;
        };
        // A SECURITY DEFINER function of one query, where row-level security
        // is used: run as its owner, whose policies then hold what it reads.
        // Put into the statement, it was held to the caller's.
        if role.is_some()
            && call.args.iter().all(|a| is_constant(a))
            && let Some(body) = one_query_body(database, &routine)
            // One in a FROM list stands for a row, not a value.
            && !crate::core::rql::lock_set::function_references(sql).iter().any(|r| r.span.start == call.span.start)
        {
            if acl.is_none() {
                acl = Some(crate::core::rql::privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?);
            }
            let rows = acl.as_deref().map(Vec::as_slice).unwrap_or_default();
            if rows.iter().any(|r| r.privilege == crate::core::rql::policies::RLS)
                && crate::core::rql::privileges::is_definer(rows, &crate::core::rql::routine_rights::key_for(rows, &routine))
            {
                if routine.language == "sql" {
                    // Its parameters are in the body by position already.
                    routine.arg_names = vec![String::new(); routine.arg_types.len()];
                }
                // Not the one-RETURN form, which is put in and never run.
                routine.body = format!("BEGIN NULL; RETURN {body}; END");
                routine.language = "plpgsql".to_string();
            }
        }
        if routine.language != "plpgsql"
            || routine.return_type == "trigger"
            || routine.returns_set
            || plpgsql_return_expression(&routine.body).is_some()
            || !call.args.iter().all(|a| is_constant(a))
        {
            continue;
        }
        if let Some(role) = role {
            if acl.is_none() {
                acl = Some(crate::core::rql::privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?);
            }
            let rows = acl.as_deref().map(Vec::as_slice).unwrap_or_default();
            // A SECURITY DEFINER one too: its run makes the session its
            // owner (`pgwire::policy_paths::enter_definer`).
            let key = crate::core::rql::routine_rights::key_for(rows, &routine);
            if !crate::core::rql::privileges::may_execute(rows, role, &key) {
                return Err(("42501", format!("permission denied for function {}", routine.name)));
            }
        }
        out.push(RunCall { span: call.span.clone(), bare: bare_select_item(sql, &call.span), routine, args: call.args.clone() });
    }
    Ok(out)
}

/// `sql` as it is described: each call [`plpgsql_calls_to_run`] would run is
/// a NULL of the type it returns, and nothing is run. `None` when there is
/// none. Left as written, `SELECT save('x')` was described as having no
/// columns, and a client that prepares its statements failed on the row.
pub async fn described_calls(database: &Arc<Database>, sql: &str) -> Option<String> {
    let calls = plpgsql_calls_to_run(database, sql, None, None).await.ok()?;
    // One in a FROM list stands for a row, not a value.
    let from_items: Vec<usize> = match calls.is_empty() {
        true => return None,
        false => crate::core::rql::lock_set::function_references(sql).into_iter().map(|r| r.span.start).collect(),
    };
    let mut text = sql.to_string();
    for call in calls.into_iter().rev().filter(|c| !from_items.contains(&c.span.start)) {
        let mut value = match call.routine.return_type.eq_ignore_ascii_case("void") {
            true => "NULL".to_string(),
            false => format!("CAST(NULL AS {})", call.routine.return_type),
        };
        if call.bare {
            value = format!("{value} AS {}", crate::core::rql::views::quote_ident(&call.routine.name));
        }
        text.replace_range(call.span, &value);
    }
    (text != sql).then_some(text)
}

/// The one expression a function returning one value computes, for a body
/// that is a single `SELECT` or a single PL/pgSQL `RETURN`; `None` for any
/// other.
fn one_query_body(database: &Arc<Database>, routine: &Routine) -> Option<String> {
    let returns = routine.return_type.to_ascii_lowercase();
    if routine.returns_set
        || matches!(returns.as_str(), "" | "void" | "record" | "trigger")
        || returns.starts_with("table")
        || database.schema_view(&returns).is_some()
    {
        return None;
    }
    match routine.language.as_str() {
        "plpgsql" => plpgsql_return_expression(&routine.body).map(|e| format!("({e})")),
        "sql" => {
            let statements = crate::pgwire::split_statements(&routine.body);
            let [one] = statements.as_slice() else { return None };
            let one = one.trim().trim_end_matches(';').trim_end();
            let by_position: Vec<String> = (1..=routine.arg_types.len()).map(|n| format!("${n}")).collect();
            crate::core::sql_scan::starts_with_keyword(one, "SELECT").then(|| format!("({})", substitute(one, routine, &by_position)))
        }
        _ => None,
    }
}

/// Whether the text at `span` in `sql` is a whole item of a select list
/// with no alias of its own: what comes before it at its depth is the
/// `SELECT` (or `DISTINCT`) or a comma of that list, and what follows it a
/// comma, the clause after the list, a closing parenthesis or the end.
pub fn bare_select_item(sql: &str, span: &std::ops::Range<usize>) -> bool {
    let bytes = sql.as_bytes();
    // Where the parenthesis enclosing `span` opens (0 for the statement),
    // skipping literals and quoted names.
    let mut opens: Vec<usize> = Vec::new();
    let mut i = 0;
    while i < span.start && i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i = crate::core::sql_scan::string_literal_end(bytes, i, false);
                continue;
            }
            b'"' => {
                i = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                continue;
            }
            b'(' => opens.push(i + 1),
            b')' => {
                opens.pop();
            }
            _ => {}
        }
        i += 1;
    }
    let segment_start = opens.last().copied().unwrap_or(0);
    // The segment from there to the item, at the item's depth: it must hold
    // a SELECT with no FROM after it.
    let segment = &sql[segment_start..span.start];
    let Some(select) = crate::core::rql::join::find_keyword(segment, "SELECT", 0) else {
        return false;
    };
    let after_select = &segment[select + 6..];
    for clause in ["FROM", "WHERE", "GROUP", "ORDER", "HAVING", "LIMIT", "VALUES", "SET", "RETURNING"] {
        if crate::core::rql::join::find_keyword(after_select, clause, 0).is_some() {
            return false;
        }
    }
    let before = segment.trim_end();
    let upper = before.to_ascii_uppercase();
    let led = before.ends_with(',') || upper.ends_with("SELECT") || upper.ends_with("DISTINCT") || upper.ends_with(" ALL");
    if !led {
        return false;
    }
    let after = sql[span.end..].trim_start();
    let next = after.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).next().unwrap_or("").to_ascii_uppercase();
    after.is_empty()
        || after.starts_with(',')
        || after.starts_with(')')
        || after.starts_with(';')
        || matches!(
            next.as_str(),
            "FROM" | "WHERE" | "GROUP" | "HAVING" | "ORDER" | "LIMIT" | "OFFSET" | "UNION" | "INTERSECT" | "EXCEPT" | "INTO" | "FETCH" | "FOR"
                | "WINDOW"
        )
}

/// Whether `expr` reads nothing of the statement it is in: literals,
/// operators, casts and function calls over them, but no column (a bare
/// or quoted name) and no parameter placeholder.
fn is_constant(expr: &str) -> bool {
    const WORDS: &[&str] = &[
        "NULL", "TRUE", "FALSE", "CAST", "AS", "ARRAY", "INTERVAL", "DATE", "TIME", "TIMESTAMP", "TIMESTAMPTZ", "WITH",
        "WITHOUT", "ZONE", "AND", "OR", "NOT", "IS", "IN", "BETWEEN", "LIKE", "ILIKE", "CASE", "WHEN", "THEN", "ELSE",
        "END", "DISTINCT", "FROM", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "LOCALTIMESTAMP", "LOCALTIME",
        "CURRENT_USER", "SESSION_USER", "CURRENT_ROLE", "USER", "COLLATE",
    ];
    let bytes = expr.as_bytes();
    let mut i = 0;
    // After `::` or `AS` in a cast: the type's words.
    let mut in_type = false;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            i = crate::core::sql_scan::string_literal_end(bytes, i, false);
            in_type = false;
            continue;
        }
        if b == b'"' || b == b'$' {
            return false;
        }
        if b == b':' && bytes.get(i + 1) == Some(&b':') {
            in_type = true;
            i += 2;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let mut j = i;
            while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                j += 1;
            }
            let word = expr[i..j].to_ascii_uppercase();
            let mut k = j;
            while k < bytes.len() && bytes[k].is_ascii_whitespace() {
                k += 1;
            }
            let call = bytes.get(k) == Some(&b'(');
            // `E'…'`, `U&'…'`, `B'…'`, `X'…'`: a literal's prefix.
            let prefix = bytes.get(j) == Some(&b'\'') && matches!(word.as_str(), "E" | "B" | "X" | "N");
            if !(in_type || call || prefix || WORDS.contains(&word.as_str())) {
                return false;
            }
            if word == "AS" {
                in_type = true;
            }
            i = j;
            continue;
        }
        if !b.is_ascii_whitespace() && !(in_type && (b == b'[' || b == b']' || b.is_ascii_digit() || b == b',')) {
            in_type = false;
        }
        i += 1;
    }
    true
}

/// A plpgsql body of the one form inlined: `[DECLARE …] BEGIN RETURN
/// <expression>; END` with nothing else. The expression, or `None`.
fn plpgsql_return_expression(body: &str) -> Option<String> {
    let trimmed = body.trim().trim_end_matches(';').trim_end();
    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("BEGIN") || !upper.ends_with("END") {
        return None;
    }
    let inner = trimmed[5..trimmed.len() - 3].trim().trim_end_matches(';').trim();
    let inner_upper = inner.to_ascii_uppercase();
    if !inner_upper.starts_with("RETURN ") || inner.contains(';') {
        return None;
    }
    Some(inner[7..].trim().to_string())
}

/// `call`'s arguments with each bare column of the statement's relation
/// qualified by it, when `routine`'s body reads a relation of its own: put
/// into that body's query, `k` in `cat_name(cat)` was read as the body's
/// own `cats.cat` rather than the calling row's value, and every row got the
/// first one's answer. A call is passed values, as in PostgreSQL. With more
/// than one relation in the statement, an argument naming a column of one
/// of them bare is refused rather than guessed at.
fn outer_qualified_args(database: &Arc<Database>, text: &str, call: &Call, routine: &Routine) -> Result<Vec<String>, Refusal> {
    if !routine.body.to_ascii_lowercase().contains("from") || routine.language == crate::core::js::LANGUAGE {
        return Ok(call.args.clone());
    }
    let refs: Vec<_> = crate::core::rql::lock_set::relation_references(text)
        .into_iter()
        .filter(|r| !(call.span.start <= r.span.start && r.span.end <= call.span.end))
        .collect();
    let columns_of = |name: &str| -> Vec<String> {
        database
            .schema_view(name)
            .map(|v| v.schema().fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.to_ascii_lowercase()).collect())
            .unwrap_or_default()
    };
    if refs.len() == 1 {
        let r = &refs[0];
        let qualifier = if r.aliased { alias_after(text, r.span.end) } else { r.name.clone() };
        let columns = columns_of(&r.name);
        if qualifier.is_empty() || columns.is_empty() {
            return Ok(call.args.clone());
        }
        let quoted = crate::core::rql::views::quote_ident(&qualifier);
        return Ok(call.args.iter().map(|a| qualify_bare(a, &columns, &quoted)).collect());
    }
    let columns: Vec<String> = refs.iter().flat_map(|r| columns_of(&r.name)).collect();
    if call.args.iter().any(|a| qualify_bare(a, &columns, "\u{0}") != *a) {
        return Err((
            "0A000",
            format!(
                "function {}: an argument names a column without its table, and the function's body reads a \
                 table of its own; qualify the column (t.col)",
                routine.name
            ),
        ));
    }
    Ok(call.args.clone())
}

/// `arg` with each bare word in `columns` (outside literals and quoted
/// names, not a part of a qualified name, not a call) written `q.word`.
fn qualify_bare(arg: &str, columns: &[String], q: &str) -> String {
    let bytes = arg.as_bytes();
    let mut out = String::with_capacity(arg.len() + 8);
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            let end = crate::core::sql_scan::string_literal_end(bytes, i, false);
            out.push_str(&arg[i..end]);
            i = end;
            continue;
        }
        if b == b'"' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'"');
            out.push_str(&arg[i..end]);
            i = end;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let mut j = i;
            while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_' || bytes[j] == b'$') {
                j += 1;
            }
            let word = arg[i..j].to_ascii_lowercase();
            let after_dot = i > 0 && bytes[i - 1] == b'.';
            let before = arg[j..].trim_start();
            let cast_type = i >= 2 && &bytes[i - 2..i] == b"::";
            if !after_dot && !before.starts_with('.') && !before.starts_with('(') && !cast_type && columns.contains(&word) {
                out.push_str(q);
                out.push('.');
            }
            out.push_str(&arg[i..j]);
            i = j;
            continue;
        }
        let ch = arg[i..].chars().next().expect("in bounds");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Reads into `views` those of `named` that are views and not in it.
async fn read_views(
    database: &Arc<Database>,
    named: std::collections::HashSet<String>,
    views: &mut std::collections::HashMap<String, ViewDef>,
    tx: Option<TxId>,
) -> Result<(), Refusal> {
    let unread: Vec<String> = named.into_iter().filter(|n| !views.contains_key(n) && database.views.contains(n)).collect();
    if !unread.is_empty() {
        let found = crate::core::rql::views::views_among(database, &unread, tx).await.map_err(|e| ("XX000", e))?;
        views.extend(found.into_iter().map(|v| (v.name.clone(), v)));
    }
    Ok(())
}

/// The columns of the table, the view (one of `views`) or the catalogue's
/// relation `name`, in the order an alias names them; those of the engine's
/// own last.
fn columns_named(database: &Database, views: &std::collections::HashMap<String, ViewDef>, name: &str) -> Option<Vec<String>> {
    if let Some(view) = views.get(name).filter(|view| !view.columns.is_empty()) {
        return Some(view.columns.clone());
    }
    let Some(view) = database.schema_view(name) else {
        let columns = crate::core::rql::catalog_views::columns_of(&name.to_ascii_lowercase())?;
        return Some(columns.iter().map(|(name, _)| name.to_string()).collect());
    };
    let mut fields: Vec<_> = view.schema().fields.iter().filter(|f| !f.is_deleted).collect();
    fields.sort_by_key(|f| (crate::core::rql::nullable::is_hidden(&f.name), f.write_order));
    let named = fields.into_iter().map(|f| f.name.clone()).collect();
    Some(named)
}

/// `routine` with a body that names no column of `text`, the statement it is
/// put into: `AS 'SELECT secret'` was there the column `secret` of the
/// statement's table, with the rights that the statement, or the view the
/// call is in, reads it by. Such a name is refused, as it is where a function
/// is run by itself; one that a relation of the body may have is written with
/// that relation's name. `None` where the body stays as it is. `scope` and
/// `views` are as for [`bound_arguments`].
async fn read_apart<'t>(
    database: &Arc<Database>,
    text: &'t str,
    scope: &mut Option<Scope<'t>>,
    views: &mut std::collections::HashMap<String, ViewDef>,
    routine: &Routine,
    tx: Option<TxId>,
) -> Result<Option<Routine>, Refusal> {
    // (One that no call can put in is refused by `call_text`.)
    let Some(query) = body_query(routine) else { return Ok(None) };
    // Its parameters are no names of its own.
    let places: Vec<String> = (1..=routine.arg_types.len()).map(|n| format!("${n}")).collect();
    let query = format!("({})", put_for_parameters(&query, routine, &places));
    crate::core::rql::views::may_name_a_view(database, text).await;
    let mut named = call_scope::views_of(&query);
    if scope.is_none() {
        named.extend(call_scope::views_of(text));
    }
    read_views(database, named, views, tx).await?;
    let columns = |name: &str| columns_named(database, &*views, name);
    let around = &*scope.get_or_insert_with(|| Scope::read(text, &columns));
    if !around.reads() {
        return Ok(None);
    }
    let bound = Scope::read(&query, &columns).bind(&routine.name, &(0..0), &[(0, query.as_str())], around, Put::Body)?;
    let Some(written) = bound.and_then(|bound| bound.args.into_iter().next()).filter(|written| *written != query) else {
        return Ok(None);
    };
    Ok(Some(Routine {
        body: written[1..written.len() - 1].to_string(),
        language: "sql".to_string(),
        arg_names: vec![String::new(); routine.arg_types.len()],
        ..routine.clone()
    }))
}

/// The arguments of `call`, written in `text`, as the body of `routine` takes
/// them, which reads with rights the caller has not ([`Scope::bind`]): put
/// into it, `f(secret)` read the column of a table that only the function may
/// read. `None` where they can be put in as those of any call are. `scope` is
/// `text` as read for a call before, `views` are the views met so far,
/// `writers` the roles whose text the statement is, and `named` gives the
/// routine that a word calls and whether the call is in another's body.
#[allow(clippy::too_many_arguments)]
async fn bound_arguments<'t>(
    database: &Arc<Database>,
    text: &'t str,
    scope: &mut Option<Scope<'t>>,
    views: &mut std::collections::HashMap<String, ViewDef>,
    call: &Call,
    routine: &Routine,
    writers: &[String],
    named: &(dyn Fn(&str) -> Option<(String, bool)> + Sync),
    tx: Option<TxId>,
) -> Result<Option<Bound>, Refusal> {
    let names = |a: &String| a.bytes().any(|b| b.is_ascii_alphabetic() || b == b'_' || b == b'"' || b >= 0x80);
    // (One that no call can put in is refused by `call_text`.)
    let Some(body) = query_put_in(routine).filter(|_| call.args.iter().any(names)) else { return Ok(None) };
    // (The names are read before what an argument reads is looked for in them.)
    crate::core::rql::views::may_name_a_view(database, text).await;
    let mut unread = call_scope::views_of(&body);
    if scope.is_none() {
        unread.extend(call_scope::views_of(text));
    }
    read_views(database, unread, views, tx).await?;
    // What the arguments bring in by name: the bodies of the functions they
    // call and the queries of the views they read, and what those do. Each as
    // it is put in: a name the engine answers is its writer's own function
    // there, or the engine's, which brings nothing. (`true` for the text that
    // the statement's writers run as themselves.)
    let mut brought: Vec<String> = Vec::new();
    let mut seen: std::collections::HashSet<(String, usize, bool)> = std::collections::HashSet::new();
    let mut waiting: Vec<(String, bool)> = call.args.iter().map(|arg| (arg.clone(), true)).collect();
    while let Some((text, theirs)) = waiting.pop() {
        let found = calls_in(&text, &|n| named(n).is_some());
        let found = Box::pin(of_routines(database, found, tx)).await?;
        let called: Vec<(String, usize, bool)> = found
            .into_iter()
            .filter_map(|c| named(&c.name).map(|(name, lent)| (name, c.args.len(), theirs && !lent)))
            .collect();
        for (name, args, theirs) in called {
            if !seen.insert((name.clone(), args, theirs)) {
                continue;
            }
            let routines = load(database, Some(&name), tx).await.map_err(|e| ("XX000", e))?;
            let Some(routine) = called_one(&routines, args) else { continue };
            let rows = crate::core::rql::privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?;
            let definer = crate::core::rql::privileges::is_definer(&rows, &crate::core::rql::routine_rights::key_for(&rows, routine));
            let callers: &[String] = if theirs { writers } else { &[] };
            let of_writers = body_of_its_writers(database, routine, callers, tx).await?;
            if let Some(body) = query_put_in(of_writers.as_ref().unwrap_or(routine)) {
                brought.push(body.clone());
                waiting.push((body, theirs && !definer));
            }
        }
        for name in call_scope::views_of(&text) {
            if !database.views.contains(&name) || !seen.insert((name.clone(), usize::MAX, false)) {
                continue;
            }
            for view in crate::core::rql::views::views_among(database, &[name], tx).await.map_err(|e| ("XX000", e))? {
                if view.kind != ViewKind::Materialized {
                    let query = Box::pin(marked_for_relation(database, view.definition.clone(), &view.name, tx)).await.map_err(|e| ("XX000", e))?;
                    brought.push(query.clone());
                    waiting.push((query, false));
                }
                views.insert(view.name.clone(), view);
            }
        }
    }
    let columns = |name: &str| columns_named(database, &*views, name);
    let body = Scope::read(&body, &columns);
    if !body.reads() {
        return Ok(None);
    }
    // A word there that nothing around it answers for (`AS 'SELECT secret'`,
    // a view's column since renamed) would be the body's as well, and so may
    // one that something there only may have.
    for query in &brought {
        let query = format!("({query})");
        Scope::read(&query, &columns).bind(&routine.name, &(0..0), &[(0, query.as_str())], &body, Put::Brought)?;
    }
    let args: Vec<(usize, &str)> = call.at.iter().copied().zip(call.args.iter().map(String::as_str)).collect();
    scope.get_or_insert_with(|| Scope::read(text, &columns)).bind(&routine.name, &call.span, &args, &body, Put::Arguments)
}

/// `body` with its strings in the standard form and no comments, as the text
/// of a statement is before its calls are looked for: what is put in it, and
/// what it calls, is found where it is read.
fn plain_body(body: &str) -> Result<String, Refusal> {
    let text = crate::core::sql_scan::normalize_string_literals(body).map_err(|e| ("22025", e))?;
    Ok(crate::core::rql::lexer_s1::strip_sql_comments(&text).trim().trim_end_matches(';').trim().to_string())
}

/// Refuses a routine whose types are not each one whole piece of text, which
/// stays where a cast is written with it.
fn types_are_whole(routine: &Routine) -> Result<(), Refusal> {
    let mut types = routine.arg_types.iter().chain([&routine.return_type]);
    match types.any(|ty| crate::core::rql::lock_set::unclosed(ty, true).is_some()) {
        true => Err(("42601", format!("syntax error in a type of {} {}", routine.kind.noun(), routine.name))),
        false => Ok(()),
    }
}

/// What a call of `routine` with `args` is written as in a statement.
fn call_text(routine: &Routine, args: &[String], in_from: bool, alias: &str, from: &FromCall) -> Result<String, Refusal> {
    if args.len() != routine.arg_types.len() {
        return Err((
            "42883",
            format!("function {}({} arguments) does not exist", routine.name, args.len()),
        ));
    }
    if routine.language == crate::core::js::LANGUAGE {
        return js_call_text(routine, args, in_from, alias, from);
    }
    // What is put in stays inside the parentheses written around it.
    types_are_whole(routine)?;
    let body = match routine.language.as_str() {
        "sql" => plain_body(&routine.body)?,
        _ => match plpgsql_return_expression(&routine.body)
            .or_else(|| crate::core::rql::plpgsql_inline::as_expression(&routine.body, &routine.return_type))
        {
            Some(expression) => plain_body(&format!("SELECT {expression}"))?,
            None if routine.return_type == "trigger" => {
                return Err((
                    "0A000",
                    format!("trigger functions can only be called as triggers: {}()", routine.name),
                ));
            }
            None => {
                return Err((
                    "0A000",
                    format!(
                        "PL/pgSQL function {}: a call whose arguments read a column is not supported for this \
                         body; one with constant arguments is. A body of assignments, IF/CASE, SELECT … INTO \
                         and RETURN is evaluated row by row; loops, writes, EXECUTE, PERFORM, exception \
                         handlers and RAISE EXCEPTION are not",
                        routine.name
                    ),
                ));
            }
        },
    };
    if body.contains(';') {
        return Err(("0A000", format!("function {}: a body of several statements is not supported yet", routine.name)));
    }
    let body = call_scope::relabelled(&body, &from.taken, args, &routine.arg_names);
    let body = substitute(&body, routine, args);
    if in_from {
        let lateral = if from.lateral { "LATERAL " } else { "" };
        // Aliased by the statement (`f(1) AS x`), or by its own name.
        return Ok(if alias.is_empty() {
            format!("{lateral}({body})")
        } else {
            format!("{lateral}({body}) AS {}", crate::core::rql::views::quote_ident(alias))
        });
    }
    if routine.returns_set {
        return Err(("0A000", format!("set-returning function {} must be called in a FROM list here", routine.name)));
    }
    // `SELECT <expression>` alone: the expression itself.
    let lone_expression = {
        let upper = body.to_ascii_uppercase();
        upper.starts_with("SELECT ")
            && ["FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "UNION", "INTERSECT", "EXCEPT", "OFFSET"]
                .iter()
                .all(|kw| crate::core::rql::join::find_keyword(&body, kw, 0).is_none())
            && crate::core::sql_scan::split_top_level(&body[7..], b',').len() == 1
    };
    let value = if lone_expression {
        let expression = body[7..].trim();
        // `SELECT x AS y`: the alias is the column's name, not the value.
        match crate::core::rql::join::find_keyword(expression, "AS", 0) {
            Some(at) => expression[..at].trim().to_string(),
            None => expression.to_string(),
        }
    } else {
        body
    };
    if routine.return_type == "void" {
        return Ok(format!("(({value}) IS NULL AND NULL)"));
    }
    Ok(format!("CAST(({value}) AS {})", routine.return_type))
}

/// The query a call of `routine` puts in a statement ([`call_text`]), with a
/// NULL of its type for each parameter: what the check of a function's body
/// reads. `None` for one no call can put in, or that holds no query.
pub(crate) fn query_put_in(routine: &Routine) -> Option<String> {
    let nulls = vec!["NULL".to_string(); routine.arg_types.len()];
    body_query(routine).map(|body| substitute(&body, routine, &nulls))
}

/// [`query_put_in`] with its parameters as they are written.
fn body_query(routine: &Routine) -> Option<String> {
    let body = match routine.language.as_str() {
        "sql" => plain_body(&routine.body).ok()?,
        "plpgsql" => {
            let expression = plpgsql_return_expression(&routine.body)
                .or_else(|| crate::core::rql::plpgsql_inline::as_expression(&routine.body, &routine.return_type))?;
            plain_body(&format!("SELECT {expression}")).ok()?
        }
        _ => return None,
    };
    (!body.contains(';')).then_some(body)
}

/// What a call is written with, beyond the call.
#[derive(Default)]
struct FromCall {
    /// Of one in a `FROM` list, the name its rows go by (the alias written
    /// after it, or the function's), and the columns of the table a `RETURNS
    /// SETOF <table>` function answers rows of. Only a JavaScript function
    /// reads them: an SQL body names its own columns.
    name: String,
    table_columns: Option<Vec<(String, String)>>,
    /// The names its arguments read the caller's relations by, which the
    /// body's own then do not go by.
    taken: Vec<Taken>,
    /// Its arguments read an item before it in its `FROM` list.
    lateral: bool,
}

/// `core::js::CALL_FUNCTION` over the function's shape, its source and the
/// arguments, each cast to its parameter's type.
fn js_call(routine: &Routine, args: &[String], rows: bool) -> String {
    let attributes = crate::core::js::Attributes { strict: routine.strict, immutable: routine.volatility == 'i', rows };
    let source = crate::core::js::encode_source(&routine.name, &routine.arg_names, &routine.body);
    crate::core::js::register(&source);
    let mut call = format!(
        "{}('{}', '{}'",
        crate::core::js::CALL_FUNCTION,
        crate::core::js::shape(&routine.return_type, &routine.arg_types, attributes),
        source
    );
    for (arg, ty) in args.iter().zip(&routine.arg_types) {
        call.push_str(&format!(", CAST(({arg}) AS {ty})"));
    }
    call.push(')');
    call
}

/// A call of a `LANGUAGE javascript` function. As a value: the call, cast
/// to the return type. In a `FROM` list: the elements of the array it
/// returns as rows, `(SELECT … FROM jsonb_array_elements(…) AS e(value))`,
/// a `RETURNS TABLE (…)` or `SETOF <table>` row read from an object by its
/// columns' names, a `SETOF <type>` row the element itself.
fn js_call_text(routine: &Routine, args: &[String], in_from: bool, alias: &str, from: &FromCall) -> Result<String, Refusal> {
    use crate::core::rql::views::quote_ident;
    if let Some(refusal) = crate::core::js::refusal() {
        return Err(refusal);
    }
    if routine.return_type == "trigger" {
        return Err(("0A000", format!("trigger functions can only be called as triggers: {}()", routine.name)));
    }
    if !in_from {
        if routine.returns_set {
            return Err(("0A000", format!("set-returning function {} must be called in a FROM list here", routine.name)));
        }
        let call = js_call(routine, args, false);
        if routine.return_type == "void" {
            return Ok(format!("(({call}) IS NULL AND NULL)"));
        }
        return Ok(format!("CAST(({call}) AS {})", routine.return_type));
    }
    // One row of one column for a function that returns a value, as
    // PostgreSQL reads a scalar function in a FROM list.
    let call = if routine.returns_set {
        js_call(routine, args, true)
    } else {
        format!("jsonb_build_array(CAST(({}) AS {}))", js_call(routine, args, false), routine.return_type)
    };
    let columns: Option<Vec<(String, String)>> = match routine.return_type.strip_prefix("table(") {
        Some(list) if routine.returns_set => {
            let (names, types) = parameters(list.strip_suffix(')').unwrap_or(list))?;
            Some(names.into_iter().zip(types).collect())
        }
        _ if routine.returns_set => from.table_columns.clone(),
        _ => None,
    };
    let relation = match columns {
        Some(columns) => {
            let list: Vec<String> = columns
                .iter()
                .map(|(name, ty)| {
                    let path = crate::auth::quote(&format!("{{{}}}", name.replace('\\', "\\\\").replace('"', "\\\"")));
                    // A document column keeps its document; any other is
                    // read from the member's text.
                    if matches!(ty.as_str(), "json" | "jsonb") {
                        format!("CAST(e.value #> {path} AS {ty}) AS {}", quote_ident(name))
                    } else {
                        format!("CAST(e.value #>> {path} AS {ty}) AS {}", quote_ident(name))
                    }
                })
                .collect();
            format!("(SELECT {} FROM jsonb_array_elements(CAST(({call}) AS jsonb)) AS e(value))", list.join(", "))
        }
        None => {
            let column = quote_ident(if from.name.is_empty() { &routine.name } else { &from.name });
            if matches!(routine.return_type.as_str(), "json" | "jsonb") {
                format!(
                    "(SELECT CAST(e.value AS {}) AS {column} FROM jsonb_array_elements(CAST(({call}) AS jsonb)) AS e(value))",
                    routine.return_type
                )
            } else {
                format!(
                    "(SELECT CAST(e.value AS {}) AS {column} FROM jsonb_array_elements_text(CAST(({call}) AS jsonb)) AS e(value))",
                    routine.return_type
                )
            }
        }
    };
    Ok(if alias.is_empty() { relation } else { format!("{relation} AS {}", quote_ident(alias)) })
}

/// The alias written after a `FROM` item that ends at `end`: `f(1) AS x`,
/// `f(1) x`. "" when the next word is not one.
fn alias_after(text: &str, end: usize) -> String {
    let rest = text[end..].trim_start();
    let rest = match rest.get(..3) {
        Some(word) if word.eq_ignore_ascii_case("AS ") || word.eq_ignore_ascii_case("AS\n") || word.eq_ignore_ascii_case("AS\t") => {
            rest[3..].trim_start()
        }
        _ => rest,
    };
    if rest.starts_with('"') {
        let close = crate::core::sql_scan::quoted_end(rest.as_bytes(), 0, b'"');
        return ident(&rest[..close]);
    }
    let end = rest.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).unwrap_or(rest.len());
    ident(&rest[..end])
}

/// `sql` with every call of a routine of `database` inlined, recursively;
/// `Ok(None)` when it calls none. See the module comment.
///
/// `role`, when given, must hold EXECUTE on each function called (R2;
/// `privileges::may_execute`); `None` checks nothing (a superuser, a
/// describe that runs nothing).
///
/// `invokers_only` leaves a `SECURITY DEFINER` function's call as written:
/// the caller's privileges are checked on the text before those are put in
/// (`privilege_statements::definer_refusal` checks their bodies as their
/// owners), so their bodies are inlined after, by a second call.
///
/// `writers` are the roles whose text `sql` is ([`marked_for`]): none for
/// text that has its marks, or that is not one role's.
pub async fn inline_calls(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    role: Option<&str>,
    invokers_only: bool,
    writers: &[String],
) -> Result<Option<String>, Refusal> {
    inline_marked(database, sql, tx, role, invokers_only, None, None, writers, false).await
}

/// [`inline_calls`] of the functions that run as who calls them, for text
/// that is not all `role`'s own (a policy's, a view's written out): what they
/// name is told from what the text reads ([`read_apart`]).
pub(crate) async fn inline_apart(database: &Arc<Database>, sql: &str, tx: Option<TxId>, role: &str) -> Result<Option<String>, Refusal> {
    inline_marked(database, sql, tx, Some(role), true, None, None, &[], true).await
}

/// [`inline_calls`] of every function a statement calls, for `caller` (`None`:
/// a superuser). What a `SECURITY DEFINER` function's body reads with its
/// owner's rights is not the caller's to name in an argument
/// ([`bound_arguments`]), and the sequences it takes values from are its
/// owner's to ask about (`asked`, the statement's, where it is run).
pub(crate) async fn inline_as_owners(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    caller: Option<&str>,
    asked: Option<&crate::core::rql::sequence_rights::Asked>,
    writers: &[String],
) -> Result<Option<String>, Refusal> {
    inline_marked(database, sql, tx, None, false, caller, asked, writers, false).await
}

/// [`inline_as_owners`] of a statement with its views written out: each
/// function called there is told from what the view reads ([`read_apart`]).
pub(crate) async fn inline_in_views(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    caller: Option<&str>,
    asked: Option<&crate::core::rql::sequence_rights::Asked>,
) -> Result<Option<String>, Refusal> {
    inline_marked(database, sql, tx, None, false, caller, asked, &[], true).await
}

/// `apart`: every body is told from the text around it ([`read_apart`]), and
/// not only one that runs with its owner's rights or is called in another's.
#[allow(clippy::too_many_arguments)]
async fn inline_marked(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    role: Option<&str>,
    invokers_only: bool,
    caller: Option<&str>,
    asked: Option<&crate::core::rql::sequence_rights::Asked>,
    writers: &[String],
    apart: bool,
) -> Result<Option<String>, Refusal> {
    use crate::core::rql::sequence_rights::LENT;
    if !may_call_a_routine(database, sql).await {
        return Ok(None);
    }
    let mut acl: Option<std::sync::Arc<Vec<crate::core::rql::privileges::AclRow>>> = None;
    let mut cache: std::collections::HashMap<String, Vec<Routine>> = std::collections::HashMap::new();
    let mut views: std::collections::HashMap<String, ViewDef> = std::collections::HashMap::new();
    let marked = Box::pin(marked_for(database, sql, writers, tx)).await.map_err(|e| ("XX000", e))?;
    let mut changed = marked.is_some();
    let mut text = marked.unwrap_or_else(|| sql.to_string());
    // Whose each body is that is put in: by the statement's marks, or by some
    // that are read here alone.
    let own_marks = (asked.is_none() && caller.is_some())
        .then(|| crate::core::rql::sequence_rights::Asked::of(database, caller.unwrap_or_default(), Vec::new()));
    let marks = asked.or(own_marks.as_deref());
    for _ in 0..MAX_DEPTH {
        // A name with a mark on it is the function's, called in a body whose
        // calls are another's ([`lent_calls`]).
        let marked = |n: &str| -> Option<(String, String)> {
            let (name, mark) = n.rsplit_once(LENT)?;
            marks?.lent(mark).then(|| (name.to_string(), mark.to_string()))
        };
        let plain = |n: &str| is_known(database, n);
        let known = |n: &str| plain(n) || marked(n).is_some();
        // The routine of a call's name, and whether it has such a mark.
        let named = |n: &str| -> Option<(String, bool)> {
            let (name, lent) = marked(n).map(|(name, _)| (name, true)).or_else(|| plain(n).then(|| (n.to_string(), false)))?;
            Some((unmarked(&name).0.to_string(), lent))
        };
        let found = calls_in(&text, &known);
        let found = Box::pin(of_routines(database, found, tx)).await?;
        // The outermost calls this pass: one inside another's arguments is
        // put into that body and inlined by the next.
        let calls: Vec<(Call, Option<String>)> = found
            .iter()
            .filter(|c| !found.iter().any(|o| o.span != c.span && o.span.start <= c.span.start && c.span.end <= o.span.end))
            .map(|c| {
                let (name, mark) = marked(&c.name).map_or_else(|| (c.name.clone(), None), |(name, mark)| (name, Some(mark)));
                let name = unmarked(&name).0.to_string();
                (Call { span: c.span.clone(), name, args: c.args.clone(), at: c.at.clone(), of_a_routine: c.of_a_routine }, mark)
            })
            .collect();
        if calls.is_empty() {
            return Ok(changed.then_some(text));
        }
        // The set-returning calls in a FROM list, by where they start.
        let from_items: Vec<(usize, bool)> = crate::core::rql::lock_set::function_references(&text)
            .into_iter()
            .map(|r| (r.span.start, r.aliased))
            .collect();
        let mut replaced: Vec<(std::ops::Range<usize>, String)> = Vec::new();
        // The relations read by the bodies told from the text.
        let mut brought: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut scope: Option<Scope<'_>> = None;
        for (call, mark) in &calls {
            if !cache.contains_key(&call.name) {
                let found = load(database, Some(&call.name), tx).await.map_err(|e| ("XX000", e))?;
                cache.insert(call.name.clone(), found);
            }
            let routines = &cache[&call.name];
            // (One of the engine's names is here for a routine it is a call of.)
            let Some(routine) = called_one(routines, call.args.len()) else {
                // (No function's: its error is to name it as it was written.)
                if let Some(mark) = mark {
                    replaced.push((call.span.clone(), text[call.span.clone()].replacen(&format!("{LENT}{mark}"), "", 1)));
                }
                continue;
            };
            if acl.is_none() {
                acl = Some(crate::core::rql::privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?);
            }
            let rows = acl.as_deref().map(Vec::as_slice).unwrap_or_default();
            let key = crate::core::rql::routine_rights::key_for(rows, routine);
            let definer = crate::core::rql::privileges::is_definer(rows, &key);
            if invokers_only && definer {
                continue;
            }
            if let Some(role) = role {
                if !crate::core::rql::privileges::may_execute(rows, role, &key) {
                    return Err(("42501", format!("permission denied for function {}", routine.name)));
                }
            }
            // Its body's calls are its owner's, or those of who the body that
            // calls it runs as.
            let callers: &[String] = if mark.is_some() { &[] } else { writers };
            let mark = match marks {
                Some(marks) if definer => {
                    let owner = crate::core::rql::privileges::owner_of(rows, &key);
                    let asked_of = match owner {
                        Some(owner) => (!crate::auth::lookup_role_in(database, owner, tx).await.is_some_and(|r| r.is_superuser)).then_some(owner),
                        None => None,
                    };
                    Some(marks.lend(asked_of))
                }
                _ => mark.clone(),
            };
            // The marks are put in its body as it is written out
            // (`plain_body`): a call in one of its strings is none there.
            let plainly;
            let routine = if routine.language != crate::core::js::LANGUAGE {
                plainly = Routine { body: plain_body(&routine.body)?, ..routine.clone() };
                &plainly
            } else {
                routine
            };
            // And those of the engine's names in it that its writer means by
            // routines of its own, or who runs it as itself: not the caller,
            // where the body that calls it reads with another's rights.
            let of_writers = body_of_its_writers(database, routine, callers, tx).await?;
            let routine = of_writers.as_ref().unwrap_or(routine);
            // Whether it reads with other rights than the caller's.
            let as_another = match (caller, marks, &mark) {
                (Some(caller), Some(marks), Some(mark)) => !marks.lent_by(mark, caller),
                _ => false,
            };
            let told_apart = apart || definer || mark.is_some();
            let lent;
            let routine = match mark {
                Some(mark) if routine.language != crate::core::js::LANGUAGE => {
                    let of_a_routine = |n: &str| {
                        let (name, of_its_writer) = unmarked(n);
                        plain(n) && (of_its_writer || !is_engines(name))
                    };
                    let body = lent_calls(&routine.body, &mark, &of_a_routine, asked.is_some());
                    lent = Routine { body, ..routine.clone() };
                    &lent
                }
                _ => routine,
            };
            if told_apart && let Some(body) = query_put_in(routine) {
                brought.extend(call_scope::relation_names(&body));
            }
            let of_itself = match told_apart {
                true => Box::pin(read_apart(database, &text, &mut scope, &mut views, routine, tx)).await?,
                false => None,
            };
            let routine = of_itself.as_ref().unwrap_or(routine);
            let bound = match as_another {
                true => Box::pin(bound_arguments(database, &text, &mut scope, &mut views, call, routine, writers, &named, tx)).await?,
                false => None,
            };
            let from = from_items.iter().find(|(start, _)| *start == call.span.start);
            let text_for = match from {
                Some((_, aliased)) => {
                    let alias = if *aliased { "" } else { call.name.as_str() };
                    let mut written = FromCall::default();
                    if routine.language == crate::core::js::LANGUAGE {
                        if *aliased {
                            written.name = alias_after(&text, call.span.end);
                        }
                        // `RETURNS SETOF <table>`: a row has the table's columns.
                        if routine.returns_set
                            && let Some(view) = database.schema_view(&routine.return_type)
                        {
                            let mut fields: Vec<_> = view
                                .schema()
                                .fields
                                .iter()
                                .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
                                .collect();
                            fields.sort_by_key(|f| f.write_order);
                            written.table_columns = Some(
                                fields
                                    .iter()
                                    .map(|f| {
                                        let ty = if f.db_type == crate::core::db_type::DbType::JSONB {
                                            "jsonb"
                                        } else {
                                            crate::core::value_codec::pg_input_type_name(&f.db_type)
                                        };
                                        (f.name.clone(), ty.to_string())
                                    })
                                    .collect(),
                            );
                        }
                    }
                    let bound = bound.unwrap_or_else(|| Bound { args: call.args.clone(), ..Bound::default() });
                    // (`LATERAL f(t.a)` says so itself.)
                    let before = text[..call.span.start].trim_end().as_bytes();
                    written.lateral = bound.lateral && !before.len().checked_sub(7).is_some_and(|at| before[at..].eq_ignore_ascii_case(b"LATERAL"));
                    written.taken = bound.taken;
                    call_text(routine, &bound.args, true, alias, &written)?
                }
                None => {
                    let bound = match bound {
                        Some(bound) => bound,
                        None => Bound { args: outer_qualified_args(database, &text, call, routine)?, ..Bound::default() },
                    };
                    call_text(routine, &bound.args, false, "", &FromCall { taken: bound.taken, ..FromCall::default() })?
                }
            };
            // A whole select-list item is named after the function, as
            // PostgreSQL names it; the inlined body would be named after its
            // cast (`int4`).
            let text_for = match from {
                None if bare_select_item(&text, &call.span) => format!("{text_for} AS {}", crate::core::rql::views::quote_ident(&call.name)),
                _ => text_for,
            };
            replaced.push((call.span.clone(), text_for));
        }
        drop(scope);
        if replaced.is_empty() {
            return Ok(changed.then_some(text));
        }
        // A body names the relations of the catalogue: an item of the
        // caller's WITH called as one of them would stand in for it.
        if let Some(renamed) = crate::core::rql::policies::with_items_renamed(&text, &brought)? {
            text = renamed;
            changed = true;
            continue;
        }
        replaced.sort_by_key(|(span, _)| std::cmp::Reverse(span.start));
        for (span, value) in replaced {
            text.replace_range(span, &value);
        }
        changed = true;
    }
    Err(("54001", "stack depth limit exceeded: a function calls itself".to_string()))
}

/// A procedure's statements with `args` put in for its parameters, for
/// `CALL`.
pub fn procedure_statements(routine: &Routine, args: &[String]) -> Result<Vec<String>, Refusal> {
    if args.len() != routine.arg_types.len() {
        return Err(("42883", format!("procedure {}({} arguments) does not exist", routine.name, args.len())));
    }
    // A JavaScript procedure: its body run once, what it returns dropped.
    if routine.language == crate::core::js::LANGUAGE {
        if let Some(refusal) = crate::core::js::refusal() {
            return Err(refusal);
        }
        return Ok(vec![format!("SELECT ({}) IS NULL", js_call(routine, args, false))]);
    }
    if routine.language != "sql" {
        return Err(("0A000", format!("procedure {}: only LANGUAGE sql and javascript procedures can be called yet", routine.name)));
    }
    Ok(crate::pgwire::split_statements(&substitute(&routine.body, routine, args)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create(sql: &str) -> Routine {
        match parse_routine_statement(sql).expect("a routine statement").expect("parses") {
            RoutineStatement::Create { routine, .. } => routine,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn routines_are_read() {
        let r = create("CREATE OR REPLACE FUNCTION public.add(a integer, b integer) RETURNS integer LANGUAGE sql IMMUTABLE AS $$ SELECT a + b $$");
        assert_eq!((r.name.as_str(), r.arg_names.clone(), r.arg_types.clone()), ("add", vec!["a".into(), "b".into()], vec!["integer".into(), "integer".into()]));
        assert_eq!((r.return_type.as_str(), r.language.as_str(), r.body.as_str()), ("integer", "sql", "SELECT a + b"));
        let r = create("CREATE FUNCTION f(int, text) RETURNS SETOF t AS 'SELECT * FROM t WHERE id = $1' LANGUAGE sql");
        assert_eq!((r.arg_names.clone(), r.returns_set, r.body.as_str()), (vec![String::new(), String::new()], true, "SELECT * FROM t WHERE id = $1"));
        let r = create("CREATE FUNCTION g(x double precision) RETURNS double precision RETURN x * 2");
        assert_eq!((r.arg_types[0].as_str(), r.body.as_str()), ("double precision", "SELECT x * 2"));
        let r = create("CREATE FUNCTION tr() RETURNS trigger AS $body$ BEGIN NEW.at := now(); RETURN NEW; END; $body$ LANGUAGE plpgsql");
        assert_eq!((r.return_type.as_str(), r.language.as_str()), ("trigger", "plpgsql"));
        assert_eq!(
            parse_routine_statement("DROP FUNCTION IF EXISTS add(int, int), f CASCADE").unwrap().unwrap(),
            RoutineStatement::Drop { kind: RoutineKind::Function, targets: vec![("add".into(), Some(2)), ("f".into(), None)], if_exists: true }
        );
        assert_eq!(
            parse_routine_statement("CALL p(1, 'a, b')").unwrap().unwrap(),
            RoutineStatement::Call { name: "p".into(), args: vec!["1".into(), "'a, b'".into()] }
        );
        assert!(parse_routine_statement("CREATE FUNCTION f() RETURNS int AS 'x' LANGUAGE c").unwrap().is_err());
        assert!(parse_routine_statement("CREATE TABLE f (a INT)").is_none());
        // Without a name none is made; one that is kept so can be dropped.
        for sql in [
            "CREATE FUNCTION \"\"(a int) RETURNS int LANGUAGE sql AS 'SELECT 1'",
            "CREATE FUNCTION (a int, b int) RETURNS int LANGUAGE sql AS 'SELECT 1'",
            "CREATE OR REPLACE PROCEDURE \"\"() LANGUAGE sql AS 'SELECT 1'",
        ] {
            assert_eq!(parse_routine_statement(sql).unwrap().unwrap_err().0, "42601", "{sql}");
        }
        assert_eq!(
            parse_routine_statement("DROP FUNCTION \"\"(int)").unwrap().unwrap(),
            RoutineStatement::Drop { kind: RoutineKind::Function, targets: vec![(String::new(), Some(1))], if_exists: false }
        );
    }

    #[test]
    fn a_call_is_its_body_with_its_arguments() {
        let r = create("CREATE FUNCTION add(a integer, b integer) RETURNS integer LANGUAGE sql AS $$ SELECT a + b + $1 $$");
        assert_eq!(
            call_text(&r, &["x.a".into(), "2".into()], false, "", &FromCall::default()).unwrap(),
            "CAST((CAST((x.a) AS integer) + CAST((2) AS integer) + CAST((x.a) AS integer)) AS integer)"
        );
        let r = create("CREATE FUNCTION n() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM t'");
        assert_eq!(call_text(&r, &[], false, "", &FromCall::default()).unwrap(), "CAST((SELECT count(*) FROM t) AS bigint)");
        let r = create("CREATE FUNCTION d(v text) RETURNS text LANGUAGE plpgsql AS $$ BEGIN RETURN upper(v); END $$");
        assert_eq!(call_text(&r, &["'q'".into()], false, "", &FromCall::default()).unwrap(), "CAST((upper(CAST(('q') AS text))) AS text)");
        assert!(call_text(&r, &[], false, "", &FromCall::default()).is_err());
    }

    #[test]
    fn a_body_is_read_as_the_query_a_call_puts_in() {
        let r = create("CREATE FUNCTION g(a int) RETURNS SETOF int LANGUAGE sql AS 'SELECT id FROM t WHERE id > a OR id = $1;'");
        assert_eq!(
            query_put_in(&r).as_deref(),
            Some("SELECT id FROM t WHERE id > CAST((NULL) AS int) OR id = CAST((NULL) AS int)")
        );
        let r = create("CREATE FUNCTION g() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN (SELECT max(id) FROM t); END $$");
        assert_eq!(query_put_in(&r).as_deref(), Some("SELECT (SELECT max(id) FROM t)"));
        let r = create("CREATE FUNCTION g() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.a := 1; RETURN NEW; END $$");
        assert_eq!(query_put_in(&r), None);
    }

    #[test]
    fn a_body_is_put_in_with_standard_strings_and_no_comments() {
        let r = create("CREATE FUNCTION g(a text) RETURNS text LANGUAGE sql AS 'SELECT E''\\'' a'' || a /* '' a */ || $q$ a $q$; -- a'");
        let body = |a: &str| format!("''' a' || CAST(({a}) AS text)   || ' a '");
        assert_eq!(call_text(&r, &["x.b".into()], false, "", &FromCall::default()).unwrap(), format!("CAST(({}) AS text)", body("x.b")));
        assert_eq!(query_put_in(&r), Some(format!("SELECT {}", body("NULL"))));
        // A type is one whole piece of text.
        let mut r = create("CREATE FUNCTION g() RETURNS numeric(10, 2) LANGUAGE sql AS 'SELECT 1'");
        assert!(call_text(&r, &[], false, "", &FromCall::default()).is_ok());
        r.return_type = "text) || (text".to_string();
        assert_eq!(call_text(&r, &[], false, "", &FromCall::default()).unwrap_err().0, "42601");
    }

    #[test]
    fn the_calls_of_a_body_are_marked() {
        let marked = |body: &str| lent_calls(body, "m0", &|n: &str| n == "g", true);
        assert_eq!(
            marked("SELECT nextval('s'), pg_catalog.currval(lower('S')), setval('s', g(1)), setval('s', 2, false), 'nextval(1)'"),
            "SELECT nextval('s', '_lent_by_m0'), pg_catalog.currval(lower('S'), '_lent_by_m0'), \
             setval('s', g_lent_by_m0(1), true, '_lent_by_m0'), setval('s', 2, false, '_lent_by_m0'), 'nextval(1)'"
        );
        let body = "(setval('s', nextval('t'))), (SELECT nextval('s'))";
        assert_eq!(
            unlent_calls(&marked(body), &|mark: &str| mark == "m0", &[]),
            "(setval('s', nextval('t'), true)), (SELECT nextval('s'))"
        );
        assert_eq!(unlent_calls("nextval('s', '_lent_by_m1')", &|mark: &str| mark == "m0", &[]), "nextval('s', '_lent_by_m1')");
        let query = marked("SELECT nextval('s')");
        let whole = 0..query.len();
        assert_eq!(unlent_calls(&query, &|_: &str| true, &[whole]), query);
        assert_eq!(marked("SELECT public.g(1), \"g\"(2), t.g(3), h(4)"), "SELECT public.g_lent_by_m0(1) AS \"g\", \"g_lent_by_m0\"(2) AS \"g\", t.g(3), h(4)");
        // Its rows go by its name.
        assert_eq!(
            marked("SELECT h(g.a) FROM g(1), g(2) x WHERE g(3) = 1"),
            "SELECT h(g.a) FROM g_lent_by_m0(1) AS \"g\", g_lent_by_m0(2) x WHERE g_lent_by_m0(3) = 1"
        );
        // And by the name it was written with where that has a mark of its own.
        assert_eq!(
            lent_calls("SELECT g_of_its_writer(1), \"g_of_its_writer\"(2) + 1, g(3)", "m0", &|n: &str| unmarked(n).1, true),
            "SELECT g_of_its_writer_lent_by_m0(1) AS \"g\", \"g_of_its_writer_lent_by_m0\"(2) + 1, g(3)"
        );
        assert_eq!(lent_calls("SELECT nextval('s') + g(1)", "m0", &|n: &str| n == "g", false), "SELECT nextval('s') + g_lent_by_m0(1)");
    }

    #[test]
    fn calls_are_found_outside_literals() {
        let names = |n: &str| n == "f";
        let calls = calls_in("SELECT f(1, (2)), 'f(3)', t.f(4), public.f(5), \"f\"(6) FROM x", &names);
        assert_eq!(calls.iter().map(|c| c.of_a_routine).collect::<Vec<_>>(), [false, true, false]);
        let found: Vec<(String, Vec<String>)> = calls.into_iter().map(|c| (c.name, c.args)).collect();
        assert_eq!(found, [("f".into(), vec!["1".into(), "(2)".into()]), ("f".into(), vec!["5".into()]), ("f".into(), vec!["6".into()])]);
    }

    #[test]
    fn a_list_of_columns_is_no_call() {
        let found = |sql: &str| calls_in(sql, &|n: &str| ["sal", "hash", "range", "key"].contains(&n)).len();
        for sql in [
            "INSERT INTO sal (name) VALUES (1)",
            "INSERT INTO public.sal (name) VALUES (1)",
            "CREATE TABLE sal (id int, PRIMARY KEY (id))",
            "CREATE TABLE IF NOT EXISTS sal (id int)",
            "CREATE TABLE t (id int REFERENCES sal (id))",
            "CREATE TABLE t (id int) PARTITION BY RANGE (id)",
            "CREATE UNIQUE INDEX i ON sal (id)",
            "CREATE INDEX i ON t USING hash (id)",
        ] {
            assert_eq!(found(sql), 0, "{sql}");
        }
        for sql in ["SELECT sal(1)", "SELECT * FROM a JOIN b ON sal(a.x) = b.x", "SELECT 1 ORDER BY range(2)", "INSERT INTO t (a) VALUES (sal(1))"] {
            assert_eq!(found(sql), 1, "{sql}");
        }
    }

    #[test]
    fn a_word_of_the_grammar_is_no_call_where_it_is_one() {
        let found = |sql: &str| calls_in(sql, &|n: &str| ["filter", "zone", "conflict", "escape"].contains(&n)).len();
        for sql in [
            "SELECT count(*) FILTER (WHERE a > 0) FROM t",
            "SELECT now() AT TIME ZONE ('UTC')",
            "INSERT INTO t VALUES (1)ON CONFLICT (id) DO NOTHING",
            "SELECT a LIKE 'x' ESCAPE ('!'), b LIKE c ESCAPE ('!'), b LIKE $1 ESCAPE ('!'), b LIKE f(c) ESCAPE ('!')",
        ] {
            assert_eq!(found(sql), 0, "{sql}");
        }
        for sql in [
            "SELECT filter('q')",
            "SELECT a, zone('q')",
            "SELECT * FROM a JOIN b ON conflict(a.x) = b.x",
            "SELECT 1 WHERE a LIKE 'x' AND escape(b) = 'c'",
            "SELECT escape(b)",
            "SELECT a || escape(b)",
            "SELECT count(*), \"filter\"('q')",
            "SELECT 'é' , public.escape('q')",
        ] {
            assert_eq!(found(sql), 1, "{sql}");
        }
    }

    #[test]
    fn the_engines_names_are_told_from_others() {
        for name in ["lower", "now", "count", "coalesce", "in", "numeric", "pg_sleep", "generate_series", "rdb_index_check"] {
            assert!(is_engines(name), "{name}");
        }
        // Words of the grammar and the engine's additions.
        for name in [
            "current_date", "current_time", "current_timestamp", "localtime", "localtimestamp", "approx_count_distinct", "arg_max", "arg_min",
            "max_by", "min_by", "count_if", "quantile", "quantile_cont", "quantile_disc", "first", "last", "try_cast",
            "pg_stat_statements_reset", "get_lock", "release_lock", "is_free_lock", "release_all_locks",
        ] {
            assert!(is_engines(name), "{name}");
        }
        // Words PostgreSQL keeps from being a function's name.
        for name in ["both", "treat", "xmlelement", "json_table", "desc"] {
            assert!(is_engines(name), "{name}");
        }
        for name in ["greet", "initials", "rdb_mine", "Lower", "lower_of_its_writer", "search", "filter", "zone", "conflict", "escape", "isnull"] {
            assert!(!is_engines(name), "{name}");
        }
        // Nor does it answer these: words of the grammar that name a function
        // elsewhere, methods of an index, types that are not called.
        for name in [
            "binary", "brin", "btree", "by", "cube", "exclude", "gin", "gist", "halfvec", "hnsw", "ilike", "include", "is", "ivfflat", "join",
            "like", "materialized", "over", "overlaps", "rollup", "sets", "similar", "sparsevec", "spgist", "transaction", "vacuum", "vector",
            "verbose",
        ] {
            assert!(!is_engines(name), "{name}");
        }
        assert_eq!(unmarked("lower_of_its_writer"), ("lower", true));
        assert_eq!(unmarked("lower"), ("lower", false));
        assert_eq!(unmarked(OF_ITS_WRITER), (OF_ITS_WRITER, false));
        let sql = "SELECT lower(a), public.lower('lower(b)'), \"lower\"(c), t.lower(d)";
        let put = calls_in(sql, &|n: &str| n == "lower").iter().map(|c| (name_end(sql, c), OF_ITS_WRITER.to_string())).collect();
        assert_eq!(
            with_put_in(sql, put),
            "SELECT lower_of_its_writer(a), public.lower_of_its_writer('lower(b)'), \"lower_of_its_writer\"(c), t.lower(d)"
        );
    }

    /// The same words where their own syntax is, and where it is not.
    #[test]
    fn a_word_that_may_name_a_function_is_syntax_in_its_place() {
        let names = [
            "binary", "btree", "by", "cube", "exclude", "gin", "gist", "ilike", "include", "is", "join", "like", "materialized", "over",
            "overlaps", "rollup", "sets", "vacuum", "vector", "verbose",
        ];
        let found = |sql: &str| calls_in(sql, &|n: &str| names.contains(&n)).len();
        for sql in [
            "SELECT a FROM t GROUP BY (a) ORDER BY (a)",
            "SELECT row_number() OVER (PARTITION BY (a) ORDER BY (b)) FROM t",
            "CREATE TABLE t (a int) PARTITION BY (a)",
            "SELECT * FROM t JOIN (SELECT 1) q ON true",
            "SELECT * FROM t x JOIN (SELECT 1) q ON x.a = 1 LEFT JOIN (SELECT 2) r ON true CROSS JOIN (SELECT 3) s",
            "SELECT * FROM t JOIN u USING (a) JOIN (SELECT 1) q ON (t.a = 2) JOIN (SELECT 1) r ON true",
            "SELECT 1 FROM t WHERE a LIKE ('x') OR a NOT LIKE ('x') OR (a) NOT ILIKE ('x') OR f(a) LIKE ('y') OR 'b' ILIKE ('x')",
            "SELECT (a, b) OVERLAPS (c, d) FROM t",
            "SELECT a FROM t GROUP BY GROUPING SETS ((a), ()), CUBE (a), ROLLUP (a)",
            "WITH q AS MATERIALIZED (SELECT 1), r AS NOT MATERIALIZED (SELECT 2) SELECT 1",
            "CREATE INDEX i ON t USING btree (a) INCLUDE (b)",
            "CREATE TABLE t (a int, EXCLUDE USING gist (a WITH =), EXCLUDE (a WITH =), CONSTRAINT c EXCLUDE (a WITH =))",
            "VACUUM (ANALYZE) t",
            "VACUUM VERBOSE t (a)",
            "EXPLAIN VERBOSE (SELECT 1)",
            "EXPLAIN ANALYZE VERBOSE (SELECT 1)",
            "CREATE TABLE t (a int, b vector(3), c binary(16))",
            "ALTER TABLE t ADD COLUMN IF NOT EXISTS b vector(3)",
            "CREATE DOMAIN d vector(3)",
            "SELECT '[1]'::vector(1), CAST(a AS vector(3)) FROM t",
        ] {
            assert_eq!(found(sql), 0, "{sql}");
        }
        for name in names {
            for sql in [
                format!("SELECT {name}('q')"),
                format!("SELECT a, {name}(b) FROM t WHERE {name}(b) = 'c' AND NOT {name}(b)"),
                format!("SELECT 'a' || {name}(b)  FROM t"),
                format!("SELECT * FROM a JOIN b ON {name}(a.x) = b.x"),
            ] {
                let calls = sql.matches(&format!("{name}(")).count();
                assert_eq!(found(&sql), calls, "{sql}");
            }
        }
    }

    /// `IN (…)` and the name before a column list were taken for calls of
    /// functions of those names.
    #[test]
    fn syntax_before_a_parenthesis_is_no_call() {
        let every = |_: &str| true;
        let called = |sql: &str| -> Vec<String> { calls_in(sql, &every).into_iter().map(|c| c.name).collect() };
        assert!(called("SELECT a FROM x WHERE a IN (1, 2)").is_empty());
        assert!(called("CREATE INDEX IF NOT EXISTS i ON \"t\" (\"a\")").is_empty());
        assert!(called("INSERT INTO public.t (a) VALUES (1) ON CONFLICT (a) DO NOTHING").is_empty());
        assert_eq!(called("INSERT INTO t (a) VALUES (f(1), left('ab', 1))"), ["f", "left"]);
        assert_eq!(called("CREATE INDEX i ON t (f(a))"), ["f"]);
        assert_eq!(called("SELECT \"in\"(1), f(2) AS b FROM g(3) AS h (c)"), ["in", "f", "g"]);
        let of_a_routine = |sql: &str| calls_in(sql, &every).iter().map(|c| c.of_a_routine).collect::<Vec<_>>();
        assert_eq!(of_a_routine("SELECT \"in\"(1), \"lower\"('A'), \"varchar\"(5), both(1), public.both(1)"), [true, false, false, false, true]);
    }
}

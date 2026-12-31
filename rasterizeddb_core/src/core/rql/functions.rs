//! `CREATE FUNCTION`, `CREATE PROCEDURE`, `CALL`, and how a call is run.
//!
//! # Storage
//!
//! A routine is a row of the system table [`FUNCTION_TABLE`], written in the
//! statement's transaction as a view's is (`rql::views`). Routines are told
//! apart by name and argument count; `CREATE OR REPLACE` replaces the one
//! with the same count. What a release before 1.3.0 has no column for (the
//! defaults, `VARIADIC`, a function's `OUT` parameters) follows the language
//! in its column ([`Routine::language_code`]).
//!
//! # Parameters
//!
//! A call is written out in full first ([`named_calls`]): arguments given by
//! name in their places, defaults for those left out, and what a `VARIADIC`
//! parameter gathers as `VARIADIC <array>`. Whatever reads a call after that
//! finds its function by the number of arguments.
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
//! caller's transaction, or in one of its own; a PL/pgSQL one's is run by
//! `pgwire::trigger_exec`. What its `OUT` and `INOUT` parameters end with is
//! the one row the `CALL` answers.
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
use crate::core::rql::call_scope::{self, Bound, Put, Scope};
use crate::core::rql::domains::{self, Domain};
use crate::core::rql::views::{ViewDef, ViewKind};

/// The system table routines are kept in.
pub const FUNCTION_TABLE: &str = "__rdb_functions";

const FUNCTION_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_functions (id TEXT PRIMARY KEY, name TEXT NOT NULL, \
     kind TEXT NOT NULL, arg_names TEXT NOT NULL, arg_types TEXT NOT NULL, return_type TEXT NOT NULL, \
     returns_set BOOLEAN NOT NULL, language TEXT NOT NULL, body TEXT NOT NULL)";

/// How deep calls may nest before inlining stops (a function calling
/// itself is refused here, as an infinite expansion).
const MAX_DEPTH: usize = 32;

/// Begins each entry of [`Routine::language_code`] that is no setting.
const MORE: char = '\u{2}';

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

/// A parameter of a function that has `OUT` ones, as it is declared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Declared {
    /// `i` in, `o` out, `b` both, `v` variadic. `r` for an output that is no
    /// variable of the body (`rql::run_form`): it only names a column.
    pub mode: char,
    pub name: String,
    pub ty: String,
}

/// What PostgreSQL plans a call by. Nothing here reads it: it is kept for the
/// catalogues and a dump. A number is as `real` prints it, and `None` is the
/// default (100 for a call, 1000 for the rows of a set).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Planning {
    pub cost: Option<String>,
    pub rows: Option<String>,
    /// `s` safe, `r` restricted; unsafe when it is neither.
    pub parallel: Option<char>,
    pub leakproof: bool,
}

impl Planning {
    /// Takes the clause `word`, in capitals, with its `value`.
    pub(crate) fn set(&mut self, word: &str, value: &str) -> Result<(), Refusal> {
        match word {
            "PARALLEL" => {
                self.parallel = match value.to_ascii_lowercase().as_str() {
                    "safe" => Some('s'),
                    "restricted" => Some('r'),
                    "unsafe" => None,
                    _ => return Err(("42601", "parameter \"parallel\" must be SAFE, RESTRICTED, or UNSAFE".to_string())),
                };
            }
            "COST" | "ROWS" => {
                let number = value.parse::<f32>().ok().filter(|n| n.is_finite());
                let number = number.ok_or_else(|| ("42601", format!("syntax error at or near \"{value}\"")))?;
                if number <= 0.0 {
                    return Err(("22023", format!("{word} must be positive")));
                }
                let (kept, default) = if word == "COST" { (&mut self.cost, 100.0) } else { (&mut self.rows, 1000.0) };
                *kept = (number != default).then(|| number.to_string());
            }
            _ => self.leakproof = value != "NOT",
        }
        Ok(())
    }

    /// As [`Routine::kind_code`] keeps it: in capitals, for the attributes
    /// before it are found by their letter.
    fn code(&self) -> String {
        let mut code = String::new();
        for (letter, number) in [('C', &self.cost), ('R', &self.rows)] {
            if let Some(number) = number {
                code.push(letter);
                code.push_str(number);
            }
        }
        if let Some(parallel) = self.parallel {
            code.push('P');
            code.push(parallel.to_ascii_uppercase());
        }
        if self.leakproof {
            code.push('L');
        }
        code
    }

    fn read(attributes: &str) -> Planning {
        let mut planning = Planning::default();
        let mut rest = attributes;
        while let Some(letter) = rest.chars().next() {
            rest = &rest[letter.len_utf8()..];
            let number = rest.len() - rest.trim_start_matches(|c: char| c.is_ascii_digit() || c == '.').len();
            match letter {
                'C' => planning.cost = Some(rest[..number].to_string()),
                'R' => planning.rows = Some(rest[..number].to_string()),
                'P' => {
                    planning.parallel = rest.chars().next().map(|c| c.to_ascii_lowercase());
                    rest = rest.get(1..).unwrap_or_default();
                }
                'L' => planning.leakproof = true,
                _ => {}
            }
            if matches!(letter, 'C' | 'R') {
                rest = &rest[number..];
            }
        }
        planning
    }
}

/// A stored routine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Routine {
    pub name: String,
    pub kind: RoutineKind,
    /// The name of each parameter a call gives a value for, "" when it has
    /// none (`$n` only): a function's `OUT` ones are in `declared` alone, a
    /// procedure's are here, for a `CALL` writes something in their places.
    pub arg_names: Vec<String>,
    pub arg_types: Vec<String>,
    /// How each parameter of a procedure is passed: `i` in, `o` out, `b`
    /// both. Empty when all are `IN`, and for a function.
    pub arg_modes: String,
    /// The defaults of the last parameters, as they are written.
    pub arg_defaults: Vec<String>,
    /// Whether the last parameter is `VARIADIC`: an array of what is given.
    pub variadic: bool,
    /// Every parameter in the order it is declared, for a function that has
    /// `OUT` ones; empty for any other routine.
    pub declared: Vec<Declared>,
    /// The declared type. `table(…)` for `RETURNS TABLE`, and for several
    /// `OUT` parameters.
    pub return_type: String,
    pub returns_set: bool,
    pub language: String,
    /// Without the spaces and lines around it.
    pub body: String,
    /// Those before the body and after it, as it was written.
    pub around: (String, String),
    /// `STRICT` / `RETURNS NULL ON NULL INPUT`.
    pub strict: bool,
    /// `i` immutable, `s` stable, `v` volatile (the default).
    pub volatility: char,
    /// The enum types and domains its declaration names, and those a domain
    /// among them is over, as they are when it is read ([`load`]). A call
    /// casts to what they are kept as ([`cast_as`]).
    pub types: std::sync::Arc<Vec<Domain>>,
    /// The settings it runs under, each `name=value`
    /// (`rql::routine_settings`); of a statement just read, a name alone for
    /// `FROM CURRENT`.
    pub settings: Vec<String>,
    pub planning: Planning,
    /// The name this one is called by where its own does not tell it from the
    /// others of the name (`overloads`), "" for its own.
    pub(crate) called: String,
    /// The key of its row where that is not its name and the number of its
    /// parameters: another function has that one.
    pub(crate) row: String,
    /// Whether another of its name has as many parameters.
    pub(crate) several: bool,
}

impl Routine {
    /// The language as the `language` column keeps it, the settings after it,
    /// and what else its parameters have ([`MORE`]). A release from before
    /// them knows no such language, and does not run the body without them.
    fn language_code(&self) -> String {
        let defaults = self.arg_defaults.iter().map(|d| format!("{MORE}d{d}"));
        let variadic = self.variadic.then(|| format!("{MORE}v"));
        let declared = self.declared.iter().map(|p| format!("{MORE}p{}{}\u{3}{}", p.mode, p.name, p.ty));
        // (That release takes a call for the first with its number of them.)
        let several = self.several.then(|| format!("{MORE}o"));
        let kept: Vec<String> =
            std::iter::once(self.language.clone()).chain(self.settings.iter().cloned()).chain(defaults).chain(variadic).chain(declared).chain(several).collect();
        kept.join("\u{1}")
    }

    /// Takes what [`Self::language_code`] wrote after the settings out of them.
    fn read_more(&mut self) {
        let (more, settings): (Vec<String>, Vec<String>) = std::mem::take(&mut self.settings).into_iter().partition(|s| s.starts_with(MORE));
        self.settings = settings;
        for entry in more {
            let mut rest = entry[MORE.len_utf8()..].chars();
            match rest.next() {
                Some('d') => self.arg_defaults.push(rest.as_str().to_string()),
                Some('v') => self.variadic = true,
                Some('o') => self.several = true,
                Some('p') => {
                    let mode = rest.next().unwrap_or('i');
                    let (name, ty) = rest.as_str().split_once('\u{3}').unwrap_or(("", rest.as_str()));
                    self.declared.push(Declared { mode, name: name.to_string(), ty: ty.to_string() });
                }
                _ => {}
            }
        }
    }

    /// A function's `OUT` and `INOUT` parameters, each with a name.
    pub(crate) fn out_columns(&self) -> Vec<(char, String, String)> {
        let outs = self.declared.iter().filter(|p| matches!(p.mode, 'o' | 'b' | 'r'));
        outs.enumerate()
            .map(|(n, p)| {
                let name = if p.name.is_empty() { format!("column{}", n + 1) } else { p.name.clone() };
                (p.mode, name, p.ty.clone())
            })
            .collect()
    }

    /// Those that are variables of its body, which it answers with.
    pub(crate) fn out_variables(&self) -> Vec<(String, String)> {
        self.out_columns().into_iter().filter(|(mode, ..)| *mode != 'r').map(|(_, name, ty)| (name, ty)).collect()
    }

    /// Where the parameter `n` a call gives is declared, `OUT` ones counted.
    pub(crate) fn declared_place(&self, n: usize) -> usize {
        // (A body `run_form` wrote has them by the place a call gives.)
        if self.declared.iter().any(|p| p.mode == 'r') {
            return n;
        }
        self.declared.iter().enumerate().filter(|(_, p)| matches!(p.mode, 'i' | 'b' | 'v')).nth(n).map_or(n, |(at, _)| at)
    }

    /// What it returns, as a message says it.
    pub(crate) fn returns(&self) -> &str {
        if self.declared.is_empty() || !self.return_type.starts_with("table(") { &self.return_type } else { "record" }
    }

    /// Whether a call may give it `args` arguments.
    pub(crate) fn takes(&self, args: usize) -> bool {
        let most = self.arg_types.len();
        args + self.left_out() >= most && (args <= most || self.variadic)
    }

    /// The number of parameters a call may leave out.
    fn left_out(&self) -> usize {
        self.arg_defaults.len()
    }

    /// Whether it reads the caller's temporary relations after the permanent
    /// ones of their names.
    pub(crate) fn temporaries_last(&self) -> bool {
        super::routine_settings::temporaries_last(&self.settings)
    }

    /// Whether its body answers by its own settings, and is run for that and
    /// not put into the statement that calls it.
    pub(crate) fn runs_under_settings(&self) -> bool {
        self.language != crate::core::js::LANGUAGE && super::routine_settings::tell_in(&self.settings, &self.body)
    }

    /// The body as it was written.
    pub(crate) fn source(&self) -> String {
        format!("{}{}{}", self.around.0, self.body, self.around.1)
    }

    /// The body to be run, the lines counted as they were written.
    pub(crate) fn parse_to_run(&self) -> Result<super::triggers::PlBlock, Refusal> {
        let before = self.around.0.bytes().filter(|b| *b == b'\n').count();
        let mut block = super::triggers::parse_to_run(&format!("{}{}", "\n".repeat(before), self.body))?;
        for (_, ty, _) in block.declarations.iter_mut().filter(|(_, ty, _)| ty == super::plpgsql_statements::RESULT) {
            *ty = self.return_type.clone();
        }
        Ok(block)
    }

    /// [`Self::parse_to_run`], kept for the next call: a statement runs a body
    /// for each of its rows.
    pub(crate) fn body_to_run(&self) -> Result<std::sync::Arc<super::triggers::PlBlock>, Refusal> {
        struct Read {
            before: String,
            body: String,
            returns: String,
            block: std::sync::Arc<super::triggers::PlBlock>,
        }
        /// How many are kept, and the longest of them.
        const MOST: usize = 64;
        const LONGEST: usize = 64 << 10;
        static READ: std::sync::Mutex<Vec<Read>> = std::sync::Mutex::new(Vec::new());
        let known = |read: &Read| read.body == self.body && read.returns == self.return_type && read.before == self.around.0;
        if let Some(read) = READ.lock().unwrap_or_else(|e| e.into_inner()).iter().find(|read| known(read)) {
            return Ok(read.block.clone());
        }
        let block = std::sync::Arc::new(self.parse_to_run()?);
        if self.body.len() + self.around.0.len() <= LONGEST {
            let read = Read { before: self.around.0.clone(), body: self.body.clone(), returns: self.return_type.clone(), block: block.clone() };
            let mut kept = READ.lock().unwrap_or_else(|e| e.into_inner());
            if kept.len() >= MOST {
                kept.remove(0);
            }
            kept.push(read);
        }
        Ok(block)
    }

    /// The kind and the attributes as the `kind` column keeps them: `f` or
    /// `p`, then `s` for strict and the volatility when it is not the
    /// default, and what it is planned by ([`Planning::code`]), then after a
    /// `~` what is around the body ([`spaces_code`]),
    /// then after a `#` the parameters' modes, `n` for in, when one
    /// is not `IN`. A row written before the attributes were kept reads as a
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
        code.push_str(&self.planning.code());
        let (before, after) = &self.around;
        if !(before.is_empty() && after.is_empty()) && before.len() + after.len() <= MOST_AROUND {
            code.push_str(&format!("~{}|{}", spaces_code(before), spaces_code(after)));
        }
        if !self.arg_modes.is_empty() {
            code.push('#');
            // (`i` is the attribute above to a release that knows no modes.)
            code.push_str(&self.arg_modes.replace('i', "n"));
        }
        code
    }

    /// Whether parameter `n` is `OUT` alone: a call gives it no value.
    pub fn is_out(&self, n: usize) -> bool {
        self.arg_modes.as_bytes().get(n) == Some(&b'o')
    }

    /// Whether it takes or gives a value of the enum type or domain `name`,
    /// or an array of them.
    pub(crate) fn declared_with(&self, name: &str) -> bool {
        let columns = self.table_columns().ok().flatten().unwrap_or_default();
        self.arg_types.iter().chain(std::iter::once(&self.return_type)).chain(columns.iter().map(|(_, ty)| ty)).any(|ty| type_name(ty) == name)
    }

    /// The parameters a call answers with, `OUT` and `INOUT`, by position.
    pub fn outputs(&self) -> Vec<usize> {
        self.arg_modes.bytes().enumerate().filter(|(_, mode)| *mode != b'i').map(|(n, _)| n).collect()
    }

    /// The row a `CALL` answers with, as the query that gives it: `value` of
    /// the first, the second, … of [`Self::outputs`], each at its type.
    pub fn output_row(&self, value: &dyn Fn(usize) -> String) -> Result<String, Refusal> {
        let mut columns = Vec::new();
        for (nth, n) in self.outputs().into_iter().enumerate() {
            let name = match &self.arg_names[n] {
                name if name.is_empty() => format!("column{}", nth + 1),
                name => name.clone(),
            };
            let cast = cast_as(self, &value(nth), &self.arg_types[n])?;
            columns.push(format!("{cast} AS {}", crate::core::rql::views::quote_ident(&name)));
        }
        Ok(format!("SELECT {}", columns.join(", ")))
    }

    /// The columns of `RETURNS TABLE (…)` or of several `OUT` parameters,
    /// each with its type.
    pub(crate) fn table_columns(&self) -> Result<Option<Vec<(String, String)>>, Refusal> {
        let Some(list) = self.return_type.strip_prefix("table(") else { return Ok(None) };
        let list = parameters(list.strip_suffix(')').unwrap_or(list))?;
        Ok(Some(list.names.into_iter().zip(list.types).collect()))
    }

    /// Whether a call may give more than one plain value: a set, or a row.
    fn may_give_rows(&self) -> bool {
        self.kind == RoutineKind::Function && (self.returns_set || self.return_type == "record" || self.may_give_a_row())
    }

    /// Whether it may return a table's row: its type is none of the engine's.
    /// (Or it is a type of the user's, which is told where it is called.)
    fn may_give_a_row(&self) -> bool {
        !matches!(self.return_type.as_str(), "" | "void" | "trigger" | "record")
            && crate::core::rql::expr::cast_target(&self.return_type).is_none()
    }

    /// Whether it returns a row of a table.
    pub(super) fn returns_a_table_row(&self, database: &Database) -> bool {
        self.may_give_a_row() && database.schema_view(&self.return_type).is_some()
    }

    /// The refusal of a call that is put into its statement, of a routine
    /// whose body answers by its own settings.
    fn settings_refusal(&self) -> Option<Refusal> {
        self.runs_under_settings().then(|| {
            let message = format!(
                "function {}: one with settings of its own (SET) is run where the call stands by itself: not where an \
                 argument reads a column, nor in what a table keeps",
                self.name
            );
            ("0A000", message)
        })
    }

    /// The key a routine is stored under: its name and argument count, the
    /// types after them where another function has that.
    fn id(&self) -> String {
        if self.row.is_empty() { format!("{}/{}", self.name, self.arg_types.len()) } else { self.row.clone() }
    }

    /// Gives it a key that none of `others`, those of its name, has.
    pub(crate) fn key_beside(&mut self, others: &[Routine]) {
        self.row = String::new();
        let own = self.id();
        if others.iter().any(|r| r.id() == own) {
            self.row = format!("{own}:{}", super::overloads::printed(&self.arg_types).join(","));
        }
    }

    /// Whether `other`, of its name, takes the same types: the same function.
    pub(crate) fn same_types(&self, other: &Routine) -> bool {
        self.input_types() == other.input_types()
    }

    /// Whether it is named by the types `named` ([`signature_types`]).
    pub(crate) fn is_of(&self, named: &[String]) -> bool {
        self.input_types() == named || super::overloads::printed(&self.arg_types) == named
    }

    /// The types it is known by, as they are printed: a procedure's `OUT`
    /// ones are not of them.
    pub(crate) fn input_types(&self) -> Vec<String> {
        let given: Vec<String> = (0..self.arg_types.len()).filter(|n| !self.is_out(*n)).map(|n| self.arg_types[n].clone()).collect();
        super::overloads::printed(&given)
    }

    /// The name a call of it has in a statement that is being read.
    pub(crate) fn called_as(&self) -> &str {
        if self.called.is_empty() { &self.name } else { &self.called }
    }
}

/// The most spaces and lines around a body that are kept.
const MOST_AROUND: usize = 1024;

/// Blank `text` in capitals: a release that knows no such thing looks for the
/// small letters of the attributes there.
fn spaces_code(text: &str) -> String {
    text.chars()
        .filter_map(|c| match c {
            '\n' => Some('N'),
            '\r' => Some('R'),
            '\t' => Some('T'),
            ' ' => Some('_'),
            _ => None,
        })
        .collect()
}

fn spaces_of(code: &str) -> String {
    code.chars()
        .filter_map(|c| match c {
            'N' => Some('\n'),
            'R' => Some('\r'),
            'T' => Some('\t'),
            '_' => Some(' '),
            _ => None,
        })
        .collect()
}

/// A routine statement, parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutineStatement {
    /// `security_definer`: `SECURITY DEFINER`, kept as an ACL marker
    /// (`privileges::DEFINER`) rather than in the routine's row.
    Create { routine: Routine, or_replace: bool, security_definer: bool },
    /// Each by its name, and its types where they are written.
    Drop { kind: RoutineKind, targets: Vec<(String, Option<Vec<String>>)>, if_exists: bool, cascade: bool },
    Call { name: String, args: Vec<String> },
}

/// The names of the routines a database may hold, a superset, as
/// `views::ViewRegistry` keeps view names.
#[derive(Default)]
pub struct FunctionRegistry {
    /// Whether a call of the name may give more than one plain value.
    names: dashmap::DashMap<String, bool>,
    /// The names of those a call may give fewer or more arguments than there
    /// are parameters.
    uneven: dashmap::DashMap<String, ()>,
    /// The oids the functions of a name have or had, for `regproc` in the
    /// binary form.
    oids: dashmap::DashMap<String, Vec<i64>>,
    /// The parameters of the routines of a name, for the types of those a
    /// client's statement gives as `$n`.
    parameters: dashmap::DashMap<String, Vec<CallParameters>>,
    /// Whether one that returns `void` was among them.
    void: std::sync::atomic::AtomicBool,
    /// Whether one of a session's own (`pg_temp`) was among them.
    temporary: std::sync::atomic::AtomicBool,
    loaded_at: AtomicU64,
    /// Counts the writes of the catalogue, so a load that raced one is not
    /// kept for what the write made of it.
    generation: AtomicU64,
    /// The transactions that wrote it and may still be running: what is
    /// committed changes when one ends.
    pending: std::sync::Mutex<Vec<TxId>>,
}

/// The parameters a call of a routine gives values for.
#[derive(Clone)]
struct CallParameters {
    /// Each name, "" for one without, and the oid its value is described
    /// with, 0 for a type that has none here.
    each: Vec<(String, i64)>,
    left_out: usize,
    variadic: bool,
    /// The oid of the one value it gives, 0 for a row, none or an unknown
    /// type.
    result: i64,
    /// Whether it returns `void`.
    void: bool,
}

impl CallParameters {
    fn of(routine: &Routine) -> Self {
        let void = routine.return_type.trim().eq_ignore_ascii_case("void");
        // (A polymorphic one is as what it is given.)
        let oid = |ty: &String| match super::overloads::is_polymorphic(ty) {
            true => 0,
            false => crate::core::rql::catalog_model::type_oid_by_name(&base_type(&routine.types, ty)),
        };
        CallParameters {
            void,
            each: routine.arg_names.iter().cloned().zip(routine.arg_types.iter().map(oid)).collect(),
            left_out: routine.left_out(),
            variadic: routine.variadic,
            result: match routine.kind {
                RoutineKind::Function if !void => oid(&routine.return_type),
                _ => 0,
            },
        }
    }
}

impl FunctionRegistry {
    fn add(&self, routine: &Routine) {
        if routine.language == "plpgsql" && crate::core::sql_scan::contains_ignore_ascii_case(&routine.body, b"PG_CONTEXT") {
            super::plpgsql_statements::ASKS_CONTEXT.store(true, Ordering::Relaxed);
        }
        if super::temp_views::session_of(&routine.name).is_some() {
            self.temporary.store(true, Ordering::Relaxed);
        }
        let rows = routine.may_give_rows();
        self.names.entry(routine.name.clone()).and_modify(|r| *r |= rows).or_insert(rows);
        if routine.variadic || routine.left_out() > 0 {
            self.uneven.insert(routine.name.clone(), ());
        }
        let given = CallParameters::of(routine);
        if given.void {
            self.void.store(true, Ordering::Relaxed);
        }
        let mut parameters = self.parameters.entry(routine.name.clone()).or_default();
        let of = |p: &CallParameters| p.each.iter().map(|(_, oid)| *oid).collect::<Vec<i64>>();
        parameters.retain(|p| of(p) != of(&given));
        // Their calls are read for the types they give (`overloads`).
        let told_by_type = routine.several || super::overloads::takes_any_type(routine) || parameters.iter().any(|p| p.each.len() == given.each.len());
        parameters.push(given);
        drop(parameters);
        if told_by_type {
            self.uneven.insert(routine.name.clone(), ());
        }
        // (As they are read again from the catalogue, without their lengths.)
        let js = routine.language == crate::core::js::LANGUAGE;
        let types: Vec<String> = routine.arg_types.iter().map(|ty| if js { ty.clone() } else { without_lengths(ty) }).collect();
        let oid = crate::core::rql::catalog_model::routine_oid(&routine.name, &types);
        let mut oids = self.oids.entry(routine.name.clone()).or_default();
        if !oids.contains(&oid) {
            oids.push(oid);
        }
    }

    /// The oids of the functions called `name`, by what was read last; more
    /// than there are where one was dropped since.
    pub(crate) fn oids_of(&self, name: &str) -> Vec<i64> {
        self.oids.get(name).map(|oids| oids.value().clone()).unwrap_or_default()
    }

    /// The type of one argument of a call of `name` that has `args` of them:
    /// the one named `label`, or the one at `position`; `array` when it is
    /// written `VARIADIC`. `None` where the routines of the name, by what was
    /// read last, do not say one.
    pub(crate) fn argument_oid(&self, name: &str, args: usize, position: usize, label: Option<&str>, array: bool) -> Option<i64> {
        let routines = self.parameters.get(name)?;
        let mut found = None;
        for p in routines.iter() {
            let most = p.each.len();
            if args + p.left_out < most || args > most && !p.variadic {
                continue;
            }
            let oid = match label {
                Some(label) => match p.each.iter().find(|(n, _)| n == label) {
                    Some((_, oid)) => *oid,
                    None => continue,
                },
                None if p.variadic && !array && position + 1 >= most => {
                    let of = p.each.last()?.1;
                    crate::pg_params::array_element_oid(i32::try_from(of).ok()?)?.into()
                }
                None => p.each.get(position)?.1,
            };
            if oid == 0 || found.is_some_and(|f| f != oid) {
                return None;
            }
            found = Some(oid);
        }
        found
    }

    /// The type of what a call of `name` with `args` arguments gives, as
    /// [`Self::argument_oid`] knows theirs.
    pub(crate) fn result_oid(&self, name: &str, args: usize) -> Option<i64> {
        let routines = self.parameters.get(name)?;
        let called = |p: &&CallParameters| args + p.left_out >= p.each.len() && (args <= p.each.len() || p.variadic);
        let mut results = routines.iter().filter(called).map(|p| p.result);
        let first = results.next().filter(|oid| *oid != 0)?;
        results.all(|oid| oid == first).then_some(first)
    }

    /// Whether a call of `name` with `args` arguments returns `void`.
    pub(crate) fn is_void(&self, name: &str, args: usize) -> bool {
        let of = |p: &CallParameters| p.void && args + p.left_out >= p.each.len() && (args <= p.each.len() || p.variadic);
        self.parameters.get(name).is_some_and(|routines| routines.iter().any(of))
    }

    /// Whether any function returned `void` when they were read last.
    pub(crate) fn some_void(&self) -> bool {
        self.void.load(Ordering::Relaxed)
    }

    /// Knows `routine` by the name `overloads` gave it.
    pub(super) fn also_called(&self, routine: &Routine) {
        if !self.names.contains_key(routine.called_as()) {
            self.names.insert(routine.called_as().to_string(), routine.may_give_rows());
        }
    }

    /// Whether a routine may be meant by `name`, its own name or one of
    /// `overloads`': what is kept has those (`overloads::pinned`).
    pub(crate) fn holds(&self, name: &str) -> bool {
        let name = unmarked(name).0;
        self.names.contains_key(name) || {
            let own = super::overloads::own_name(name);
            own.len() < name.len() && self.names.contains_key(own)
        }
    }

    /// Whether a call by `name` may give more than one plain value.
    fn may_give_rows(&self, name: &str) -> bool {
        let name = unmarked(name).0;
        let of = |name: &str| self.names.get(name).map(|rows| *rows);
        of(name).or_else(|| of(super::overloads::own_name(name))).unwrap_or(false)
    }

    /// Notes a write of the catalogue by `tx`, or by a transaction of its
    /// own that has committed.
    fn wrote(&self, tx: Option<TxId>) {
        self.generation.fetch_add(1, Ordering::AcqRel);
        match tx {
            Some(tx) => {
                let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
                if !pending.contains(&tx) {
                    pending.push(tx);
                }
            }
            None => self.loaded_at.store(0, Ordering::Release),
        }
    }

    /// Takes the writers that have ended off the list, their functions to be
    /// read; answers whether one still running is of `tx`'s transaction.
    fn settle(&self, database: &Database, tx: Option<TxId>) -> bool {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if pending.is_empty() {
            return false;
        }
        let before = pending.len();
        pending.retain(|tx| database.transactions.outcome(*tx) == crate::core::mvcc::TxOutcome::InProgress);
        if pending.len() != before {
            self.generation.fetch_add(1, Ordering::AcqRel);
            self.loaded_at.store(0, Ordering::Release);
        }
        if pending.is_empty() {
            super::stored_calls::forget_own(database.id);
        }
        let transactions = &database.transactions;
        tx.is_some_and(|tx| {
            let root = transactions.top_level(tx);
            pending.iter().any(|p| transactions.top_level(*p) == root)
        })
    }

    /// Whether the functions are due to be read again.
    fn due(&self) -> bool {
        let loaded_at = self.loaded_at.load(Ordering::Acquire);
        loaded_at == 0 || now_ms().saturating_sub(loaded_at) >= RELOAD_AFTER_MS
    }

    /// The names there are that begin with `prefix`.
    pub(crate) fn beginning_with(&self, prefix: &str) -> Vec<String> {
        self.names.iter().filter(|name| name.key().starts_with(prefix)).map(|name| name.key().clone()).collect()
    }

    /// Whether `session` has functions of its own, in `pg_temp`; one it has
    /// dropped may count.
    pub(crate) fn any_of_session(&self, session: u64) -> bool {
        self.temporary.load(Ordering::Relaxed) && {
            let prefix = super::temp_views::real_name(session, "");
            self.names.iter().any(|name| name.key().starts_with(&prefix))
        }
    }

    /// Whether a routine may be named `name` (lowercased as [`ident`]
    /// reads an unquoted name): a superset, as the registry is.
    pub(crate) fn may_hold(&self, name: &str) -> bool {
        self.holds(name)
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

/// A type as written, or a list of columns with theirs, normalised for
/// comparison: lowercase, single spaces. A quoted name is kept to the letter.
fn type_text(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    let mut blank = false;
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            blank = true;
            i += 1;
            continue;
        }
        if std::mem::take(&mut blank) && !out.is_empty() {
            out.push(' ');
        }
        let end = if bytes[i] == b'"' {
            crate::core::sql_scan::quoted_end(bytes, i, b'"')
        } else {
            bytes[i..].iter().position(|b| b.is_ascii_whitespace() || *b == b'"').map_or(bytes.len(), |n| i + n)
        };
        let piece = &text[i..end];
        out.push_str(&if bytes[i] == b'"' { piece.to_string() } else { piece.to_ascii_lowercase() });
        i = end;
    }
    out
}

/// `ty`, a declared type or a list of columns with theirs ([`type_text`]),
/// without the lengths and precisions PostgreSQL does not keep for a function:
/// `numeric(5,1)` is `numeric`, and a `character(n)` a `bpchar`, whose value
/// is kept whole with its blanks.
fn without_lengths(ty: &str) -> String {
    const MEASURED: [&str; 12] = [
        "numeric", "decimal", "dec", "varchar", "varying", "bit", "varbit", "timestamp", "timestamptz", "time", "timetz", "interval",
    ];
    let bytes = ty.as_bytes();
    let mut out = String::with_capacity(ty.len());
    let (mut copied, mut i) = (0, 0);
    while i < bytes.len() {
        if bytes[i] == b'"' {
            i = crate::core::sql_scan::quoted_end(bytes, i, b'"').max(i + 1);
            continue;
        }
        if bytes[i] == b'(' {
            let before = ty[copied..i].trim_end();
            let word = before.rsplit(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '"').next().unwrap_or_default();
            if MEASURED.contains(&word)
                && let Some(close) = crate::core::sql_scan::matching_close(ty, i)
            {
                out.push_str(before);
                i = close + 1;
                copied = i;
                continue;
            }
        }
        i += 1;
    }
    out.push_str(&ty[copied..]);
    if out.contains("char") { characters_of_any_length(&out) } else { out }
}

/// `ty` with `character(n)`, `char`, `nchar` and `national character` as
/// `bpchar`: `char` alone is a length too, of one.
fn characters_of_any_length(ty: &str) -> String {
    let bytes = ty.as_bytes();
    let part = |b: &u8| b.is_ascii_alphanumeric() || *b == b'_';
    let mut out = String::with_capacity(ty.len());
    // Where a `national` just before stands in `out`.
    let mut national: Option<usize> = None;
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            let end = crate::core::sql_scan::quoted_end(bytes, i, b'"').max(i + 1);
            out.push_str(&ty[i..end]);
            national = None;
            i = end;
            continue;
        }
        if !part(&bytes[i]) {
            let ch = ty[i..].chars().next().expect("in bounds");
            out.push(ch);
            if ch != ' ' {
                national = None;
            }
            i += ch.len_utf8();
            continue;
        }
        let mut end = i + bytes[i..].iter().take_while(|b| part(b)).count();
        let word = &ty[i..end];
        let varying = || {
            let next = ty[end..].trim_start();
            next.strip_prefix("varying").is_some_and(|rest| !rest.as_bytes().first().is_some_and(part))
        };
        if matches!(word, "character" | "char" | "nchar" | "bpchar") && !varying() {
            out.truncate(national.take().unwrap_or(out.len()));
            out.push_str("bpchar");
            let length = ty[end..].trim_start();
            if length.starts_with('(') {
                end = crate::core::sql_scan::matching_close(ty, ty.len() - length.len()).map_or(end, |close| close + 1);
            }
        } else {
            national = (word == "national").then_some(out.len());
            out.push_str(word);
        }
        i = end;
    }
    out
}

/// The words a parameter may open with that are not its name.
const ARG_MODES: &[&str] = &["in", "out", "inout", "variadic"];

/// The words of `piece`, a quoted name one of them, blanks and all.
fn words_of(piece: &str) -> Vec<&str> {
    let bytes = piece.as_bytes();
    let mut words = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
            i = if bytes[i] == b'"' { crate::core::sql_scan::quoted_end(bytes, i, b'"') } else { i + 1 };
        }
        words.push(&piece[start..i]);
    }
    words
}

/// A list of parameters: each one's name, "" for none, its type and mode
/// ([`Declared::mode`]) and its default.
#[derive(Default)]
struct Parameters {
    names: Vec<String>,
    types: Vec<String>,
    modes: Vec<char>,
    defaults: Vec<Option<String>>,
}

/// Where the default of the parameter `piece` begins, and what is before it:
/// `b int DEFAULT 1`, `b int = 1`.
fn default_of(piece: &str) -> (&str, Option<&str>) {
    let bytes = piece.as_bytes();
    let word = crate::core::rql::join::find_keyword(piece, "DEFAULT", 0);
    let (mut i, mut depth) = (0, 0usize);
    let mut sign = None;
    while i < bytes.len() && sign.is_none() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i).or_else(|| crate::core::sql_scan::skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth = depth.saturating_sub(1),
            b'=' if depth == 0 => sign = Some(i),
            _ => {}
        }
        i += 1;
    }
    match (word, sign) {
        (Some(at), sign) if sign.is_none_or(|s| at < s) => (piece[..at].trim(), Some(piece[at + "DEFAULT".len()..].trim())),
        (_, Some(at)) => (piece[..at].trim().trim_end_matches(':').trim_end(), Some(piece[at + 1..].trim())),
        _ => (piece, None),
    }
}

/// `(a int, INOUT b text DEFAULT 'x')`. A parameter with one word is a type
/// with no name.
fn parameters(list: &str) -> Result<Parameters, Refusal> {
    let mut read = Parameters::default();
    for piece in crate::core::sql_scan::split_top_level(list, b',') {
        let piece = piece.trim();
        if piece.is_empty() {
            continue;
        }
        let (piece, default) = default_of(piece);
        let mut words = words_of(piece);
        // (A type and its default alone may begin with a mode's word.)
        let mode = if words.first().is_some_and(|w| ARG_MODES.iter().any(|m| w.eq_ignore_ascii_case(m))) {
            let mode = words.remove(0).to_ascii_lowercase();
            // `IN OUT` is `INOUT`.
            let both = mode == "in" && words.len() > 1 && words[0].eq_ignore_ascii_case("out");
            if both {
                words.remove(0);
            }
            match mode.as_str() {
                "in" if !both => 'i',
                "in" | "inout" => 'b',
                "out" => 'o',
                _ => 'v',
            }
        } else {
            'i'
        };
        if words.is_empty() || default.is_some_and(str::is_empty) {
            return Err(("42601", format!("syntax error at or near \"{piece}\"")));
        }
        if words.last().is_some_and(|w| w.eq_ignore_ascii_case("any")) {
            return Err(("42601", "syntax error at or near \"any\"".to_string()));
        }
        if words.len() > 1 && words.iter().take(2).any(|w| w.eq_ignore_ascii_case("setof")) {
            return Err(("42P13", "functions cannot accept set arguments".to_string()));
        }
        // `name type …` unless the first word is itself a type (`int`, or a
        // multi-word one such as `double precision`).
        let first_is_type = words.len() == 1
            || crate::core::rql::lexer_ct::column_type_span(&words).ok().flatten().is_some_and(|(_, _, used)| used == words.len());
        if first_is_type {
            read.names.push(String::new());
            read.types.push(type_text(&words.join(" ")));
        } else {
            read.names.push(ident(words[0]));
            read.types.push(type_text(&words[1..].join(" ")));
        }
        read.modes.push(mode);
        read.defaults.push(default.map(str::to_string));
    }
    Ok(read)
}

impl Parameters {
    /// Whether these can be a routine's of `kind`, as PostgreSQL has them.
    fn check(&self, kind: RoutineKind, language: &str) -> Result<(), Refusal> {
        let refused = |message: &str| Err(("42P13", message.to_string()));
        let (mut defaults, mut variadic) = (false, false);
        for (n, mode) in self.modes.iter().enumerate() {
            let is_input = *mode != 'o';
            // (A `CALL` writes something for each `OUT` one.)
            if *mode == 'o' && kind == RoutineKind::Procedure {
                if variadic {
                    return refused("VARIADIC parameter must be the last parameter");
                }
                if defaults {
                    return refused("procedure OUT parameters cannot appear after one with a default value");
                }
            }
            if is_input && variadic {
                return refused("VARIADIC parameter must be the last input parameter");
            }
            if *mode == 'v' {
                variadic = true;
                if self.types[n].trim_matches('"') == "any" {
                    return refused(match language {
                        "plpgsql" => "PL/pgSQL functions cannot accept type \"any\"",
                        _ => "SQL functions cannot have arguments of type \"any\"",
                    });
                }
                if !self.types[n].ends_with(']') && !["anyarray", "anycompatiblearray"].iter().any(|ty| self.types[n].eq_ignore_ascii_case(ty)) {
                    return refused("VARIADIC parameter must be an array");
                }
            }
            match &self.defaults[n] {
                Some(_) if !is_input => return refused("only input parameters can have default values"),
                Some(default) => {
                    defaults = true;
                    check_default(default)?;
                }
                None if is_input && defaults => return refused("input parameters after one with a default value must also have defaults"),
                None => {}
            }
            let name = &self.names[n];
            let again = |m: usize| {
                // (PostgreSQL leaves one in and one out of a name to the
                // language, and PL/pgSQL has one variable of a name.)
                let apart = matches!((self.modes[m], *mode), ('i' | 'v', 'o') | ('o', 'i' | 'v'));
                self.names[m] == *name && !(apart && language != "plpgsql")
            };
            if !name.is_empty() && (0..n).any(again) {
                return refused(&format!("parameter name \"{name}\" used more than once"));
            }
        }
        Ok(())
    }
}

/// Why `new` cannot take the place of `old`, a routine of its name and number
/// of arguments, as PostgreSQL has it: who calls it by name, or leaves
/// arguments out, would find another.
pub(crate) fn not_a_replacement(old: &Routine, new: &Routine) -> Option<Refusal> {
    // Without the case: 1.2.9 kept a quoted name in lowercase.
    if !old.return_type.eq_ignore_ascii_case(&new.return_type) {
        return Some(("42P13", "cannot change return type of existing function".to_string()));
    }
    let renamed = old.arg_names.iter().zip(&new.arg_names).find(|(was, is)| !was.is_empty() && !was.eq_ignore_ascii_case(is));
    if let Some((was, _)) = renamed {
        return Some(("42P13", format!("cannot change name of input parameter \"{was}\"")));
    }
    (new.left_out() < old.left_out()).then(|| ("42P13", "cannot remove parameter defaults from existing function".to_string()))
}

/// Whether `default` can be a parameter's: it reads no column and no table.
fn check_default(default: &str) -> Result<(), Refusal> {
    if call_scope::holds_a_query(default) {
        return Err(("0A000", "cannot use subquery in DEFAULT expression".to_string()));
    }
    if let Some(refusal) = call_scope::names_outside(default) {
        return Err(refusal);
    }
    if crate::core::sql_scan::contains_aggregate_call(default) {
        return Err(("42803", "aggregate functions are not allowed in DEFAULT expressions".to_string()));
    }
    if super::select_sets::gives_a_set(&format!("SELECT {default}")) {
        return Err(("0A000", "set-returning functions are not allowed in DEFAULT expressions".to_string()));
    }
    Ok(())
}

/// What a function with the parameters `list` returns where it says `returned`
/// ("" for nothing): what its `OUT` ones are.
fn returned_by_outputs(list: &Parameters, returned: &str) -> Result<String, Refusal> {
    let outs: Vec<usize> = (0..list.modes.len()).filter(|n| matches!(list.modes[*n], 'o' | 'b')).collect();
    if returned.starts_with("table(") {
        return Err(("42601", "OUT and INOUT arguments aren't allowed in TABLE functions".to_string()));
    }
    let must_be = |ty: &str| Err(("42P13", format!("function result type must be {ty} because of OUT parameters")));
    if let [one] = outs[..] {
        let ty = &list.types[one];
        let oid = |ty: &str| crate::core::rql::catalog_model::type_oid_by_name(ty);
        let same = returned.is_empty() || returned == ty || oid(ty) != 0 && oid(returned) == oid(ty);
        return if same { Ok(ty.clone()) } else { must_be(&super::routine_names::printed_types(std::slice::from_ref(ty)).concat()) };
    }
    if !returned.is_empty() && returned != "record" {
        return must_be("record");
    }
    let columns: Vec<String> = outs
        .iter()
        .enumerate()
        .map(|(nth, n)| {
            let name = if list.names[*n].is_empty() { format!("column{}", nth + 1) } else { list.names[*n].clone() };
            format!("{} {}", crate::core::rql::views::quote_ident(&name), list.types[*n])
        })
        .collect();
    Ok(format!("table({})", columns.join(", ")))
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

/// The words that begin what may follow the type a function returns.
const AFTER_A_TYPE: [&str; 20] = [
    "LANGUAGE", "AS", "IMMUTABLE", "STABLE", "VOLATILE", "STRICT", "RETURN", "RETURNS", "BEGIN", "SECURITY", "EXTERNAL", "COST", "ROWS", "PARALLEL",
    "CALLED", "NOT", "LEAKPROOF", "SET", "WINDOW", "SUPPORT",
];

/// The number `COST` or `ROWS` is given, `what`, at the start of `text`, and
/// where it ends.
fn planning_number(what: &str, text: &str) -> Result<usize, Refusal> {
    let end = text.find(char::is_whitespace).unwrap_or(text.len());
    let word = &text[..end];
    let digits = word.strip_prefix(['-', '+']).unwrap_or(word);
    match word.parse::<f64>() {
        Ok(n) if digits.starts_with(|c: char| c.is_ascii_digit() || c == '.') => match n > 0.0 {
            true => Ok(end),
            false => Err(("22023", format!("{what} must be positive"))),
        },
        _ if word.is_empty() => Err(("42601", "syntax error at end of input".to_string())),
        _ => Err(("42601", format!("syntax error at or near \"{word}\""))),
    }
}

/// Why a routine in `language` cannot have the parameters `list` or return
/// `return_type`: a pseudo-type it has no value of, or a polymorphic result
/// that no parameter gives a type.
fn unfit_types(list: &Parameters, return_type: &str, language: &str, kind: RoutineKind) -> Option<Refusal> {
    use super::overloads::is_polymorphic;
    const PSEUDO: [&str; 11] = [
        "\"any\"", "cstring", "event_trigger", "fdw_handler", "index_am_handler", "internal", "language_handler", "table_am_handler", "trigger",
        "tsm_handler", "void",
    ];
    let is_pseudo = |ty: &str| PSEUDO.contains(&ty);
    let of = |ty: &str, name: &str| ty.eq_ignore_ascii_case(name);
    let given: Vec<&str> = list.types.iter().zip(&list.modes).filter(|(_, mode)| **mode != 'o').map(|(ty, _)| ty.as_str()).collect();
    let columns = return_type.strip_prefix("table(").and_then(|l| parameters(l.strip_suffix(')').unwrap_or(l)).ok()).map(|p| p.types).unwrap_or_default();
    let outputs = list.types.iter().zip(&list.modes).filter(|(_, mode)| matches!(mode, 'o' | 'b')).map(|(ty, _)| ty.as_str());
    for ty in std::iter::once(return_type).chain(outputs).chain(columns.iter().map(String::as_str)).filter(|ty| is_polymorphic(ty)) {
        let ty = ty.to_ascii_lowercase();
        let of_one = ["anyelement", "anyarray", "anynonarray", "anyenum", "anyrange", "anymultirange"];
        let compatible = ["anycompatible", "anycompatiblearray", "anycompatiblenonarray", "anycompatiblerange", "anycompatiblemultirange"];
        let family: &[&str] = if ty.starts_with("anycompatible") { &compatible } else { &of_one };
        let from: Vec<&str> = family.iter().copied().filter(|t| !ty.ends_with("range") || t.ends_with("range")).collect();
        if given.iter().any(|g| from.iter().any(|t| of(g, t))) {
            continue;
        }
        let listed = match from.as_slice() {
            [one, other] => format!("{one} or {other}"),
            [before @ .., last] => format!("{}, or {last}", before.join(", ")),
            [] => String::new(),
        };
        let detail = format!("A result of type {ty} requires at least one input of type {listed}.");
        return Some(("42P13", format!("cannot determine result data type (DETAIL: {detail})")));
    }
    if of(return_type, "internal") && !given.iter().any(|g| of(g, "internal")) {
        let detail = "A result of type internal requires at least one input of type internal.";
        return Some(("42P13", format!("unsafe use of pseudo-type \"internal\" (DETAIL: {detail})")));
    }
    let returned = Some(return_type).filter(|ty| kind == RoutineKind::Function && is_pseudo(ty) && !of(ty, "void"));
    match language {
        "sql" => match (returned, given.iter().find(|ty| is_pseudo(ty) || of(ty, "record"))) {
            (Some(ty), _) => Some(("42P13", format!("SQL functions cannot return type {ty}"))),
            (None, Some(ty)) => Some(("42P13", format!("SQL functions cannot have arguments of type {ty}"))),
            _ => None,
        },
        "plpgsql" => match (returned.filter(|ty| !matches!(*ty, "trigger" | "event_trigger")), given.iter().find(|ty| is_pseudo(ty))) {
            (Some(ty), _) => Some(("0A000", format!("PL/pgSQL functions cannot return type {ty}"))),
            (None, Some(ty)) => Some(("0A000", format!("PL/pgSQL functions cannot accept type {ty}"))),
            _ => None,
        },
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
    let list = parameters(&rest[open + 1..close])?;
    let mut tail = rest[close + 1..].trim();

    let mut return_type = String::new();
    let mut returns_set = false;
    let mut security_definer = false;
    let mut strict = false;
    let mut volatility = 'v';
    let mut planning = Planning::default();
    let mut language: Option<String> = None;
    let mut body: Option<String> = None;
    let mut settings: Vec<String> = Vec::new();
    // The options there have been, and whether a second `AS` item was one.
    let mut given: Vec<&'static str> = Vec::new();
    let (mut rows, mut items) = (false, false);
    while !tail.is_empty() {
        let upper = tail.to_ascii_uppercase();
        let word_end = upper.find(char::is_whitespace).unwrap_or(upper.len());
        let word = &upper[..word_end];
        let option = match word {
            "LANGUAGE" => "LANGUAGE",
            "AS" => "AS",
            "IMMUTABLE" | "STABLE" | "VOLATILE" => "VOLATILE",
            "STRICT" | "CALLED" => "STRICT",
            "RETURNS" if upper.starts_with("RETURNS NULL") => "STRICT",
            "LEAKPROOF" | "NOT" => "LEAKPROOF",
            "SECURITY" => "SECURITY",
            "COST" => "COST",
            "ROWS" => "ROWS",
            "PARALLEL" => "PARALLEL",
            "WINDOW" => "WINDOW",
            _ => "",
        };
        if kind == RoutineKind::Procedure && !matches!(option, "" | "LANGUAGE" | "AS" | "SECURITY") {
            return Err(("42P13", "invalid attribute in procedure definition".to_string()));
        }
        if !option.is_empty() {
            if given.contains(&option) {
                return Err(("42601", "conflicting or redundant options".to_string()));
            }
            given.push(option);
        }
        match word {
            "RETURNS" if upper.starts_with("RETURNS NULL ON NULL INPUT") => {
                strict = true;
                tail = tail["RETURNS NULL ON NULL INPUT".len()..].trim_start();
            }
            "RETURNS" if kind == RoutineKind::Procedure => {
                let next = tail[word_end..].split_whitespace().next().unwrap_or("");
                return Err(("42601", format!("syntax error at or near \"{next}\"")));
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
                    let end = AFTER_A_TYPE
                        .iter()
                        .filter_map(|word| crate::core::rql::join::find_keyword(tail, word, 0).filter(|at| *at > 0))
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
                if let Some(symbol) = tail.strip_prefix(',') {
                    let (_, used) = quoted_body(symbol.trim_start()).ok_or_else(|| syntax("expected the body as a quoted string"))?;
                    tail = symbol.trim_start()[used..].trim_start();
                    items = true;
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
                let end = inner.len().checked_sub(3).filter(|&at| inner.get(at..).is_some_and(|word| word.eq_ignore_ascii_case("END")));
                let inner = &inner[..end.unwrap_or(inner.len())];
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
            "LEAKPROOF" => {
                planning.leakproof = true;
                tail = tail[word_end..].trim_start();
            }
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
            "PARALLEL" => {
                let after = tail[word_end..].trim_start();
                let end = after.find(char::is_whitespace).unwrap_or(after.len());
                planning.set(word, &after[..end])?;
                tail = after[end..].trim_start();
            }
            "COST" | "ROWS" => {
                rows |= word == "ROWS";
                let after = tail[word_end..].trim_start();
                let end = planning_number(word, after)?;
                planning.set(word, &after[..end])?;
                tail = after[end..].trim_start();
            }
            "WINDOW" => return Err(("0A000", "window functions defined by CREATE FUNCTION are not supported".to_string())),
            "SET" => {
                let (change, used) = super::routine_settings::clause(tail)?;
                super::routine_settings::change(&mut settings, change);
                tail = tail[used..].trim_start();
            }
            _ => return Err(syntax(&format!("unexpected \"{}\"", &tail[..word_end]))),
        }
    }
    let language = language.ok_or_else(|| ("42P13", "no language specified".to_string()))?;
    if items {
        return Err(match matches!(language.as_str(), "sql" | "plpgsql") {
            true => ("42P13", format!("only one AS item needed for language \"{language}\"")),
            false => ("0A000", "functions in C are not supported".to_string()),
        });
    }
    if return_type == "any" {
        return Err(("42601", "syntax error at or near \"any\"".to_string()));
    }
    // PREVIEW: `javascript` (or `js`), a scalar function run by `core::js`.
    let language = if crate::core::js::is_language(&language) { crate::core::js::LANGUAGE.to_string() } else { language };
    if !matches!(language.as_str(), "sql" | "plpgsql" | crate::core::js::LANGUAGE) {
        return Err(("42704", format!("language \"{language}\" does not exist")));
    }
    let outputs = list.modes.iter().any(|mode| matches!(mode, 'o' | 'b'));
    let variadic = list.modes.contains(&'v');
    if language == crate::core::js::LANGUAGE && (outputs || variadic) {
        let message = format!("a javascript {}'s OUT, INOUT and VARIADIC parameters are not supported", kind.noun());
        return Err(("0A000", message));
    }
    list.check(kind, &language)?;
    if kind == RoutineKind::Function && outputs {
        return_type = returned_by_outputs(&list, &return_type)?;
    }
    let body = body.ok_or_else(|| ("42P13", format!("no function body specified")))?;
    if kind == RoutineKind::Function && return_type.is_empty() {
        return Err(("42P13", "function result type must be specified".to_string()));
    }
    if let Some(refusal) = unfit_types(&list, &return_type, &language, kind) {
        return Err(refusal);
    }
    if rows && !returns_set {
        return Err(("22023", "ROWS is not applicable when function does not return a set".to_string()));
    }
    // (A JavaScript function's result is rounded to what it declares.)
    let (mut arg_types, return_type) = match language == crate::core::js::LANGUAGE {
        true => (list.types.clone(), return_type),
        false => (list.types.iter().map(|ty| without_lengths(ty)).collect(), without_lengths(&return_type)),
    };
    let arg_defaults: Vec<String> = list.defaults.iter().flatten().cloned().collect();
    let (mut arg_names, mut arg_modes, mut declared) = (list.names, String::new(), Vec::new());
    if outputs && kind == RoutineKind::Procedure {
        arg_modes = list.modes.iter().map(|mode| if *mode == 'v' { 'i' } else { *mode }).collect();
    } else if outputs {
        let every = list.modes.iter().zip(&arg_names).zip(&arg_types);
        declared = every.map(|((mode, name), ty)| Declared { mode: *mode, name: name.clone(), ty: ty.clone() }).collect();
        let mut given = list.modes.iter().map(|mode| *mode != 'o');
        arg_names.retain(|_| given.next().unwrap_or(true));
        let mut given = list.modes.iter().map(|mode| *mode != 'o');
        arg_types.retain(|_| given.next().unwrap_or(true));
    }
    let routine = Routine {
        name,
        kind,
        arg_names,
        arg_types,
        arg_modes,
        arg_defaults,
        variadic,
        declared,
        return_type,
        returns_set,
        language,
        around: {
            let from = body.len() - body.trim_start().len();
            let to = body.trim_end().len().max(from);
            (body[..from].to_string(), body[to..].to_string())
        },
        body: body.trim().to_string(),
        strict,
        volatility,
        types: std::sync::Arc::default(),
        settings,
        planning,
        called: String::new(),
        row: String::new(),
        several: false,
    };
    types_are_whole(&routine)?;
    Ok(RoutineStatement::Create { routine, or_replace, security_definer })
}

/// The types a routine is named by in `f(a integer, OUT b text)`, as they are
/// printed.
///
/// (A procedure's `OUT` ones may be written or not, where it is dropped; a
/// function is known by the others alone.)
pub(crate) fn signature_types(kind: Option<RoutineKind>, list: &str) -> Result<Vec<String>, Refusal> {
    let list = parameters(list)?;
    let counted = list.modes.iter().zip(&list.types).filter(|(mode, _)| kind == Some(RoutineKind::Procedure) || **mode != 'o');
    let types: Vec<String> = counted.map(|(_, ty)| without_lengths(ty)).collect();
    Ok(super::overloads::printed(&types))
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
    let mut cascade = false;
    for suffix in ["CASCADE", "RESTRICT"] {
        let Some(at) = rest.len().checked_sub(suffix.len()) else { continue };
        if rest.as_bytes()[at..].eq_ignore_ascii_case(suffix.as_bytes())
            && at > 0
            && matches!(rest.as_bytes()[at - 1], b' ' | b'\t' | b'\r' | b'\n' | b')' | b'"')
        {
            cascade = suffix == "CASCADE";
            rest = rest[..at].trim();
            break;
        }
    }
    let mut targets = Vec::new();
    for piece in crate::core::sql_scan::split_top_level(rest, b',') {
        let piece = piece.trim();
        match piece.find('(') {
            Some(open) => {
                let close = crate::core::sql_scan::matching_close(piece, open)
                    .ok_or_else(|| ("42601", "unbalanced argument list in DROP".to_string()))?;
                targets.push((routine_name(&piece[..open]), Some(signature_types(Some(kind), &piece[open + 1..close])?)));
            }
            None => targets.push((routine_name(piece), None)),
        }
    }
    if targets.is_empty() {
        return Err(("42601", format!("DROP {keyword} names nothing")));
    }
    Ok(RoutineStatement::Drop { kind, targets, if_exists, cascade })
}

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------

pub(super) fn run(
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
            None => {
                let work = executor::execute_as(crate::core::mvcc::owner::OwnerKind::Statement, purpose, database);
                tokio::spawn(crate::core::statement_clock::as_the_session(work))
                    .await
                    .map_err(|e| format!("the routine catalogue statement did not finish: {e}"))?
            }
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
    // One of `overloads`' is of the function it means alone.
    let one = name.and_then(super::overloads::one_of);
    let own = one.as_ref().map(|one| one.name.as_str()).or(name);
    let filter = own.map(|n| format!(" WHERE name = {}", crate::auth::quote(n))).unwrap_or_default();
    let sql = format!(
        "SELECT name, kind, arg_names, arg_types, return_type, returns_set, language, body, id FROM {FUNCTION_TABLE}{filter}"
    );
    let response = run(database, &sql, tx).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    let mut routines: Vec<Routine> = rows
        .into_iter()
        .map(|row| {
            let text = |i: usize| {
                row.columns.get(i).map(|c| String::from_utf8_lossy(c.data.into_slice()).into_owned()).unwrap_or_default()
            };
            let flag = |i: usize| row.columns.get(i).is_some_and(|c| c.data.into_slice().first().copied().unwrap_or(0) != 0);
            // `Routine::kind_code`.
            let code = text(1);
            let (attributes, modes) = code.get(1..).unwrap_or_default().split_once('#').unwrap_or((code.get(1..).unwrap_or_default(), ""));
            let (attributes, around) = attributes.split_once('~').unwrap_or((attributes, ""));
            let (before, after) = around.split_once('|').unwrap_or_default();
            // Stored with their lengths up to 1.2.9.
            let mut settings = split_joined(&text(6)).into_iter();
            let language = settings.next().unwrap_or_default();
            let declared = |ty: String| if language == crate::core::js::LANGUAGE { ty } else { without_lengths(&ty) };
            let mut routine = Routine {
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
                arg_types: split_joined(&text(3)).into_iter().map(declared).collect(),
                arg_modes: modes.replace('n', "i"),
                arg_defaults: Vec::new(),
                variadic: false,
                declared: Vec::new(),
                return_type: declared(text(4)),
                returns_set: flag(5),
                body: text(7),
                around: (spaces_of(before), spaces_of(after)),
                language,
                types: std::sync::Arc::default(),
                settings: settings.collect(),
                planning: Planning::read(attributes),
                called: String::new(),
                row: String::new(),
                several: false,
            };
            // One parameter without a name is kept as an empty list of names.
            routine.arg_names.resize(routine.arg_types.len(), String::new());
            let row = text(8);
            if row != routine.id() {
                routine.row = row;
            }
            // (Of one parameter without a name nothing is stored.)
            if routine.arg_names.is_empty() {
                routine.arg_names = vec![String::new(); routine.arg_types.len()];
            }
            routine.read_more();
            routine
        })
        .collect();
    if let (Some(one), Some(name)) = (&one, name) {
        one.keep(name, &mut routines);
    }
    read_types(database, &mut routines, tx).await?;
    Ok(routines)
}

/// The routines `name` as a call puts them in: an SQL body without its
/// comments, for one that ends in `-- …` would take what the statement has
/// after the call for its own; and its quoted names as they are stored.
pub async fn load_to_call(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Vec<Routine>, String> {
    let mut found = load(database, Some(name), tx).await?;
    for routine in found.iter_mut().filter(|r| r.language != crate::core::js::LANGUAGE) {
        if let Some(body) = crate::pgwire::with_own_routines(database, &routine.name, &routine.body) {
            routine.body = body;
        }
    }
    found.iter_mut().for_each(|routine| with_stored_names(database, routine));
    found.iter_mut().for_each(|routine| with_spelled_defaults(database, routine));
    for routine in found.iter_mut().filter(|r| r.language == "sql" && (r.body.contains("--") || r.body.contains("/*"))) {
        let plain = crate::core::rql::triggers::without_comments(&crate::core::sql_scan::settled_comments(&routine.body)?);
        routine.body = plain;
    }
    let mut views = ViewColumns::new();
    for routine in found.iter_mut().filter(|r| r.language == "sql" && !r.arg_names.iter().all(String::is_empty)) {
        let (mut relations, functions) = {
            let text = call_scope::Text::new(&routine.body);
            (text.relations(), if routine.body.contains('"') { text.functions() } else { Vec::new() })
        };
        // (A temporary one of the session's is read where no other has its name.)
        let own: Vec<(String, String)> = relations
            .iter()
            .filter(|name| database.schema_view(name).is_none() && !database.views.contains(name))
            .filter_map(|name| Some((name.clone(), super::own_temporaries::real_name(name)?)))
            .collect();
        relations.extend(own.iter().map(|(_, real)| real.clone()));
        read_view_columns(database, relations, tx, &mut views).await;
        for (name, real) in own {
            let columns = columns_of(database, &views, &real);
            views.insert(name, columns);
        }
        let mut given = ViewColumns::new();
        for function in functions {
            if database.functions.names.contains_key(&function) && !given.contains_key(&function) {
                let columns = columns_given(database, &Box::pin(load(database, Some(&function), tx)).await?);
                given.insert(function, columns);
            }
        }
        with_parameters_apart(database, routine, &views, &given);
    }
    for routine in found.iter_mut().filter(|r| r.language == "plpgsql") {
        read_view_columns(database, call_scope::Text::new(&routine.body).relations(), tx, &mut views).await;
        with_variables_apart(database, routine, &views);
    }
    for routine in found.iter_mut().filter(|r| r.language == "sql" && r.temporaries_last()) {
        if let Some(body) = crate::pgwire::permanent_first(database, &routine.body) {
            routine.body = body;
        }
    }
    Ok(found)
}

/// Reads the enum types and domains `routines` are declared with, as `tx`
/// sees them ([`Routine::types`]).
async fn read_types(database: &Arc<Database>, routines: &mut [Routine], tx: Option<TxId>) -> Result<(), String> {
    use crate::core::rql::user_types;
    user_types::ensure_loaded_in(database, tx).await;
    domains::ensure_loaded_in(database, tx).await;
    if database.types.is_empty() && database.domains.is_empty() {
        return Ok(());
    }
    let known = |ty: &str| {
        let name = type_name(ty);
        (database.types.contains(&name) || database.domains.contains(&name)).then_some(name)
    };
    let mut declared: Vec<Vec<String>> = Vec::with_capacity(routines.len());
    for routine in routines.iter() {
        let columns = routine.table_columns().ok().flatten().unwrap_or_default();
        let named = routine.arg_types.iter().chain(std::iter::once(&routine.return_type)).chain(columns.iter().map(|(_, ty)| ty));
        declared.push(named.filter_map(|ty| known(ty)).collect());
    }
    let mut wanted: Vec<String> = declared.iter().flatten().cloned().collect();
    wanted.sort();
    wanted.dedup();
    let mut found: Vec<Domain> = Vec::new();
    while !wanted.is_empty() {
        let mut below: Vec<String> = Vec::new();
        for domain in domains::load(database, Some(&wanted), tx).await? {
            below.extend(known(&domain.base));
            found.push(domain);
        }
        found.extend(user_types::load(database, Some(&wanted), tx).await?.iter().map(Domain::of_enum));
        below.sort();
        below.dedup();
        below.retain(|name| !found.iter().any(|d| d.name == *name));
        wanted = below;
    }
    for (routine, mut names) in routines.iter_mut().zip(declared) {
        let mut at = 0;
        let mut own: Vec<Domain> = Vec::new();
        while at < names.len() {
            if let Some(d) = found.iter().find(|d| d.name == names[at]) {
                let base = type_name(&d.base);
                if !names.contains(&base) {
                    names.push(base);
                }
                own.push(d.clone());
            }
            at += 1;
        }
        if !own.is_empty() {
            routine.types = std::sync::Arc::new(own);
        }
    }
    Ok(())
}

/// The name of a declared type, without its schema and an array's brackets.
fn type_name(ty: &str) -> String {
    routine_name(ty.split('[').next().unwrap_or(ty))
}

/// What the engine keeps a value of the declared type `ty` as: an enum type
/// is text, a domain what it is over.
pub(super) fn base_type(types: &[Domain], ty: &str) -> String {
    let mut base = ty.to_string();
    for _ in 0..MAX_DEPTH {
        if types.is_empty() {
            break;
        }
        let name = type_name(&base);
        let Some(d) = types.iter().find(|d| d.name == name) else { break };
        base = format!("{}{}", type_text(&d.base), if base.contains('[') { "[]" } else { "" });
    }
    base
}

/// What a value of the declared type `ty` is told by where functions are chosen
/// by type: a domain what it is over, an enum type itself.
pub(super) fn told_type(types: &[Domain], ty: &str) -> String {
    use crate::core::rql::user_types;
    let mut told = ty.to_string();
    for _ in 0..MAX_DEPTH {
        let name = type_name(&told);
        let Some(d) = types.iter().find(|d| d.name == name) else { break };
        let array = if told.contains('[') { "[]" } else { "" };
        if d.checks.first().is_some_and(|(check, _)| check == user_types::CONSTRAINT_PREFIX) {
            return format!("{}{array}", user_types::display_name(&d.name));
        }
        told = format!("{}{array}", type_text(&d.base));
    }
    told
}

/// `value` cast to `ty`, a type `routine` is declared with. The engine has no
/// cast to an enum type or a domain: a cast to what it is kept as, held to
/// its labels or checks. (The elements of an array of one are not.)
pub(crate) fn cast_as(routine: &Routine, value: &str, ty: &str) -> Result<String, Refusal> {
    fn through(types: &[Domain], value: &str, ty: &str, depth: usize) -> Result<String, Refusal> {
        let named = if types.is_empty() || ty.contains('[') {
            None
        } else {
            let name = type_name(ty);
            types.iter().find(|d| d.name == name)
        };
        match named.filter(|_| depth < MAX_DEPTH) {
            Some(d) => domains::checked(&through(types, value, &d.base, depth + 1)?, d),
            None => {
                let ty = base_type(types, ty);
                // Kept as these, and with no cast of their own.
                let ty = match ty.as_str() {
                    "oid" => "bigint",
                    "name" => "text",
                    other => crate::core::rql::type_modifier::without_bit_length(other),
                };
                Ok(format!("CAST(({value}) AS {ty})"))
            }
        }
    }
    through(&routine.types, value, ty, 0)
}

/// `value`, what a run of `routine` returned as text, as its type `ty`. No
/// pass reads the casts of the text it is put in any more: a `regclass` and
/// its kin are the name they are shown as.
pub(crate) fn returned_as(routine: &Routine, value: &str, ty: &str) -> Result<String, Refusal> {
    match object_identifier(routine, ty) {
        Some("regconfig") => Ok(format!("CAST(({value}) AS text)")),
        Some(name) => Ok(format!("__{name}_name(CAST(({value}) AS text))")),
        None => cast_as(routine, value, ty),
    }
}

/// `ty`, a type `routine` is declared with, where it is `regclass` or one of
/// its kin.
pub(crate) fn object_identifier(routine: &Routine, ty: &str) -> Option<&'static str> {
    const TYPES: &[&str] = &[
        "regclass",
        "regtype",
        "regproc",
        "regprocedure",
        "regoper",
        "regoperator",
        "regrole",
        "regnamespace",
        "regcollation",
        "regdictionary",
        "regconfig",
    ];
    let base = base_type(&routine.types, ty).trim().trim_start_matches("pg_catalog.").to_ascii_lowercase();
    TYPES.iter().find(|name| **name == base).copied()
}

/// Makes the table the routines are kept in, when there is none yet.
pub(crate) async fn ensure_catalogue(database: &Arc<Database>) -> Result<(), String> {
    if !database.has_table(FUNCTION_TABLE) {
        crate::core::rql::user_types::there_now(database, FUNCTION_TABLE, run(database, FUNCTION_TABLE_DDL, None).await)?;
    }
    Ok(())
}

/// Writes `routine`, replacing one of its name and argument count.
pub async fn store(database: &Arc<Database>, routine: &Routine, replace: bool, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    ensure_catalogue(database).await?;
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
        quote(&routine.language_code()),
        quote(&routine.body)
    );
    run(database, &sql, tx).await?;
    database.functions.add(routine);
    database.functions.wrote(tx);
    Ok(())
}

/// Reads the functions again where a write of them has just committed, so
/// the next row of any session is written with them.
pub async fn committed(database: &Arc<Database>) {
    database.functions.wrote(None);
    refresh(database, None).await;
}

/// Says of each of the routines `name` whether another has as many
/// parameters, where that has changed.
pub(crate) async fn note_several(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<(), String> {
    let found = load(database, Some(name), tx).await?;
    for routine in &found {
        let several = found.iter().filter(|r| r.arg_types.len() == routine.arg_types.len()).count() > 1;
        if routine.several != several {
            store(database, &Routine { several, ..routine.clone() }, true, tx).await?;
        }
    }
    Ok(())
}

/// Deletes `routine`'s row.
pub async fn remove(database: &Arc<Database>, routine: &Routine, tx: Option<TxId>) -> Result<(), String> {
    let sql = format!("DELETE FROM {FUNCTION_TABLE} WHERE id = {}", crate::auth::quote(&routine.id()));
    run(database, &sql, tx).await?;
    database.functions.wrote(tx);
    Ok(())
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
    // The calls stored in tables are resolved again once `tx` has ended.
    database.functions.wrote(tx);
    for routine in load(database, None, tx).await? {
        // A call stored as it was rewritten (a view's text) runs
        // after a restart while its function is still this one.
        if routine.language == crate::core::js::LANGUAGE {
            crate::core::js::register_routine(&routine.name, &routine.arg_names, &routine.body);
        }
        database.functions.add(&routine);
    }
    Ok(())
}

/// Whether `sql` may call a routine of `database`, by name: the check that
/// keeps [`inline_calls`] off every statement that calls none.
pub async fn may_call_a_routine(database: &Arc<Database>, sql: &str) -> bool {
    if !database.has_table(FUNCTION_TABLE) {
        return false;
    }
    refresh(database, None).await;
    database
        .functions
        .names
        .iter()
        .any(|e| crate::core::sql_scan::contains_ignore_ascii_case(sql, e.key().as_bytes()))
}

/// Reads the functions of `database` again when they are due: their names,
/// and what the calls stored in its tables are resolved with
/// (`stored_calls`).
///
/// `within`: the transaction that applies an entry of a Raft group's log and
/// asks. They are read as it sees them: it may have made the catalogue, and
/// the lock on that is its own. The leader has committed what it wrote.
async fn refresh(database: &Arc<Database>, within: Option<TxId>) {
    let registry = &database.functions;
    registry.settle(database, None);
    let loaded_at = registry.loaded_at.load(Ordering::Acquire);
    let now = now_ms();
    let first = loaded_at == 0;
    let ours = first
        || now.saturating_sub(loaded_at) >= RELOAD_AFTER_MS
            && registry.loaded_at.compare_exchange(loaded_at, now, Ordering::AcqRel, Ordering::Acquire).is_ok();
    if !ours {
        return;
    }
    let generation = registry.generation.load(Ordering::Acquire);
    let read = crate::core::rql::statement_snapshot::apart(load(database, None, within));
    let Ok(all) = Box::pin(read).await else { return };
    for routine in &all {
        // A call stored as it was rewritten (a view's text) runs
        // after a restart while its function is still this one.
        if routine.language == crate::core::js::LANGUAGE {
            crate::core::js::register_routine(&routine.name, &routine.arg_names, &routine.body);
        }
        registry.add(routine);
    }
    // Read across a write: whoever wrote reads again, or the next statement.
    if registry.generation.load(Ordering::Acquire) != generation {
        registry.loaded_at.store(0, Ordering::Release);
        return;
    }
    // Those of the names there are, without the ones dropped since.
    let mut there: std::collections::HashMap<&str, (Vec<i64>, Vec<CallParameters>)> = Default::default();
    for routine in &all {
        let (oids, parameters) = there.entry(&routine.name).or_default();
        oids.push(crate::core::rql::catalog_model::routine_oid(&routine.name, &routine.arg_types));
        parameters.push(CallParameters::of(routine));
    }
    for (name, (oids, parameters)) in there {
        registry.oids.insert(name.to_string(), oids);
        registry.parameters.insert(name.to_string(), parameters);
    }
    super::stored_calls::install(database, all);
    if first {
        registry.loaded_at.store(now, Ordering::Release);
    }
}

/// What a write waits for before it evaluates what its table stores: the
/// functions read again when they are due, and as `tx` sees them while a
/// transaction that wrote one is running, once until a function is written
/// again or they are due. `None` when there is nothing to wait for, which is
/// every database without functions.
pub(crate) fn ready<'a>(
    database: &'a Arc<Database>,
    tx: TxId,
) -> Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>>> {
    if !database.has_table(FUNCTION_TABLE) {
        return None;
    }
    let writing = database.functions.settle(database, Some(tx).filter(|t| *t > crate::core::mvcc::transaction::FROZEN_TX));
    let root = move || {
        crate::core::mvcc::owner::family_for(&database.transactions).unwrap_or_else(|| database.transactions.top_level(tx))
    };
    let registry = &database.functions;
    if writing {
        let generation = registry.generation.load(Ordering::Acquire);
        if super::stored_calls::own_is_current(database.id, root(), generation, now_ms(), RELOAD_AFTER_MS) {
            return None;
        }
    } else {
        // What it wrote was taken back, `ROLLBACK TO SAVEPOINT`.
        super::stored_calls::forget_own_of(database.id, root);
        if !registry.due() {
            return None;
        }
    }
    #[cfg(feature = "sharding_raft")]
    let within = Some(tx).filter(|tx| crate::core::shard::raft_apply::is_applying(database.id, *tx));
    #[cfg(not(feature = "sharding_raft"))]
    let within = None;
    Some(Box::pin(async move {
        // (What an entry wrote is its own until it commits.)
        if within.is_none() || !writing {
            refresh(database, within).await;
        }
        if !writing {
            return;
        }
        // Before they are read: a write from here on is read again.
        let (generation, read_at) = (registry.generation.load(Ordering::Acquire), now_ms());
        let read = crate::core::rql::statement_snapshot::apart(load(database, None, Some(tx)));
        if let Ok(all) = Box::pin(read).await {
            super::stored_calls::install_own(database, root(), generation, read_at, all);
        }
    }))
}

/// The quoted names of an SQL or PL/pgSQL body as they are stored: its author
/// wrote them as they are shown (`Database::stored_names_in_body`). Its
/// strings too, each in the plain form a statement's have by now.
fn with_stored_names(database: &Database, routine: &mut Routine) {
    if !matches!(routine.language.as_str(), "sql" | "plpgsql") {
        return;
    }
    if let Ok(std::borrow::Cow::Owned(body)) = crate::core::sql_scan::normalize_string_literals(&routine.body) {
        routine.body = body;
    }
    if let Some(body) = database.stored_names_in_body(&routine.body) {
        routine.body = body;
    }
}

/// The defaults of `routine` as `rewrite_statement_text` leaves a statement,
/// for one they are put in after that.
fn with_spelled_defaults(database: &Database, routine: &mut Routine) {
    for default in &mut routine.arg_defaults {
        let query = format!("SELECT ({default})");
        let Ok(spelled) = crate::pgwire::rewrite_statement_text(database, &query) else { continue };
        let Some(expression) = spelled.trim().get(..7).filter(|w| w.eq_ignore_ascii_case("SELECT ")).map(|_| &spelled.trim()[7..]) else { continue };
        // (A name given to the column is no part of the value.)
        let end = crate::core::rql::join::find_keyword(expression, "AS", 0).unwrap_or(expression.len());
        *default = expression[..end].trim().to_string();
    }
}

/// The names of an SQL function's parameters in its body told from the
/// columns of what it reads ([`call_scope::parameters_apart`]). `views` has
/// the columns of the views it names, `given` those of the functions.
fn with_parameters_apart(database: &Database, routine: &mut Routine, views: &ViewColumns, given: &ViewColumns) {
    if routine.language != "sql" || routine.arg_names.iter().all(String::is_empty) {
        return;
    }
    let columns = |name: &str| columns_of(database, views, name);
    // Those of the engine's own relations and functions are in small letters:
    // which, is not told here, and a parameter of such a name may be one.
    let small = || Some(routine.arg_names.iter().map(|name| name.to_ascii_lowercase()).collect::<Vec<String>>());
    let quoted_columns = |name: &str| match name.strip_suffix('(') {
        None => columns(name).or_else(|| if super::catalog_views::is_catalog_view(name) { small() } else { None }),
        Some(function) if database.functions.names.contains_key(function) => given.get(function).cloned().flatten(),
        // (Its columns are named in the call.)
        Some("json_table") => None,
        Some(_) => small(),
    };
    let apart = |statement: &str| call_scope::parameters_apart(statement, &routine.name, &routine.arg_names, &columns, &quoted_columns);
    let body = match routine.body.trim().trim_end_matches(';').contains(';') {
        false => apart(&routine.body),
        true => {
            let statements = crate::pgwire::split_statements(&routine.body);
            Some(statements.into_iter().map(|s| apart(&s).unwrap_or(s)).collect::<Vec<_>>().join(";\n"))
        }
    };
    if let Some(body) = body {
        routine.body = body;
    }
}

/// `routine`, one that is not kept yet, with its parameters' names told from
/// the columns of the tables its body reads.
pub(super) fn told_apart(database: &Database, routine: &Routine) -> Routine {
    let mut told = routine.clone();
    with_stored_names(database, &mut told);
    with_parameters_apart(database, &mut told, &ViewColumns::new(), &ViewColumns::new());
    told
}

/// The columns `routines`, those of one name, have in a `FROM` list, but for
/// the one that goes by the alias; `None` where they are not known.
fn columns_given(database: &Database, routines: &[Routine]) -> Option<Vec<String>> {
    let mut names = Vec::new();
    for routine in routines.iter().filter(|r| r.kind == RoutineKind::Function) {
        let outputs = routine.out_columns();
        if let Some(columns) = routine.table_columns().ok()? {
            names.extend(columns.into_iter().map(|(name, _)| name));
        } else if !outputs.is_empty() {
            names.extend(outputs.into_iter().map(|(_, name, _)| name));
        } else if crate::core::rql::expr::cast_target(&routine.return_type).is_none() {
            names.extend(columns_of(database, &ViewColumns::new(), &routine.return_type)?);
        }
    }
    Some(names)
}

/// The same of a PL/pgSQL body that is put in where it is called: one that
/// reads `f.a`, or a name that is a variable's and a column's, is run instead,
/// which tells them, but for the body of one `RETURN` that reads `f.a` alone.
fn with_variables_apart(database: &Database, routine: &mut Routine, views: &ViewColumns) {
    if routine.language != "plpgsql" || routine.body.trim_start().starts_with('#') {
        return;
    }
    let expression = plpgsql_return_expression(&routine.body);
    let Some(put_in) = expression.clone().or_else(|| super::plpgsql_inline::as_expression(&routine.body, &routine.return_type)) else {
        return;
    };
    let qualified = super::triggers::qualified_by(&routine.body, &routine.name);
    let declared: Vec<String> = match expression {
        Some(_) => Vec::new(),
        None => super::triggers::parse_plpgsql(&routine.body).map(|b| b.declarations.into_iter().map(|(name, ..)| name).collect()).unwrap_or_default(),
    };
    let is_variable = |word: &str| routine.arg_names.iter().chain(&declared).any(|name| name == word);
    let columns = |name: &str| columns_of(database, views, name);
    let both = |text: &str| !call_scope::beside_columns(text, &is_variable, &columns).either.is_empty();
    let shared = crate::pgwire::split_statements(&routine.body).iter().any(|text| both(text));
    // A variable read by its quoted name, which nothing is put in the place
    // of: the names there are the caller's.
    let place_of = |word: &str| routine.arg_names.iter().position(|name| !name.is_empty() && crate::core::sql_scan::same_stored_name(name, word));
    let is_quoted = |word: &str, qualifies: bool| !qualifies && (place_of(word).is_some() || declared.iter().any(|name| name == word));
    // (With `OUT` parameters it is run.)
    let quoted = if routine.declared.is_empty() { call_scope::quoted_beside(&put_in, &is_quoted, &columns).free } else { Vec::new() };
    let shared = shared || expression.is_none() && !quoted.is_empty();
    let expression = expression.map(|e| {
        let edits = quoted.into_iter().filter_map(|(at, name)| Some((at, format!("${}", place_of(&name)? + 1)))).collect();
        crate::core::sql_scan::put_in(&e, edits)
    });
    routine.body = match expression {
        Some(e) if qualified && !shared => match call_scope::parameters_apart(&e, &routine.name, &routine.arg_names, &columns, &columns) {
            Some(e) => format!("BEGIN RETURN {e}; END"),
            None => routine.body.replacen(&put_in, &e, 1),
        },
        Some(e) if !shared => routine.body.replacen(&put_in, &e, 1),
        _ if qualified || shared => {
            // (Its line is one of those before the body: an error counts them.)
            if let Some(line) = routine.around.0.find('\n') {
                routine.around.0.remove(line);
            }
            format!("#variable_conflict error\n{}", routine.body)
        }
        _ => return,
    };
}

/// `plpgsql_inline::as_expression` of `routine`; `None` where its body names
/// a parameter in quotes too, which only running it tells from a column.
fn computed_expression(routine: &Routine) -> Option<String> {
    use super::plpgsql_inline::{as_expression, quotes_one_of};
    if quotes_one_of(&routine.body, &routine.arg_names) {
        return None;
    }
    as_expression(&routine.body, &routine.return_type)
}

/// `routine` as `stored_calls` keeps it: an SQL or PL/pgSQL body that is put
/// in where it is called, spelled as `rewrite_statement_text` leaves a
/// statement. Any other is kept as it is.
pub(super) fn spelled_for_the_engine(database: &Database, routine: &Routine) -> Routine {
    let mut spelled = routine.clone();
    with_stored_names(database, &mut spelled);
    with_parameters_apart(database, &mut spelled, &ViewColumns::new(), &ViewColumns::new());
    with_variables_apart(database, &mut spelled, &ViewColumns::new());
    with_spelled_defaults(database, &mut spelled);
    let routine = &spelled;
    let body = match routine.language.as_str() {
        "sql" => Some(crate::core::rql::triggers::without_comments(&routine.body)),
        "plpgsql" => plpgsql_return_expression(&routine.body)
            .or_else(|| computed_expression(routine))
            .map(|expression| format!("SELECT {expression}")),
        _ => None,
    };
    if let Some(body) = body
        && let Ok(text) = crate::pgwire::rewrite_statement_text(database, &body)
    {
        let first = if routine.temporaries_last() { crate::pgwire::permanent_first(database, &text) } else { None };
        spelled.body = first.unwrap_or_else(|| text.into_owned());
        spelled.language = "sql".to_string();
    }
    spelled
}

// ---------------------------------------------------------------------------
// Calls
// ---------------------------------------------------------------------------

/// A call of a known name in `sql`: where it is written (name to `)`), its
/// name, without the mark of [`marked_for`], and its argument texts.
#[derive(Clone)]
pub(super) struct Call {
    pub(super) span: std::ops::Range<usize>,
    pub(super) name: String,
    pub(super) args: Vec<String>,
    /// The last argument is written `VARIADIC`, which `args` has without the
    /// word: the array itself.
    pub(super) variadic: bool,
    /// Where each of `args` begins.
    pub(super) at: Vec<usize>,
    /// Marked ([`marked_for`]), or written `public.f(…)`, or `"in"(…)` for a
    /// word of the grammar's: never the engine's own function.
    pub(super) of_a_routine: bool,
}

/// `args` with the `VARIADIC` of the last one taken off, and whether it had it.
pub(super) fn without_variadic(mut args: Vec<String>) -> (Vec<String>, bool) {
    const WORD: &str = "VARIADIC";
    let marked = args.last().is_some_and(|last| {
        crate::core::sql_scan::starts_with_keyword(last, WORD) && !last[WORD.len()..].trim_start().is_empty()
    });
    if marked && let Some(last) = args.last_mut() {
        *last = last[WORD.len()..].trim_start().to_string();
    }
    (args, marked)
}

/// The calls of `names`, those of routines, in `sql` that stand in no other's
/// arguments, in the order they are written.
pub(super) fn outermost_calls(sql: &str, names: &dyn Fn(&str) -> bool) -> Vec<Call> {
    outermost(outermost_or_nested_calls(sql, names))
}

fn outermost(calls: Vec<Call>) -> Vec<Call> {
    let mut out: Vec<Call> = Vec::new();
    for call in calls {
        // In order of their starts: one inside another follows it.
        if !out.last().is_some_and(|last| call.span.end <= last.span.end) {
            out.push(call);
        }
    }
    out
}

/// Whether `text` calls a function the evaluator does not have: a `CREATE
/// FUNCTION` one, if anything.
pub(super) fn calls_an_unknown_function(text: &str) -> bool {
    !calls_in(text, &|name: &str| !crate::core::rql::expr::is_function(name)).is_empty()
}

/// Every call of `names`, those of routines, in `sql`, those in another's
/// arguments included. One of a name the engine answers is a routine's only
/// where it says so ([`marked_for`]): who owns the routine is not asked here.
pub(super) fn outermost_or_nested_calls(sql: &str, names: &dyn Fn(&str) -> bool) -> Vec<Call> {
    let mut calls = named_in(sql, names);
    calls.retain(|call| call.of_a_routine || call.name.starts_with("__rdb_") || !is_engines(&call.name));
    calls
}

/// [`calls_in`] by the routines' own names: a mark ([`marked_for`]) is taken
/// off, and kept as `of_a_routine`.
fn named_in(sql: &str, names: &dyn Fn(&str) -> bool) -> Vec<Call> {
    let mut calls = calls_in(sql, &|name: &str| names(unmarked(name).0));
    for call in &mut calls {
        if let (plain, true) = unmarked(&call.name) {
            call.name = plain.to_string();
            call.of_a_routine = true;
        }
    }
    calls
}

/// The calls in `sql` of routines of `database`, by the routines' own names,
/// and not those of the engine's functions of such names.
async fn routine_calls(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Vec<Call>, Refusal> {
    let found = named_in(sql, &|name: &str| is_known(database, name));
    Box::pin(of_routines(database, found, tx)).await
}

/// Whether `text` calls `name` with a number of arguments `of` holds of.
pub(crate) fn calls_function(text: &str, name: &str, of: &dyn Fn(usize) -> bool) -> bool {
    crate::core::sql_scan::contains_ignore_ascii_case(text, name.as_bytes())
        && named_in(text, &|n: &str| n == name).iter().any(|call| of(call.args.len()))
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
    database.functions.holds(name)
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
        let may_be = called_with_as_many(&routines, call.args.len());
        // (Of several that their types tell apart, which it is is not known
        // yet: one of another role's leaves the call the engine's.)
        let mut meant = !may_be.is_empty();
        for routine in may_be {
            let key = crate::core::rql::routine_rights::key_for(&rows, routine);
            let own = crate::core::rql::privileges::owner_of(&rows, &key).is_some_and(|owner| writers.iter().any(|w| w == owner));
            meant = meant && (call.of_a_routine || own || is_everyones(database, &rows, routine, tx).await);
        }
        if meant {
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
    let may_be = called_with_as_many(routines, called.args);
    for routine in &may_be {
        if !called.of_its_writer && !is_everyones(database, rows, routine, tx).await {
            return None;
        }
    }
    may_be.first().copied()
}

/// The functions of `routines` that a call with `args` arguments may be of.
fn called_with_as_many(routines: &[Routine], args: usize) -> Vec<&Routine> {
    let functions = || routines.iter().filter(|r| r.kind == RoutineKind::Function);
    let whole: Vec<&Routine> = functions().filter(|r| r.arg_types.len() == args).collect();
    if whole.is_empty() { functions().filter(|r| r.takes(args)).collect() } else { whole }
}

/// The calls `found` that are of the database's routines, and not of the
/// engine's own functions of the names ([`called_function`]).
async fn of_routines(database: &Arc<Database>, found: Vec<Call>, tx: Option<TxId>) -> Result<Vec<Call>, Refusal> {
    if !found.iter().any(|call| is_engines(&call.name)) {
        return Ok(found);
    }
    let rows = crate::core::rql::privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?;
    let mut out = Vec::with_capacity(found.len());
    for call in found {
        if is_engines(&call.name) {
            let routines = load(database, Some(&call.name), tx).await.map_err(|e| ("XX000", e))?;
            let called = Called { name: call.name.clone(), args: call.args.len(), of_its_writer: call.of_a_routine };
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
    let mut out: Vec<String> = named_in(sql, &|n: &str| is_known(database, n)).into_iter().map(|c| c.name).collect();
    out.sort();
    out.dedup();
    out
}

/// The functions of `database` that `sql` calls, each by the types it gives
/// where those tell it: whose rights are asked for.
pub(crate) async fn functions_called(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Vec<Routine>, String> {
    // (What no function takes is the statement's to report.)
    let told = Box::pin(named_calls(database, sql, tx)).await.ok().flatten();
    let calls = routine_calls(database, told.as_deref().unwrap_or(sql), tx).await.map_err(|(_, e)| e)?;
    let mut calls: Vec<(String, usize)> = calls.into_iter().map(|call| (call.name, call.args.len())).collect();
    calls.sort();
    calls.dedup();
    let mut out: Vec<Routine> = Vec::new();
    for (name, args) in calls {
        let mut found = load(database, Some(&name), tx).await?;
        found.retain(|r| r.kind == RoutineKind::Function);
        if found.iter().any(|r| r.takes(args)) {
            found.retain(|r| r.takes(args));
        }
        out.extend(found);
    }
    Ok(out)
}

/// [`called_routines`], each with the number of arguments it is given: one
/// name may be several functions ([`called_function`]).
pub(crate) fn called_with(database: &Database, sql: &str) -> Vec<Called> {
    let called = |c: Call| Called { args: c.args.len(), of_its_writer: c.of_a_routine, name: c.name };
    let mut out: Vec<Called> = named_in(sql, &|n: &str| is_known(database, n)).into_iter().map(called).collect();
    out.sort();
    out.dedup();
    out
}

/// The function of `routines`, those of one name, that a call with `args`
/// arguments is of: the one that takes as many, or the first, whose call is
/// then refused.
fn called_one(routines: &[Routine], args: usize) -> Option<&Routine> {
    called_with_as_many(routines, args).first().copied().or_else(|| routines.iter().find(|r| r.kind == RoutineKind::Function))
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
/// arguments, and after the name of each routine called (`names`; none where
/// `rql::read_as` has put their bodies in before). A routine's rows and its
/// column go by its own name all the same. Without `sequences`, only the
/// routines are marked.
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
    crate::core::cancel::text_read(sql.len());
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
            let (at, args): (Vec<usize>, Vec<String>) = crate::core::sql_scan::split_top_level(&sql[k + 1..close], b',')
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
            let written = args.last().map_or(0, String::len);
            let (args, variadic) = without_variadic(args);
            let mut at: Vec<usize> = at;
            if let (true, Some(last), Some(arg)) = (variadic, at.last_mut(), args.last()) {
                *last += written - arg.len();
            }
            let call = Call { span: span_start..close + 1, name: word, args, variadic, at, of_a_routine };
            if !is_a_relation(sql, &call) {
                out.push(call);
            }
            continue;
        }
        i += 1;
    }
    out
}

/// `body` with each parameter replaced by its argument: `$n`, and a named
/// parameter wherever it stands as a bare word outside literals and quoted
/// identifiers (not after a `.`, which makes it a column of a relation).
pub(super) fn substitute(body: &str, routine: &Routine, args: &[String]) -> Result<String, Refusal> {
    let typed = args
        .iter()
        .zip(&routine.arg_types)
        .map(|(arg, ty)| cast_as(routine, arg, ty))
        .collect::<Result<Vec<String>, Refusal>>()?;
    put_for_parameters(body, routine, &typed)
}

/// `body` with each of `typed` for the parameter of `routine` it is of
/// ([`substitute`]).
fn put_for_parameters(body: &str, routine: &Routine, typed: &[String]) -> Result<String, Refusal> {
    let bytes = body.as_bytes();
    crate::core::cancel::text_read(bytes.len());
    // An argument is written wherever its parameter stands.
    let most = crate::core::stack_limit::most_text(body.len() + typed.iter().map(String::len).sum::<usize>());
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
                Some(arg) => {
                    crate::core::stack_limit::fits_text(most, out.len() + arg.len())?;
                    out.push_str(arg);
                }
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
            // `b'101'`: the constant's own letter, whatever variable is called so.
            if bytes.get(j) == Some(&b'\'') && matches!(word.as_str(), "b" | "x" | "e" | "n") {
                out.push_str(&body[i..j]);
                i = j;
                continue;
            }
            let after_dot = i > 0 && bytes[i - 1] == b'.';
            let before_dot = bytes.get(j) == Some(&b'.');
            match routine.arg_names.iter().position(|n| !n.is_empty() && *n == word) {
                Some(at) if !after_dot && !before_dot => {
                    crate::core::stack_limit::fits_text(most, out.len() + typed[at].len())?;
                    out.push_str(&typed[at]);
                }
                _ => out.push_str(&body[i..j]),
            }
            i = j;
            continue;
        }
        let ch = body[i..].chars().next().expect("in bounds");
        out.push(ch);
        i += ch.len_utf8();
    }
    Ok(out)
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
    /// Set for a call in a `FROM` list, which stands for rows.
    pub rows: Option<RowsOf>,
    /// The column definition list after the call, which its rows are written
    /// without.
    pub(crate) list: Option<std::ops::Range<usize>>,
    /// `WITH ORDINALITY` follows the call, and is in `span`.
    ordinality: bool,
}

/// The rows a call in a `FROM` list stands for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowsOf {
    pub shape: RowsShape,
    /// The columns' names and types; of a function whose rows are single
    /// values, the one column and the type it returns.
    pub columns: Vec<(String, String)>,
    /// No alias is written after the call: its rows go by the function's name.
    unnamed: bool,
    /// The columns are variables of the body, whose values are the row:
    /// `RETURNS TABLE (…)` and `OUT` parameters.
    pub(crate) variables: bool,
    /// The one `OUT` parameter that is a row of a table: the row is its value.
    pub(crate) row_variable: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowsShape {
    /// `RETURNS TABLE (…)`, or a set of several `OUT` parameters.
    Table,
    /// `RETURNS SETOF <table>`.
    Rows,
    /// `RETURNS SETOF <type>`.
    Values,
    /// `RETURNS <table>`, or several `OUT` parameters: one row.
    Row,
    /// `RETURNS <type>`: one row of one value.
    Value,
}

/// The rows a call of `routine` stands for where `alias` follows it; `None`
/// where its declaration does not tell their columns.
pub(super) fn rows_of(database: &Database, routine: &Routine, alias: Option<String>) -> Result<Option<RowsOf>, Refusal> {
    let unnamed = alias.is_none();
    let outputs = routine.out_columns();
    let variables = outputs.iter().any(|(mode, ..)| *mode != 'r');
    if let Some(columns) = routine.table_columns()? {
        let shape = if routine.returns_set { RowsShape::Table } else { RowsShape::Row };
        return Ok(Some(RowsOf { shape, columns, unnamed, variables: variables || routine.returns_set && outputs.is_empty(), row_variable: None }));
    }
    // (A type's name is that type, whatever table has it too.)
    let of_a_table = match crate::core::rql::expr::cast_target(&routine.return_type) {
        Some(_) => None,
        None => table_type_columns(database, &routine.return_type),
    };
    if let Some(columns) = of_a_table {
        let shape = if routine.returns_set { RowsShape::Rows } else { RowsShape::Row };
        let row_variable = outputs.into_iter().next().filter(|(mode, ..)| *mode != 'r').map(|(_, name, _)| name);
        return Ok(Some(RowsOf { shape, columns, unnamed, variables: false, row_variable }));
    }
    if matches!(routine.return_type.as_str(), "record" | "trigger" | "") || routine.returns_set && routine.return_type == "void" {
        return Ok(None);
    }
    let shape = if routine.returns_set { RowsShape::Values } else { RowsShape::Value };
    // (One `OUT` parameter names the column, whatever the relation is called.)
    let name = match outputs.into_iter().next() {
        Some((_, name, _)) => name,
        None => alias.filter(|a| !a.is_empty()).unwrap_or_else(|| routine.name.clone()),
    };
    Ok(Some(RowsOf { shape, columns: vec![(name, routine.return_type.clone())], unnamed, variables, row_variable: None }))
}

/// The visible columns of the table `name`, each with the type to cast a
/// value of it to.
fn table_type_columns(database: &Database, name: &str) -> Option<Vec<(String, String)>> {
    let view = database.schema_view(name)?;
    let mut fields: Vec<_> =
        view.schema().fields.iter().filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name)).collect();
    fields.sort_by_key(|f| f.write_order);
    Some(fields.iter().map(|f| (f.name.clone(), column_type_name(f, view.schema()))).collect())
}

/// The column definition list after a call: `AS r(a int, b text)`.
struct DefinitionList {
    /// The list; with the `AS` of one that names no relation.
    span: std::ops::Range<usize>,
    columns: Vec<(String, String)>,
    unnamed: bool,
}

/// The column definition list after the call that ends at byte `end` of
/// `text`. `AS r(a, b)` names columns that have a type already, and is none.
fn definition_list(text: &str, end: usize) -> Result<Option<DefinitionList>, Refusal> {
    let bytes = text.as_bytes();
    let blanks = |mut i: usize| {
        while bytes.get(i).is_some_and(u8::is_ascii_whitespace) {
            i += 1;
        }
        i
    };
    let name_end = |i: usize| match bytes.get(i) {
        Some(b'"') => crate::core::sql_scan::quoted_end(bytes, i, b'"').min(bytes.len()),
        _ => i + bytes[i.min(bytes.len())..].iter().take_while(|b| b.is_ascii_alphanumeric() || **b == b'_' || **b >= 0x80).count(),
    };
    let start = blanks(end);
    let (mut at, mut past) = (start, name_end(start));
    let written_as = text[at..past].eq_ignore_ascii_case("AS");
    if written_as {
        at = blanks(past);
        past = name_end(at);
    }
    let unnamed = at == past;
    if unnamed && !written_as || !written_as && super::whole_rows::NO_ALIAS.iter().any(|w| text[at..past].eq_ignore_ascii_case(w)) {
        return Ok(None);
    }
    let open = blanks(past);
    if bytes.get(open) != Some(&b'(') {
        return Ok(None);
    }
    let Some(close) = crate::core::sql_scan::matching_close(text, open) else { return Ok(None) };
    let first = blanks(open + 1);
    let after = blanks(name_end(first));
    if after >= close || bytes[after] == b',' {
        return Ok(None);
    }
    let list = parameters(&text[open + 1..close])?;
    let columns = list.names.into_iter().zip(list.types).collect();
    Ok(Some(DefinitionList { span: if unnamed { start } else { open }..close + 1, columns, unnamed }))
}

const NO_LIST_ALLOWED: &str = "a column definition list is only allowed for functions returning \"record\"";
const LIST_REQUIRED: &str = "a column definition list is required for functions returning \"record\"";

/// `routine`, an SQL function that returns `record`, with a body whose columns
/// are those of `list`.
fn defined(routine: &Routine, list: &DefinitionList) -> Result<Routine, Refusal> {
    use crate::core::rql::views::quote_ident;
    let body = body_of(routine)?;
    let mut items = Vec::with_capacity(list.columns.len());
    let mut names = Vec::with_capacity(list.columns.len());
    for (n, (name, ty)) in list.columns.iter().enumerate() {
        let own = format!("__c{}", n + 1);
        items.push(format!("{} AS {}", cast_as(routine, &own, ty)?, quote_ident(name)));
        names.push(own);
    }
    let body = format!("SELECT {} FROM ({body}) AS __rows({})", items.join(", "), names.join(", "));
    Ok(Routine { body, ..routine.clone() })
}

impl RunCall {
    /// What the call in a `FROM` list is written as: the rows in `json`, an
    /// array of objects whose members `c0`, `c1`, … are the columns' values as
    /// text; of a function that returns one value, that value. With no `json`,
    /// a row of NULLs of the same types, for a statement described.
    pub(crate) fn relation(&self, rows: &RowsOf, json: Option<&Option<String>>) -> Result<String, Refusal> {
        self.relation_of(rows, json, None)
    }

    /// [`RunCall::relation`]; the array is what the expression `kept` gives
    /// when that is given.
    fn relation_of(&self, rows: &RowsOf, json: Option<&Option<String>>, kept: Option<&str>) -> Result<String, Refusal> {
        use crate::core::rql::views::quote_ident;
        let read = json.is_some() && rows.shape != RowsShape::Value;
        let mut list = Vec::with_capacity(rows.columns.len());
        for (n, (name, ty)) in rows.columns.iter().enumerate() {
            let value = match json {
                Some(_) if read => format!("__e.value #>> '{{c{n}}}'"),
                Some(Some(value)) => crate::auth::quote(value),
                _ => "NULL".to_string(),
            };
            let value = match json {
                _ if ty == "void" => format!("CAST({value} AS text)"),
                Some(_) => returned_as(&self.routine, &value, ty)?,
                None => cast_as(&self.routine, &value, ty)?,
            };
            list.push(format!("{value} AS {}", quote_ident(name)));
        }
        if self.ordinality {
            list.push(if read { "__e.n AS ordinality" } else { "CAST(NULL AS bigint) AS ordinality" }.to_string());
        }
        // (`__e`: an argument in `kept` reads the statement's own `e`.)
        let from = match json {
            Some(json) if read => {
                let json = kept.map_or_else(|| crate::auth::quote(json.as_deref().unwrap_or("[]")), str::to_string);
                let named = if self.ordinality { "WITH ORDINALITY AS __e(value, n)" } else { "AS __e(value)" };
                format!(" FROM jsonb_array_elements(CAST(({json}) AS jsonb)) {named}")
            }
            _ => String::new(),
        };
        let relation = format!("(SELECT {}{from})", list.join(", "));
        Ok(if rows.unnamed { format!("{relation} AS {}", quote_ident(&self.routine.name)) } else { relation })
    }
}

/// The outermost calls in `sql` of PL/pgSQL functions to run before the
/// statement does: a body other than `BEGIN RETURN <expression>; END`,
/// not a trigger function, not set-returning outside a `FROM` list, and
/// every argument a constant (no column of the statement), so one run answers for every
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
    let outermost = outermost(routine_calls(database, sql, tx).await?);
    let mut out = Vec::new();
    let mut from_items: Option<Vec<crate::core::rql::lock_set::RelationRef>> = None;
    let mut acl: Option<std::sync::Arc<Vec<crate::core::rql::privileges::AclRow>>> = None;
    let alters = crate::core::sql_scan::starts_with_keyword(crate::core::sql_scan::after_leading_comments(sql).trim_start(), "ALTER");
    for call in outermost {
        // A `DEFAULT` or a `CHECK` beside a `USING` is evaluated again for
        // each row: its call stays.
        if alters && !in_a_using(sql, call.span.start) {
            continue;
        }
        let routines = load_to_call(database, &call.name, tx).await.map_err(|e| ("XX000", e))?;
        // A branch that is not taken ends a recursion: run for the values its
        // statement comes to (`runs_by_value`), and not before them.
        if may_be_passed_over(sql, call.span.start)
            && let Some(own) = routines.iter().find(|r| r.kind == RoutineKind::Function && r.arg_types.len() == call.args.len())
            && !own.may_give_rows()
            && calls_itself(own)
            && !super::run_once::may_act(database, &own.body, tx).await
            && !unsteady(database, sql, tx).await
        {
            continue;
        }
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
        // One in an `ALTER … USING` too, whoever's it is, that is the same for
        // every row: the scan that works the values out asks no policy.
        let kept = alters && routine.volatility != 'v';
        if (role.is_some() || kept)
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
                && (kept || crate::core::rql::privileges::is_definer(rows, &super::routine_rights::key(&routine)))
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
        if routine.return_type != "trigger"
            && call.args.iter().all(|a| is_constant(a))
            && let Some(run) = Box::pin(super::run_form::of(database, &routine, tx)).await?
        {
            routine = run;
        }
        if routine.language != "plpgsql"
            || routine.return_type == "trigger"
            || plpgsql_return_expression(&routine.body).is_some()
            || !call.args.iter().all(|a| is_constant(a))
        {
            continue;
        }
        let from_items = from_items.get_or_insert_with(|| crate::core::rql::lock_set::function_references(sql));
        let mut list = None;
        let rows = match from_items.iter().find(|r| r.span.start == call.span.start) {
            Some(item) => {
                let Some((rows, taken)) = rows_and_list(database, &routine, sql, &call, item.aliased)? else {
                    continue;
                };
                list = taken;
                Some(rows)
            }
            None if routine.returns_set => continue,
            None => None,
        };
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
        let bare = rows.is_none() && bare_select_item(sql, &call.span);
        out.push(RunCall { span: call.span.clone(), bare, routine, args: call.args.clone(), rows, list, ordinality: false });
    }
    Ok(out)
}

/// Whether the call at byte `at` of `sql`, a query, stands in a `CASE` or a
/// `coalesce`, which may not come to it.
fn may_be_passed_over(sql: &str, at: usize) -> bool {
    use crate::core::rql::lock_set::{Tok, is_kw, tokens_spanned};
    let holds = |word: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(sql, word);
    let head = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    if !crate::core::sql_scan::starts_with_keyword(head, "SELECT") || !(holds(b"CASE") || holds(b"COALESCE")) {
        return false;
    }
    let (toks, spans) = tokens_spanned(sql);
    // What is open where the call stands: a CASE, and each parenthesis with
    // whether it is that of a `coalesce`.
    let mut cases = 0usize;
    let mut open: Vec<bool> = Vec::new();
    for i in 0..spans.partition_point(|span| span.start < at) {
        match &toks[i] {
            Tok::Punct('(') => open.push(i > 0 && is_kw(&toks[i - 1], "COALESCE")),
            Tok::Punct(')') => {
                open.pop();
            }
            word if is_kw(word, "CASE") => cases += 1,
            word if is_kw(word, "END") => cases = cases.saturating_sub(1),
            _ => {}
        }
    }
    cases > 0 || open.contains(&true)
}

/// Whether the body of `routine` calls it.
pub(super) fn calls_itself(routine: &Routine) -> bool {
    calls_function(&routine.body, &routine.name, &|args| routine.takes(args))
}

/// A function that is run for the values its calls in a statement are made
/// with, its value kept for each ([`with_values_of`]).
pub(crate) struct RunByValue {
    /// As it is run.
    pub(crate) routine: Routine,
    /// The body as it was declared.
    pub(crate) body: String,
    /// Whether it is run only for what it tells the client: it is described
    /// put in.
    pub(crate) may_be_put_in: bool,
}

/// The functions that `sql` calls for a value and that cannot be put in it: a
/// body with loops, writes, handlers, one that calls itself. `role` is asked
/// for EXECUTE when given.
pub(crate) async fn runs_by_value(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    role: Option<&str>,
) -> Result<Vec<RunByValue>, Refusal> {
    if names_routines(sql) || !may_call_a_routine(database, sql).await {
        return Ok(Vec::new());
    }
    let mut asked: Vec<(String, usize)> = Vec::new();
    let mut out = Vec::new();
    let calls = routine_calls(database, sql, tx).await?;
    for call in &calls {
        let of = (call.name.clone(), call.args.len());
        if asked.contains(&of) {
            continue;
        }
        let by_column =
            calls.iter().any(|c| c.name == of.0 && c.args.len() == of.1 && !c.args.iter().all(|a| is_constant(a)));
        let found = load_to_call(database, &of.0, tx).await.map_err(|e| ("XX000", e))?;
        let routine = found.into_iter().find(|r| r.kind == RoutineKind::Function && r.arg_types.len() == of.1);
        asked.push(of);
        let Some(routine) = routine else { continue };
        let gives_rows = routine.returns_set
            || routine.return_type == "record"
            || routine.return_type.starts_with("table(")
            || routine.returns_a_table_row(database);
        if gives_rows || routine.return_type == "trigger" {
            continue;
        }
        let run = match Box::pin(super::run_form::for_rows(database, &routine, tx)).await? {
            None if by_column => super::run_form::of_a_with(database, &routine, false)?.map(|run| (run, false)),
            run => run,
        };
        let Some((run, may_be_put_in)) = run else { continue };
        if let Some(role) = role {
            let acl = crate::core::rql::privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?;
            if !crate::core::rql::privileges::may_execute(acl.as_slice(), role, &super::routine_rights::key(&routine)) {
                return Err(("42501", format!("permission denied for function {}", routine.name)));
            }
        }
        out.push(RunByValue { routine: run, body: routine.body, may_be_put_in });
    }
    Ok(out)
}

/// `sql` with what `given` writes for each call of `runs` in it: asked with
/// the function's place in `runs`, how many such calls stand in one another
/// there, and the arguments as text. How deep they stand in `sql` comes with
/// it. A call in a `FROM` list is left.
pub(crate) fn with_values_of(
    sql: &str,
    runs: &[RunByValue],
    given: &mut dyn FnMut(usize, usize, &[String]) -> String,
) -> Result<(String, usize), Refusal> {
    let known = |n: &str| runs.iter().any(|run| run.routine.called_as() == n);
    let calls = outermost_calls(sql, &known);
    if calls.is_empty() {
        return Ok((sql.to_string(), 0));
    }
    let items = crate::core::rql::lock_set::function_references(sql);
    let mut edits = Vec::with_capacity(calls.len());
    let mut within = Vec::new();
    let mut deepest = 0;
    for call in calls {
        let of = |run: &RunByValue| run.routine.called_as() == call.name && run.routine.arg_types.len() == call.args.len();
        let Some(at) = runs.iter().position(of).filter(|_| !items.iter().any(|item| item.span.start == call.span.start)) else {
            continue;
        };
        let mut below = 0;
        let mut args = Vec::with_capacity(call.args.len());
        for arg in &call.args {
            let (text, deep) = with_values_of(arg, runs, &mut *given)?;
            below = below.max(deep);
            args.push(text);
        }
        let routine = &runs[at].routine;
        let value = given(at, below + 1, &shown_arguments(routine, &args)?);
        let mut value = match routine.return_type.eq_ignore_ascii_case("void") {
            true => format!("CAST({value} AS text)"),
            false => returned_as(routine, &value, &routine.return_type)?,
        };
        if bare_select_item(sql, &call.span) {
            value = format!("{value} AS {}", crate::core::rql::views::quote_ident(&routine.name));
        } else {
            within.push(call.span.start);
        }
        edits.push((call.span, value));
        deepest = deepest.max(below + 1);
    }
    edits.extend(names_of_items(sql, &within).into_iter().map(|(at, name)| (at..at, format!(" AS {}", crate::core::rql::views::quote_ident(&name)))));
    Ok((crate::core::sql_scan::put_in(sql, edits), deepest))
}

/// The name of each select item of `sql` that one of `calls`, by where they
/// start, is a part of, and where it is written: the item takes its name from
/// the call (`f(a)::text`, a `CASE` whose `ELSE` it is), which is put in.
fn names_of_items(sql: &str, calls: &[usize]) -> Vec<(usize, String)> {
    use crate::core::rql::lock_set::{Tok, is_kw, past_parens, tokens_spanned};
    const ENDS: [&str; 14] = [
        "FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT", "INTO",
    ];
    let mut out = Vec::new();
    if calls.is_empty() {
        return out;
    }
    let (toks, spans) = tokens_spanned(sql);
    let is = |i: usize, word: &str| toks.get(i).is_some_and(|tok| is_kw(tok, word));
    for select in (0..toks.len()).filter(|&i| is(i, "SELECT")) {
        let mut first = select + 1;
        if is(first, "DISTINCT") || is(first, "ALL") {
            first += 1;
            if is(first, "ON") {
                first = past_parens(&toks, first + 1);
            }
        }
        let mut i = first;
        loop {
            let tok = toks.get(i);
            let ends = match tok {
                None | Some(Tok::Punct(')' | ';')) => true,
                Some(_) => ENDS.iter().any(|word| is(i, word)) && !(is(i, "FROM") && is(i - 1, "DISTINCT")),
            };
            if (ends || tok == Some(&Tok::Punct(','))) && i > first {
                let item = spans[first].start..spans[i - 1].end;
                let (expression, alias) = crate::core::rql::join::split_expr_alias(&sql[item.clone()]);
                let name = crate::core::rql::join::pg_column_name(expression);
                if alias.is_none() && name != "?column?" && calls.iter().any(|call| item.contains(call)) {
                    out.push((item.end, name));
                }
                first = i + 1;
            }
            if ends {
                break;
            }
            i = if tok == Some(&Tok::Punct('(')) { past_parens(&toks, i) } else { i + 1 };
        }
    }
    out
}

/// The outermost calls of `runs` in `sql`: where each stands, its place in
/// `runs`, its arguments, and those as text of their types.
#[allow(clippy::type_complexity)]
pub(crate) fn calls_of(sql: &str, runs: &[RunByValue]) -> Result<Vec<(std::ops::Range<usize>, usize, Vec<String>, Vec<String>)>, Refusal> {
    let known = |n: &str| runs.iter().any(|run| run.routine.called_as() == n);
    let mut out = Vec::new();
    for call in outermost_calls(sql, &known) {
        let of = |run: &RunByValue| run.routine.called_as() == call.name && run.routine.arg_types.len() == call.args.len();
        if let Some(at) = runs.iter().position(of) {
            let shown = shown_arguments(&runs[at].routine, &call.args)?;
            out.push((call.span, at, call.args, shown));
        }
    }
    Ok(out)
}

/// Whether what stands at `at` is in the `USING` of an `ALTER TABLE`'s action.
fn in_a_using(sql: &str, at: usize) -> bool {
    use crate::core::rql::join::find_keyword;
    crate::core::sql_scan::starts_with_keyword(crate::core::sql_scan::after_leading_comments(sql).trim_start(), "ALTER")
        && find_keyword(sql, "USING", 0).is_some()
        && crate::core::sql_scan::split_top_level(sql, b',').iter().any(|action| {
            let start = action.as_ptr() as usize - sql.as_ptr() as usize;
            (start..start + action.len()).contains(&at) && find_keyword(&sql[start..at], "USING", 0).is_some()
        })
}

/// The rows the call in a `FROM` list of `sql` stands for ([`rows_of`]), and
/// its column definition list.
fn rows_and_list(
    database: &Database,
    routine: &Routine,
    sql: &str,
    call: &Call,
    aliased: bool,
) -> Result<Option<(RowsOf, Option<std::ops::Range<usize>>)>, Refusal> {
    let list = definition_list(sql, call.span.end)?;
    Ok(match list {
        Some(_) if routine.return_type != "record" => return Err(("42601", NO_LIST_ALLOWED.to_string())),
        Some(list) => {
            let shape = if routine.returns_set { RowsShape::Rows } else { RowsShape::Row };
            Some((RowsOf { shape, columns: list.columns, unnamed: list.unnamed, variables: false, row_variable: None }, Some(list.span)))
        }
        None => rows_of(database, routine, aliased.then(|| alias_after(sql, call.span.end)))?.map(|rows| (rows, None)),
    })
}

/// Whether the database has functions at all.
pub fn has_functions(database: &Database) -> bool {
    database.has_table(FUNCTION_TABLE)
}

/// Whether `sql` may call a function that gives rows, by the names read last.
pub fn may_call_for_rows(database: &Database, sql: &str) -> bool {
    let registry = &database.functions;
    !registry.names.is_empty() && a_call_may_be_of(sql, &|name| registry.may_give_rows(name))
}

/// Whether a call of `name` may give rows or a row, by the names read last.
pub(super) fn may_give_rows(database: &Database, name: &str) -> bool {
    database.functions.may_give_rows(name)
}

/// Whether a word before a `(` of `sql` is one of `names`. One walk of the
/// text, however many functions there are. A quoted name and a comment before
/// a `(` are not read: they may be any.
fn a_call_may_be_of(sql: &str, names: &dyn Fn(&str) -> bool) -> bool {
    let bytes = sql.as_bytes();
    memchr::memchr_iter(b'(', bytes).any(|open| {
        let before = bytes[..open].trim_ascii_end();
        let skipped = &bytes[before.len()..open];
        if before.ends_with(b"\"") || before.ends_with(b"*/") {
            return true;
        }
        // The line before this one may end in a comment.
        if skipped.contains(&b'\n') || skipped.contains(&b'\r') {
            let line = before.iter().rposition(|b| matches!(b, b'\n' | b'\r')).map_or(0, |at| at + 1);
            if memchr::memmem::find(&before[line..], b"--").is_some() {
                return true;
            }
        }
        let part = |b: &u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$' | 0x80..);
        let start = before.iter().rposition(|b| !part(b)).map_or(0, |at| at + 1);
        // A name starts with no digit (`calls_in`).
        let start = start + before[start..].iter().take_while(|b| b.is_ascii_digit() || **b == b'$').count();
        start < before.len() && names(&String::from_utf8_lossy(&before[start..]).to_ascii_lowercase())
    })
}

/// A PL/pgSQL function called in a `FROM` list with arguments that read the
/// items before it: it is run for each set of them there is.
pub struct CallByRow {
    pub call: RunCall,
    /// The arguments as a query in the call's place reads them, each cast to
    /// its parameter's type and shown as text.
    placed: Vec<String>,
    lateral: bool,
}

impl CallByRow {
    pub(crate) fn rows(&self) -> Option<&RowsOf> {
        self.call.rows.as_ref()
    }

    /// The arguments shown as text, each column with its relation.
    pub(crate) fn arguments(&self) -> Vec<String> {
        self.placed.clone()
    }

    /// `sql` with the rows kept under `key` in the call's place.
    pub(crate) fn put_in(&self, sql: &str, key: &str) -> Result<String, Refusal> {
        let Some(rows) = self.rows() else { return Ok(sql.to_string()) };
        let kept = format!("__rdb_kept_rows('{key}', {})", self.placed.join(", "));
        let relation = self.call.relation_of(rows, Some(&None), Some(&kept))?;
        let lateral = if self.lateral && !after_lateral(sql, self.call.span.start) { "LATERAL " } else { "" };
        Ok(self.with(sql, format!("{lateral}{relation}")))
    }

    fn with(&self, sql: &str, relation: String) -> String {
        let mut edits = vec![(self.call.span.clone(), relation)];
        edits.extend(self.call.list.clone().map(|list| (list, String::new())));
        crate::core::sql_scan::put_in(sql, edits)
    }
}

/// How many calls of one statement are run for each row beside them.
pub(crate) const MOST_CALLS_BY_ROW: usize = 16;

fn shown_arguments(routine: &Routine, args: &[String]) -> Result<Vec<String>, Refusal> {
    args.iter()
        .zip(&routine.arg_types)
        .map(|(arg, ty)| {
            let value = cast_as(routine, arg, ty)?;
            // With its blanks, which a cast to text takes.
            Ok(match base_type(&routine.types, ty).as_str() {
                "bpchar" => format!("CAST((__rdb_shown({value})) AS text)"),
                _ => format!("CAST(({value}) AS text)"),
            })
        })
        .collect()
}

/// Whether the byte `at` of `sql` is within parentheses.
fn is_inside(sql: &str, at: usize) -> bool {
    let (toks, spans) = crate::core::rql::lock_set::tokens_spanned(sql);
    crate::core::rql::lock_set::depth_at(&toks, spans.partition_point(|span| span.start < at)) > 0
}

/// The first call in `sql` of a PL/pgSQL function that gives rows, or of an
/// SQL one that is run as such, in a `FROM` list and with an argument that
/// reads a column. `role` is asked for EXECUTE when given.
pub async fn call_by_row(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    role: Option<&str>,
) -> Result<Option<CallByRow>, Refusal> {
    let known = |n: &str| database.functions.may_give_rows(n);
    let calls = outermost_calls(sql, &known);
    if calls.iter().all(|c| c.args.iter().all(|a| is_constant(a))) {
        return Ok(None);
    }
    // (What is after a `WITH ORDINALITY` is the call's alias.)
    let plain = super::row_calls::without_ordinality(sql);
    let from_items = crate::core::rql::lock_set::function_references(&plain);
    for mut call in calls {
        if call.args.iter().all(|a| is_constant(a)) {
            continue;
        }
        let Some(item) = from_items.iter().find(|r| r.span.start == call.span.start) else { continue };
        let routines = load_to_call(database, &call.name, tx).await.map_err(|e| ("XX000", e))?;
        let Some(routine) = routines
            .into_iter()
            .find(|r| r.kind == RoutineKind::Function && r.arg_types.len() == call.args.len())
        else {
            continue;
        };
        if !routine.may_give_rows() {
            continue;
        }
        let routine = match routine.language.as_str() {
            "plpgsql" => routine,
            _ => match super::run_form::of_a_with(database, &routine, is_inside(&plain, call.span.start))? {
                Some(run) => run,
                None => continue,
            },
        };
        let Some((rows, list)) = rows_and_list(database, &routine, &plain, &call, item.aliased)? else { continue };
        // (A single value is not kept with the rows of others.)
        if rows.shape == RowsShape::Value {
            continue;
        }
        let end = super::row_calls::ordinality_after(sql, call.span.end);
        let ordinality = end.is_some();
        if let Some(role) = role {
            let acl = crate::core::rql::privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?;
            if !crate::core::rql::privileges::may_execute(acl.as_slice(), role, &super::routine_rights::key(&routine)) {
                return Err(("42501", format!("permission denied for function {}", routine.name)));
            }
        }
        // Placed as in a query with rows of its own: a column is told by its
        // relation there.
        const ROWS: &str = "SELECT 1 FROM (SELECT 1 AS __rdb_none) AS __rdb_rows";
        let names = call_scope::Text::new(sql);
        let mut views = ViewColumns::new();
        read_view_columns(database, names.relations(), tx, &mut views).await;
        let placed = call_scope::placed(&names, &call.span, ROWS, &[], &|n: &str| columns_of(database, &views, n))
            .map_err(|refused| refused.of(&routine.name))?;
        let shown = shown_arguments(&routine, &placed.args)?;
        // After another item the planner reads a column of the queries around
        // this one in a `LATERAL` item alone.
        let lateral = placed.lateral || placed.outside && after_an_item(sql, call.span.start);
        call.span.end = end.unwrap_or(call.span.end);
        let call = RunCall { span: call.span, bare: false, routine, args: call.args, rows: Some(rows), list, ordinality };
        return Ok(Some(CallByRow { call, placed: shown, lateral }));
    }
    Ok(None)
}

/// What in a body, or in what it calls, gives another answer each time it is
/// asked: a function that has it is not run once for several rows.
pub(crate) async fn unsteady(database: &Arc<Database>, body: &str, tx: Option<TxId>) -> bool {
    const WORDS: &[&str] = &[
        "random", "gen_random_uuid", "uuid_generate", "uuidv4", "uuidv7", "clock_timestamp", "timeofday", "nextval", "setval",
        "setseed",
    ];
    let mut read: Vec<String> = Vec::new();
    let mut bodies = vec![body.to_string()];
    while let Some(body) = bodies.pop() {
        if WORDS.iter().any(|w| crate::core::sql_scan::contains_ignore_ascii_case(&body, w.as_bytes())) || read.len() > 64 {
            return true;
        }
        for name in called_routines(database, &body) {
            if read.contains(&name) {
                continue;
            }
            match load(database, Some(&name), tx).await {
                Ok(found) => bodies.extend(found.into_iter().map(|r| r.body)),
                Err(_) => return true,
            }
            read.push(name);
        }
    }
    false
}

/// Whether what `sql` writes as calls is not to be read as those: a body is
/// read when it runs, and `DROP FUNCTION f(int)` calls nothing.
fn names_routines(sql: &str) -> bool {
    let words = crate::core::sql_scan::after_leading_comments(sql).trim_start();
    let mut words = words.split_whitespace().map(str::to_ascii_uppercase).filter(|w| w != "OR" && w != "REPLACE");
    let first = words.next().unwrap_or_default();
    matches!(first.as_str(), "COMMENT" | "DROP" | "ALTER" | "GRANT" | "REVOKE" | "CALL" | "DO")
        || first == "CREATE" && matches!(words.next().as_deref(), Some("FUNCTION" | "PROCEDURE" | "TRIGGER"))
}

/// `sql` with the calls of the database's functions that give rows, or a
/// row, where the engine reads them (`row_calls`, `select_sets`); `None`
/// where it has none.
pub async fn set_calls(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    if !has_functions(database) {
        return Ok(None);
    }
    refresh(database, None).await;
    if !may_call_for_rows(database, sql) && !crate::core::sql_scan::contains_ignore_ascii_case(sql, b"ordinality") {
        return Ok(None);
    }
    if names_routines(sql) {
        return Ok(None);
    }
    let written = Box::pin(super::row_calls::rewrite(database, sql, tx)).await?;
    let text = written.as_deref().unwrap_or(sql);
    let moved = match sets_moved(database, text, tx).await? {
        Some(moved) => Some(moved),
        // The engine's own that were left for one of the database's beside
        // them (`select_sets::rewrite_in`).
        None => super::select_sets::rewrite(text)?,
    };
    Ok(moved.or(written))
}

/// `sql` with the calls of the database's functions that return a set moved
/// from its select lists to its `FROM` lists (`select_sets`), `None` where it
/// has none. A function that returns `record` has its columns from the
/// definition list after a call in a `FROM` list: one without is refused.
async fn sets_moved(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    let known = |n: &str| may_give_rows(database, n);
    let calls = outermost_or_nested_calls(sql, &known);
    let mut gives: Vec<((String, usize), super::select_sets::Gives)> = Vec::new();
    let items = if calls.is_empty() { Vec::new() } else { crate::core::rql::lock_set::function_references(sql) };
    for call in &calls {
        let key = (call.name.clone(), call.args.len());
        if gives.iter().any(|(known, _)| *known == key) {
            continue;
        }
        let routines = load_to_call(database, &call.name, tx).await.map_err(|e| ("XX000", e))?;
        let Some(routine) = routines.iter().find(|r| r.kind == RoutineKind::Function && r.arg_types.len() == call.args.len())
        else {
            continue;
        };
        if routine.return_type == "record" {
            for item in items.iter().filter(|i| unmarked(&i.name).0.eq_ignore_ascii_case(&call.name)) {
                match definition_list(sql, item.span.end)? {
                    Some(list) if routine.language == "sql" => describes(database, routine, &list).await?,
                    Some(_) => {}
                    // (One this pass wrote, in a view's text.)
                    None if !item.aliased || !super::select_sets::is_ours(&alias_after(sql, item.span.end)) => {
                        return Err(("42601", LIST_REQUIRED.to_string()));
                    }
                    None => {}
                }
            }
        }
        if !routine.returns_set || routine.return_type == "void" {
            continue;
        }
        let columns = match rows_of(database, routine, None)? {
            // (A `RETURNS TABLE` of one column gives that column's value.)
            Some(rows) if rows.shape == RowsShape::Values || rows.shape == RowsShape::Table && rows.columns.len() == 1 => None,
            Some(rows) => Some(rows.columns.into_iter().map(|(name, _)| name).collect()),
            // The columns of a record are those its query answers.
            None if routine.language == "sql" => match columns_of_body(database, routine).await {
                Some(columns) => Some(columns.into_iter().map(|(name, _)| name).collect()),
                None => continue,
            },
            None => {
                let in_a_list = calls.iter().any(|c| c.name == call.name && !items.iter().any(|i| i.span.start == c.span.start));
                if in_a_list {
                    let message = "function returning record called in context that cannot accept type record";
                    return Err(("0A000", message.to_string()));
                }
                continue;
            }
        };
        gives.push((key, super::select_sets::Gives { columns }));
    }
    if gives.is_empty() {
        return Ok(None);
    }
    super::select_sets::rewrite_with(sql, &|name: &str, arguments: usize| {
        let (name, marked) = unmarked(name);
        if !marked && is_engines(name) {
            return None;
        }
        gives.iter().find(|((of, n), _)| of == name && *n == arguments).map(|(_, gives)| gives.clone())
    })
}

tokio::task_local! {
    /// How many bodies are being described, each called by the one before.
    static BODIES_DESCRIBED: u32;
}

/// The columns the query of an SQL function answers, its arguments NULL.
async fn columns_of_body(database: &Arc<Database>, routine: &Routine) -> Option<Vec<(String, crate::core::db_type::DbType)>> {
    let depth = BODIES_DESCRIBED.try_with(|d| *d).unwrap_or(0);
    // A function that calls itself has no end to be found here.
    if depth >= 4 {
        return None;
    }
    let nulls = vec!["NULL".to_string(); routine.arg_types.len()];
    let query = substitute(&body_of(routine).ok()?, routine, &nulls).ok()?;
    let described = BODIES_DESCRIBED.scope(depth + 1, crate::pgwire::describe_query(database, &query)).await;
    described.ok().flatten().map(|(columns, _)| columns)
}

/// Holds `list` to the columns of the function's query: as many, and each of
/// a type PostgreSQL assigns to the one it is said to be.
async fn describes(database: &Arc<Database>, routine: &Routine, list: &DefinitionList) -> Result<(), Refusal> {
    use crate::core::db_type::DbType;
    let Some(columns) = columns_of_body(database, routine).await else { return Ok(()) };
    let number = |ty: &DbType| {
        matches!(ty, DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::F32 | DbType::F64 | DbType::DECIMAL)
    };
    let fits = columns.len() == list.columns.len()
        && columns.iter().zip(&list.columns).all(|((_, from), (_, ty))| {
            // An enum or a domain is what its cast says.
            let Some(to) = crate::core::rql::expr::cast_target(ty) else { return true };
            match (from, &to) {
                // (A new uuid is described as text, and so may a json be.)
                (_, DbType::STRING | DbType::JSONTEXT | DbType::UUID) => true,
                (DbType::STRING, _) => false,
                (from, to) => number(from) == number(to),
            }
        });
    match fits {
        true => Ok(()),
        false => Err(("42P13", "return type mismatch in function declared to return record".to_string())),
    }
}

/// `sql` as it is described: each call [`plpgsql_calls_to_run`] would run is
/// a NULL of the type it returns, and nothing is run. `None` when there is
/// none. Left as written, `SELECT save('x')` was described as having no
/// columns, and a client that prepares its statements failed on the row.
pub async fn described_calls(database: &Arc<Database>, sql: &str) -> Option<String> {
    let mut runs = Box::pin(runs_by_value(database, sql, None, None)).await.unwrap_or_default();
    // (Put in, it is described as it always was.)
    runs.retain(|run| !run.may_be_put_in);
    let values = match runs.is_empty() {
        true => None,
        false => with_values_of(sql, &runs, &mut |_, _, _| "NULL".to_string()).ok().map(|(text, _)| text).filter(|text| text != sql),
    };
    let rows = described_rows(database, values.as_deref().unwrap_or(sql)).await;
    rows.or(values)
}

/// [`described_calls`] of the calls that are run before their statement, or
/// for the rows of a `FROM` list.
async fn described_rows(database: &Arc<Database>, sql: &str) -> Option<String> {
    let mut calls = plpgsql_calls_to_run(database, sql, None, None).await.ok()?;
    let mut text = sql.to_string();
    if may_call_for_rows(database, sql) {
        // (Boxed: few statements have one.)
        for _ in 0..MOST_CALLS_BY_ROW {
            let Some(call) = Box::pin(call_by_row(database, &text, None, None)).await.ok().flatten() else { break };
            text = call.with(&text, call.call.relation(call.rows()?, None).ok()?);
        }
        if text != sql {
            calls = plpgsql_calls_to_run(database, &text, None, None).await.ok()?;
        }
    }
    if calls.is_empty() {
        return (text != sql).then_some(text);
    }
    for call in calls.into_iter().rev() {
        if let Some(rows) = &call.rows {
            let relation = call.relation(rows, None).ok()?;
            if let Some(list) = &call.list {
                text.replace_range(list.clone(), "");
            }
            text.replace_range(call.span.clone(), &relation);
            continue;
        }
        let mut value = match call.routine.return_type.eq_ignore_ascii_case("void") {
            true => "CAST(NULL AS text)".to_string(),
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
            if !crate::core::sql_scan::starts_with_keyword(one, "SELECT") {
                return None;
            }
            substitute(one, routine, &by_position).ok().map(|query| format!("({query})"))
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
    // What stands beside it first: most calls of a long text are part of an
    // expression, and what follows reads the text up to each.
    let before = sql[..span.start].trim_end().as_bytes();
    let ends = |word: &[u8]| before.len() >= word.len() && before[before.len() - word.len()..].eq_ignore_ascii_case(word);
    if !(ends(b",") || ends(b"SELECT") || ends(b"DISTINCT") || ends(b" ALL")) || !ends_an_item(&sql[span.end..]) {
        return false;
    }
    crate::core::cancel::text_read(span.start);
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
    true
}

/// Whether `after` begins with what ends an item of a select list, or is
/// nothing.
fn ends_an_item(after: &str) -> bool {
    let after = after.trim_start();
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
pub(crate) fn is_constant(expr: &str) -> bool {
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
pub(crate) fn plpgsql_return_expression(body: &str) -> Option<String> {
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
    // `RETURN NEXT …`, `RETURN QUERY …`: rows, which running it gives.
    if ["NEXT", "QUERY"].iter().any(|word| crate::core::sql_scan::starts_with_keyword(inner[7..].trim_start(), word)) {
        return None;
    }
    Some(inner[7..].trim().to_string())
}

/// What `call`, written in `text`, is put into it with: the arguments and
/// the routine's body with their names told apart (`rql::call_scope`). A call
/// is passed values, as in PostgreSQL: a name in an argument is the caller's.
fn placed_call(
    text: &call_scope::Text<'_>,
    call: &Call,
    routine: &Routine,
    columns: call_scope::Columns<'_>,
) -> Result<call_scope::Placed, Refusal> {
    let as_written = || call_scope::Placed { args: call.args.clone(), body: None, lateral: false, outside: false };
    if call.args.is_empty() || call.args.len() != routine.arg_types.len() {
        return Ok(as_written());
    }
    // A JavaScript body has no names of SQL's.
    let body = if routine.language == crate::core::js::LANGUAGE { Ok(String::new()) } else { body_of(routine) };
    // One that cannot be put in is refused where it would be.
    let Ok(body) = body else { return Ok(as_written()) };
    call_scope::placed(text, &call.span, &body, &routine.arg_names, columns).map_err(|refused| refused.of(&routine.name))
}

/// A call in what a table keeps (`stored_calls`), as its body: no table's
/// columns are known here. `text` is what the call is written in.
pub(super) fn stored_call_text(text: &call_scope::Text<'_>, call: &Call, routine: &Routine) -> Result<String, Refusal> {
    if let Some(refusal) = routine.settings_refusal() {
        return Err(refusal);
    }
    let placed = match placed_call(text, call, routine, &|_: &str| None) {
        Ok(placed) => placed,
        // A column of the row a table keeps the expression for, given to a
        // body that reads a table: refused when it is declared. One an older
        // release took is evaluated as it was.
        Err(("0A000", _)) if !text.in_a_query(call.span.start) => {
            call_scope::Placed { args: call.args.clone(), body: None, lateral: false, outside: false }
        }
        Err(refusal) => return Err(refusal),
    };
    call_text_of(routine, placed.body, &placed.args, false, "", &FromCall::default())
}

/// The columns of the table `name`, or of the view, of those in `views`.
pub(crate) fn columns_of(database: &Database, views: &ViewColumns, name: &str) -> Option<Vec<String>> {
    match database.schema_view(name) {
        Some(view) => Some(view.schema().fields.iter().filter(|f| !f.is_deleted).map(|f| f.name.clone()).collect()),
        // The catalogue's own are known too, unless a view has the name.
        None => match views.get(name) {
            Some(known) => known.clone(),
            None if database.names_a_view(name) => None,
            None => crate::core::rql::catalog_views::columns_of(&name.to_ascii_lowercase())
                .map(|columns| columns.iter().map(|(column, _)| column.to_string()).collect()),
        },
    }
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
    // (One that no call can put in is refused where it would be.)
    let Some(query) = body_query(routine) else { return Ok(None) };
    // Its parameters are no names of its own.
    let places: Vec<String> = (1..=routine.arg_types.len()).map(|n| format!("${n}")).collect();
    let query = format!("({})", put_for_parameters(&query, routine, &places)?);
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
/// `text` as read for a call before, `views` are the views met so far and
/// `writers` the roles whose text the statement is.
#[allow(clippy::too_many_arguments)]
async fn bound_arguments<'t>(
    database: &Arc<Database>,
    text: &'t str,
    scope: &mut Option<Scope<'t>>,
    views: &mut std::collections::HashMap<String, ViewDef>,
    call: &Call,
    routine: &Routine,
    writers: &[String],
    tx: Option<TxId>,
) -> Result<Option<Bound>, Refusal> {
    let names = |a: &String| a.bytes().any(|b| b.is_ascii_alphabetic() || b == b'_' || b == b'"' || b >= 0x80);
    // (One that no call can put in is refused where it would be.)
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
        for call in routine_calls(database, &text, tx).await? {
            let (name, args) = (call.name, call.args.len());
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

/// The columns of views by name, `None` for one whose are not known.
pub(crate) type ViewColumns = std::collections::HashMap<String, Option<Vec<String>>>;

/// Reads into `views` the columns of those of `names` that are views.
pub(crate) async fn read_view_columns(database: &Arc<Database>, names: Vec<String>, tx: Option<TxId>, views: &mut ViewColumns) {
    let mut names: Vec<String> = names
        .into_iter()
        .filter(|n| !views.contains_key(n) && database.names_a_view(n) && database.schema_view(n).is_none())
        .collect();
    names.sort();
    names.dedup();
    if names.is_empty() {
        return;
    }
    let found = crate::core::rql::views::load(database, Some(&names), tx).await.unwrap_or_default();
    for name in names {
        let columns = found.iter().find(|v| v.name == name).and_then(|view| match view.columns.is_empty() {
            false => Some(view.columns.clone()),
            true => call_scope::output_columns(&view.definition, &|n: &str| columns_of(database, views, n)),
        });
        views.insert(name, columns);
    }
}

/// The query a function's call is put in as, its parameters by name.
pub(super) fn body_of(routine: &Routine) -> Result<String, Refusal> {
    let body = body_as_written(routine)?;
    // An aggregate of the arguments alone is of the body's one row, and not of
    // the rows of the query the call stands in.
    Ok(super::from_less_values::body_with_its_folds(&body, &routine.arg_names).unwrap_or(body))
}

fn body_as_written(routine: &Routine) -> Result<String, Refusal> {
    Ok(match routine.language.as_str() {
        "sql" if !super::run_form::is_one_query(&routine.body) => {
            return Err((
                "0A000",
                format!(
                    "function {}: a body that is more than one query is run where the call stands by itself: not where an \
                     argument reads a column, nor in what a table keeps",
                    routine.name
                ),
            ));
        }
        "sql" => {
            let body = plain_body(&routine.body)?;
            // (`(VALUES …)` is put in with parentheses of its own.)
            let bare = crate::core::sql_scan::without_outer_parentheses(&body);
            if crate::core::sql_scan::starts_with_keyword(bare, "VALUES") { bare.to_string() } else { body }
        }
        // (An `OUT` parameter is a variable, which only running it has.)
        _ => match Some(routine).filter(|r| r.declared.is_empty()).and_then(|r| {
            plpgsql_return_expression(&r.body).or_else(|| computed_expression(r))
        }) {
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
                        "PL/pgSQL function {}: a call whose arguments read a column is not supported here for this \
                         body. One that writes, or gives another answer each time it is run, is run for each row \
                         where its call is a whole item of the select list of a SELECT or an INSERT … SELECT",
                        routine.name
                    ),
                ));
            }
        },
    })
}

/// What a call of `routine` with `args` is written as in a statement.
#[cfg(test)]
fn call_text(routine: &Routine, args: &[String], in_from: bool, alias: &str, from: &FromCall) -> Result<String, Refusal> {
    call_text_of(routine, None, args, in_from, alias, from)
}

/// A `void` function's NULL, which PostgreSQL gives of SQL's own: the call is
/// computed and its value is not given.
/// ([`super::stored_calls`] knows the words.)
fn nothing_of(call: &str) -> String {
    format!("(CASE WHEN ({call}) IS NULL THEN CAST(NULL AS text) END)")
}

/// What a call of `routine` with `args` is written as in a statement, its
/// body being `body` when that is given.
fn call_text_of(
    routine: &Routine,
    body: Option<String>,
    args: &[String],
    in_from: bool,
    alias: &str,
    from: &FromCall,
) -> Result<String, Refusal> {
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
    if in_from && routine.return_type == "void" && !routine.returns_set {
        // One row of nothing, whatever the body's query gives.
        let value = call_text_of(routine, body, args, false, "", from)?;
        let quoted = crate::core::rql::views::quote_ident;
        let one = format!("(SELECT {value} AS {})", quoted(from.value.as_deref().unwrap_or(&routine.name)));
        return Ok(if alias.is_empty() { one } else { format!("{one} AS {}", quoted(alias)) });
    }
    let body = match body {
        Some(body) => body,
        None => body_of(routine)?,
    };
    let maybe_null = null_test(routine, args)?;
    let unread = if in_from { None } else { unread_folds(routine, &body, args, maybe_null.as_deref())? };
    let body = substitute(&body, routine, args)?;
    if in_from {
        let body = under_declared_names(routine, body, args)?;
        let body = from.value.as_ref().and_then(|name| value_named(&body, name, from.own.as_deref())).unwrap_or(body);
        let body = from.row.as_ref().and_then(|names| super::body_names::in_place(&body, names)).unwrap_or(body);
        let body = match &maybe_null {
            Some(is_null) => format!("SELECT * FROM ({body}) AS __strict WHERE NOT ({is_null})"),
            None => body,
        };
        let body = match &from.one {
            Some((columns, padded)) => super::row_calls::first_row(&body, columns, from.value.is_some(), *padded).unwrap_or(body),
            None => body,
        };
        // Aliased by the statement (`f(1) AS x`), or by its own name.
        return Ok(if alias.is_empty() {
            format!("({body})")
        } else {
            format!("({body}) AS {}", crate::core::rql::views::quote_ident(alias))
        });
    }
    if routine.returns_set {
        return Err(("0A000", format!("set-returning function {} must be called in a FROM list here", routine.name)));
    }
    // `SELECT <expression>` alone: the expression itself.
    let many = super::select_sets::gives_a_set(&body);
    let lone_expression = !many && {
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
        first_row_only(body, many)
    };
    let reading = |value: String| match &unread {
        Some(read) => format!("(CASE WHEN {read} THEN ({value}) END)"),
        None => value,
    };
    if routine.return_type == "void" && routine.language != "plpgsql" {
        let value = reading(value);
        return Ok(nothing_of(&value));
    }
    if routine.return_type == "void" {
        let value = format!("(CASE WHEN ({}) IS NULL THEN CAST('' AS text) ELSE '' END)", reading(value));
        return Ok(match maybe_null {
            Some(is_null) => format!("(CASE WHEN {is_null} THEN NULL ELSE {value} END)"),
            None => value,
        });
    }
    let value = reading(cast_as(routine, &value, &routine.return_type)?);
    Ok(match maybe_null {
        Some(is_null) => format!("(CASE WHEN {is_null} THEN NULL ELSE {value} END)"),
        None => value,
    })
}

/// `body` with its first row alone, the value of a function that returns one:
/// a query of more is no error there, as a subquery's is. `many`: it is known
/// to give a set. A query that has one row is left as it is, which more of the
/// passes after this read.
fn first_row_only(body: String, many: bool) -> String {
    let at = |kw: &str| crate::core::rql::join::find_keyword(&body, kw, 0);
    if at("FOR").is_some() {
        return body;
    }
    if ["LIMIT", "OFFSET", "FETCH"].iter().any(|kw| at(kw).is_some()) {
        let one = at("LIMIT").is_some_and(|limit| body[limit + "LIMIT".len()..].trim() == "1");
        return if one { body } else { format!("SELECT * FROM ({body}) AS __first LIMIT 1") };
    }
    let sorted = crate::core::rql::join::find_phrase(&body, &["ORDER", "BY"], 0).is_some();
    let rows = match (at("SELECT"), at("FROM")) {
        (Some(select), Some(from)) if select < from => {
            let list = &body[select..from];
            let nested = list["SELECT".len()..].to_ascii_uppercase().contains("SELECT");
            at("GROUP").is_some()
                || nested
                || crate::core::rql::join::find_keyword(list, "OVER", 0).is_some()
                || !super::distinct_on::calls_an_aggregate(list)
        }
        _ => at("VALUES") == Some(0),
    };
    let rows = rows || ["UNION", "INTERSECT", "EXCEPT"].iter().any(|kw| at(kw).is_some());
    if many || sorted || rows { format!("{body} LIMIT 1") } else { body }
}

/// A condition that is always so and reads each of `args` that is an
/// aggregate's and that neither `body` nor `tested` ([`null_test`]) reads: the
/// query a call `f(sum(a))` is in gives one row for a group, whatever `f`
/// makes of the sum. `None` where there is no such argument.
fn unread_folds(routine: &Routine, body: &str, args: &[String], tested: Option<&str>) -> Result<Option<String>, Refusal> {
    let folds: Vec<usize> = (0..args.len())
        .filter(|&n| folds_rows(&args[n]) && !tested.is_some_and(|tested| tested.contains(args[n].as_str())))
        .collect();
    if folds.is_empty() {
        return Ok(None);
    }
    let mark = |n: usize| format!("__rdb_given_{n}_");
    let marks: Vec<String> = (0..args.len()).map(mark).collect();
    let read = substitute(body, routine, &marks)?;
    let tests: Vec<String> = folds
        .into_iter()
        .filter(|&n| !read.contains(&mark(n)))
        .map(|n| format!("(({}) IS NULL) IS NOT NULL", args[n]))
        .collect();
    Ok((!tests.is_empty()).then(|| tests.join(" AND ")))
}

/// Whether `arg` calls an aggregate outside its subqueries.
fn folds_rows(arg: &str) -> bool {
    use super::distinct_on::may_call_an_aggregate;
    use super::lock_set::{Tok, is_kw, past_parens, tokens_spanned};
    if !may_call_an_aggregate(arg) {
        return false;
    }
    let (toks, spans) = tokens_spanned(arg);
    let mut own = String::with_capacity(arg.len());
    let (mut i, mut copied) = (0, 0);
    while i < toks.len() {
        let query = toks[i] == Tok::Punct('(')
            && toks.get(i + 1).is_some_and(|t| ["SELECT", "WITH", "VALUES"].iter().any(|w| is_kw(t, w)));
        if !query {
            i += 1;
            continue;
        }
        let past = past_parens(&toks, i).max(i + 1);
        own.push_str(&arg[copied..spans[i].start]);
        copied = spans.get(past - 1).map_or(arg.len(), |s| s.end);
        i = past;
    }
    own.push_str(&arg[copied..]);
    may_call_an_aggregate(&own)
}

/// Whether an argument of a strict function's call is NULL, as a condition:
/// the body is not asked then. `None` where none can be. (An argument that
/// answers otherwise the second time, `nextval('s')`, is taken for a value.)
fn null_test(routine: &Routine, args: &[String]) -> Result<Option<String>, Refusal> {
    if !routine.strict {
        return Ok(None);
    }
    let mut tests = Vec::new();
    for (arg, ty) in args.iter().zip(&routine.arg_types) {
        let is_a_value = arg.bytes().all(|b| b.is_ascii_digit() || b == b'.')
            || arg.starts_with('\'') && crate::core::sql_scan::string_literal_end(arg.as_bytes(), 0, false) == arg.len();
        if !is_a_value && !crate::core::rql::generated::is_volatile(arg) {
            tests.push(format!("({}) IS NULL", cast_as(routine, arg, ty)?));
        }
    }
    Ok((!tests.is_empty()).then(|| tests.join(" OR ")))
}

/// `body`, the query of a call in a `FROM` list, with its columns under the
/// names `RETURNS TABLE (…)` gives them. Where an argument reads a row beside
/// the call the query stays one level from it, its items renamed where they
/// stand.
fn under_declared_names(routine: &Routine, body: String, args: &[String]) -> Result<String, Refusal> {
    let Some(columns) = routine.table_columns()? else { return Ok(body) };
    let selects = ["SELECT", "VALUES", "WITH"].iter().any(|word| crate::core::sql_scan::starts_with_keyword(&body, word));
    if !selects {
        return Ok(body);
    }
    let names: Vec<String> = columns.iter().map(|(name, _)| name.clone()).collect();
    // What `OUT` parameters give has their types, whatever the query's are.
    let casts = !routine.declared.is_empty() && routine.language == "sql";
    let cast = |n: usize, value: &str| match crate::core::rql::expr::cast_target(&base_type(&routine.types, &columns[n].1)) {
        Some(_) => cast_as(routine, value, &columns[n].1),
        None => Ok(value.to_string()),
    };
    // (A domain's cast reads its value more than once, and a set is one only
    // as a whole item.)
    if casts && routine.types.is_empty() && !super::select_sets::gives_a_set(&body) {
        let cast = |n: usize, value: &str| cast(n, value).unwrap_or_else(|_| value.to_string());
        if let Some(body) = super::body_names::cast_in_place(&body, &names, &cast) {
            return Ok(body);
        }
    }
    if !args.iter().all(|a| is_constant(a)) {
        return Ok(super::body_names::in_place(&body, &names).unwrap_or(body));
    }
    let own = call_scope::output_columns(&body, &|_: &str| None);
    if !casts && own.is_some_and(|own| own.iter().eq(columns.iter().map(|(name, _)| name))) {
        return Ok(body);
    }
    let names: Vec<String> = names.iter().map(|name| crate::core::rql::views::quote_ident(name)).collect();
    let read = match casts {
        true => {
            let items = names.iter().enumerate().map(|(n, name)| Ok::<String, Refusal>(format!("{} AS {name}", cast(n, name)?)));
            items.collect::<Result<Vec<String>, Refusal>>()?.join(", ")
        }
        false => names.join(", "),
    };
    // Each by its name: a list after the call (`AS f(a, b)`) renames them, and
    // is not read over a `*`.
    let names = names.join(", ");
    Ok(format!("SELECT {read} FROM ({body}) AS __rows({names})"))
}

/// `body`, the query of a function that returns single values, with its column
/// called `name`: the function's alias, or its own name. Under the query's own
/// name, `SELECT g FROM f(1) g` was a row and not the value. `None` where it
/// is called so already, or the query's column is not known. `own_columns`
/// are the query's where its text alone does not tell them.
fn value_named(body: &str, name: &str, own_columns: Option<&[String]>) -> Option<String> {
    use crate::core::rql::join::{find_keyword, pg_column_name};
    if !crate::core::sql_scan::starts_with_keyword(body, "SELECT") {
        return super::body_names::one_value(body, name, own_columns);
    }
    let end = ["FROM", "WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "UNION", "INTERSECT", "EXCEPT"]
        .iter()
        .filter_map(|word| find_keyword(body, word, 0))
        .min()
        .unwrap_or(body.len());
    let Some(items) = super::outer_columns::select_items(&body["SELECT".len()..end]) else {
        return super::body_names::one_value(body, name, own_columns);
    };
    let [(own, expression)] = items.as_slice() else { return None };
    let aliased = crate::core::rql::cte::without_set_quantifier(&body["SELECT".len()..end]).trim().len() != expression.len();
    let own = &if aliased { own.clone() } else { super::body_names::without_alias(own, expression) };
    if own == name {
        return None;
    }
    // Renamed where it stands, but not where the query reads either name
    // further on: `ORDER BY id` would then sort by the value called `id`.
    let read = |name: &str| super::body_names::has_word(&body[end..], name);
    if aliased && pg_column_name(expression) != *own && read(own) || read(name) {
        if own == super::body_names::UNNAMED {
            return super::body_names::unnamed(body, name);
        }
        let (own, name) = (crate::core::rql::views::quote_ident(own), crate::core::rql::views::quote_ident(name));
        return Some(format!("SELECT {own} AS {name} FROM ({body}) AS __rows"));
    }
    let (before, after) = ("SELECT * FROM (", ") AS __rows");
    let listed = format!("{before}{body}{after}({})", crate::core::rql::views::quote_ident(name));
    let named = crate::core::sql_scan::derived_column_lists(&listed)?;
    Some(named.strip_prefix(before)?.strip_suffix(after)?.to_string())
}

/// The query a call of `routine` puts in a statement ([`call_text`]), with a
/// NULL of its type for each parameter: what the check of a function's body
/// reads. `None` for one no call can put in, or that holds no query.
pub(crate) fn query_put_in(routine: &Routine) -> Option<String> {
    let nulls = vec!["NULL".to_string(); routine.arg_types.len()];
    substitute(&body_query(routine)?, routine, &nulls).ok()
}

/// [`query_put_in`] with its parameters as they are written.
fn body_query(routine: &Routine) -> Option<String> {
    if routine.language == crate::core::js::LANGUAGE {
        return None;
    }
    body_of(routine).ok().filter(|body| crate::pgwire::split_statements(body).len() == 1)
}

/// What a call is written with, beyond the call.
///
/// Of one in a `FROM` list, the name its rows go by (the alias written after
/// it, or the function's), and the columns of the table a `RETURNS SETOF
/// <table>` function answers rows of. Only a JavaScript function reads those:
/// an SQL body names its own columns.
#[derive(Default)]
pub(super) struct FromCall {
    name: String,
    /// The name of the one column of a function that returns single values.
    value: Option<String>,
    /// The columns of its query, where its text does not tell them (a `*`, a
    /// `VALUES` list, a `WITH`).
    own: Option<Vec<String>>,
    /// The columns of the table whose rows it returns.
    row: Option<Vec<String>>,
    /// Of a function that returns no set: its columns' names, and whether it
    /// is a row of NULLs where its query has none.
    one: Option<(Vec<String>, bool)>,
    table_columns: Option<Vec<(String, String)>>,
}

/// `core::js::CALL_FUNCTION` over the function's shape, its source and the
/// arguments, each cast to its parameter's type. `columns`: those of the
/// rows a set-returning function answers, if it names any.
fn js_call(routine: &Routine, args: &[String], columns: Option<&[(String, String)]>) -> Result<String, Refusal> {
    let base = |ty: &str| base_type(&routine.types, ty);
    let attributes = crate::core::js::Attributes {
        strict: routine.strict,
        immutable: routine.volatility == 'i',
        rows: routine.returns_set,
    };
    let returns = match columns {
        Some(columns) => {
            let list: Vec<String> =
                columns.iter().map(|(name, ty)| format!("\"{}\" {}", name.replace('"', "\"\""), base(ty))).collect();
            format!("table({})", list.join(", "))
        }
        None => base(&routine.return_type),
    };
    let arguments: Vec<String> = routine.arg_types.iter().map(|ty| base(ty)).collect();
    let source = crate::core::js::encode_source(&routine.name, &routine.arg_names, &routine.body);
    crate::core::js::register(&source);
    let mut call = format!(
        "{}('{}', '{}'",
        crate::core::js::CALL_FUNCTION,
        crate::core::js::shape(&returns, &arguments, attributes),
        source
    );
    for (arg, ty) in args.iter().zip(&routine.arg_types) {
        call.push_str(", ");
        call.push_str(&cast_as(routine, arg, ty)?);
    }
    call.push(')');
    Ok(call)
}

/// A JavaScript function's answer cast to its return type, a `void` one's
/// NULL.
fn js_value(routine: &Routine, args: &[String]) -> Result<String, Refusal> {
    // A domain's check reads the value a second time, and so calls the
    // function again.
    let mut ty = type_name(&routine.return_type);
    for _ in 0..routine.types.len() {
        let Some(d) = routine.types.iter().find(|d| d.name == ty) else { break };
        if d.reads_again() && routine.volatility == 'v' {
            return Err((
                "0A000",
                format!(
                    "javascript function {} returns the domain {ty}, whose CHECK reads the value again: declare the \
                     function IMMUTABLE or STABLE",
                    routine.name
                ),
            ));
        }
        ty = type_name(&d.base);
    }
    let call = js_call(routine, args, None)?;
    if routine.return_type == "void" {
        return Ok(nothing_of(&call));
    }
    cast_as(routine, &call, &routine.return_type)
}

/// A call of a `LANGUAGE javascript` function. As a value: the call, cast
/// to the return type. In a `FROM` list: one row of that value, or for a
/// set the elements of the array it returns,
/// `(SELECT … FROM jsonb_array_elements(…) AS __e(value))`: a `RETURNS TABLE
/// (…)` or `SETOF <table>` row read from an object by its columns' names, a
/// `SETOF <type>` row the element itself.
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
        return js_value(routine, args);
    }
    let aliased = |relation: String| {
        if alias.is_empty() { relation } else { format!("{relation} AS {}", quote_ident(alias)) }
    };
    let column = quote_ident(if from.name.is_empty() { &routine.name } else { &from.name });
    // One row of one column for a function that returns a value, as
    // PostgreSQL reads a scalar function in a FROM list.
    if !routine.returns_set {
        return Ok(aliased(format!("(SELECT {} AS {column})", js_value(routine, args)?)));
    }
    let columns = routine.table_columns()?.or_else(|| from.table_columns.clone());
    let call = js_call(routine, args, columns.as_deref())?;
    // An expression over the element, cast: bare where nothing holds it to more.
    let cast = |value: &str, ty: &str| {
        if routine.types.is_empty() && !matches!(ty, "oid" | "name") {
            Ok(format!("CAST({value} AS {})", crate::core::rql::type_modifier::without_bit_length(ty)))
        } else {
            cast_as(routine, value, ty)
        }
    };
    let is_document = |ty: &str| matches!(base_type(&routine.types, ty).as_str(), "json" | "jsonb");
    let relation = match columns {
        Some(columns) => {
            let list: Vec<String> = columns
                .iter()
                .map(|(name, ty)| {
                    let path = crate::auth::quote(&format!("{{{}}}", name.replace('\\', "\\\\").replace('"', "\\\"")));
                    // A document column keeps its document; any other is
                    // read from the member's text.
                    let member = format!("__e.value {} {path}", if is_document(ty) { "#>" } else { "#>>" });
                    Ok(format!("{} AS {}", cast(&member, ty)?, quote_ident(name)))
                })
                .collect::<Result<_, Refusal>>()?;
            format!("(SELECT {} FROM jsonb_array_elements(CAST(({call}) AS jsonb)) AS __e(value))", list.join(", "))
        }
        None => {
            let elements =
                if is_document(&routine.return_type) { "jsonb_array_elements" } else { "jsonb_array_elements_text" };
            format!(
                "(SELECT {} AS {column} FROM {elements}(CAST(({call}) AS jsonb)) AS __e(value))",
                cast("__e.value", &routine.return_type)?
            )
        }
    };
    Ok(aliased(relation))
}

/// The name of the type of `field`, a column of `schema`, for a cast to it.
pub(super) fn column_type_name(field: &crate::core::row::schema::SchemaField, schema: &crate::core::row::schema::TableSchema) -> String {
    use crate::core::db_type::DbType;
    use crate::core::rql::catalog_model;
    match field.db_type {
        DbType::JSONB => "jsonb".to_string(),
        DbType::DATETIME if !field.without_time_zone => "timestamptz".to_string(),
        DbType::ARRAY => catalog_model::format_type(catalog_model::column_type_oid(field, schema), None)
            .filter(|name| {
                let element = name.trim_end_matches("[]");
                // `character` alone is `character(1)`.
                !element.starts_with("character") && crate::core::rql::expr::cast_target(element).is_some()
            })
            .unwrap_or_else(|| "text[]".to_string()),
        _ => crate::core::value_codec::pg_input_type_name(&field.literal_type()).to_string(),
    }
}

/// The alias written after a `FROM` item that ends at `end`: `f(1) AS x`,
/// `f(1) x`. "" when the next word is not one.
pub(super) fn alias_after(text: &str, end: usize) -> String {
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
    let text = inline_calls_of(database, sql, tx, role, writers, Of { invokers_only, ..Of::default() }).await?;
    with_types_stored(database, text, tx).await
}

/// `text`, which has the bodies of functions in it, with the enum types and
/// domains of those in their stored form.
async fn with_types_stored(database: &Arc<Database>, text: Option<String>, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    let Some(text) = text else { return Ok(None) };
    let stored = Box::pin(crate::core::rql::user_types::of_bodies(database, &text, tx)).await?;
    Ok(Some(stored.unwrap_or(text)))
}

/// [`inline_calls`] of every call, each body read as the role it runs as
/// (`rql::read_as`): its tables are marked, for a text that is held to its
/// policies next. What a `SECURITY DEFINER` function's body reads with its
/// owner's rights is not the caller's to name in an argument
/// ([`bound_arguments`]); the sequences it takes values from are its owner's
/// to ask about (`Bodies::asked`); and where the text around a call is read as
/// somebody else (`Bodies::callers`: a view's, a policy's, another function's)
/// the body names nothing of it ([`read_apart`]).
pub(crate) async fn inline_calls_as(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    role: Option<&str>,
    bodies: &crate::core::rql::read_as::Bodies<'_>,
) -> Result<Option<String>, Refusal> {
    let text = inline_calls_of(database, sql, tx, role, bodies.writers, Of { bodies: Some(bodies), ..Of::default() }).await?;
    with_types_stored(database, text, tx).await
}

/// [`inline_calls`] of the functions that run as who calls them, for text
/// that is not all `role`'s own (a policy's, a view's written out): what they
/// name is told from what the text reads ([`read_apart`]).
pub(crate) async fn inline_apart(database: &Arc<Database>, sql: &str, tx: Option<TxId>, role: &str) -> Result<Option<String>, Refusal> {
    let text = inline_calls_of(database, sql, tx, Some(role), &[], Of { invokers_only: true, apart: true, ..Of::default() }).await?;
    with_types_stored(database, text, tx).await
}

/// [`inline_calls_as`] of a statement with its views written out: each function
/// called there, whoever reads it, is told from what the view reads
/// ([`read_apart`]).
pub(crate) async fn inline_in_views_as(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    role: Option<&str>,
    bodies: &crate::core::rql::read_as::Bodies<'_>,
) -> Result<Option<String>, Refusal> {
    let text = inline_calls_of(database, sql, tx, role, bodies.writers, Of { apart: true, bodies: Some(bodies), ..Of::default() }).await?;
    with_types_stored(database, text, tx).await
}

/// [`inline_calls_as`] of a text that is only read, to see whose rights it is
/// asked with, for `caller` (`None`: a superuser): the marks of its tables are
/// good for no statement, and nothing its bodies read is asked for here.
/// `asked` marks the sequences that are a function's owner's to ask about.
pub(crate) async fn inline_as_owners(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    caller: Option<&str>,
    asked: Option<&crate::core::rql::sequence_rights::Asked>,
    writers: &[String],
) -> Result<Option<String>, Refusal> {
    inline_to_read(database, sql, tx, caller, asked, writers, false).await
}

/// [`inline_as_owners`] of a text with its views written out, as
/// [`inline_in_views_as`] has it.
pub(crate) async fn inline_in_views(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    caller: Option<&str>,
    asked: Option<&crate::core::rql::sequence_rights::Asked>,
) -> Result<Option<String>, Refusal> {
    inline_to_read(database, sql, tx, caller, asked, &[], true).await
}

async fn inline_to_read(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    caller: Option<&str>,
    asked: Option<&crate::core::rql::sequence_rights::Asked>,
    writers: &[String],
    in_views: bool,
) -> Result<Option<String>, Refusal> {
    use crate::core::rql::{read_as, view_marks};
    let marks = view_marks::Marks::new(database);
    let who = view_marks::Who { role: caller.unwrap_or_default().to_string(), superuser: caller.is_none() };
    let reader = read_as::Reader { who, apart: false };
    let read = std::sync::atomic::AtomicUsize::new(0);
    let bodies = read_as::Bodies {
        marks: &marks,
        reader: &reader,
        callers: false,
        ask: read_as::Ask::Nobody,
        temporaries: read_as::Temporaries::Unseen,
        within: &[],
        read: &read,
        writers,
        asked,
    };
    match in_views {
        true => inline_in_views_as(database, sql, tx, None, &bodies).await,
        false => inline_calls_as(database, sql, tx, None, &bodies).await,
    }
}

/// `routine` with a query for its body, and its parameters in that by
/// position; `None` for one whose body is no query to put in a statement.
pub(crate) fn by_position(routine: &Routine) -> Option<Routine> {
    if routine.kind != RoutineKind::Function || routine.language == crate::core::js::LANGUAGE {
        return None;
    }
    let body = body_of(routine).ok()?;
    let positions: Vec<String> = (1..=routine.arg_types.len()).map(|n| format!("${n}")).collect();
    Some(Routine {
        body: substitute(&body, routine, &positions).ok()?,
        arg_names: vec![String::new(); routine.arg_types.len()],
        language: "sql".to_string(),
        ..routine.clone()
    })
}

/// `body`, a routine's own text, with the calls in it as their bodies, to see
/// what it reads and never to run it: its parameters stand in it by name, and
/// are no columns to look for. A `SECURITY DEFINER` function's call is left:
/// what that reads is its own owner's (`rql::read_as`).
pub(crate) async fn body_to_read(database: &Arc<Database>, body: &str, tx: Option<TxId>, role: Option<&str>) -> Result<Option<String>, Refusal> {
    // (Its owner, who is `role`, wrote it.)
    let writers: Vec<String> = role.map(str::to_string).into_iter().collect();
    inline_calls_of(database, body, tx, role, &writers, Of { invokers_only: true, only_read: true, ..Of::default() }).await
}

/// How [`inline_calls_of`] puts the bodies in.
#[derive(Default, Clone, Copy)]
struct Of<'a> {
    /// As [`inline_calls`] has it.
    invokers_only: bool,
    /// For [`body_to_read`].
    only_read: bool,
    /// Every body is told from the text around it ([`read_apart`]), and not
    /// only one that runs with its owner's rights or is called in another's.
    apart: bool,
    /// For [`inline_calls_as`].
    bodies: Option<&'a crate::core::rql::read_as::Bodies<'a>>,
}

/// [`inline_calls`], as `of` says.
async fn inline_calls_of(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    role: Option<&str>,
    writers: &[String],
    of: Of<'_>,
) -> Result<Option<String>, Refusal> {
    let Of { invokers_only, only_read, apart, bodies } = of;
    // `COMMENT ON FUNCTION f(numeric)` names the function and calls nothing:
    // its body, with the type's name as an argument, was put there.
    if crate::core::sql_scan::starts_with_keyword(sql.trim_start(), "COMMENT") || !may_call_a_routine(database, sql).await {
        return Ok(None);
    }
    let mut acl: Option<std::sync::Arc<Vec<crate::core::rql::privileges::AclRow>>> = None;
    let mut cache: std::collections::HashMap<(String, usize), Vec<Routine>> = std::collections::HashMap::new();
    let marked = Box::pin(marked_for(database, sql, writers, tx)).await.map_err(|e| ("XX000", e))?;
    let told = marked.as_deref().unwrap_or(sql);
    // A declaration's calls are told by the types of its table's columns,
    // which are at hand where it is kept (`stored_calls::declared`).
    let declares = super::stored_calls::is_declaration(sql);
    // (Boxed: few statements have one, and all would carry its state.)
    let named = if may_complete_calls(database, told) { Box::pin(full_calls(database, told, tx, true, true, !declares)).await? } else { None };
    let mut changed = marked.is_some() || named.is_some();
    let mut text = named.or(marked).unwrap_or_else(|| sql.to_string());
    // Two calls in a body of a function whose body has two calls …: a short
    // text doubles at each level. What the bodies hold themselves is theirs.
    let mut most = crate::core::stack_limit::most_text(sql.len());
    let mut of_its_own = 32usize << 20;
    let mut views = ViewColumns::new();
    let mut queries: std::collections::HashMap<String, ViewDef> = std::collections::HashMap::new();
    // (An `ALTER … USING` is run as this gives it, but where it is asked only
    // what its functions read, `policy_paths::kept_values_refusal`.)
    let of_a_table = declares
        || (bodies.is_some_and(|bodies| bodies.callers)
            && crate::core::sql_scan::starts_with_keyword(crate::core::sql_scan::after_leading_comments(sql).trim_start(), "ALTER"));
    'pass: for _ in 0..MAX_DEPTH {
        // The outermost calls this pass: one inside another's arguments is
        // put into that body and inlined by the next.
        let calls: Vec<Call> = outermost(routine_calls(database, &text, tx).await?);
        if calls.is_empty() {
            return Ok(changed.then_some(text));
        }
        // The set-returning calls in a FROM list, by where they start.
        let from_items: Vec<(usize, bool)> = crate::core::rql::lock_set::function_references(&text)
            .into_iter()
            .map(|r| (r.span.start, r.aliased))
            .collect();
        let mut replaced: Vec<(std::ops::Range<usize>, String)> = Vec::new();
        let mut written = text.len();
        let names = call_scope::Text::new(&text);
        // The relations read by the bodies told from the text.
        let mut brought: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut scope: Option<Scope<'_>> = None;
        read_view_columns(database, names.relations(), tx, &mut views).await;
        for call in &calls {
            // The text before a call is read again for it, and a function
            // that calls itself twice doubles the text in each pass.
            crate::core::cancel::turn_async(crate::core::cancel::A_ROW + text.len())
                .await
                .map_err(|e| (crate::pgwire::sqlstate_for(&e), e))?;
            let kept = (call.name.clone(), call.args.len());
            if !cache.contains_key(&kept) {
                let mut found = load_to_call(database, &call.name, tx).await.map_err(|e| ("XX000", e))?;
                for routine in found.iter_mut().filter(|r| r.kind == RoutineKind::Function && r.arg_types.len() == call.args.len()) {
                    if routine.language == crate::core::js::LANGUAGE {
                        continue;
                    }
                    // The marks are put in its body as it is written out: a
                    // call in one of its strings is none there. They are on
                    // the calls of the engine's names that its writer means by
                    // routines of its own, or who runs it as itself.
                    routine.body = plain_body(&routine.body)?;
                    if let Some(of_writers) = body_of_its_writers(database, routine, writers, tx).await? {
                        *routine = of_writers;
                    }
                }
                for routine in found.iter_mut().filter(|r| r.language == "plpgsql") {
                    if let Some(body) = super::plpgsql_types::written(database, &routine.body) {
                        routine.body = body;
                    }
                    // (An SQL body has this from `load_to_call`.)
                    if routine.temporaries_last()
                        && let Some(mut query) = by_position(routine)
                    {
                        query.body = crate::pgwire::permanent_first(database, &query.body).unwrap_or(query.body);
                        *routine = query;
                    }
                }
                if let Some(bodies) = bodies {
                    let rows = match &acl {
                        Some(rows) => rows.clone(),
                        None => crate::core::rql::privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?,
                    };
                    acl = Some(rows.clone());
                    // One the role may not call is refused below.
                    let may = |r: &Routine| {
                        role.is_none_or(|role| crate::core::rql::privileges::may_execute(&rows, role, &super::routine_rights::key(r)))
                    };
                    for routine in found.iter_mut().filter(|r| r.kind == RoutineKind::Function && r.arg_types.len() == call.args.len() && may(r)) {
                        let ready = crate::core::rql::read_as::body(database, routine, &rows, tx, bodies).await?;
                        if let Some(ready) = ready {
                            *routine = ready;
                        }
                    }
                }
                most = most.saturating_add(found.iter().map(|r| r.body.len().saturating_mul(16)).sum());
                cache.insert(kept.clone(), found);
            }
            let routines = &cache[&kept];
            if declares && super::overloads::told_by_type(routines) {
                // Whichever it is, the role may run it, and those it is given
                // the values of.
                if let Some(role) = role {
                    if acl.is_none() {
                        acl = Some(crate::core::rql::privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?);
                    }
                    let inner = routine_calls(database, &text[call.span.clone()], tx).await?;
                    for inner in inner {
                        let found = load(database, Some(&inner.name), tx).await.map_err(|e| ("XX000", e))?;
                        for routine in found.iter().filter(|r| r.kind == RoutineKind::Function && r.takes(inner.args.len())) {
                            let key = super::routine_rights::key(routine);
                            if !crate::core::rql::privileges::may_execute(acl.as_deref().map(Vec::as_slice).unwrap_or_default(), role, &key) {
                                return Err(("42501", format!("permission denied for function {}", routine.name)));
                            }
                        }
                    }
                }
                continue;
            }
            let Some(routine) = routines
                .iter()
                .find(|r| r.kind == RoutineKind::Function && r.arg_types.len() == call.args.len())
                .or_else(|| routines.iter().find(|r| r.kind == RoutineKind::Function))
            else {
                continue;
            };
            if acl.is_none() {
                acl = Some(crate::core::rql::privileges::load_shared(database, tx).await.map_err(|e| ("XX000", e))?);
            }
            let rows = acl.as_deref().map(Vec::as_slice).unwrap_or_default();
            let key = super::routine_rights::key(routine);
            let definer = crate::core::rql::privileges::is_definer(rows, &key);
            if invokers_only && definer {
                continue;
            }
            if let Some(role) = role {
                if !crate::core::rql::privileges::may_execute(rows, role, &key) {
                    return Err(("42501", format!("permission denied for function {}", routine.name)));
                }
            }
            // Whether it reads with other rights than the caller's, who may
            // read anything where it is a superuser.
            let caller = bodies.map(|bodies| &bodies.reader.who).filter(|who| !who.superuser);
            let as_another =
                definer && caller.is_some_and(|who| crate::core::rql::privileges::owner_of(rows, &key) != Some(who.role.as_str()));
            let told_apart = !only_read && (apart || definer || bodies.is_some_and(|bodies| bodies.callers));
            if told_apart && let Some(body) = query_put_in(routine) {
                brought.extend(call_scope::relation_names(&body));
            }
            let of_itself = match told_apart {
                true => Box::pin(read_apart(database, &text, &mut scope, &mut queries, routine, tx)).await?,
                false => None,
            };
            let routine = of_itself.as_ref().unwrap_or(routine);
            let from = from_items.iter().find(|(start, _)| *start == call.span.start);
            let list = if from.is_some() { definition_list(&text, call.span.end)? } else { None };
            // (A row of a list's columns is a set to what follows.)
            let one = from.is_some() && !routine.returns_set;
            let with_columns;
            let routine = match &list {
                Some(_) if routine.return_type != "record" => return Err(("42601", NO_LIST_ALLOWED.to_string())),
                Some(list) if routine.language == "sql" => {
                    with_columns = defined(routine, list)?;
                    &with_columns
                }
                _ => routine,
            };
            if !only_read && let Some(refusal) = routine.settings_refusal() {
                return Err(refusal);
            }
            // (What is run and not put in is asked for its rights when it is.)
            if only_read && routine.language == "sql" && body_of(routine).is_err() {
                continue;
            }
            if routine.language != crate::core::js::LANGUAGE
                && let Ok(body) = body_of(routine)
            {
                // A `WITH` item of the statement is not the table of its name
                // that the body reads.
                if let Some(renamed) = call_scope::without_hiding(&names, call.span.start, &body) {
                    drop(scope);
                    text = renamed;
                    changed = true;
                    continue 'pass;
                }
                if !call.args.is_empty() {
                    read_view_columns(database, call_scope::Text::new(&body).relations(), tx, &mut views).await;
                }
            }
            let bound = match as_another {
                true => Box::pin(bound_arguments(database, &text, &mut scope, &mut queries, call, routine, writers, tx)).await?,
                false => None,
            };
            let placed = match bound {
                Some(bound) => Ok(call_scope::Placed {
                    body: Some(call_scope::relabelled(&body_of(routine)?, &bound.taken, &bound.args, &routine.arg_names)),
                    args: bound.args,
                    lateral: bound.lateral,
                    outside: true,
                }),
                None => placed_call(&names, call, routine, &|n: &str| columns_of(database, &views, n)),
            };
            let placed = match placed {
                Err(_) if only_read => call_scope::Placed { args: call.args.clone(), body: None, lateral: false, outside: false },
                // A column of the row a table keeps the expression for is one
                // of its values where the call is made (`rql::asked`).
                Err(("0A000", _)) if of_a_table && !names.in_a_query(call.span.start) => {
                    call_scope::Placed { args: call.args.clone(), body: None, lateral: false, outside: false }
                }
                placed => placed?,
            };
            let text_for = match from {
                Some((_, aliased)) => {
                    let unnamed = list.as_ref().map_or(!*aliased, |list| list.unnamed);
                    let alias = if unnamed { super::overloads::shown(&call.name) } else { "" };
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
                                    .map(|f| (f.name.clone(), column_type_name(f, view.schema())))
                                    .collect(),
                            );
                        }
                    }
                    if let Some(list) = &list {
                        written.table_columns = Some(list.columns.clone());
                    }
                    let name = if unnamed { super::overloads::shown(&call.name).to_string() } else { alias_after(&text, call.span.end) };
                    if !name.is_empty()
                        && routine.language != crate::core::js::LANGUAGE
                        && let Some(rows) = rows_of(database, routine, Some(name))?
                    {
                        match rows.shape {
                            RowsShape::Values | RowsShape::Value => {
                                written.value = rows.columns.into_iter().next().map(|(name, _)| name);
                                let body = placed.body.clone().or_else(|| body_of(routine).ok()).unwrap_or_default();
                                if body.contains('*') || !crate::core::sql_scan::starts_with_keyword(&body, "SELECT") {
                                    read_view_columns(database, call_scope::Text::new(&body).relations(), tx, &mut views).await;
                                    // (A `*` gives none of the engine's own columns.)
                                    let shown = |n: &str| {
                                        let mut names = columns_of(database, &views, n)?;
                                        names.retain(|name| !crate::core::rql::nullable::is_hidden(name));
                                        Some(names)
                                    };
                                    written.own = call_scope::output_columns(&body, &shown);
                                }
                            }
                            RowsShape::Rows | RowsShape::Row => {
                                written.row = Some(rows.columns.into_iter().map(|(name, _)| name).collect());
                            }
                            RowsShape::Table => {}
                        }
                    }
                    if one && routine.language == "sql" {
                        let columns = match (&written.value, &written.row, &list) {
                            (Some(value), ..) => vec![value.clone()],
                            (None, Some(row), _) => row.clone(),
                            (None, None, Some(list)) => list.columns.iter().map(|(name, _)| name.clone()).collect(),
                            _ => Vec::new(),
                        };
                        // (In an expression no row is NULL, `row_calls`.)
                        let in_expression = *aliased && alias_after(&text, call.span.end) == super::row_calls::ROW;
                        written.one = Some((columns, !in_expression));
                    }
                    let relation = call_text_of(routine, placed.body, &placed.args, true, alias, &written)?;
                    // A function in a FROM list sees the items before it, and
                    // a derived table only as LATERAL.
                    if placed.lateral && !after_lateral(&text, call.span.start) { format!("LATERAL {relation}") } else { relation }
                }
                None => call_text_of(routine, placed.body, &placed.args, false, "", &FromCall::default())?,
            };
            // A whole select-list item is named after the function, as
            // PostgreSQL names it; the inlined body would be named after its
            // cast (`int4`).
            let text_for = match from {
                None if bare_select_item(&text, &call.span) => format!("{text_for} AS {}", crate::core::rql::views::quote_ident(super::overloads::shown(&call.name))),
                _ => text_for,
            };
            // The calls the statement itself writes have a body each (a long
            // `VALUES` list of a JavaScript function's), up to a bound: what
            // multiplies is the calls inside the bodies.
            if !changed {
                let more = text_for.len().min(of_its_own);
                of_its_own -= more;
                most = most.saturating_add(more);
            }
            written = written.saturating_add(text_for.len());
            crate::core::stack_limit::fits_text(most, written)?;
            replaced.push((call.span.clone(), text_for));
            replaced.extend(list.map(|list| (list.span, String::new())));
        }
        drop(scope);
        if replaced.is_empty() {
            return Ok(changed.then_some(text));
        }
        // A body names the relations of the catalogue: an item of the
        // caller's WITH called as one of them, or as a name it gives one,
        // would stand in for it.
        if let Some(renamed) = crate::core::rql::policies::with_items_renamed(&text, &brought)? {
            text = renamed;
            changed = true;
            continue;
        }
        text = crate::core::sql_scan::put_in(&text, replaced);
        changed = true;
        // The calls in the bodies put in.
        if may_complete_calls(database, &text)
            && let Some(full) = Box::pin(full_calls(database, &text, tx, true, true, !declares)).await?
        {
            text = full;
        }
    }
    Err(("54001", "stack depth limit exceeded: a function calls itself".to_string()))
}

/// Whether `LATERAL` is the word before the byte `at` of `text`.
pub(super) fn after_lateral(text: &str, at: usize) -> bool {
    follows_word(text, at, "LATERAL")
}

/// Whether the item at `at` of a `FROM` list has another before it.
fn after_an_item(text: &str, at: usize) -> bool {
    text[..at].trim_end().ends_with(',') || follows_word(text, at, "JOIN")
}

fn follows_word(text: &str, at: usize, word: &str) -> bool {
    let before = text[..at].trim_end();
    let start = before.rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).map_or(0, |p| p + 1);
    before.is_char_boundary(start) && before[start..].eq_ignore_ascii_case(word)
}

/// An argument written `name => value` or `name := value`: its name, as
/// [`ident`] reads it, and the value.
pub(super) fn named_argument(arg: &str) -> Option<(String, &str)> {
    let bytes = arg.as_bytes();
    let end = match bytes.first()? {
        b'"' => crate::core::sql_scan::quoted_end(bytes, 0, b'"'),
        b if b.is_ascii_digit() => return None,
        _ => bytes
            .iter()
            .position(|b| !(b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$') || *b >= 0x80))
            .unwrap_or(bytes.len()),
    };
    let rest = arg[end..].trim_start();
    let value = rest.strip_prefix("=>").or_else(|| rest.strip_prefix(":="))?;
    (end > 0).then(|| (ident(&arg[..end]), value.trim()))
}

/// What PostgreSQL calls the type of an argument in `procedure p(integer,
/// unknown) does not exist`.
fn argument_type(arg: &str) -> String {
    use crate::core::db_type::DbType;
    use crate::core::rql::expr;
    let bytes = arg.as_bytes();
    let quoted = bytes.first() == Some(&b'\'') && crate::core::sql_scan::string_literal_end(bytes, 0, false) == bytes.len();
    if quoted || arg.eq_ignore_ascii_case("null") {
        return "unknown".to_string();
    }
    if arg.eq_ignore_ascii_case("true") || arg.eq_ignore_ascii_case("false") {
        return "boolean".to_string();
    }
    let digits = arg.strip_prefix(['-', '+']).unwrap_or(arg);
    if digits.bytes().next().is_some_and(|b| b.is_ascii_digit() || b == b'.')
        && digits.bytes().all(|b| b.is_ascii_digit() || b == b'.')
    {
        return match (arg.parse::<i32>(), arg.parse::<i64>()) {
            (Ok(_), _) => "integer",
            (_, Ok(_)) => "bigint",
            _ => "numeric",
        }
        .to_string();
    }
    let Ok(parsed) = expr::parse(arg, &[]) else { return "unknown".to_string() };
    match expr::static_type(&parsed) {
        DbType::DATETIME => "timestamp with time zone",
        DbType::TIMESTAMP => "timestamp without time zone",
        DbType::TIME => "time without time zone",
        DbType::JSONB => "jsonb",
        other => crate::core::value_codec::pg_input_type_name(&other),
    }
    .to_string()
}

/// Whether `sql` may have a call that [`named_calls`] writes out in full, by
/// the names read last; true while they are due to be read again.
pub fn may_complete_calls(database: &Database, sql: &str) -> bool {
    sql.contains("=>") || has_functions(database) && {
        let registry = &database.functions;
        registry.due() || !registry.uneven.is_empty() && a_call_may_be_of(sql, &|name| registry.uneven.contains_key(super::overloads::own_name(unmarked(name).0)))
    }
}

/// Whether what is given to a function of this name may tell which is called.
pub(crate) fn may_be_told_by_type(database: &Database, name: &str) -> bool {
    !database.functions.uneven.is_empty() && database.functions.uneven.contains_key(name.to_ascii_lowercase().as_str())
}

/// Whether `call` of `sql` is a table's or a query's name with a list of
/// columns after it.
fn is_a_relation(sql: &str, call: &Call) -> bool {
    use crate::core::sql_scan::{after_leading_comments, starts_with_keyword};
    const BEFORE: [&str; 11] = ["AS", "INTO", "TABLE", "UPDATE", "REFERENCES", "VIEW", "EXISTS", "ANALYZE", "VACUUM", "COPY", "ONLY"];
    const QUERY: [&str; 8] = ["SELECT", "VALUES", "WITH", "TABLE", "INSERT", "UPDATE", "DELETE", "MERGE"];
    let follows = |word: &str| follows_word(sql, call.span.start, word);
    // (Of a `CREATE VIEW` an `ON` is a join's.)
    let of_an_index = || {
        let mut words = after_leading_comments(sql).split_whitespace();
        words.next().is_some_and(|w| w.eq_ignore_ascii_case("CREATE")) && words.take(2).any(|w| w.eq_ignore_ascii_case("INDEX"))
    };
    // `WITH f(a) AS (SELECT …)`, and not `FROM f(1) AS (a int)`.
    let of_a_with = || {
        let mut rest = sql[call.span.end..].trim_start();
        for word in ["AS", "NOT", "MATERIALIZED"] {
            match starts_with_keyword(rest, word) {
                true => rest = rest[word.len()..].trim_start(),
                false if word == "AS" => return false,
                false => {}
            }
        }
        rest.strip_prefix('(').is_some_and(|query| {
            let query = query.trim_start_matches(|c: char| c == '(' || c.is_whitespace());
            QUERY.iter().any(|word| starts_with_keyword(query, word))
        })
    };
    BEFORE.iter().any(|word| follows(word)) || follows("ON") && of_an_index() || of_a_with()
}

/// `sql` with its calls of the database's functions written out in full:
/// arguments given by name in the order of the parameters (`f(b => 2, a =>
/// 1)`), the defaults of those left out, and what a `VARIADIC` parameter
/// gathers as its array. `None` when each is already. `CALL` orders its
/// procedure's own ([`called_procedure`]).
///
/// What a table keeps has its arguments in order alone: its defaults are put
/// in where it is evaluated (`stored_calls`), as they are then.
pub async fn named_calls(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    full_calls(database, sql, tx, !super::stored_calls::is_declaration(sql), true, true).await
}

/// `sql`, a query that is kept, with the calls that the types they are given
/// tell apart as those of the functions they mean now (`overloads`), and the
/// others as they are written. `None` when it has none.
pub(crate) async fn told_calls(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Option<String>, Refusal> {
    full_calls(database, sql, tx, true, false, true).await
}

/// [`named_calls`]; of the calls that name an argument alone, but for `every`,
/// of those told by types alone, but for `complete`, and of none that are, but
/// for `by_types`.
async fn full_calls(
    database: &Arc<Database>,
    sql: &str,
    tx: Option<TxId>,
    every: bool,
    complete: bool,
    by_types: bool,
) -> Result<Option<String>, Refusal> {
    let alters_a_table = || {
        let mut words = crate::core::sql_scan::after_leading_comments(sql).split_whitespace();
        words.next().is_some_and(|w| w.eq_ignore_ascii_case("ALTER")) && words.next().is_some_and(|w| w.eq_ignore_ascii_case("TABLE"))
    };
    if names_routines(sql) && !alters_a_table() || !may_call_a_routine(database, sql).await || !may_complete_calls(database, sql) {
        return Ok(None);
    }
    let mut found: std::collections::HashMap<String, Vec<Routine>> = std::collections::HashMap::new();
    let mut text: Option<String> = None;
    // A default may call a function with defaults of its own.
    for _ in 0..MAX_DEPTH {
        // From the last, so that a call among another's arguments comes first:
        // a call written anew leaves those before it where they were.
        let mut left = routine_calls(database, text.as_deref().unwrap_or(sql), tx).await?.len();
        let mut written = false;
        while left > 0 {
            left -= 1;
            let now = text.as_deref().unwrap_or(sql);
            // Each call reads the whole text again.
            crate::core::cancel::turn_async(crate::core::cancel::A_ROW + now.len())
                .await
                .map_err(|e| (crate::pgwire::sqlstate_for(&e), e))?;
            let Some(call) = routine_calls(database, now, tx).await?.into_iter().nth(left) else { break };
            if !every && !call.args.iter().any(|a| named_argument(a).is_some()) {
                continue;
            }
            if !found.contains_key(&call.name) {
                let mut routines = load(database, Some(&call.name), tx).await.map_err(|e| ("XX000", e))?;
                routines.iter_mut().for_each(|routine| with_spelled_defaults(database, routine));
                found.insert(call.name.clone(), routines);
            }
            if !by_types && super::overloads::told_by_type(&found[&call.name]) {
                continue;
            }
            // (Boxed: few calls are told by the types they give.)
            let meant = match every && super::overloads::told_by_type(&found[&call.name]) {
                true => Box::pin(super::overloads::resolved(database, now, &call, &found[&call.name], tx)).await?,
                false => None,
            };
            let next = match meant {
                Some(next) => Some(marked_at(next, call.span.start, &call.name)),
                None if complete => completed(now, &call, &found[&call.name])?,
                None => None,
            };
            let Some(next) = next else { continue };
            crate::core::stack_limit::fits_text(crate::core::stack_limit::most_text(sql.len()), next.len())?;
            text = Some(next);
            written = true;
        }
        if !written {
            return Ok(text);
        }
    }
    Err(("54001", "stack depth limit exceeded: the default of a parameter calls its function".to_string()))
}

/// `text`, in which a call of the routine `name` was written anew at byte
/// `at`, with the mark of [`marked_for`] on it where the engine answers the
/// name. (The name of one function of several, `overloads`', is no such.)
fn marked_at(mut text: String, at: usize, name: &str) -> String {
    if !is_engines(name) {
        return text;
    }
    for written in [name.to_string(), crate::core::rql::views::quote_ident(name)] {
        let quoted = usize::from(written.ends_with('"'));
        if text[at..].strip_prefix(written.as_str()).is_some_and(|rest| rest.starts_with('(')) {
            text.insert_str(at + written.len() - quoted, OF_ITS_WRITER);
            break;
        }
    }
    text
}

/// `text` with `call`, one of a function among `found`, written out in full;
/// `None` where it is, or calls none of them.
pub(super) fn completed(text: &str, call: &Call, found: &[Routine]) -> Result<Option<String>, Refusal> {
    let functions = || found.iter().filter(|r| r.kind == RoutineKind::Function);
    let named = call.args.iter().any(|a| named_argument(a).is_some());
    if functions().next().is_none() || !named && !functions().any(|r| r.variadic || r.left_out() > 0) {
        return Ok(None);
    }
    let (routine, ordered) = called(RoutineKind::Function, &call.name, found, &call.args, call.variadic)?;
    if ordered == call.args && routine.variadic == call.variadic {
        return Ok(None);
    }
    let Some(open) = text[call.span.clone()]
        .match_indices('(')
        .map(|(at, _)| call.span.start + at)
        .find(|open| crate::core::sql_scan::matching_close(text, *open) == Some(call.span.end - 1))
    else {
        return Ok(None);
    };
    Ok(Some(format!("{}{}{}", &text[..open + 1], argument_list(&routine, &ordered), &text[call.span.end - 1..])))
}

/// `args`, one for each parameter of `routine`, as a call of it has them.
pub(crate) fn argument_list(routine: &Routine, args: &[String]) -> String {
    match args.split_last().filter(|_| routine.variadic) {
        Some((array, before)) => before.iter().cloned().chain([format!("VARIADIC {array}")]).collect::<Vec<_>>().join(", "),
        None => args.join(", "),
    }
}

/// The procedure `CALL name(args)` means among `found`, and the arguments in
/// the order of its parameters: those written `name => value` go to the
/// parameter of that name, after the ones given by place, and one left out is
/// its default. What a `VARIADIC` parameter is given is its array.
pub fn called_procedure(name: &str, found: &[Routine], args: &[String]) -> Result<(Routine, Vec<String>), Refusal> {
    let (args, variadic) = without_variadic(args.to_vec());
    called(RoutineKind::Procedure, name, found, &args, variadic)
}

/// [`called_procedure`] of one function, the types of what it is given told.
pub(super) fn called_one_function(name: &str, routine: &Routine, args: &[String], variadic: bool) -> Result<(Routine, Vec<String>), Refusal> {
    called(RoutineKind::Function, super::overloads::shown(name), std::slice::from_ref(routine), args, variadic)
}

/// How a call fits a routine.
struct Fitted<'a> {
    routine: &'a Routine,
    args: Vec<String>,
    /// The last parameter gathers what is given after the others.
    gathers: bool,
}

/// `routine` called with `by_place` and `by_name`, the last argument written
/// `VARIADIC` or not; `None` where it cannot be.
fn fitted<'a>(
    routine: &'a Routine,
    by_place: &[&str],
    by_name: &[(String, &str)],
    variadic: bool,
) -> Result<Option<Fitted<'a>>, Refusal> {
    let most = routine.arg_types.len();
    // (With names, a `VARIADIC` parameter is called by the word alone.)
    if variadic && !routine.variadic || routine.variadic && !variadic && !by_name.is_empty() {
        return Ok(None);
    }
    let gathers = routine.variadic && !variadic && by_place.len() >= most;
    if gathers {
        let element = routine.arg_types[most - 1].trim_end_matches(']').trim_end_matches(|c: char| c.is_ascii_digit()).trim_end_matches('[');
        // An array given without the word is no element.
        let is_an_array = |arg: &str| {
            let arg = arg.trim_end();
            arg.ends_with("[]") || arg.get(..5).is_some_and(|w| w.eq_ignore_ascii_case("ARRAY")) && arg[5..].trim_start().starts_with('[')
        };
        if by_place[most - 1..].iter().any(|arg| is_an_array(arg)) {
            return Ok(None);
        }
        let elements =
            by_place[most - 1..].iter().map(|arg| cast_as(routine, arg, element)).collect::<Result<Vec<String>, Refusal>>()?;
        let mut args: Vec<String> = by_place[..most - 1].iter().map(|arg| arg.to_string()).collect();
        args.push(format!("ARRAY[{}]", elements.join(", ")));
        return Ok(Some(Fitted { routine, args, gathers }));
    }
    if by_place.len() + by_name.len() > most {
        return Ok(None);
    }
    let mut args: Vec<Option<&str>> = by_place.iter().map(|arg| Some(*arg)).collect();
    args.resize(most, None);
    for (name, value) in by_name {
        match (by_place.len()..most).find(|n| routine.arg_names[*n] == *name) {
            Some(n) => args[n] = Some(*value),
            None => return Ok(None),
        }
    }
    // (The word is the last argument's, which is the last parameter's.)
    if variadic && args.last().copied().flatten() != by_name.last().map(|(_, value)| *value).or(by_place.last().copied()) {
        return Ok(None);
    }
    let first = most - routine.left_out().min(most);
    let args: Option<Vec<String>> = args
        .into_iter()
        .enumerate()
        .map(|(n, arg)| match arg {
            Some(arg) => Some(arg.to_string()),
            None => routine.arg_defaults.get(n.checked_sub(first)?).cloned(),
        })
        .collect();
    Ok(args.map(|args| Fitted { routine, args, gathers }))
}

/// [`called_procedure`], for a routine of `kind`; `variadic` says that the last
/// argument is an array written after the word.
///
/// Of several that can be called so, the one that gathers no arguments, and
/// then the one whose types are the arguments' own; none is guessed at.
fn called(kind: RoutineKind, name: &str, found: &[Routine], args: &[String], variadic: bool) -> Result<(Routine, Vec<String>), Refusal> {
    let mut by_place: Vec<&str> = Vec::new();
    let mut by_name: Vec<(String, &str)> = Vec::new();
    for arg in args {
        match named_argument(arg) {
            Some((name, _)) if by_name.iter().any(|(n, _)| *n == name) => {
                return Err(("42601", format!("argument name \"{name}\" used more than once")));
            }
            Some(named) => by_name.push(named),
            None if !by_name.is_empty() => {
                return Err(("42601", "positional argument cannot follow named argument".to_string()));
            }
            None => by_place.push(arg),
        }
    }
    // One of several with as many parameters, or a polymorphic one.
    let names: Vec<Option<String>> = args.iter().map(|a| named_argument(a).map(|(name, _)| name)).collect();
    let given = || args.iter().map(|a| argument_type(named_argument(a).map_or(a.as_str(), |(_, value)| value))).collect::<Vec<String>>();
    if kind == RoutineKind::Procedure
        && let Some(one) = super::overloads::meant(kind, name, found, &names, &given, variadic)?
    {
        return called(kind, name, std::slice::from_ref(&one), args, variadic);
    }
    let mut fits: Vec<Fitted<'_>> = Vec::new();
    for routine in found.iter().filter(|r| r.kind == kind) {
        fits.extend(fitted(routine, &by_place, &by_name, variadic)?);
    }
    if fits.iter().any(|f| !f.gathers) {
        fits.retain(|f| !f.gathers);
    }
    if fits.len() > 1 {
        use crate::core::rql::catalog_model::type_oid_by_name;
        // How many arguments of a type that is told are of the parameter's.
        let same = |fit: &Fitted<'_>| {
            let types = fit.args.iter().zip(&fit.routine.arg_types);
            let given = |arg: &String| args.iter().any(|a| a == arg || named_argument(a).is_some_and(|(_, value)| value == arg));
            types
                .filter(|(arg, ty)| {
                    given(arg) && is_constant(arg) && {
                        let own = argument_type(arg);
                        own != "unknown" && type_oid_by_name(&own) == type_oid_by_name(ty)
                    }
                })
                .count()
        };
        let most = fits.iter().map(same).max().unwrap_or(0);
        fits.retain(|fit| same(fit) == most);
    }
    let types = || {
        let named = by_name
            .iter()
            .map(|(name, value)| format!("{} => {}", crate::core::rql::user_types::display_name(name), argument_type(value)));
        by_place.iter().map(|arg| argument_type(arg)).chain(named).collect::<Vec<String>>().join(", ")
    };
    match fits.pop() {
        Some(fit) if fits.is_empty() => Ok((fit.routine.clone(), fit.args)),
        Some(_) => Err(("42725", format!("{} {name}({}) is not unique", kind.noun(), types()))),
        None => {
            let other = found.iter().filter(|r| r.kind != kind).any(|r| matches!(fitted(r, &by_place, &by_name, variadic), Ok(Some(_))));
            Err(match (other, kind) {
                (true, RoutineKind::Procedure) => ("42809", format!("{name}({}) is not a procedure (HINT: To call a function, use SELECT.)", types())),
                _ => ("42883", format!("{} {name}({}) does not exist", kind.noun(), types())),
            })
        }
    }
}

/// PostgreSQL's refusal (42809) in place of `message`, that a function called
/// does not exist, where it is a procedure of the name.
pub async fn procedure_as_function(database: &Arc<Database>, message: &str, tx: Option<TxId>) -> Option<String> {
    let call = message.strip_prefix("function ")?.strip_suffix(" does not exist").filter(|call| call.ends_with(')'))?;
    let name = call.split('(').next()?;
    let found = load(database, Some(name.strip_prefix("public.").unwrap_or(name)), tx).await.ok()?;
    (!found.is_empty() && found.iter().all(|r| r.kind == RoutineKind::Procedure))
        .then(|| format!("{call} is a procedure (HINT: To call a procedure, use CALL.)"))
}

/// The query a `CALL` of a procedure with `OUT` or `INOUT` parameters is
/// described as; `None` for any other statement.
pub async fn described_call(database: &Arc<Database>, stmt: &str) -> Option<String> {
    if !stmt.get(..4).is_some_and(|word| word.eq_ignore_ascii_case("CALL")) {
        return None;
    }
    let Some(Ok(RoutineStatement::Call { name, args })) = parse_routine_statement(stmt) else { return None };
    let found = load(database, Some(&name), None).await.ok()?;
    let (routine, _) = called_procedure(&name, &found, &args).ok()?;
    if routine.arg_modes.is_empty() {
        return None;
    }
    routine.output_row(&|_| "NULL".to_string()).ok()
}

/// A procedure's statements with `args` put in for its parameters, for
/// `CALL`. One that holds a query is computed before
/// (`call_scope::holds_a_query`).
pub fn procedure_statements(routine: &Routine, args: &[String]) -> Result<Vec<String>, Refusal> {
    if args.len() != routine.arg_types.len() {
        return Err(("42883", format!("procedure {}({} arguments) does not exist", routine.name, args.len())));
    }
    // An argument is a value, and has no row to read a column of.
    if let Some(refusal) = args.iter().find_map(|arg| call_scope::names_outside(arg)) {
        return Err(refusal);
    }
    // A JavaScript procedure: its body run once, what it returns dropped.
    if routine.language == crate::core::js::LANGUAGE {
        if let Some(refusal) = crate::core::js::refusal() {
            return Err(refusal);
        }
        return Ok(vec![format!("SELECT ({}) IS NULL", js_call(routine, args, None)?)]);
    }
    if routine.language != "sql" {
        return Err(("0A000", format!("procedure {}: only LANGUAGE sql and javascript procedures can be called yet", routine.name)));
    }
    Ok(crate::pgwire::split_statements(&substitute(&routine.body, routine, args)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_procedures_parameters_keep_their_modes() {
        let p = create("CREATE PROCEDURE p(a int, IN OUT b text, OUT int, INOUT c numeric) LANGUAGE sql AS 'SELECT 1, 2, 3'");
        assert_eq!((p.arg_modes.as_str(), p.outputs()), ("ibob", vec![1, 2, 3]));
        assert_eq!((p.arg_names[1].as_str(), p.arg_types[1].as_str()), ("b", "text"));
        assert!(p.is_out(2) && !p.is_out(1) && !p.is_out(9));
        assert_eq!(p.kind_code(), "p#nbob");
        assert_eq!(
            p.output_row(&|n| n.to_string()).unwrap(),
            "SELECT CAST((0) AS text) AS \"b\", CAST((1) AS int) AS \"column2\", CAST((2) AS numeric) AS \"c\""
        );
        let plain = create("CREATE PROCEDURE p(IN a int) LANGUAGE sql AS 'SELECT 1'");
        assert_eq!((plain.arg_modes.as_str(), plain.kind_code().as_str()), ("", "p"));
        let refused = |sql: &str| parse_routine_statement(sql).unwrap().unwrap_err().0;
        assert_eq!(refused("CREATE FUNCTION f(OUT a int, OUT b int) RETURNS int LANGUAGE sql AS 'SELECT 1, 2'"), "42P13");
        assert_eq!(refused("CREATE PROCEDURE p(VARIADIC a int) LANGUAGE sql AS 'SELECT 1'"), "42P13");
    }

    #[test]
    fn a_length_or_a_precision_is_not_kept() {
        let f = create(
            "CREATE FUNCTION f(a varchar(2), b char, c numeric(4,1), d varchar(2)[], e bit(3), g timestamp(3) with time zone, h \"char\") \
             RETURNS numeric(10, 2) LANGUAGE sql AS 'SELECT 1'",
        );
        assert_eq!(f.arg_types, ["varchar", "bpchar", "numeric", "varchar[]", "bit", "timestamp with time zone", "\"char\""]);
        assert_eq!(f.return_type, "numeric");
        let f = create("CREATE FUNCTION f() RETURNS TABLE(a char(2), b numeric(4,1)) LANGUAGE sql AS 'SELECT 1, 2'");
        assert_eq!(f.table_columns().unwrap().unwrap(), [("a".to_string(), "bpchar".to_string()), ("b".to_string(), "numeric".to_string())]);
        let js = create("CREATE FUNCTION f(a int) RETURNS numeric(12,2) LANGUAGE javascript AS 'return a'");
        assert_eq!(js.return_type, "numeric(12,2)");
    }

    #[test]
    fn what_a_call_is_planned_by_is_kept() {
        let mut planning = Planning::default();
        for (word, value) in [("COST", "0.5"), ("ROWS", "7"), ("PARALLEL", "Restricted"), ("LEAKPROOF", "")] {
            planning.set(word, value).unwrap();
        }
        assert_eq!(planning.code(), "C0.5R7PRL");
        assert_eq!(Planning::read(&format!("si{}", planning.code())), planning);
        planning.set("COST", "100").unwrap();
        planning.set("LEAKPROOF", "NOT").unwrap();
        assert_eq!(planning.code(), "R7PR");
        assert_eq!(planning.set("ROWS", "0").unwrap_err().0, "22023");
    }

    #[test]
    fn a_calls_named_arguments_go_to_their_parameters() {
        let found = [create("CREATE PROCEDURE p(a int, b text, \"My C\" int) LANGUAGE sql AS 'SELECT 1'")];
        let call = |args: &[&str]| {
            let args: Vec<String> = args.iter().map(|a| a.to_string()).collect();
            called_procedure("p", &found, &args).map(|(_, ordered)| ordered)
        };
        assert_eq!(call(&["1", "'x'", "2"]).unwrap(), ["1", "'x'", "2"]);
        assert_eq!(call(&["1", "\"My C\" => 2", "B := 'a => b'"]).unwrap(), ["1", "'a => b'", "2"]);
        assert_eq!(call(&["a => 1", "2"]).unwrap_err().0, "42601");
        assert_eq!(call(&["a => 1", "A => 2", "b => 3"]).unwrap_err(), ("42601", "argument name \"a\" used more than once".into()));
        // `a` is given by its place already.
        assert_eq!(
            call(&["1", "a => 2", "c => 'x'"]).unwrap_err(),
            ("42883", "procedure p(integer, a => integer, c => unknown) does not exist".into())
        );
        assert_eq!(call(&["3000000000", "1.5"]).unwrap_err().1, "procedure p(bigint, numeric) does not exist");
    }

    #[test]
    fn a_call_is_looked_for_before_a_parenthesis() {
        let called = |sql: &str| a_call_may_be_of(sql, &|name| name == "f");
        for sql in ["SELECT f(1)", "SELECT * FROM public.F (2)", "SELECT 1+f\n(1)", "SELECT \"f\"(1)", "SELECT f /* x */ (1)", "SELECT f -- x\n(1)", "f()"] {
            assert!(called(sql), "{sql}");
        }
        for sql in ["", "(", "SELECT f", "SELECT f + (1)", "SELECT ff(1), f1(2), _f(3), a$f(4)", "INSERT INTO t VALUES (1), (2)", "SELECT f\n+ (1)"] {
            assert!(!called(sql), "{sql}");
        }
    }

    #[test]
    fn a_quoted_name_keeps_its_case_and_its_blanks() {
        let f = create("CREATE FUNCTION f(\"My Arg\"  INT) RETURNS TABLE (\"OrderId\" INT, \"My  Col\"  Text) LANGUAGE sql AS 'SELECT 1'");
        assert_eq!((f.arg_names[0].as_str(), f.arg_types[0].as_str()), ("My Arg", "int"));
        assert_eq!(f.return_type, "table(\"OrderId\" int, \"My  Col\" text)");
        let columns = f.table_columns().unwrap().unwrap();
        assert_eq!(columns, [("OrderId".to_string(), "int".to_string()), ("My  Col".to_string(), "text".to_string())]);
        assert_eq!(type_text(" DOUBLE\n  Precision "), "double precision");
    }

    #[test]
    fn an_item_with_a_call_in_it_has_its_name() {
        let sql = "SELECT DISTINCT f(a)::text, CASE WHEN a > 0 THEN 1 ELSE f(a) END, f(a) + 1, abs(f(a)), f(a) AS x, b, (SELECT f(a)) \
                   FROM t WHERE a IS DISTINCT FROM f(2)";
        let calls: Vec<usize> = sql.match_indices("f(").map(|(at, _)| at).collect();
        let names: Vec<String> = names_of_items(sql, &calls).into_iter().map(|(_, name)| name).collect();
        assert_eq!(names, ["f", "f", "abs", "f", "f"]);
    }

    #[test]
    fn a_call_in_a_branch_is_told() {
        let sql = "SELECT f(1), CASE WHEN f(2) > 1 THEN 1 ELSE f(3) END, f(4), coalesce(NULL, g(f(5))), (f(6))";
        let of = |n: usize| may_be_passed_over(sql, sql.find(&format!("f({n})")).unwrap());
        assert_eq!([1, 2, 3, 4, 5, 6].map(of), [false, true, true, false, true, false]);
        assert!(!may_be_passed_over("INSERT INTO t VALUES (CASE WHEN f(1) THEN 1 END)", 32));
    }

    #[test]
    fn a_declared_type_keeps_no_length() {
        for (written, kept) in [
            ("numeric(5,1)", "numeric"),
            ("numeric (5, 1)[]", "numeric[]"),
            ("character varying(4)", "character varying"),
            ("timestamp(0) with time zone", "timestamp with time zone"),
            ("table(a numeric(5,1), \"b numeric(5,1)\" varchar(2), c int)", "table(a numeric, \"b numeric(5,1)\" varchar, c int)"),
            ("char(3)", "bpchar"),
            ("char", "bpchar"),
            ("character (3)[]", "bpchar[]"),
            ("national character(2)", "bpchar"),
            ("national character varying(2)", "national character varying"),
            ("\"char\"", "\"char\""),
            ("table(\"char(2)\" char(2), b char varying(3), c character)", "table(\"char(2)\" bpchar, b char varying, c bpchar)"),
            ("chars", "chars"),
            ("vector(3)", "vector(3)"),
            ("int", "int"),
        ] {
            assert_eq!(without_lengths(written), kept);
        }
        let f = create("CREATE FUNCTION f(n numeric(5,1)) RETURNS varchar(2) LANGUAGE sql AS 'SELECT 1'");
        assert_eq!((f.arg_types[0].as_str(), f.return_type.as_str()), ("numeric", "varchar"));
        let f = create("CREATE FUNCTION f(n numeric(5,1)) RETURNS numeric(12,2) LANGUAGE js AS 'return n'");
        assert_eq!((f.arg_types[0].as_str(), f.return_type.as_str()), ("numeric(5,1)", "numeric(12,2)"));
    }

    #[test]
    fn a_type_of_the_users_is_cast_to_what_it_is_kept_as() {
        let mut f = create("CREATE FUNCTION f(m mood, n small, o oid) RETURNS mood[] LANGUAGE sql AS 'SELECT 1'");
        assert_eq!(cast_as(&f, "$1", "int").unwrap(), "CAST(($1) AS int)");
        let domain = |name: &str, base: &str, checks: Vec<(String, String)>| Domain {
            name: name.to_string(),
            base: base.to_string(),
            not_null: false,
            default: None,
            checks,
            not_valid: Vec::new(),
        };
        let labels = crate::core::rql::user_types::CONSTRAINT_PREFIX.to_string();
        f.types = std::sync::Arc::new(vec![
            domain("mood", "text", vec![(labels, "sad\nok".to_string())]),
            domain("small", "posint", Vec::new()),
            domain("posint", "INTEGER", vec![("posint_check".to_string(), "VALUE > 0".to_string())]),
        ]);
        let mood = cast_as(&f, "$1", "mood").unwrap();
        assert!(mood.starts_with("__rdb_domain_value(CAST(($1) AS text), 'mood', FALSE, '") && mood.contains("sad\nok"), "{mood}");
        assert!(cast_as(&f, "$2", "small").unwrap().contains("posint_check"));
        assert_eq!(cast_as(&f, "$3", "oid").unwrap(), "CAST(($3) AS bigint)");
        assert_eq!(cast_as(&f, "$1", "mood[]").unwrap(), "CAST(($1) AS text[])");
        assert_eq!((base_type(&f.types, "small"), base_type(&f.types, "small[]")), ("integer".into(), "integer[]".into()));
    }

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
            RoutineStatement::Drop { kind: RoutineKind::Function, targets: vec![("add".into(), Some(vec!["integer".into(), "integer".into()])), ("f".into(), None)], if_exists: true, cascade: true }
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
            RoutineStatement::Drop { kind: RoutineKind::Function, targets: vec![(String::new(), Some(vec!["integer".into()]))], if_exists: false, cascade: false }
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
    fn a_relation_with_its_columns_is_no_call() {
        let names = |n: &str| n == "f";
        let args = |sql: &str| calls_in(sql, &names).into_iter().map(|c| c.args.join(",")).collect::<Vec<_>>();
        for sql in [
            "CREATE TABLE IF NOT EXISTS f(a int)",
            "INSERT INTO f(a) VALUES (1)",
            "CREATE UNIQUE INDEX i ON f (a)",
            "CREATE TABLE t (a int REFERENCES f(a))",
            "SELECT f.a FROM t AS f(a)",
            "WITH x AS (SELECT 1), f(a) AS NOT MATERIALIZED (SELECT 1) SELECT a FROM f",
            "COPY f(a) TO STDOUT",
        ] {
            assert_eq!(args(sql), Vec::<String>::new(), "{sql}");
        }
        assert_eq!(args("CREATE TABLE f(a int DEFAULT f(4))"), ["4"]);
        assert_eq!(args("SELECT * FROM f(1) AS t(a int)"), ["1"]);
        assert_eq!(args("SELECT * FROM f(1) AS (a int)"), ["1"]);
        assert_eq!(args("CREATE VIEW v AS SELECT 1 FROM t JOIN u ON f(2) = 3"), ["2"]);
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

//! `CREATE TRIGGER`, `DROP TRIGGER`, and the PL/pgSQL a trigger function is
//! written in.
//!
//! A trigger is a row of the system table [`TRIGGER_TABLE`], written in the
//! statement's transaction as a view's is. Firing is the PostgreSQL
//! listener's (`pgwire::trigger_exec`): a write to a table that has triggers
//! is run a row at a time, with each trigger's function interpreted here
//! ([`PlBlock`]) over the row's `OLD` and `NEW`.
//!
//! # The PL/pgSQL this reads
//!
//! `[DECLARE name type [:= expr]; …] BEGIN … END`, with these statements:
//! `NEW.col := expr` (or `=`), `var := expr`, `IF … THEN … [ELSIF … THEN …]
//! [ELSE …] END IF`, `CASE`, the loops with their labels, `RETURN NEW | OLD |
//! NULL`, `RAISE` in each of its forms, `ASSERT`, `GET [STACKED] DIAGNOSTICS`
//! (`plpgsql_statements`), `CALL`, `PERFORM …`, `NULL`, `INSERT`, `UPDATE`,
//! `DELETE`, `SELECT` and the utility statements. Anything else is refused by
//! name when the function is first fired, never skipped.

use std::sync::atomic::{AtomicU64, Ordering};

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::rql::{plpgsql_cursors, plpgsql_statements};

/// The system table triggers are kept in.
pub const TRIGGER_TABLE: &str = "__rdb_triggers";

const TRIGGER_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_triggers (id TEXT PRIMARY KEY, name TEXT NOT NULL, \
     tbl TEXT NOT NULL, timing TEXT NOT NULL, events TEXT NOT NULL, update_columns TEXT NOT NULL, \
     row_level BOOLEAN NOT NULL, when_condition TEXT NOT NULL, function TEXT NOT NULL, args TEXT NOT NULL)";

/// A refusal: its SQLSTATE and message.
pub type Refusal = (&'static str, String);

/// When a trigger fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Timing {
    Before,
    After,
    /// `INSTEAD OF`: of a view, in place of the write.
    Instead,
}

/// What a trigger fires on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Insert,
    Update,
    Delete,
    Truncate,
}

impl Event {
    pub fn word(self) -> &'static str {
        match self {
            Event::Insert => "INSERT",
            Event::Update => "UPDATE",
            Event::Delete => "DELETE",
            Event::Truncate => "TRUNCATE",
        }
    }
    fn from_word(word: &str) -> Option<Event> {
        Some(match word.to_ascii_uppercase().as_str() {
            "INSERT" => Event::Insert,
            "UPDATE" => Event::Update,
            "DELETE" => Event::Delete,
            "TRUNCATE" => Event::Truncate,
            _ => return None,
        })
    }
}

/// A stored trigger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerDef {
    pub name: String,
    pub table: String,
    pub timing: Timing,
    pub events: Vec<Event>,
    /// `UPDATE OF a, b`: the columns whose assignment fires it; empty for any.
    pub update_columns: Vec<String>,
    pub row_level: bool,
    /// `WHEN (…)`, or "".
    pub when: String,
    pub function: String,
    pub args: Vec<String>,
    /// `REFERENCING OLD TABLE AS o`: the name its function reads the rows
    /// as they were by, all of them that the statement changed.
    pub old_table: Option<String>,
    /// `REFERENCING NEW TABLE AS n`: the rows as they are.
    pub new_table: Option<String>,
    /// `ALTER TABLE … DISABLE TRIGGER`: it is kept and does not fire.
    pub disabled: bool,
}

/// What a trigger's `REFERENCING` names, as it is written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Referencing {
    /// `NEW`, not `OLD`.
    pub new: bool,
    /// `TABLE`, not `ROW`.
    pub table: bool,
    pub name: String,
}

impl TriggerDef {
    /// Whether its function reads all the rows of a statement by a name.
    pub(crate) fn has_tables(&self) -> bool {
        self.old_table.is_some() || self.new_table.is_some()
    }

    /// Gives the trigger the tables of `referencing`, or says why it takes
    /// none, in PostgreSQL's order of asking.
    pub(crate) fn take_tables(&mut self, referencing: &[Referencing]) -> Result<(), Refusal> {
        for named in referencing {
            if !named.table {
                let message = "ROW variable naming in the REFERENCING clause is not supported \
                               (HINT: Use OLD TABLE or NEW TABLE for naming transition tables.)";
                return Err(("0A000", message.to_string()));
            }
            if self.timing != Timing::After {
                return Err(("42P17", "transition table name can only be specified for an AFTER trigger".to_string()));
            }
            if self.events.contains(&Event::Truncate) {
                return Err(("0A000", "TRUNCATE triggers with transition tables are not supported".to_string()));
            }
            let [event] = self.events.as_slice() else {
                let message = "transition tables cannot be specified for triggers with more than one event";
                return Err(("0A000", message.to_string()));
            };
            if !self.update_columns.is_empty() {
                return Err(("0A000", "transition tables cannot be specified for triggers with column lists".to_string()));
            }
            let (which, other, without, place) = match named.new {
                true => ("NEW", "INSERT", Event::Delete, &mut self.new_table),
                false => ("OLD", "DELETE", Event::Insert, &mut self.old_table),
            };
            if *event == without {
                return Err(("42P17", format!("{which} TABLE can only be specified for {} {other} or UPDATE trigger", if named.new { "an" } else { "a" })));
            }
            if place.is_some() {
                return Err(("42P17", format!("{which} TABLE cannot be specified multiple times")));
            }
            *place = Some(named.name.clone());
        }
        if self.old_table.is_some() && self.old_table == self.new_table {
            return Err(("42P17", "OLD TABLE name and NEW TABLE name cannot be the same".to_string()));
        }
        // It would be asked where the names mean nothing; PostgreSQL has no
        // query in any `WHEN`.
        if self.has_tables() && crate::core::rql::lock_set::tokens_spanned(&self.when).0.iter().any(|t| crate::core::rql::lock_set::is_kw(t, "SELECT")) {
            return Err(("0A000", "cannot use subquery in trigger WHEN condition".to_string()));
        }
        Ok(())
    }

    fn id(&self) -> String {
        format!("{}/{}", self.table, self.name)
    }
}

/// A trigger statement, parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerStatement {
    Create { trigger: TriggerDef, or_replace: bool, referencing: Vec<Referencing> },
    Drop { name: String, table: String, if_exists: bool },
}

/// The tables that may have triggers, a superset, as `views::ViewRegistry`
/// keeps view names.
#[derive(Default)]
pub struct TriggerRegistry {
    tables: dashmap::DashMap<String, ()>,
    loaded_at: AtomicU64,
}

fn ident(word: &str) -> String {
    let w = word.trim();
    if w.starts_with('"') && w.ends_with('"') && w.len() >= 2 {
        w[1..w.len() - 1].replace("\"\"", "\"")
    } else {
        w.to_ascii_lowercase()
    }
}

pub(crate) fn name_of(word: &str) -> String {
    ident(crate::core::sql_scan::last_name_segment(word.trim()))
}

/// The variable that `text` names where one is written, as the body's are
/// kept: `R . "Col B"` is `r.Col B`. `None` where it is no name.
pub(crate) fn target_name(text: &str) -> Option<String> {
    use crate::core::sql_scan::{is_identifier_byte, quoted_end};
    let bytes = text.as_bytes();
    let past = |at: usize| at + bytes[at..].iter().take_while(|b| b.is_ascii_whitespace()).count();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    loop {
        let start = past(i);
        if bytes.get(start) == Some(&b'"') {
            i = quoted_end(bytes, start, b'"').min(bytes.len());
            if i < start + 3 || bytes[i - 1] != b'"' {
                return None;
            }
        } else {
            i = start + bytes[start..].iter().take_while(|b| is_identifier_byte(**b) || **b == b'$').count();
            if i == start {
                return None;
            }
        }
        out.push_str(&ident(&text[start..i]));
        i = past(i);
        match bytes.get(i) {
            None => return Some(out),
            Some(b'.') => out.push('.'),
            Some(_) => return None,
        }
        i += 1;
    }
}

/// The variables an `INTO` or a loop names in `list`; `None` where one of
/// them is no name.
pub(crate) fn target_names(list: &str) -> Option<Vec<String>> {
    let names: Vec<String> = crate::core::sql_scan::split_top_level(list, b',').into_iter().map(target_name).collect::<Option<_>>()?;
    (!names.is_empty()).then_some(names)
}

/// Where the `:=` or `=` of an assignment is, outside quotes and brackets,
/// and its length.
pub(crate) fn sign_at(item: &str) -> Option<(usize, usize)> {
    let bytes = item.as_bytes();
    let (mut i, mut depth) = (0, 0usize);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth = depth.saturating_sub(1),
            b':' if depth == 0 && bytes.get(i + 1) == Some(&b'=') => return Some((i, 2)),
            b'=' if depth == 0 => return Some((i, 1)),
            _ => {}
        }
        i += 1;
    }
    None
}

/// Splits a statement head into words, keeping quoted names, `( … )` groups
/// and string literals whole.
pub(crate) fn words(sql: &str) -> Vec<String> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        let start = i;
        if b == b'(' {
            i = crate::core::sql_scan::matching_close(sql, i).map_or(bytes.len(), |c| c + 1);
        } else if b == b'"' {
            i = crate::core::sql_scan::quoted_end(bytes, i, b'"');
        } else if b == b'\'' {
            i = crate::core::sql_scan::string_literal_end(bytes, i, false);
        } else if b == b',' {
            i += 1;
        } else {
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() && !matches!(bytes[i], b'(' | b',') {
                if bytes[i] == b'"' {
                    i = crate::core::sql_scan::quoted_end(bytes, i, b'"');
                } else {
                    i += 1;
                }
            }
        }
        out.push(sql[start..i].to_string());
    }
    out
}

/// Parses `CREATE [OR REPLACE] [CONSTRAINT] TRIGGER` and `DROP TRIGGER`;
/// `None` for any other statement.
pub fn parse_trigger_statement(sql: &str) -> Option<Result<TriggerStatement, Refusal>> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    // Asked of every statement, whose words may be millions: the first one
    // says whether it can be one of these.
    if !crate::core::sql_scan::starts_with_keyword(text, "CREATE") && !crate::core::sql_scan::starts_with_keyword(text, "DROP") {
        return None;
    }
    let w = words(text);
    let is = |i: usize, kw: &str| w.get(i).is_some_and(|x| x.eq_ignore_ascii_case(kw));
    if is(0, "DROP") && is(1, "TRIGGER") {
        let mut i = 2;
        let if_exists = is(i, "IF") && is(i + 1, "EXISTS");
        if if_exists {
            i += 2;
        }
        let Some(name) = w.get(i).map(|n| name_of(n)) else {
            return Some(Err(("42601", "syntax error in DROP TRIGGER: expected a name".to_string())));
        };
        if !is(i + 1, "ON") {
            return Some(Err(("42601", "syntax error in DROP TRIGGER: expected ON table".to_string())));
        }
        let Some(table) = w.get(i + 2).map(|t| name_of(t)) else {
            return Some(Err(("42601", "syntax error in DROP TRIGGER: expected a table".to_string())));
        };
        return Some(Ok(TriggerStatement::Drop { name, table, if_exists }));
    }
    if !is(0, "CREATE") {
        return None;
    }
    let mut i = 1;
    let mut or_replace = false;
    if is(i, "OR") && is(i + 1, "REPLACE") {
        or_replace = true;
        i += 2;
    }
    if is(i, "CONSTRAINT") {
        // (Its grammar has no such clause.)
        if w.iter().any(|x| x.eq_ignore_ascii_case("REFERENCING")) {
            return Some(Err(("42601", "syntax error at or near \"REFERENCING\"".to_string())));
        }
        return Some(Err(("0A000", "constraint triggers are not supported".to_string())));
    }
    if !is(i, "TRIGGER") {
        return None;
    }
    Some(parse_create(&w, i + 1, or_replace))
}

fn parse_create(w: &[String], mut i: usize, or_replace: bool) -> Result<TriggerStatement, Refusal> {
    let is = |i: usize, kw: &str| w.get(i).is_some_and(|x| x.eq_ignore_ascii_case(kw));
    let syntax = |what: &str| ("42601", format!("syntax error in CREATE TRIGGER: {what}"));
    let name = w.get(i).map(|n| name_of(n)).ok_or_else(|| syntax("expected a name"))?;
    i += 1;
    let timing = if is(i, "BEFORE") {
        Timing::Before
    } else if is(i, "AFTER") {
        Timing::After
    } else if is(i, "INSTEAD") && is(i + 1, "OF") {
        i += 1;
        Timing::Instead
    } else {
        return Err(syntax("expected BEFORE, AFTER or INSTEAD OF"));
    };
    i += 1;
    let mut events = Vec::new();
    let mut update_columns = Vec::new();
    loop {
        let event = w.get(i).and_then(|e| Event::from_word(e)).ok_or_else(|| syntax("expected INSERT, UPDATE, DELETE or TRUNCATE"))?;
        i += 1;
        if event == Event::Update && is(i, "OF") {
            i += 1;
            while let Some(column) = w.get(i) {
                if column.eq_ignore_ascii_case("OR") || column.eq_ignore_ascii_case("ON") {
                    break;
                }
                if column != "," {
                    update_columns.push(ident(column));
                }
                i += 1;
            }
        }
        events.push(event);
        if is(i, "OR") {
            i += 1;
            continue;
        }
        break;
    }
    if !is(i, "ON") {
        return Err(syntax("expected ON table"));
    }
    let table = w.get(i + 1).map(|t| name_of(t)).ok_or_else(|| syntax("expected a table"))?;
    i += 2;
    if is(i, "FROM") || is(i, "NOT") || is(i, "DEFERRABLE") || is(i, "INITIALLY") {
        return Err(("0A000", "deferrable and constraint trigger options are not supported".to_string()));
    }
    let mut referencing = Vec::new();
    if is(i, "REFERENCING") {
        i += 1;
        while is(i, "NEW") || is(i, "OLD") {
            let new = is(i, "NEW");
            if !(is(i + 1, "TABLE") || is(i + 1, "ROW")) {
                return Err(("42601", format!("syntax error at or near \"{}\"", w.get(i + 1).map_or("", String::as_str))));
            }
            let table = is(i + 1, "TABLE");
            i += if is(i + 2, "AS") { 3 } else { 2 };
            let named = w.get(i).filter(|n| {
                let first = n.as_bytes().first().copied().unwrap_or(0);
                let word = n.starts_with('"') || first == b'_' || first.is_ascii_alphabetic() || !first.is_ascii();
                word && !n.contains('.') && !["FOR", "WHEN", "EXECUTE"].iter().any(|k| n.eq_ignore_ascii_case(k))
            });
            let Some(name) = named else {
                return Err(("42601", format!("syntax error at or near \"{}\"", w.get(i).map_or("", String::as_str))));
            };
            referencing.push(Referencing { new, table, name: ident(name) });
            i += 1;
        }
        if referencing.is_empty() {
            return Err(("42601", format!("syntax error at or near \"{}\"", w.get(i).map_or("", String::as_str))));
        }
    }
    let mut row_level = false;
    if is(i, "FOR") {
        i += 1;
        if is(i, "EACH") {
            i += 1;
        }
        row_level = if is(i, "ROW") {
            true
        } else if is(i, "STATEMENT") {
            false
        } else {
            return Err(syntax("expected ROW or STATEMENT"));
        };
        i += 1;
    }
    let mut when = String::new();
    if is(i, "WHEN") {
        let group = w.get(i + 1).filter(|g| g.starts_with('(')).ok_or_else(|| syntax("WHEN needs a parenthesised condition"))?;
        when = group[1..group.len() - 1].trim().to_string();
        i += 2;
    }
    if !is(i, "EXECUTE") || !(is(i + 1, "FUNCTION") || is(i + 1, "PROCEDURE")) {
        return Err(syntax("expected EXECUTE FUNCTION"));
    }
    let function = w.get(i + 2).map(|f| name_of(f)).ok_or_else(|| syntax("expected a function"))?;
    let args = match w.get(i + 3) {
        Some(group) if group.starts_with('(') => crate::core::sql_scan::split_top_level(&group[1..group.len() - 1], b',')
            .into_iter()
            .map(|a| a.trim().trim_matches('\'').replace("''", "'"))
            .filter(|a| !a.is_empty())
            .collect(),
        _ => return Err(syntax("expected the function's argument list")),
    };
    if !row_level && !when.is_empty() && (when.to_ascii_uppercase().contains("NEW.") || when.to_ascii_uppercase().contains("OLD.")) {
        return Err(("42P17", "statement trigger's WHEN condition cannot reference column values".to_string()));
    }
    if timing == Timing::Instead {
        let refused = if events.contains(&Event::Truncate) {
            Some(("42601", "INSTEAD OF triggers fire on INSERT, UPDATE and DELETE, not on TRUNCATE"))
        } else if !row_level {
            Some(("0A000", "INSTEAD OF triggers must be FOR EACH ROW"))
        } else if !when.is_empty() {
            Some(("0A000", "INSTEAD OF triggers cannot have WHEN conditions"))
        } else if !update_columns.is_empty() {
            Some(("0A000", "INSTEAD OF triggers cannot have column lists"))
        } else {
            None
        };
        if let Some((code, message)) = refused {
            return Err((code, message.to_string()));
        }
    }
    if events.contains(&Event::Truncate) && row_level {
        return Err(("0A000", "TRUNCATE FOR EACH ROW triggers are not supported".to_string()));
    }
    Ok(TriggerStatement::Create {
        trigger: TriggerDef {
            name,
            table,
            timing,
            events,
            update_columns,
            row_level,
            when,
            function,
            args,
            old_table: None,
            new_table: None,
            disabled: false,
        },
        or_replace,
        referencing,
    })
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
                    .map_err(|e| format!("the trigger catalogue statement did not finish: {e}"))?
            }
        };
        if response.first() == Some(&3) {
            return Err(String::from_utf8_lossy(&response[1..]).to_string());
        }
        Ok(response)
    })
}

/// What stands before a transition table's name among a trigger's events. Kept
/// there, the catalogue is one an earlier release reads: it passes over what is
/// no event.
const OLD_TABLE: &str = "OLD TABLE ";
const NEW_TABLE: &str = "NEW TABLE ";
/// And what says there that the trigger does not fire. (An earlier release
/// fires it.)
const DISABLED: &str = "DISABLED";

fn joined(items: &[String]) -> String {
    items.join("\u{1}")
}

fn split_joined(text: &str) -> Vec<String> {
    if text.is_empty() { Vec::new() } else { text.split('\u{1}').map(str::to_string).collect() }
}

/// The triggers `tx` sees, all of them or `table`'s.
pub async fn load(database: &Arc<Database>, table: Option<&str>, tx: Option<TxId>) -> Result<Vec<TriggerDef>, String> {
    if !database.has_table(TRIGGER_TABLE) {
        return Ok(Vec::new());
    }
    let filter = table.map(|t| format!(" WHERE tbl = {}", crate::auth::quote(t))).unwrap_or_default();
    let sql = format!(
        "SELECT name, tbl, timing, events, update_columns, row_level, when_condition, function, args FROM {TRIGGER_TABLE}{filter}"
    );
    let response = run(database, &sql, tx).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    let mut out: Vec<TriggerDef> = rows
        .into_iter()
        .map(|row| {
            let text = |i: usize| {
                row.columns.get(i).map(|c| String::from_utf8_lossy(c.data.into_slice()).into_owned()).unwrap_or_default()
            };
            let flag = |i: usize| row.columns.get(i).is_some_and(|c| c.data.into_slice().first().copied().unwrap_or(0) != 0);
            let events = split_joined(&text(3));
            let named = |mark: &str| events.iter().find_map(|e| e.strip_prefix(mark)).map(str::to_string);
            TriggerDef {
                old_table: named(OLD_TABLE),
                new_table: named(NEW_TABLE),
                disabled: events.iter().any(|e| e == DISABLED),
                name: text(0),
                table: text(1),
                timing: match text(2).as_str() {
                    "before" => Timing::Before,
                    "instead" => Timing::Instead,
                    _ => Timing::After,
                },
                events: events.iter().filter_map(|e| Event::from_word(e)).collect(),
                update_columns: split_joined(&text(4)),
                row_level: flag(5),
                when: text(6),
                function: text(7),
                args: split_joined(&text(8)),
            }
        })
        .collect();
    // PostgreSQL fires a table's triggers of one kind in name order.
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

/// The triggers whose function is `function`.
pub async fn users_of(database: &Arc<Database>, function: &str, tx: Option<TxId>) -> Vec<TriggerDef> {
    load(database, None, tx).await.unwrap_or_default().into_iter().filter(|t| t.function == function).collect()
}

pub async fn store(database: &Arc<Database>, trigger: &TriggerDef, replace: bool, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    database.may_keep_calls(&trigger.when)?;
    if !database.has_table(TRIGGER_TABLE) {
        crate::core::rql::user_types::there_now(database, TRIGGER_TABLE, run(database, TRIGGER_TABLE_DDL, None).await)?;
    }
    if replace {
        run(database, &format!("DELETE FROM {TRIGGER_TABLE} WHERE id = {}", quote(&trigger.id())), tx).await?;
    }
    let mut events: Vec<String> = trigger.events.iter().map(|e| e.word().to_string()).collect();
    events.extend(trigger.old_table.iter().map(|name| format!("{OLD_TABLE}{name}")));
    events.extend(trigger.new_table.iter().map(|name| format!("{NEW_TABLE}{name}")));
    events.extend(trigger.disabled.then(|| DISABLED.to_string()));
    let sql = format!(
        "INSERT INTO {TRIGGER_TABLE} (id, name, tbl, timing, events, update_columns, row_level, when_condition, function, args) \
         VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
        quote(&trigger.id()),
        quote(&trigger.name),
        quote(&trigger.table),
        quote(match trigger.timing {
            Timing::Before => "before",
            Timing::After => "after",
            Timing::Instead => "instead",
        }),
        quote(&joined(&events)),
        quote(&joined(&trigger.update_columns)),
        trigger.row_level,
        quote(&trigger.when),
        quote(&trigger.function),
        quote(&joined(&trigger.args))
    );
    run(database, &sql, tx).await?;
    database.triggers.tables.insert(trigger.table.clone(), ());
    Ok(())
}

/// Keeps the calls in the trigger's `WHEN` as those of the functions they
/// mean now; with `of`, those of that name among these functions.
pub(crate) async fn keep_calls(
    database: &Arc<Database>,
    trigger: &mut TriggerDef,
    of: Option<(&str, &[crate::core::rql::functions::Routine])>,
    tx: Option<TxId>,
) -> bool {
    if !trigger.when.contains('(') {
        return false;
    }
    let table = crate::core::rql::views::quote_ident(&trigger.table);
    let from = format!("{table} AS new, {table} AS old");
    let kept = crate::core::rql::overloads::kept_over(database, &trigger.when, &from, of, tx).await;
    let changed = kept.is_some();
    trigger.when = kept.unwrap_or_else(|| std::mem::take(&mut trigger.when));
    changed
}

/// Gives the triggers of the view `from` to `to`, its new name.
pub async fn rename_table(database: &Arc<Database>, from: &str, to: &str, tx: Option<TxId>) -> Result<(), String> {
    for mut trigger in load(database, Some(from), tx).await? {
        remove(database, &trigger, tx).await?;
        trigger.table = to.to_string();
        store(database, &trigger, false, tx).await?;
    }
    Ok(())
}

pub async fn remove(database: &Arc<Database>, trigger: &TriggerDef, tx: Option<TxId>) -> Result<(), String> {
    let sql = format!("DELETE FROM {TRIGGER_TABLE} WHERE id = {}", crate::auth::quote(&trigger.id()));
    run(database, &sql, tx).await.map(|_| ())
}

/// Removes every trigger of `table`, for a table being dropped.
pub async fn remove_table(database: &Arc<Database>, table: &str, tx: Option<TxId>) -> Result<(), String> {
    if !database.has_table(TRIGGER_TABLE) {
        return Ok(());
    }
    let sql = format!("DELETE FROM {TRIGGER_TABLE} WHERE tbl = {}", crate::auth::quote(table));
    run(database, &sql, tx).await.map(|_| ())
}

/// Whether `table` may have triggers: the check that keeps a write to a
/// table with none on its ordinary path.
pub async fn may_have_triggers(database: &Arc<Database>, table: &str) -> bool {
    if !database.has_table(TRIGGER_TABLE) {
        return false;
    }
    let registry = &database.triggers;
    let loaded_at = registry.loaded_at.load(Ordering::Acquire);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let first = loaded_at == 0;
    if first
        || now.saturating_sub(loaded_at) >= 2_000
            && registry.loaded_at.compare_exchange(loaded_at, now, Ordering::AcqRel, Ordering::Acquire).is_ok()
    {
        if add_names(database, None).await.is_ok() && first {
            registry.loaded_at.store(now, Ordering::Release);
        }
    }
    registry.tables.contains_key(table)
}

/// Whether an `UPDATE` (of `columns`, or of any when `None`) or a `DELETE`
/// of `table` reaches, through `CASCADE`, `SET NULL` and `SET DEFAULT`
/// actions, a table that may have triggers, or one whose rows are changed one
/// at a time.
pub(crate) async fn actions_may_fire(database: &Arc<Database>, table: &str, event: Event, columns: Option<&[String]>) -> bool {
    // (A table whose checks ask more than their row is changed a row at a
    // time too: `rql::asked`.)
    if !database.has_table(TRIGGER_TABLE) && !super::asked::any_declared() {
        return false;
    }
    let mut seen: Vec<(String, Event, Option<Vec<String>>)> = vec![(table.to_string(), event, columns.map(<[String]>::to_vec))];
    let mut at = 0;
    while let Some((parent, event, columns)) = seen.get(at).cloned() {
        at += 1;
        for (child, fk) in crate::core::rql::declared_partitions::referencing(database, &parent) {
            if fk.is_deleted {
                continue;
            }
            let action = if event == Event::Delete { fk.on_delete } else { fk.on_update };
            // An UPDATE acts only when it moves a referenced column, which a
            // key over case-insensitive columns names by its companion.
            let moved = event == Event::Delete
                || columns.as_ref().is_none_or(|columns| {
                    fk.parent_columns.iter().any(|p| {
                        let p = crate::core::rql::collation::base_of_key(p);
                        columns.iter().any(|c| c.eq_ignore_ascii_case(&p))
                    })
                });
            if action.blocks() || !moved {
                continue;
            }
            if may_have_triggers(database, &child).await {
                return true;
            }
            let next = if event == Event::Delete && action == crate::core::rql::foreign_key::ReferentialAction::Cascade {
                (child, Event::Delete, None)
            } else {
                let written: Vec<String> = fk.columns.iter().map(|c| crate::core::rql::collation::base_of_key(c)).collect();
                (child, Event::Update, Some(written))
            };
            if next.1 == Event::Update && super::asked::of_table(database, &next.0) {
                return true;
            }
            if !seen.contains(&next) {
                seen.push(next);
            }
        }
    }
    false
}

/// A foreign key's action (`ON DELETE CASCADE`, `ON UPDATE SET NULL`, …) on
/// a table with triggers for it, put off by the engine, which fires none:
/// the listener runs `statement` once the parent's write is done, as
/// PostgreSQL's referential triggers do, and the child's triggers fire.
#[derive(Debug, Clone)]
pub(crate) struct HeldAction {
    /// The action as a statement on the child, its names quoted.
    pub statement: String,
    /// The rows it is for: the child and the statement's `WHERE`.
    pub rows: String,
    /// `SET DEFAULT`, whose value may be a key that is gone too.
    pub to_default: bool,
    pub parent: String,
    pub child: String,
    pub fk: crate::core::rql::foreign_key::ForeignKey,
    /// The parent keys that are gone, a literal per key column at the
    /// child's types: what no child row may hold afterwards.
    pub keys: Vec<Vec<String>>,
}

tokio::task_local! {
    /// The actions the statement running has put off, under [`holding`]
    /// only: any other statement's run in the engine, as they always did.
    /// With `true` every action is, one on a table with no trigger too.
    static HELD: (bool, parking_lot::Mutex<Vec<HeldAction>>);
}

/// Runs `write`, putting off the foreign key actions on tables with triggers
/// for them, or all of them (`all`), and gives those back with its answer.
///
/// All of them for one row of several whose `AFTER` triggers are to come:
/// the trigger of the first row sees the children of the second still there.
pub(crate) async fn holding<F: std::future::Future>(all: bool, write: F) -> (F::Output, Vec<HeldAction>) {
    HELD.scope((all, parking_lot::Mutex::new(Vec::new())), async move {
        let out = write.await;
        let held = HELD.with(|(_, held)| std::mem::take(&mut *held.lock()));
        (out, held)
    })
    .await
}

/// Whether the statement running is inside [`holding`].
pub(crate) fn is_holding() -> bool {
    HELD.try_with(|_| ()).is_ok()
}

/// Whether the action of `event` on `child` is to be put off: something is
/// there to run it later, and the child has a trigger for it.
pub(crate) async fn holds(database: &Arc<Database>, child: &str, event: Event, tx: TxId) -> Result<bool, String> {
    if HELD.try_with(|(all, _)| *all).unwrap_or(false) {
        return Ok(true);
    }
    if !is_holding() {
        return Ok(false);
    }
    // Its rows are changed one at a time (`rql::asked`).
    if event == Event::Update && super::asked::of_table(database, child) {
        return Ok(true);
    }
    if !may_have_triggers(database, child).await {
        return Ok(false);
    }
    Ok(load(database, Some(child), Some(tx)).await?.iter().any(|t| t.events.contains(&event)))
}

pub(crate) fn hold(action: HeldAction) {
    let _ = HELD.try_with(|(_, held)| held.lock().push(action));
}

const KEYS_MARK: &str = " /*rdb:keys=";

/// What of a statement's foreign keys the client's statement it is part of
/// does later, as a peer is told it ([`marked`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct PutOff {
    /// Which of its actions were put off, as [`holding`] is told it: the peer
    /// is sent those as statements of their own.
    pub actions: Option<bool>,
    /// The client's statement whose writes the checks waited for, by a number
    /// of its own; 0 when none did.
    pub checks: u64,
}

/// A statement's text as a peer is sent it: with a mark after it when its
/// foreign keys' actions or checks were put off. Run at once at the peer, a
/// child row was gone there that a write before the action still found here,
/// and a row was refused whose parent comes with the next statement. A
/// comment, which a peer of an older release passes over.
pub(crate) fn marked(sql: &str) -> std::borrow::Cow<'_, str> {
    let put_off = PutOff {
        actions: HELD.try_with(|(all, held)| (!held.lock().is_empty()).then_some(*all)).ok().flatten(),
        checks: crate::core::rql::executor::checks_put_off(),
    };
    // A client's comment that reads as a mark is followed by one that says
    // nothing was put off: the peer reads the last.
    if put_off == PutOff::default() && unmarked(sql).0.len() == sql.len() {
        return std::borrow::Cow::Borrowed(sql);
    }
    let which = match put_off.actions {
        None => "none",
        Some(true) => "all",
        Some(false) => "fired",
    };
    std::borrow::Cow::Owned(format!("{}{KEYS_MARK}{which}.{}*/", sql.trim_end().trim_end_matches(';'), put_off.checks))
}

/// What [`marked`] made, taken apart.
pub(crate) fn unmarked(text: &str) -> (&str, PutOff) {
    text.strip_suffix("*/")
        .and_then(|t| t.rsplit_once(KEYS_MARK))
        .and_then(|(sql, mark)| {
            let (which, checks) = mark.split_once('.')?;
            let actions = match which {
                "none" => None,
                "all" => Some(true),
                "fired" => Some(false),
                _ => return None,
            };
            Some((sql, PutOff { actions, checks: checks.parse().ok()? }))
        })
        .unwrap_or((text, PutOff::default()))
}

/// How many actions are put off so far, for [`forget_held`].
pub(crate) fn held_mark() -> usize {
    HELD.try_with(|(_, held)| held.lock().len()).unwrap_or(0)
}

/// Drops the actions put off since `mark`: the attempt that asked for them
/// was undone, and the next may find other rows.
pub(crate) fn forget_held(mark: usize) {
    let _ = HELD.try_with(|(_, held)| held.lock().truncate(mark));
}

/// Adds the tables with triggers `tx` sees to those writes are checked for
/// (`rql::applied_names`).
pub(crate) async fn add_names(database: &Arc<Database>, tx: Option<TxId>) -> Result<(), String> {
    for trigger in load(database, None, tx).await? {
        database.triggers.tables.insert(trigger.table, ());
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// PL/pgSQL
// ---------------------------------------------------------------------------

/// A function body, parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlBlock {
    /// `DECLARE`d variables: name, type, initial value (an expression).
    pub declarations: Vec<(String, String, Option<String>)>,
    pub body: Vec<PlStmt>,
    /// Those of the function a trigger runs (`Routine::settings`).
    pub settings: Vec<String>,
    /// What a name is that is a variable's and a column's.
    pub conflict: Conflict,
}

/// `#variable_conflict { error | use_variable | use_column }`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Conflict {
    #[default]
    Error,
    Variable,
    Column,
}

/// One PL/pgSQL statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlStmt {
    /// `NEW.col := expr`, `OLD.col := expr` or `var := expr`: the target as
    /// written (lowercased), and the expression.
    Assign { target: String, expr: String },
    If { branches: Vec<(String, Vec<PlStmt>)>, otherwise: Vec<PlStmt> },
    /// `RETURN expr`, `None` for a bare `RETURN`.
    Return(Option<String>),
    /// `RETURN NEXT [expr]`: one more row of a function that returns a set;
    /// without an expression, the columns of its `RETURNS TABLE`.
    ReturnNext(Option<String>),
    /// `RETURN QUERY query`, or with `dynamic` `RETURN QUERY EXECUTE expr`:
    /// the rows of the query, added to the set.
    ReturnQuery { query: String, dynamic: bool },
    /// `RAISE`: a format and what its `%` places take, or a condition (its
    /// name, or its five characters), and the `USING` options, each an
    /// expression.
    Raise { level: String, format: Option<String>, args: Vec<String>, condition: Option<String>, options: Vec<(String, String)> },
    /// `RAISE` alone, in a handler: its error again.
    Reraise,
    /// `CALL procedure(…)`, as written.
    Call(String),
    /// `OPEN cursor …`.
    Open { cursor: String, scroll: String, of: plpgsql_cursors::Opened },
    /// `FETCH way count FROM cursor INTO targets`, or a `MOVE`.
    Fetch { cursor: String, way: String, count: Option<String>, targets: Vec<String>, moving: bool },
    /// `CLOSE cursor`.
    Close(String),
    Assert { condition: String, message: Option<String> },
    /// `GET [STACKED] DIAGNOSTICS variable = ITEM, …`.
    Diagnostics { stacked: bool, items: Vec<(String, String)> },
    /// `CASE operand WHEN a, b THEN … END CASE`: the operand, worked out
    /// once, and what each branch compares it with.
    Case { operand: String, branches: Vec<(String, Vec<PlStmt>)>, otherwise: Vec<PlStmt> },
    /// `DECLARE … BEGIN … END` inside a body: its variables, as
    /// [`PlBlock::declarations`] has them, and its block.
    Scoped { declarations: Vec<(String, String, Option<String>)>, block: Box<PlStmt> },
    /// Statements an `EXIT label` leaves. A labelled loop's body is one more,
    /// which is what a `CONTINUE label` leaves.
    Named { label: String, body: Vec<PlStmt> },
    /// `PERFORM …`: a query run for its effects.
    Perform(String),
    /// An SQL statement.
    Sql(String),
    /// The line of the statement after it ([`parse_to_run`]), and whether it
    /// was written as a `CASE`, which may be read as an `IF`.
    Line(u32, bool),
    /// A statement an `EXECUTE` computed, run as its text stands.
    Computed(String),
    Null,
    /// A nested `BEGIN … [EXCEPTION WHEN … THEN …] END`: its statements,
    /// and each handler's conditions (lowercase: a condition name,
    /// `others`, or `sqlstate 'xxxxx'` as its five characters) with what it
    /// runs.
    Block { body: Vec<PlStmt>, handlers: Vec<(Vec<String>, Vec<PlStmt>)> },
    /// `FOR target IN <query> LOOP … END LOOP`: `target` a record, a scalar
    /// or several scalars. `dynamic`: the query is `EXECUTE <expression>`.
    /// `array`: the one whose elements a `FOREACH` without `SLICE` goes over.
    ForQuery { targets: Vec<String>, query: String, dynamic: bool, array: Option<String>, body: Vec<PlStmt> },
    /// `FOR i IN [REVERSE] a .. b [BY step] LOOP … END LOOP`.
    ForRange { var: String, from: String, to: String, step: Option<String>, reverse: bool, body: Vec<PlStmt> },
    /// `WHILE cond LOOP … END LOOP`; a bare `LOOP` has no condition.
    While { cond: Option<String>, body: Vec<PlStmt> },
    /// Not PL/pgSQL: the whole body of a `LANGUAGE javascript` trigger
    /// function (`core::js::call_trigger_row`), the only statement of its block.
    JavaScript { function: String, body: String },
    /// `EXIT [WHEN cond]`, and `CONTINUE [WHEN cond]` (`exit` false). With
    /// a label, the [`PlStmt::Named`] it leaves.
    Leave { exit: bool, label: Option<String>, when: Option<String> },
    /// `SELECT … INTO [STRICT] targets FROM …`: the query without its `INTO`,
    /// and where its first row goes. `strict`: there must be one row.
    SelectInto { targets: Vec<String>, query: String, strict: bool },
}

/// The statements of a block's text: split at `;` outside quotes,
/// parentheses and dollar quotes.
fn statements(text: &str) -> Vec<String> {
    crate::pgwire::split_statements(text)
}

/// The first word of `text`, uppercase.
pub(crate) fn head(text: &str) -> String {
    text.split(|c: char| c.is_whitespace() || c == '(' || c == ';').next().unwrap_or("").to_ascii_uppercase()
}

/// Where a top-level keyword `kw` starts in `text`, as a whole word, outside
/// quotes and parentheses.
pub(crate) fn keyword_at(text: &str, kw: &str) -> Option<usize> {
    crate::core::rql::join::find_keyword(text, kw, 0)
}

/// Parses a PL/pgSQL function body.
pub fn parse_plpgsql(body: &str) -> Result<PlBlock, Refusal> {
    read_body(body, false)
}

/// [`parse_plpgsql`] of a body that is run: each statement after the line it
/// is on ([`PlStmt::Line`]), which an error in it tells.
pub(crate) fn parse_to_run(body: &str) -> Result<PlBlock, Refusal> {
    read_body(body, true)
}

/// The line of a body on which the variable `name` is declared; `None` where
/// it is not found, or several are.
pub(crate) fn line_of_declaration(body: &str, name: &str) -> Option<usize> {
    let plain = without_comments(body);
    if line_ends(plain.as_bytes()) != line_ends(body.as_bytes()) {
        return None;
    }
    let (toks, spans) = crate::core::rql::lock_set::tokens_spanned(&plain);
    let starts = |i: usize| i > 0 && (toks[i - 1] == crate::core::rql::lock_set::Tok::Punct(';') || crate::core::rql::lock_set::is_kw(&toks[i - 1], "DECLARE"));
    // (`x := 1` after a `;` is an assignment.)
    let is_type = |i: usize| matches!(toks.get(i + 1), Some(crate::core::rql::lock_set::Tok::Word { .. }));
    let mut found = (0..toks.len()).filter(|&i| starts(i) && is_type(i) && matches!(&toks[i], crate::core::rql::lock_set::Tok::Word { text, .. } if text.eq_ignore_ascii_case(name)));
    let at = found.next()?;
    found.next().is_none().then(|| line_ends(&plain.as_bytes()[..spans[at].start]) + 1)
}

fn line_ends(text: &[u8]) -> usize {
    memchr::memchr_iter(b'\n', text).count()
}

/// A body split at its `;`, and the line each piece starts on where that is
/// asked and known.
struct Items {
    texts: Vec<String>,
    lines: Vec<u32>,
}

impl std::ops::Deref for Items {
    type Target = [String];
    fn deref(&self) -> &[String] {
        &self.texts
    }
}

impl Items {
    /// `texts`, the pieces of `text`, whose last line is the body's `last`.
    fn numbered(texts: Vec<String>, text: &str, last: usize) -> Items {
        let mut lines = Vec::with_capacity(texts.len());
        let first = (last + 1).saturating_sub(line_ends(text.as_bytes()));
        let mut at = 0;
        let mut found = true;
        for item in &texts {
            at += text[at..].len() - text[at..].trim_start_matches(|c: char| c == ';' || c.is_whitespace()).len();
            // (A `NULL` may be put in an empty branch: `opened`.)
            let written = [item.as_str(), item.strip_suffix(" NULL").unwrap_or(item)].into_iter().find(|w| text[at..].starts_with(*w));
            let Some(written) = written else {
                found = false;
                break;
            };
            lines.push((first + line_ends(&text.as_bytes()[..at])) as u32);
            at += written.len();
        }
        if !found {
            lines.clear();
        }
        Items { texts, lines }
    }

    /// The line of `item`, a part of the piece read last before `at`.
    fn line_of(&self, item: &str, at: usize) -> Option<u32> {
        let n = at.checked_sub(1)?;
        let (first, whole) = (*self.lines.get(n)?, self.texts.get(n)?);
        // (A labelled loop is where its `LOOP` or `FOR` is.)
        let after = if item.starts_with("<<") { item.find(">>").map_or(item, |end| item[end + 2..].trim_start()) } else { item };
        let before = (after.as_ptr() as usize).checked_sub(whole.as_ptr() as usize)?;
        Some(first + line_ends(whole.as_bytes().get(..before)?) as u32)
    }
}

/// Reads a statement into `out`, after its line.
fn read(item: &str, items: &Items, at: &mut usize, out: &mut Vec<PlStmt>) -> Result<(), Refusal> {
    out.extend(items.line_of(item, *at).map(|line| PlStmt::Line(line, head(item) == "CASE")));
    out.push(statement(item, items, at)?);
    Ok(())
}

fn read_body(body: &str, numbered: bool) -> Result<PlBlock, Refusal> {
    // Comments first: one before a statement was read as part of it
    // ("syntax error in PL/pgSQL: -- …"). The statement's own were taken
    // off before it got here, but not those inside its dollar-quoted body.
    // Nor were its `E'…'` and `$$…$$` strings made plain ones, which is all
    // that its statements are searched for.
    let settled = crate::core::sql_scan::settled_comments(body).map_err(|e| ("42601", e))?;
    let plain = without_comments(&settled);
    let body = crate::core::sql_scan::normalize_string_literals(&plain).map_err(crate::core::sql_scan::text_refusal)?;
    // (An `E'\n'` made plain is a line more.)
    let numbered = numbered && line_ends(plain.as_bytes()) == line_ends(body.as_bytes());
    let (options, conflict) = compile_options(&body)?;
    let mut text = body[options..].trim().trim_end_matches(';').trim_end().to_string();
    let last = line_ends(body.trim_end().trim_end_matches(';').trim_end().as_bytes());
    // A `<<label>>` before the block.
    let mut label = None;
    if text.starts_with("<<") {
        if let Some(end) = text.find(">>") {
            label = Some(ident(&text[2..end]));
            text = text[end + 2..].trim_start().to_string();
        }
    }
    let mut declarations = Vec::new();
    if let Some(label) = label.as_ref().filter(|label| qualified_by(&text, label)) {
        declarations.push((plpgsql_statements::LABEL.to_string(), label.clone(), None));
    }
    // The aliases of the body's own block, each with what it stands for.
    let mut aliases: Vec<(String, String)> = Vec::new();
    if head(&text) == "DECLARE" {
        let begin = keyword_at(&text, "BEGIN").ok_or_else(|| ("42601", "DECLARE without BEGIN".to_string()))?;
        let section = statements(&text[7..begin]);
        if section.iter().any(|decl| plpgsql_statements::alias(decl).is_some()) {
            // One is there for what follows it: `k int := x; x ALIAS FOR y`
            // reads another `x`.
            let (mut kept, mut names) = (Vec::with_capacity(section.len()), Vec::new());
            // `$0` is a variable of the type returned: declared by the first of
            // its names, and the others are that one's.
            let mut result: Option<String> = None;
            for decl in section {
                let is_alias = plpgsql_statements::alias(&decl).is_some();
                if let Some((name, _)) = plpgsql_statements::declared_name(&decl) {
                    if aliases.iter().any(|(new, _)| *new == name) || is_alias && names.contains(&name) {
                        return Err(("42601", format!("duplicate declaration at or near \"{name}\"")));
                    }
                    names.push(name);
                }
                let decl = plpgsql_statements::without_aliases(&decl, &aliases);
                match plpgsql_statements::alias(&decl) {
                    Some((new, old)) if old == plpgsql_statements::RESULT => match &result {
                        Some(first) => aliases.push((new, first.clone())),
                        None => {
                            let name = super::catalog_views::pg_ident(&new).to_string();
                            kept.push(format!(" {name} {}", plpgsql_statements::RESULT));
                            result = Some(name);
                        }
                    },
                    Some(alias) => aliases.push(alias),
                    None => kept.push(decl),
                }
            }
            text = format!("DECLARE {};\n{}", kept.join(";"), plpgsql_statements::without_aliases(&text[begin..], &aliases));
        }
        let begin = keyword_at(&text, "BEGIN").ok_or_else(|| ("42601", "DECLARE without BEGIN".to_string()))?;
        for decl in statements(&text[7..begin]) {
            let decl = decl.trim();
            if decl.is_empty() {
                continue;
            }
            declarations.push(plpgsql_statements::declaration(decl)?);
        }
        text = text[begin..].to_string();
    }
    if head(&text) != "BEGIN" {
        return Err(("42601", "a PL/pgSQL body is BEGIN … END".to_string()));
    }
    let mut flat: Vec<String> = statements(&text).into_iter().map(|s| s.trim().to_string()).collect();
    flat.retain(|s| !s.is_empty());
    let flat = plpgsql_statements::opened(flat);
    let flat = if numbered { Items::numbered(flat, &text, last) } else { Items { texts: flat, lines: Vec::new() } };
    let mut at = 1;
    let PlStmt::Block { body, handlers } = nested_block(&flat[0], &flat, &mut at)? else {
        return Err(("42601", "a PL/pgSQL body is BEGIN … END".to_string()));
    };
    if at < flat.len() {
        return Err(("42601", format!("syntax error at or near \"{}\" after the body's END", flat[at])));
    }
    // An alias is written as the name it stands for, which one inside of that
    // name would take for its own.
    let declared_inside = |name: &str| plpgsql_statements::declares(&body, name) || handlers.iter().any(|(_, run)| plpgsql_statements::declares(run, name));
    if let Some((new, _)) = aliases.iter().find(|(_, old)| declared_inside(&name_of(old))) {
        let message = format!("ALIAS FOR a variable that a block or a loop inside the body declares again is not supported: \"{new}\"");
        return Err(("0A000", message));
    }
    // A body with no handlers is its statements, as it always was; one with
    // an `EXCEPTION` section is the block that owns them.
    let body = if handlers.is_empty() { body } else { vec![PlStmt::Block { body, handlers }] };
    // Its label matters only to an `EXIT` out of the whole body, and to a
    // `CONTINUE` that may not name it.
    let names_it = |word: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(&text, word);
    let body = match label {
        Some(label) if names_it(b"EXIT") || names_it(b"CONTINUE") => vec![PlStmt::Named { label, body }],
        _ => body,
    };
    if let Some(refusal) = plpgsql_cursors::misused(&declarations, &body, &mut Vec::new()) {
        return Err(refusal);
    }
    Ok(PlBlock { declarations, body, settings: Vec::new(), conflict })
}

/// What of the function's body is refused where it is written, and not first
/// when it is run: only what no body PostgreSQL takes can come to. Any other
/// that [`parse_plpgsql`] refuses may be one it does not know.
pub(crate) fn refused_where_written(routine: &crate::core::rql::functions::Routine) -> Option<Refusal> {
    let body = without_comments(&routine.body);
    let body = crate::core::sql_scan::normalize_string_literals(&body).ok()?;
    let options = match compile_options(&body) {
        Ok((end, _)) => end,
        Err(refusal) => return Some(refusal),
    };
    if let Some(refusal) = unknown_alias(&body[options..], routine) {
        return Some(refusal);
    }
    let Err((code, message)) = parse_plpgsql(&routine.body) else {
        return plpgsql_statements::out_of_shape(&body[options..]).map(|message| ("42601", message));
    };
    if let Some(message) = left_open(&message) {
        return Some((code, message));
    }
    const BEGINNINGS: &[&str] = &[
        "diagnostics item ",
        "unrecognized GET DIAGNOSTICS item ",
        "FETCH statement cannot return multiple rows",
        "too few parameters specified for RAISE",
        "too many parameters specified for RAISE",
        "duplicate declaration ",
        "too many arguments for cursor ",
        "not enough arguments for cursor ",
        "cursor FOR loop must ",
    ];
    let of_a_cursor = message.starts_with("cursor \"") && message.contains("\" has ")
        || message.starts_with("value for parameter \"") && message.ends_with(" specified more than once")
        || message.ends_with("must be of type cursor or refcursor");
    (of_a_cursor || BEGINNINGS.iter().any(|b| message.starts_with(b))).then_some((code, message))
}

/// [`plpgsql_statements::out_of_shape`] of a `DO` block's body as written, one
/// that parses.
pub(crate) fn out_of_shape(body: &str) -> Option<Refusal> {
    let body = without_comments(body);
    let body = crate::core::sql_scan::normalize_string_literals(&body).ok()?;
    let (options, _) = compile_options(&body).ok()?;
    plpgsql_statements::out_of_shape(&body[options..]).map(|message| ("42601", message))
}

/// What PostgreSQL says of a body whose block does not end where the body
/// does, by what [`parse_plpgsql`] says of it: `BEGIN RETURN 1 END`, whose
/// `RETURN` takes the `END`.
fn left_open(message: &str) -> Option<String> {
    let word = |text: &str| text.split(|c: char| c.is_whitespace() || c == ';').find(|w| !w.is_empty()).map(str::to_string);
    let near = match message.strip_prefix("BEGIN without END") {
        Some("") => return Some("syntax error at end of input".to_string()),
        Some(found) => {
            let found = found.strip_prefix(": found ")?;
            // (`END IF`, `END LOOP`: it is the second word that is not taken.)
            if head(found) == "END" { word(found.get(3..)?)? } else { return None }
        }
        None => {
            let after = message.strip_suffix("\" after the body's END")?;
            word(after.strip_prefix("syntax error at or near \"")?)?
        }
    };
    Some(format!("syntax error at or near \"{near}\""))
}

/// The refusal of an `x ALIAS FOR y` before the body's block, where nothing
/// ahead of it is called `y`.
fn unknown_alias(text: &str, routine: &crate::core::rql::functions::Routine) -> Option<Refusal> {
    let mut text = text.trim_start();
    if text.starts_with("<<") {
        text = text[text.find(">>")? + 2..].trim_start();
    }
    if head(text) != "DECLARE" || !crate::core::sql_scan::contains_ignore_ascii_case(text, b"alias") {
        return None;
    }
    let begin = keyword_at(text, "BEGIN")?;
    let mut known: Vec<String> = routine.arg_names.iter().filter(|name| !name.is_empty()).cloned().collect();
    known.push("found".to_string());
    if routine.return_type == "trigger" {
        const OF_A_TRIGGER: &[&str] = &[
            "new",
            "old",
            "tg_name",
            "tg_when",
            "tg_level",
            "tg_op",
            "tg_relid",
            "tg_relname",
            "tg_table_name",
            "tg_table_schema",
            "tg_nargs",
            "tg_argv",
        ];
        known.extend(OF_A_TRIGGER.iter().map(|name| name.to_string()));
    }
    // The columns of `RETURNS TABLE (…)` are variables too, and have numbers
    // behind the parameters'.
    let columns = routine.table_columns().ok()?.unwrap_or_default();
    let numbers = 1..=if routine.declared.is_empty() { routine.arg_types.len() + columns.len() } else { routine.declared.len() };
    // (PostgreSQL has a `$0` for a polymorphic result alone.)
    let result = super::overloads::is_polymorphic(&routine.return_type) && routine.out_variables().is_empty();
    known.extend(columns.into_iter().map(|(name, _)| name));
    known.extend(routine.out_variables().into_iter().map(|(name, _)| name));
    for decl in statements(text.get(7..begin)?) {
        let decl = decl.trim();
        if decl.is_empty() {
            continue;
        }
        let Some((new, old)) = plpgsql_statements::alias(decl) else {
            known.push(plpgsql_statements::declaration(decl).ok()?.0);
            continue;
        };
        let named = name_of(&old);
        let there = match old.strip_prefix('$') {
            _ if old == plpgsql_statements::RESULT => result,
            Some(number) => number.parse::<usize>().is_ok_and(|n| numbers.contains(&n)),
            None => old.contains('.') || known.iter().any(|name| crate::core::sql_scan::same_stored_name(name, &named)),
        };
        if !there {
            return Some(("42704", format!("variable \"{}\" does not exist", if old.starts_with('$') { &old } else { &named })));
        }
        known.push(new);
    }
    None
}

/// The `#option`s a body starts with: where they end, and what they say
/// of a name that is a variable's and a column's.
fn compile_options(body: &str) -> Result<(usize, Conflict), Refusal> {
    let mut conflict = Conflict::default();
    let mut at = body.len() - body.trim_start().len();
    while body[at..].starts_with('#') {
        // (What follows the two words, on their line or not, is the body.)
        let mut words = body[at + 1..].split_whitespace();
        let (name, value) = (words.next().unwrap_or(""), words.next().unwrap_or(""));
        let end = if value.is_empty() { body.len() } else { value.as_ptr() as usize - body.as_ptr() as usize + value.len() };
        conflict = match (name.to_ascii_lowercase().as_str(), value.to_ascii_lowercase().as_str()) {
            ("variable_conflict", "error") => Conflict::Error,
            ("variable_conflict", "use_variable") => Conflict::Variable,
            ("variable_conflict", "use_column") => Conflict::Column,
            // (What they add to a message or a log is not given here.)
            ("option", "dump") | ("print_strict_params", "on" | "off") => conflict,
            _ => return Err(("42601", format!("syntax error at or near \"{}\"", if value.is_empty() { "#" } else { value }))),
        };
        at = end + (body[end..].len() - body[end..].trim_start().len());
    }
    Ok((at, conflict))
}

/// `t.c%TYPE` or `t%ROWTYPE`, its words in lowercase but for a quoted name.
pub(crate) fn copied_type(ty: &str) -> Result<String, Refusal> {
    let refused = || ("42601", "syntax error at or near \"%\"".to_string());
    let (name, kind) = ty.rsplit_once('%').ok_or_else(refused)?;
    let kind = kind.trim().to_ascii_lowercase();
    if name.trim().is_empty() || !matches!(kind.as_str(), "type" | "rowtype" | "type[]") {
        return Err(refused());
    }
    let name: Vec<String> = name
        .trim()
        .split('"')
        .enumerate()
        .map(|(n, part)| if n % 2 == 0 { part.to_ascii_lowercase() } else { part.to_string() })
        .collect();
    Ok(format!("{}%{kind}", name.join("\"")))
}

/// The text after an `INTO`, and whether it said `STRICT`.
pub(crate) fn after_strict(after: &str) -> (&str, bool) {
    let after = after.trim_start();
    if head(after) == "STRICT" { (after[6..].trim_start(), true) } else { (after, false) }
}

/// `text` with each comment outside its strings made a space.
pub(crate) fn without_comments(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let (mut copied, mut i) = (0, 0);
    while i < bytes.len() {
        if let Some(end) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = end.max(i + 1);
        } else if bytes[i] == b'"' {
            i = crate::core::sql_scan::quoted_end(bytes, i, b'"').max(i + 1);
        } else if let Some(end) = crate::core::sql_scan::skip_comment(bytes, i) {
            out.push_str(&text[copied..i]);
            out.push(' ');
            // (Its line ends kept: an error tells the line it is on.)
            out.extend(std::iter::repeat_n('\n', line_ends(&bytes[i..end.min(bytes.len())])));
            copied = end;
            i = end.max(i + 1);
        } else {
            i += 1;
        }
    }
    out.push_str(&text[copied.min(text.len())..]);
    out
}

/// The deepest one PL/pgSQL statement may stand inside others. A program
/// has a handful; without a bound a body of `BEGIN BEGIN …` took the memory
/// and the stack of the server.
const MAX_NESTING: u32 = 256;

/// The statement that opens with `item`, which holds its header and, after
/// a `THEN`, `LOOP` or `BEGIN`, the first statement inside it (the split at
/// `;` keeps them together); the rest of it is read from `items[*at..]`.
fn statement(item: &str, items: &Items, at: &mut usize) -> Result<PlStmt, Refusal> {
    use crate::core::stack_limit;
    let _level = stack_limit::inside(MAX_NESTING).map_err(|e| (stack_limit::SQLSTATE, e))?;
    match head(item).as_str() {
        "IF" => if_statement(item, items, at),
        "CASE" => case_statement(item, items, at),
        "BEGIN" => nested_block(item, items, at),
        "FOR" => for_loop(item, items, at),
        "FOREACH" => foreach_loop(item, items, at),
        "WHILE" => {
            let do_at = keyword_at(item, "LOOP").ok_or_else(|| ("42601", format!("WHILE without LOOP: {item}")))?;
            let cond = item[5..do_at].trim().to_string();
            let body = loop_body(item[do_at + 4..].trim(), items, at)?;
            Ok(PlStmt::While { cond: Some(cond), body })
        }
        "LOOP" => Ok(PlStmt::While { cond: None, body: loop_body(item[4..].trim(), items, at)? }),
        "DECLARE" => {
            let mut declarations = Vec::new();
            let first = item[7..].trim();
            if !first.is_empty() {
                declarations.push(plpgsql_statements::declaration(first)?);
            }
            loop {
                let next = items.get(*at).ok_or_else(|| ("42601", "DECLARE without BEGIN".to_string()))?;
                *at += 1;
                if head(next) == "BEGIN" {
                    return Ok(PlStmt::Scoped { declarations, block: Box::new(nested_block(next, items, at)?) });
                }
                declarations.push(plpgsql_statements::declaration(next)?);
            }
        }
        _ if item.starts_with("<<") => {
            let end = item.find(">>").ok_or_else(|| ("42601", format!("syntax error in PL/pgSQL: {item}")))?;
            let label = ident(&item[2..end]);
            // (Asked of the whole body: a name before the block is no harm.)
            let qualifies = items.iter().any(|item| qualified_by(item, &label));
            let mut labelled = statement(item[end + 2..].trim_start(), items, at)?;
            match &mut labelled {
                PlStmt::ForQuery { body, .. } | PlStmt::ForRange { body, .. } | PlStmt::While { body, .. } => {
                    let turn = PlStmt::Named { label: format!("{label}{TURN}"), body: std::mem::take(body) };
                    body.push(turn);
                }
                PlStmt::Block { .. } | PlStmt::Scoped { .. } => {}
                _ => return Err(("42601", format!("syntax error in PL/pgSQL: {item}"))),
            }
            let named = PlStmt::Named { label: label.clone(), body: vec![labelled] };
            Ok(match qualifies {
                true => PlStmt::Scoped { declarations: vec![(plpgsql_statements::LABEL.to_string(), label, None)], block: Box::new(named) },
                false => named,
            })
        }
        _ => simple(item),
    }
}

/// Whether `text` may name something of the block or function `label`:
/// `label.x`.
pub(crate) fn qualified_by(text: &str, label: &str) -> bool {
    if !text.contains('.') {
        return false;
    }
    crate::core::sql_scan::contains_ignore_ascii_case(text, format!("{label}.").as_bytes())
        || crate::core::sql_scan::contains_ignore_ascii_case(text, format!("\"{label}\".").as_bytes())
}

/// What follows a loop's label in the name of its body, one turn of it.
pub(crate) const TURN: &str = "/turn";

/// `BEGIN … [EXCEPTION WHEN … THEN …] END`, from the item that opens it.
fn nested_block(item: &str, items: &Items, at: &mut usize) -> Result<PlStmt, Refusal> {
    let mut body = Vec::new();
    let tail = item[5..].trim();
    if !tail.is_empty() {
        read(tail, items, at, &mut body)?;
    }
    body.extend(block(items, at, &["EXCEPTION", "END"])?);
    let mut handlers: Vec<(Vec<String>, Vec<PlStmt>)> = Vec::new();
    let unclosed = || ("42601", "BEGIN without END".to_string());
    let mut next = items.get(*at).ok_or_else(unclosed)?.as_str();
    *at += 1;
    if head(next) == "EXCEPTION" {
        // `EXCEPTION WHEN a OR b THEN stmt`, then `WHEN c THEN stmt` for
        // each further handler.
        let mut piece = next["EXCEPTION".len()..].trim();
        loop {
            if head(piece) != "WHEN" {
                return Err(("42601", format!("EXCEPTION needs WHEN: {piece}")));
            }
            let then = keyword_at(piece, "THEN").ok_or_else(|| ("42601", format!("WHEN without THEN: {piece}")))?;
            let conditions = exception_conditions(&piece[4..then])?;
            let mut stmts = Vec::new();
            let tail = piece[then + 4..].trim();
            if !tail.is_empty() {
                read(tail, items, at, &mut stmts)?;
            }
            stmts.extend(block(items, at, &["WHEN", "END"])?);
            handlers.push((conditions, stmts));
            next = items.get(*at).ok_or_else(unclosed)?.as_str();
            *at += 1;
            if head(next) != "WHEN" {
                break;
            }
            piece = next;
        }
    }
    if head(next) != "END" || ["END IF", "END LOOP", "END CASE"].iter().any(|e| next.to_ascii_uppercase().starts_with(e)) {
        return Err(("42601", format!("BEGIN without END: found {next}")));
    }
    Ok(PlStmt::Block { body, handlers })
}

/// A handler's conditions, `a OR b`: each a condition name or `others`,
/// lowercase, or `SQLSTATE 'xxxxx'` as its five characters.
fn exception_conditions(text: &str) -> Result<Vec<String>, Refusal> {
    let mut out = Vec::new();
    let mut rest = text.trim();
    loop {
        let (one, more) = match keyword_at(rest, "OR") {
            Some(at) => (rest[..at].trim(), Some(rest[at + 2..].trim())),
            None => (rest, None),
        };
        let condition = if head(one) == "SQLSTATE" {
            one[8..].trim().trim_matches('\'').to_ascii_uppercase()
        } else {
            ident(one)
        };
        if condition.is_empty() || condition.contains(char::is_whitespace) {
            return Err(("42601", format!("unrecognized exception condition \"{one}\"")));
        }
        out.push(condition);
        match more {
            Some(more) => rest = more,
            None => return Ok(out),
        }
    }
}

/// A loop's statements: the one after its `LOOP`, then up to `END LOOP`.
fn loop_body(tail: &str, items: &Items, at: &mut usize) -> Result<Vec<PlStmt>, Refusal> {
    let mut body = Vec::new();
    if !tail.is_empty() {
        read(tail, items, at, &mut body)?;
    }
    body.extend(block(items, at, &["END LOOP"])?);
    match items.get(*at) {
        Some(end) if end.to_ascii_uppercase().starts_with("END LOOP") => {
            *at += 1;
            Ok(body)
        }
        _ => Err(("42601", "LOOP without END LOOP".to_string())),
    }
}

/// `FOR target IN … LOOP`: over a query's rows, or over an integer range.
fn for_loop(item: &str, items: &Items, at: &mut usize) -> Result<PlStmt, Refusal> {
    let loop_at = keyword_at(item, "LOOP").ok_or_else(|| ("42601", format!("FOR without LOOP: {item}")))?;
    let header = &item[3..loop_at];
    let in_at = keyword_at(header, "IN").ok_or_else(|| ("42601", format!("FOR without IN: {item}")))?;
    let targets = target_names(&header[..in_at]).ok_or_else(|| ("42601", format!("FOR names no loop variable: {item}")))?;
    let source = header[in_at + 2..].trim();
    let body_tail = item[loop_at + 4..].trim();
    // `a .. b` outside quotes and parentheses is the integer form.
    if let Some(dots) = range_dots(source) {
        let (reverse, from) = match head(&source[..dots]).as_str() {
            "REVERSE" => (true, source[7..dots].trim()),
            _ => (false, source[..dots].trim()),
        };
        let upper = source[dots + 2..].trim();
        let (to, step) = match keyword_at(upper, "BY") {
            Some(by) => (upper[..by].trim(), Some(upper[by + 2..].trim().to_string())),
            None => (upper, None),
        };
        let [var] = targets.as_slice() else {
            return Err(("42601", "an integer FOR loop has one loop variable".to_string()));
        };
        let body = loop_body(body_tail, items, at)?;
        return Ok(PlStmt::ForRange { var: var.clone(), from: from.to_string(), to: to.to_string(), step, reverse, body });
    }
    let (query, dynamic) = match head(source).as_str() {
        "EXECUTE" => (source[7..].trim().to_string(), true),
        _ => (source.to_string(), false),
    };
    let body = loop_body(body_tail, items, at)?;
    Ok(PlStmt::ForQuery { targets, query, dynamic, array: None, body })
}

/// How the query of a `FOREACH … SLICE n` loop starts ([`foreach_loop`]).
pub(crate) const SLICES: &str = "SELECT unnest(__rdb_array_slices(";

/// `FOREACH target [SLICE n] IN ARRAY expr LOOP … END LOOP`: each element
/// of the array in storage order, as the query loop over `unnest(expr)`
/// gives them (one target; several for a composite element are not taken).
/// With `SLICE n`, each part of the array over its last `n` dimensions, as
/// the text of an array.
fn foreach_loop(item: &str, items: &Items, at: &mut usize) -> Result<PlStmt, Refusal> {
    let loop_at = keyword_at(item, "LOOP").ok_or_else(|| ("42601", format!("FOREACH without LOOP: {item}")))?;
    let header = &item["FOREACH".len()..loop_at];
    let in_at = keyword_at(header, "IN").ok_or_else(|| ("42601", format!("FOREACH without IN: {item}")))?;
    let mut target = header[..in_at].trim();
    let mut slice = 0;
    if let Some(slice_at) = keyword_at(target, "SLICE") {
        let n = target[slice_at + 5..].trim();
        slice = n.parse::<i32>().ok().filter(|n| *n >= 0).ok_or_else(|| ("42601", format!("SLICE needs an integer constant: {item}")))?;
        target = target[..slice_at].trim();
    }
    let targets = target_names(target)
        .filter(|targets| targets.len() == 1)
        .ok_or_else(|| ("42601", format!("FOREACH names one loop variable: {item}")))?;
    let source = header[in_at + 2..].trim();
    if head(source) != "ARRAY" || source[5..].trim().is_empty() {
        return Err(("42601", format!("FOREACH needs IN ARRAY: {item}")));
    }
    // `IN ARRAY ARRAY['a', 'b']` and `IN ARRAY arr`: the word after IN is the
    // loop's, and what follows it the array expression.
    let array = source[5..].trim();
    let body = loop_body(item[loop_at + 4..].trim(), items, at)?;
    let query = match slice {
        0 => format!("SELECT unnest({array})"),
        n => format!("{SLICES}{array}, {n}))"),
    };
    Ok(PlStmt::ForQuery { targets, query, dynamic: false, array: (slice == 0).then(|| array.to_string()), body })
}

/// Where the `..` of an integer `FOR` range is, outside quotes and
/// parentheses.
fn range_dots(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let (mut depth, mut i) = (0usize, 0usize);
    while i < bytes.len() {
        match bytes[i] {
            q @ (b'\'' | b'"') => {
                i = crate::core::sql_scan::quoted_end(bytes, i, q).max(i + 1);
                continue;
            }
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth = depth.saturating_sub(1),
            b'.' if depth == 0 && bytes.get(i + 1) == Some(&b'.') => return Some(i),
            _ => {}
        }
        i += 1;
    }
    None
}

/// Statements from `items[*at]` until one opening with a word of `stops`
/// (left for the caller), nesting `IF … END IF`.
fn block(items: &Items, at: &mut usize, stops: &[&str]) -> Result<Vec<PlStmt>, Refusal> {
    let mut out = Vec::new();
    while *at < items.len() {
        let item = items[*at].as_str();
        let first = head(item);
        if stops.iter().any(|s| first == *s || (first == "END" && item.to_ascii_uppercase().starts_with(s))) {
            return Ok(out);
        }
        *at += 1;
        // An `IF … THEN <first statement>`: the split at `;` keeps the first
        // statement of a branch with its condition; a loop's and a nested
        // block's likewise (`statement`).
        read(item, items, at, &mut out)?;
    }
    Ok(out)
}

fn if_statement(first: &str, items: &Items, at: &mut usize) -> Result<PlStmt, Refusal> {
    let mut branches: Vec<(String, Vec<PlStmt>)> = Vec::new();
    let mut otherwise: Vec<PlStmt> = Vec::new();
    // The current piece: `IF cond THEN stmt`, `ELSIF cond THEN stmt`, `ELSE
    // stmt`, or `END IF`.
    let mut piece = first;
    let mut in_else = false;
    loop {
        let upper_head = head(piece);
        let mut rest: Option<&str> = None;
        if upper_head == "IF" || upper_head == "ELSIF" || upper_head == "ELSEIF" {
            let then = keyword_at(piece, "THEN").ok_or_else(|| ("42601", format!("IF without THEN: {piece}")))?;
            let cond = piece[upper_head.len()..then].trim().to_string();
            branches.push((cond, Vec::new()));
            let tail = piece[then + 4..].trim();
            if !tail.is_empty() {
                rest = Some(tail);
            }
        } else if upper_head == "ELSE" {
            in_else = true;
            let tail = piece[4..].trim();
            if !tail.is_empty() {
                rest = Some(tail);
            }
        } else {
            return Err(("42601", format!("unexpected {piece} in IF")));
        }
        // The branch's statements: the one after THEN/ELSE, then the rest up
        // to the next ELSIF, ELSE or END IF.
        let mut stmts = Vec::new();
        if let Some(tail) = rest {
            // `IF c THEN x := 1 ELSE …` on one line is not a split point;
            // only `;` ends a statement.
            read(tail, items, at, &mut stmts)?;
        }
        stmts.extend(block(items, at, &["ELSIF", "ELSEIF", "ELSE", "END IF"])?);
        if in_else {
            otherwise = stmts;
        } else if let Some(last) = branches.last_mut() {
            last.1 = stmts;
        }
        let Some(next) = items.get(*at).map(String::as_str) else {
            return Err(("42601", "IF without END IF".to_string()));
        };
        *at += 1;
        if next.to_ascii_uppercase().starts_with("END IF") {
            return Ok(PlStmt::If { branches, otherwise });
        }
        piece = next;
    }
}

/// `CASE [operand] WHEN … THEN … [ELSE …] END CASE`, the statement: read as
/// the `IF` it is. `CASE x WHEN a, b THEN` tests `x IN (a, b)`; an operand
/// that calls something is worked out once ([`PlStmt::Case`]). With no
/// `ELSE`, a value no branch takes raises `case_not_found` (20000), as
/// PostgreSQL does.
fn case_statement(first: &str, items: &Items, at: &mut usize) -> Result<PlStmt, Refusal> {
    let mut branches: Vec<(String, Vec<PlStmt>)> = Vec::new();
    let mut otherwise: Option<Vec<PlStmt>> = None;
    // `CASE operand WHEN …` or `CASE WHEN …`: the operand, if any.
    let when = keyword_at(first, "WHEN").ok_or_else(|| ("42601", format!("CASE without WHEN: {first}")))?;
    let operand = first[4..when].trim().to_string();
    let once = operand.contains('(');
    let mut piece = &first[when..];
    loop {
        let mut stmts = Vec::new();
        match head(piece).as_str() {
            "WHEN" => {
                let then = keyword_at(piece, "THEN").ok_or_else(|| ("42601", format!("WHEN without THEN: {piece}")))?;
                let tested = piece[4..then].trim();
                let cond = if operand.is_empty() || once { tested.to_string() } else { format!("({operand}) IN ({tested})") };
                let tail = piece[then + 4..].trim();
                if !tail.is_empty() {
                    read(tail, items, at, &mut stmts)?;
                }
                stmts.extend(block(items, at, &["WHEN", "ELSE", "END CASE"])?);
                branches.push((cond, stmts));
            }
            "ELSE" => {
                let tail = piece[4..].trim();
                if !tail.is_empty() {
                    read(tail, items, at, &mut stmts)?;
                }
                stmts.extend(block(items, at, &["END CASE"])?);
                otherwise = Some(stmts);
            }
            _ => return Err(("42601", format!("unexpected {piece} in CASE"))),
        }
        let Some(next) = items.get(*at).map(String::as_str) else {
            return Err(("42601", "CASE without END CASE".to_string()));
        };
        *at += 1;
        if next.to_ascii_uppercase().starts_with("END CASE") {
            let otherwise = match otherwise {
                Some(stmts) => stmts,
                None => vec![simple("RAISE EXCEPTION 'case not found' USING ERRCODE = '20000', HINT = 'CASE statement is missing ELSE part.'")?],
            };
            if once {
                return Ok(PlStmt::Case { operand, branches, otherwise });
            }
            return Ok(PlStmt::If { branches, otherwise });
        }
        piece = next;
    }
}

/// `item` without its `INTO [STRICT] a, b`, which is at `into`: the targets
/// end at the clause that follows them.
fn into_variables(item: &str, into: usize) -> Result<PlStmt, Refusal> {
    let (after, strict) = after_strict(&item[into + 4..]);
    let end = ["FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION"]
        .iter()
        .filter_map(|k| keyword_at(after, k))
        .min()
        .unwrap_or(after.len());
    let targets = target_names(&after[..end]).ok_or_else(|| ("42601", format!("SELECT … INTO names no variable: {item}")))?;
    Ok(PlStmt::SelectInto { targets, query: format!("{} {}", item[..into].trim_end(), &after[end..]), strict })
}

/// Where the `INTO` of a `SHOW` or an `EXPLAIN` that names variables stands:
/// not that of the `INSERT INTO` or `MERGE INTO` explained.
fn explained_into(item: &str) -> Option<usize> {
    let mut from = 0;
    while let Some(at) = crate::core::rql::join::find_keyword(item, "INTO", from) {
        let before = item[..at].split_whitespace().next_back().unwrap_or("");
        if !["INSERT", "MERGE"].iter().any(|w| before.eq_ignore_ascii_case(w)) {
            return Some(at);
        }
        from = at + 4;
    }
    None
}

/// The utility statements a body may hold besides DDL, by their first word:
/// PostgreSQL's, and this engine's own. What of them a body may not run is
/// refused when it is reached (`trigger_exec::body_refusal`), so a handler
/// can take the error. None of them reads the body's variables: `SET x = v`
/// sets the text `v`, as in PostgreSQL.
pub(crate) fn is_utility(first: &str) -> bool {
    [
        "SET", "RESET", "SHOW", "LOCK", "ANALYZE", "ANALYSE", "VACUUM", "REINDEX", "REFRESH", "CLUSTER", "CHECKPOINT", "DISCARD",
        "LISTEN", "UNLISTEN", "NOTIFY", "COPY", "IMPORT", "SECURITY", "PREPARE", "DEALLOCATE", "REASSIGN", "SAVEPOINT", "RELEASE",
        "START", "ABORT", "SETTLE", "UNSETTLE", "VERIFY", "VAULT", "BROKER", "STORAGE", "KV",
    ]
    .iter()
    .any(|w| first.eq_ignore_ascii_case(w))
}

fn simple(item: &str) -> Result<PlStmt, Refusal> {
    let first = head(item);
    // A variable may have the name of a statement: `lock := 1`, `set = 2`.
    let after = item[first.len()..].trim_start();
    if !first.is_empty() && (after.starts_with(":=") || after.starts_with('=')) {
        return assignment(item);
    }
    Ok(match first.as_str() {
        "RETURN" => {
            let rest = item[6..].trim();
            let expression = |text: &str| Some(text.trim()).filter(|t| !t.is_empty()).map(str::to_string);
            match head(rest).as_str() {
                "NEXT" => PlStmt::ReturnNext(expression(&rest[4..])),
                "QUERY" => {
                    let query = rest[5..].trim();
                    let dynamic = head(query) == "EXECUTE";
                    let query = if dynamic { query[7..].trim() } else { query };
                    if query.is_empty() {
                        return Err(("42601", "missing expression after RETURN QUERY".to_string()));
                    }
                    PlStmt::ReturnQuery { query: query.to_string(), dynamic }
                }
                _ => PlStmt::Return(expression(rest)),
            }
        }
        "RAISE" => plpgsql_statements::raise(item)?,
        "CALL" => PlStmt::Call(item.to_string()),
        "ASSERT" => plpgsql_statements::assert(item)?,
        "GET" => plpgsql_statements::diagnostics(item)?,
        "PERFORM" => PlStmt::Perform(format!("SELECT {}", item[7..].trim())),
        "NULL" => PlStmt::Null,
        "INSERT" | "UPDATE" | "DELETE" | "SELECT" | "WITH" => {
            // `SELECT a, b INTO x, y FROM …`: the query without its `INTO`,
            // whose targets end at the clause that follows them.
            // After a `WITH`, the statement it is for.
            let main = match first.as_str() {
                "WITH" => ["SELECT", "INSERT", "UPDATE", "DELETE", "MERGE"].iter().filter_map(|k| Some((keyword_at(item, k)?, *k))).min(),
                word => Some((0, word)),
            };
            let (main_at, main) = main.unwrap_or((0, ""));
            if main == "SELECT"
                && let Some(into) = keyword_at(&item[main_at..], "INTO").map(|at| at + main_at)
            {
                return into_variables(item, into);
            }
            // `INSERT … RETURNING a, b INTO x, y`: the write without its
            // `INTO`, whose targets end the statement.
            if matches!(main, "INSERT" | "UPDATE" | "DELETE")
                && let Some(returning) = keyword_at(item, "RETURNING")
                && let Some(into) = keyword_at(&item[returning..], "INTO").map(|at| at + returning)
            {
                let (after, strict) = after_strict(&item[into + 4..]);
                let targets = target_names(after).ok_or_else(|| ("42601", format!("RETURNING … INTO names no variable: {item}")))?;
                return Ok(PlStmt::SelectInto { targets, query: item[..into].trim_end().to_string(), strict });
            }
            PlStmt::Sql(item.to_string())
        }
        // DDL and the other utility statements run as they are; `EXECUTE
        // expr` is the dynamic statement, whose text is computed when it
        // runs (`trigger_exec`).
        "CREATE" | "ALTER" | "DROP" | "TRUNCATE" | "GRANT" | "REVOKE" | "COMMENT" | "MERGE" | "NOTIFY" | "EXECUTE" => {
            PlStmt::Sql(item.to_string())
        }
        // `SHOW x INTO v`, `EXPLAIN … INTO v`; with no `INTO` their rows have
        // nowhere to go, which running them says.
        "SHOW" | "EXPLAIN" => match explained_into(item) {
            Some(into) => into_variables(item, into)?,
            None => PlStmt::Sql(item.to_string()),
        },
        word if is_utility(word) => PlStmt::Sql(item.to_string()),
        "EXIT" | "CONTINUE" => {
            let rest = item[first.len()..].trim();
            let (label, rest) = match head(rest).as_str() {
                "" | "WHEN" => (None, rest),
                word => (Some(ident(&rest[..word.len()])), rest[word.len()..].trim()),
            };
            let when = match head(rest).as_str() {
                "" => None,
                "WHEN" => Some(rest[4..].trim().to_string()),
                _ => return Err(("42601", format!("syntax error in PL/pgSQL: {item}"))),
            };
            let exit = first == "EXIT";
            // The next turn of a labelled loop: this one is left.
            let label = label.map(|l| if exit { l } else { format!("{l}{TURN}") });
            PlStmt::Leave { exit, label, when }
        }
        // The transaction's end, where the body may end it (`trigger_exec`);
        // `ROLLBACK TO` and `COMMIT PREPARED` are not PL/pgSQL.
        "COMMIT" | "ROLLBACK" => {
            let rest = item[first.len()..].split_whitespace();
            for word in rest {
                if !["WORK", "TRANSACTION", "AND", "NO", "CHAIN"].iter().any(|w| word.eq_ignore_ascii_case(w)) {
                    return Err(("42601", format!("syntax error in PL/pgSQL: {item}")));
                }
            }
            PlStmt::Sql(item.to_string())
        }
        "OPEN" => plpgsql_cursors::open(item)?,
        "FETCH" | "MOVE" => plpgsql_cursors::fetch(item, first == "MOVE")?,
        "CLOSE" => plpgsql_cursors::close(item)?,
        _ => assignment(item)?,
    })
}

/// `target := expression`, or with `=`.
fn assignment(item: &str) -> Result<PlStmt, Refusal> {
    let syntax = || ("42601", format!("syntax error in PL/pgSQL: {item}"));
    let (at, len) = sign_at(item).ok_or_else(syntax)?;
    // (`js['Key'] := 1`: what a subscript holds is an expression.)
    let written = item[..at].trim();
    let name = subscripts_at(written).unwrap_or(written.len());
    let subscripts = &written[name..];
    let target = target_name(&written[..name]).ok_or_else(syntax)?;
    Ok(PlStmt::Assign { target: format!("{target}{subscripts}"), expr: item[at + len..].trim().to_string() })
}

/// Where the subscripts of an assignment's target start: `[1]` in `a[1]`.
pub(crate) fn subscripts_at(target: &str) -> Option<usize> {
    let bytes = target.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'[' => return Some(i),
            b'"' => i = crate::core::sql_scan::quoted_end(bytes, i, b'"').max(i + 1),
            _ => i += 1,
        }
    }
    None
}

/// The columns that name one row of a table, and that `FOR UPDATE` locks it
/// by (`identifying_key`): its primary key, else a live unique key over the
/// whole table whose columns are all NOT NULL. A partial or a dropped key
/// names rows outside it too, one of them perhaps hidden by a policy, and a
/// NULL in a key names none. Nor does the hidden column of a key on an
/// expression, which no row read here holds.
///
/// None of a column-only table's, whose rows are locked by all their values.
pub(crate) fn key_columns(schema: &crate::core::row::schema::TableSchema) -> Option<Vec<String>> {
    if schema.special.is_column_only() {
        return None;
    }
    naming_columns(schema)
}

/// [`key_columns`], of a column-only table too: for a condition that names
/// rows by them and takes no lock by them.
pub(crate) fn naming_columns(schema: &crate::core::row::schema::TableSchema) -> Option<Vec<String>> {
    let columns: Vec<String> =
        crate::core::row::identifying_key::declared_key(schema)?.fields.into_iter().map(|f| f.name).collect();
    let primary = crate::core::rql::unique_key::primary_key_of(schema).is_some_and(|key| {
        key.columns.len() == columns.len() && key.columns.iter().zip(&columns).all(|(a, b)| a.eq_ignore_ascii_case(b))
    });
    use crate::core::rql::nullable::{is_hidden, is_nullable};
    let names = primary || !columns.iter().any(|c| is_hidden(c) || is_nullable(c, &schema.fields));
    names.then_some(columns)
}

/// Whether the rows of a table can be written one at a time: by
/// [`key_columns`], or, with a unique key that may hold NULL or covers part
/// of the table, by all their values. So are a column-only table's, with
/// a key or without one.
pub(crate) fn names_rows(schema: &crate::core::row::schema::TableSchema) -> bool {
    key_columns(schema).is_some()
        || schema.unique_keys.iter().any(|k| !k.is_deleted)
        || schema.fields.iter().any(|f| f.is_unique && !f.is_deleted)
        || schema.special.is_column_only()
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_peers_mark_is_read_back() {
        use super::{PutOff, unmarked};
        assert_eq!(unmarked("DELETE FROM t"), ("DELETE FROM t", PutOff::default()));
        assert_eq!(unmarked("DELETE FROM t /*rdb:keys=all.7*/"), ("DELETE FROM t", PutOff { actions: Some(true), checks: 7 }));
        assert_eq!(unmarked("DELETE FROM t /*rdb:keys=fired.0*/"), ("DELETE FROM t", PutOff { actions: Some(false), checks: 0 }));
        // A client's comment is not taken for one.
        let written = "DELETE FROM t /*rdb:keys=all.7*/";
        assert_eq!(unmarked(&marked(written)), (written, PutOff::default()));
        assert_eq!(marked("DELETE FROM t"), "DELETE FROM t");
        assert_eq!(unmarked("SELECT 1 /*rdb:keys=x*/"), ("SELECT 1 /*rdb:keys=x*/", PutOff::default()));
    }

    use super::*;

    #[test]
    fn a_list_of_statements_may_be_empty() {
        let body = |text: &str| parse_plpgsql(text).unwrap().body;
        let empty = || vec![PlStmt::Null];
        assert_eq!(body("BEGIN END"), empty());
        assert_eq!(body("DECLARE a int; BEGIN BEGIN END; END;"), vec![PlStmt::Block { body: empty(), handlers: vec![] }]);
        assert_eq!(
            body("BEGIN IF a THEN ELSIF b THEN ELSE c := 1; END IF; FOR i IN 1..2 LOOP END LOOP; END"),
            vec![
                PlStmt::If {
                    branches: vec![("a".into(), empty()), ("b".into(), empty())],
                    otherwise: vec![PlStmt::Assign { target: "c".into(), expr: "1".into() }],
                },
                PlStmt::ForRange { var: "i".into(), from: "1".into(), to: "2".into(), step: None, reverse: false, body: empty() },
            ]
        );
        assert_eq!(
            body("BEGIN BEGIN a := 1; EXCEPTION WHEN no_data_found THEN WHEN others THEN END; END"),
            vec![PlStmt::Block {
                body: vec![PlStmt::Assign { target: "a".into(), expr: "1".into() }],
                handlers: vec![(vec!["no_data_found".into()], empty()), (vec!["others".into()], empty())],
            }]
        );
        // The words of an expression stay in it.
        assert_eq!(
            body("BEGIN a := CASE WHEN b THEN begin END; END"),
            vec![PlStmt::Assign { target: "a".into(), expr: "CASE WHEN b THEN begin END".into() }]
        );
    }

    #[test]
    fn utility_statements_and_variables_of_their_names() {
        let one = |text: &str| simple(text);
        for text in [
            "SET LOCAL app.org = v", "SET search_path TO a, b", "RESET ALL", "LOCK TABLE s IN SHARE MODE", "ANALYZE", "analyse s",
            "VACUUM h", "REINDEX TABLE s", "REFRESH MATERIALIZED VIEW mv", "DISCARD PLANS", "LISTEN c", "COPY s TO STDOUT",
            "PREPARE q AS SELECT 1", "DEALLOCATE q", "SAVEPOINT a", "START TRANSACTION", "SHOW lock_timeout", "EXPLAIN SELECT 1",
            "EXPLAIN INSERT INTO s VALUES (1)", "SETTLE TABLE s", "SET CONFIG a = 1",
        ] {
            assert_eq!(one(text).unwrap(), PlStmt::Sql(text.into()), "{text}");
        }
        for name in ["set", "lock", "analyze", "reset", "listen", "comment", "copy", "show", "vacuum", "checkpoint"] {
            for text in [format!("{name} := 1 + 2"), format!("{name}:=1 + 2"), format!("{name} = 1 + 2"), format!("{name}=1 + 2")] {
                assert_eq!(one(&text).unwrap(), PlStmt::Assign { target: name.into(), expr: "1 + 2".into() }, "{text}");
            }
        }
        assert_eq!(
            one("SHOW lock_timeout INTO v").unwrap(),
            PlStmt::SelectInto { targets: vec!["v".into()], query: "SHOW lock_timeout ".into(), strict: false }
        );
        assert_eq!(
            one("EXPLAIN INSERT INTO s VALUES (1) INTO v").unwrap(),
            PlStmt::SelectInto { targets: vec!["v".into()], query: "EXPLAIN INSERT INTO s VALUES (1) ".into(), strict: false }
        );
        for text in ["FOO BAR", "TABLE s", "ROLLBACK TO a", "COMMIT PREPARED 'x'"] {
            assert_eq!(one(text).unwrap_err().0, "42601", "{text}");
        }
    }

    #[test]
    fn a_written_name_keeps_the_case_it_is_quoted_in() {
        let name = |text: &str| target_name(text);
        for (text, kept) in [("A", "a"), ("\"C d\"", "C d"), (" R . \"Col B\" ", "r.Col B"), ("$1", "$1"), ("\"a\"\"b\"", "a\"b")] {
            assert_eq!(name(text).as_deref(), Some(kept), "{text}");
        }
        for text in ["", "a b", "\"\"", "\"a", "a.", "a[1]", "f(x)", "\"a\"b"] {
            assert_eq!(name(text), None, "{text}");
        }
        assert_eq!(target_names("a, \"B, c\",r.X").unwrap(), ["a", "B, c", "r.x"]);
        assert_eq!((target_names(""), target_names("a, b c")), (None, None));
        let assigned = |text: &str| simple(text).unwrap();
        let to = |target: &str, expr: &str| PlStmt::Assign { target: target.into(), expr: expr.into() };
        assert_eq!(assigned("\"C d\" := 7"), to("C d", "7"));
        assert_eq!(assigned("\"a=b\"['K=v'] = f(x := 1)"), to("a=b['K=v']", "f(x := 1)"));
        assert_eq!(simple("a b := 1").unwrap_err().0, "42601");
    }

    #[test]
    fn a_body_nested_past_reading_is_refused() {
        let nested = |n: usize, open: &str, close: &str| {
            parse_plpgsql(&format!("BEGIN {}NULL; {}END", open.repeat(n), close.repeat(n))).map(|_| ())
        };
        for (open, close) in [("BEGIN ", "END; "), ("IF true THEN ", "END IF; "), ("LOOP ", "END LOOP; ")] {
            assert!(nested(100, open, close).is_ok(), "{open}");
            assert_eq!(nested(20_000, open, close).unwrap_err().0, "54001", "{open}");
            // The refused one left nothing behind.
            assert!(nested(100, open, close).is_ok(), "{open}");
        }
    }

    #[test]
    fn trigger_statements_are_read() {
        let TriggerStatement::Create { trigger, or_replace, .. } = parse_trigger_statement(
            "CREATE OR REPLACE TRIGGER set_at BEFORE INSERT OR UPDATE OF a, b ON public.t FOR EACH ROW \
             WHEN (NEW.a IS NOT NULL) EXECUTE FUNCTION touch('x', 'y')",
        )
        .unwrap()
        .unwrap() else {
            panic!()
        };
        assert!(or_replace);
        assert_eq!(
            trigger,
            TriggerDef {
                name: "set_at".into(),
                table: "t".into(),
                timing: Timing::Before,
                events: vec![Event::Insert, Event::Update],
                update_columns: vec!["a".into(), "b".into()],
                row_level: true,
                when: "NEW.a IS NOT NULL".into(),
                function: "touch".into(),
                args: vec!["x".into(), "y".into()],
                old_table: None,
                new_table: None,
                disabled: false,
            }
        );
        assert_eq!(
            parse_trigger_statement("DROP TRIGGER IF EXISTS set_at ON t").unwrap().unwrap(),
            TriggerStatement::Drop { name: "set_at".into(), table: "t".into(), if_exists: true }
        );
        let instead = |rest: &str| parse_trigger_statement(&format!("CREATE TRIGGER x INSTEAD OF {rest} EXECUTE FUNCTION f()")).unwrap();
        let Ok(TriggerStatement::Create { trigger, .. }) = instead("INSERT OR DELETE ON v FOR EACH ROW") else { panic!("a trigger") };
        assert_eq!((trigger.timing, trigger.events), (Timing::Instead, vec![Event::Insert, Event::Delete]));
        for (rest, message) in [
            ("INSERT ON v", "INSTEAD OF triggers must be FOR EACH ROW"),
            ("INSERT ON v FOR EACH ROW WHEN (NEW.a > 1)", "INSTEAD OF triggers cannot have WHEN conditions"),
            ("UPDATE OF a ON v FOR EACH ROW", "INSTEAD OF triggers cannot have column lists"),
        ] {
            assert_eq!(instead(rest).unwrap_err(), ("0A000", message.to_string()));
        }
    }

    #[test]
    fn transition_tables_are_read_and_refused_as_postgresql_does() {
        let made = |rest: &str| -> Result<TriggerDef, Refusal> {
            let sql = format!("CREATE TRIGGER x {rest} EXECUTE FUNCTION f()");
            let TriggerStatement::Create { mut trigger, referencing, .. } = parse_trigger_statement(&sql).unwrap()? else { panic!("a trigger") };
            trigger.take_tables(&referencing)?;
            Ok(trigger)
        };
        let t = made("AFTER UPDATE ON t REFERENCING NEW TABLE \"N x\" OLD TABLE AS O FOR EACH ROW").unwrap();
        assert_eq!((t.old_table.as_deref(), t.new_table.as_deref(), t.row_level), (Some("o"), Some("N x"), true));
        let t = made("AFTER INSERT ON t REFERENCING NEW TABLE AS n WHEN (1 > 0)").unwrap();
        assert_eq!((t.new_table.as_deref(), t.row_level, t.when.as_str()), (Some("n"), false, "1 > 0"));
        for (rest, code, message) in [
            ("BEFORE INSERT ON t REFERENCING NEW TABLE AS n", "42P17", "transition table name can only be specified for an AFTER trigger"),
            ("AFTER INSERT OR UPDATE ON t REFERENCING NEW TABLE AS n", "0A000", "transition tables cannot be specified for triggers with more than one event"),
            ("AFTER UPDATE OF v ON t REFERENCING NEW TABLE AS n", "0A000", "transition tables cannot be specified for triggers with column lists"),
            ("AFTER INSERT ON t REFERENCING OLD TABLE AS n", "42P17", "OLD TABLE can only be specified for a DELETE or UPDATE trigger"),
            ("AFTER DELETE ON t REFERENCING NEW TABLE AS n", "42P17", "NEW TABLE can only be specified for an INSERT or UPDATE trigger"),
            ("AFTER TRUNCATE ON t REFERENCING OLD TABLE AS n", "0A000", "TRUNCATE triggers with transition tables are not supported"),
            ("AFTER UPDATE ON t REFERENCING NEW TABLE n OLD TABLE n", "42P17", "OLD TABLE name and NEW TABLE name cannot be the same"),
            ("AFTER UPDATE ON t REFERENCING NEW TABLE n NEW TABLE m", "42P17", "NEW TABLE cannot be specified multiple times"),
            ("AFTER INSERT ON t REFERENCING NEW n FOR EACH ROW", "42601", "syntax error at or near \"n\""),
            ("AFTER INSERT ON t REFERENCING FOR EACH ROW", "42601", "syntax error at or near \"FOR\""),
            ("AFTER INSERT ON t REFERENCING NEW TABLE AS n WHEN (EXISTS (SELECT 1 FROM n))", "0A000", "cannot use subquery in trigger WHEN condition"),
        ] {
            assert_eq!(made(rest).unwrap_err(), (code, message.to_string()), "{rest}");
        }
        assert!(made("AFTER INSERT ON t REFERENCING NEW ROW AS n FOR EACH ROW").unwrap_err().1.starts_with("ROW variable naming"));
        let constraint = parse_trigger_statement("CREATE CONSTRAINT TRIGGER x AFTER INSERT ON t REFERENCING NEW TABLE AS n EXECUTE FUNCTION f()");
        assert_eq!(constraint.unwrap().unwrap_err().0, "42601");
    }

    #[test]
    fn plpgsql_is_read() {
        let block = parse_plpgsql(
            "DECLARE n integer := 0; BEGIN \
               IF NEW.v IS NULL THEN RAISE EXCEPTION 'v is %', NEW.v USING ERRCODE = '23502'; \
               ELSIF TG_OP = 'UPDATE' THEN NEW.at := now(); n := n + 1; \
               ELSE NEW.at = NULL; END IF; \
               INSERT INTO log VALUES (NEW.id); \
               RETURN NEW; \
             END;",
        )
        .unwrap();
        assert_eq!(block.declarations, vec![("n".into(), "integer".into(), Some("0".into()))]);
        assert_eq!(block.body.len(), 3);
        let PlStmt::If { branches, otherwise } = &block.body[0] else { panic!() };
        assert_eq!(branches.len(), 2);
        assert_eq!(branches[1].1, vec![
            PlStmt::Assign { target: "new.at".into(), expr: "now()".into() },
            PlStmt::Assign { target: "n".into(), expr: "n + 1".into() },
        ]);
        assert_eq!(otherwise, &vec![PlStmt::Assign { target: "new.at".into(), expr: "NULL".into() }]);
        assert_eq!(block.body[2], PlStmt::Return(Some("NEW".into())));
        // What is still refused, by name.
        // `SLICE` is a loop over the parts of the array.
        let block = parse_plpgsql("BEGIN FOREACH x SLICE 1 IN ARRAY a LOOP NULL; END LOOP; END").unwrap();
        assert_eq!(block.body, vec![PlStmt::ForQuery {
            targets: vec!["x".into()],
            query: format!("{SLICES}a, 1))"),
            dynamic: false,
            array: None,
            body: vec![PlStmt::Null],
        }]);
        let refused = parse_plpgsql("BEGIN FOREACH x SLICE n IN ARRAY a LOOP NULL; END LOOP; END");
        assert_eq!(refused.unwrap_err().0, "42601");
        assert_eq!(parse_plpgsql("BEGIN LOOP NULL; END").unwrap_err().0, "42601");
        // A type taken from the catalogue, kept for when the body runs.
        let block = parse_plpgsql("DECLARE x T.\"C d\"%Type := 1; r CONSTANT T%ROWTYPE; BEGIN NULL; END").unwrap();
        assert_eq!(block.declarations, vec![
            ("x".into(), "t.\"C d\"%type".into(), Some("1".into())),
            ("r".into(), "constant t%rowtype".into(), None),
        ]);
        assert_eq!(parse_plpgsql("DECLARE x t%NAME; BEGIN NULL; END").unwrap_err().0, "42601");
        // A label is what an EXIT leaves; a CONTINUE leaves the turn.
        let block = parse_plpgsql("BEGIN <<o>> LOOP EXIT o; CONTINUE \"o\" WHEN n > 1; END LOOP o; END").unwrap();
        let leave = |label: &str, when: Option<&str>, exit| PlStmt::Leave { exit, label: Some(label.into()), when: when.map(str::to_string) };
        let turn = PlStmt::Named { label: "o/turn".into(), body: vec![leave("o", None, true), leave("o/turn", Some("n > 1"), false)] };
        assert_eq!(block.body, vec![PlStmt::Named { label: "o".into(), body: vec![PlStmt::While { cond: None, body: vec![turn] }] }]);
        // An operand that calls something is worked out once.
        let block = parse_plpgsql("BEGIN CASE f(n) WHEN 1, 2 THEN NULL; END CASE; END").unwrap();
        assert!(matches!(&block.body[0], PlStmt::Case { operand, branches, .. } if operand == "f(n)" && branches[0].0 == "1, 2"));
        // `CASE`, the statement, is the IF it reads as.
        let block = parse_plpgsql("BEGIN CASE k WHEN 'v', 'm' THEN n := 1; n := 2; WHEN 'r' THEN n := 3; ELSE n := 4; END CASE; END").unwrap();
        let PlStmt::If { branches, otherwise } = &block.body[0] else { panic!() };
        assert_eq!(branches.iter().map(|b| b.0.as_str()).collect::<Vec<_>>(), vec!["(k) IN ('v', 'm')", "(k) IN ('r')"]);
        assert_eq!(branches[0].1.len(), 2);
        assert_eq!(otherwise, &vec![PlStmt::Assign { target: "n".into(), expr: "4".into() }]);
        let block = parse_plpgsql("BEGIN CASE WHEN n > 1 THEN NULL; END CASE; END").unwrap();
        let PlStmt::If { branches, otherwise } = &block.body[0] else { panic!() };
        assert_eq!(branches[0].0, "n > 1");
        assert_eq!(otherwise.len(), 1, "no ELSE raises case_not_found");
        assert_eq!(parse_plpgsql("BEGIN CASE WHEN true THEN NULL; END").unwrap_err().0, "42601");
    }

    /// Nested blocks with handlers, the loops, and `INTO`: a migration's
    /// `DO` block. Each used to be "PL/pgSQL … is not supported yet".
    #[test]
    fn blocks_handlers_and_loops_are_read() {
        let null = || vec![PlStmt::Null];
        // A nested block, two handlers, the second on two conditions.
        let block = parse_plpgsql(
            "BEGIN                BEGIN EXECUTE 'ALTER TABLE t SET (x = 1)';                EXCEPTION WHEN feature_not_supported THEN ok := false;                          WHEN lock_not_available OR SQLSTATE '40P01' THEN NULL; RAISE NOTICE 'busy';                END;                n := 1;              END",
        )
        .unwrap();
        let [PlStmt::Block { body, handlers }, PlStmt::Assign { .. }] = block.body.as_slice() else { panic!("{block:?}") };
        assert_eq!(body, &vec![PlStmt::Sql("EXECUTE 'ALTER TABLE t SET (x = 1)'".into())]);
        assert_eq!(handlers.len(), 2);
        assert_eq!(handlers[0], (vec!["feature_not_supported".to_string()], vec![PlStmt::Assign { target: "ok".into(), expr: "false".into() }]));
        assert_eq!(handlers[1].0, ["lock_not_available", "40P01"]);
        assert_eq!(handlers[1].1.len(), 2);

        // The body's own handler makes the body one block; without one it
        // is its statements, as before.
        let block = parse_plpgsql("BEGIN NULL; EXCEPTION WHEN OTHERS THEN NULL; END").unwrap();
        // Each statement after its line, in a body that is run.
        let lines = |text: &str| {
            let told = format!("{:?}", parse_to_run(text).unwrap().body);
            told.split("Line(").skip(1).map(|at| at[..at.find(',').unwrap()].parse::<u32>().unwrap()).collect::<Vec<_>>()
        };
        assert_eq!(lines("BEGIN a := 1; END"), [1]);
        assert_eq!(lines("\nDECLARE\n x int;\nBEGIN\n /* a\n b */ a := 1;\n IF a = 1 THEN\n  b := 2; c := 3;\n ELSE\n END IF;\nEND;\n"), [6, 7, 8, 8, 9]);
        assert_eq!(lines("BEGIN\n <<l>>\n LOOP\n  EXIT l;\n END LOOP; END"), [3, 4]);
        assert_eq!(block.body, vec![PlStmt::Block { body: null(), handlers: vec![(vec!["others".into()], null())] }]);
        assert_eq!(parse_plpgsql("BEGIN NULL; END").unwrap().body, null());

        // A query loop, whose query holds parentheses, keywords in strings
        // and a comment; an integer loop; WHILE, LOOP, EXIT and CONTINUE.
        let block = parse_plpgsql(
            "DECLARE r record; BEGIN                FOR r IN SELECT a, 'LOOP; x' AS b FROM t WHERE a IN (SELECT 1) -- not the END LOOP
 LOOP                  CONTINUE WHEN r.a IS NULL; EXIT;                END LOOP;                FOR i IN REVERSE 10 .. 1 BY 2 LOOP NULL; END LOOP;                FOR k, v IN EXECUTE 'SELECT 1, 2' LOOP NULL; END LOOP;                WHILE n < 3 LOOP n := n + 1; END LOOP;                LOOP EXIT WHEN n > 9; END LOOP;              END",
        )
        .unwrap();
        assert_eq!(block.declarations, vec![("r".into(), "record".into(), None)]);
        assert_eq!(block.body, vec![
            PlStmt::ForQuery {
                targets: vec!["r".into()],
                query: "SELECT a, 'LOOP; x' AS b FROM t WHERE a IN (SELECT 1)".into(),
                dynamic: false,
                array: None,
                body: vec![PlStmt::Leave { exit: false, label: None, when: Some("r.a IS NULL".into()) }, PlStmt::Leave { exit: true, label: None, when: None }],
            },
            PlStmt::ForRange { var: "i".into(), from: "10".into(), to: "1".into(), step: Some("2".into()), reverse: true, body: null() },
            PlStmt::ForQuery { targets: vec!["k".into(), "v".into()], query: "'SELECT 1, 2'".into(), dynamic: true, array: None, body: null() },
            PlStmt::While { cond: Some("n < 3".into()), body: vec![PlStmt::Assign { target: "n".into(), expr: "n + 1".into() }] },
            PlStmt::While { cond: None, body: vec![PlStmt::Leave { exit: true, label: None, when: Some("n > 9".into()) }] },
        ]);

        // After a `WITH` too, whose own queries keep what they have.
        let with = parse_plpgsql("BEGIN WITH q AS (SELECT 1 AS a) SELECT a INTO v FROM q; WITH q AS (SELECT 1) INSERT INTO t SELECT 1; END").unwrap();
        assert_eq!(with.body, vec![
            PlStmt::SelectInto { targets: vec!["v".into()], query: "WITH q AS (SELECT 1 AS a) SELECT a FROM q".into(), strict: false },
            PlStmt::Sql("WITH q AS (SELECT 1) INSERT INTO t SELECT 1".into()),
        ]);
        // `SELECT … INTO` is the query without its targets.
        let block = parse_plpgsql("BEGIN SELECT sum(v), max(g) INTO STRICT total, label FROM src WHERE v > 0; END").unwrap();
        assert_eq!(block.body, vec![PlStmt::SelectInto {
            targets: vec!["total".into(), "label".into()],
            query: "SELECT sum(v), max(g) FROM src WHERE v > 0".into(),
            strict: true,
        }]);
        // Behind a `WITH` as well: its targets are variables, never a table.
        let block = parse_plpgsql("BEGIN WITH x AS (SELECT id FROM src) SELECT max(id) INTO r FROM x; END").unwrap();
        assert_eq!(block.body, vec![PlStmt::SelectInto {
            targets: vec!["r".into()],
            query: "WITH x AS (SELECT id FROM src) SELECT max(id) FROM x".into(),
            strict: false,
        }]);
        let write = "WITH x AS (SELECT 1 AS id) INSERT INTO src SELECT id FROM x";
        assert_eq!(parse_plpgsql(&format!("BEGIN {write}; END")).unwrap().body, vec![PlStmt::Sql(write.into())]);

        // A loop inside an IF inside a handler, each closed by its own END.
        let block = parse_plpgsql(
            "BEGIN BEGIN NULL; EXCEPTION WHEN OTHERS THEN IF true THEN FOR i IN 1..2 LOOP NULL; END LOOP; END IF; END; END",
        )
        .unwrap();
        let [PlStmt::Block { handlers, .. }] = block.body.as_slice() else { panic!("{block:?}") };
        let [PlStmt::If { branches, .. }] = handlers[0].1.as_slice() else { panic!("{handlers:?}") };
        assert!(matches!(branches[0].1.as_slice(), [PlStmt::ForRange { .. }]));
    }
}

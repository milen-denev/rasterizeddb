//! Settling tables: one declaration, two tables, and rows that move from
//! the one that changes to the one that does not.
//!
//! ```text
//! CREATE SETTLING TABLE carts (id BIGINT PRIMARY KEY, status TEXT, open BOOLEAN, created_at TIMESTAMPTZ)
//!     SETTLE WHEN (status = 'submitted' AND NOT open OR created_at < now() - INTERVAL '72 hours')
//! ALTER SETTLING TABLE carts SETTLE WHEN (…)
//! SETTLE TABLE carts            -- now; the background job does it every pass
//! UNSETTLE TABLE carts WHERE (id = 7)   -- settled rows back, to be changed
//! DROP SETTLING TABLE carts
//! ```
//!
//! `carts` is a row table as declared: keys, indexes, updates. Beside it
//! are `carts_settled`, a column-only table of the same columns, and
//! `carts_all`, a view of both. A row for which the rule holds is moved
//! from `carts` to `carts_settled` by one transaction (the analytics job's
//! pass, or `SETTLE TABLE`, which in a block is part of that block's
//! transaction): a snapshot sees it on one side or the other,
//! never both and never neither. A settled row is no longer changed: its
//! table takes no `UPDATE`. `UNSETTLE TABLE` brings one back, by an `INSERT`
//! into `carts`, which fires the triggers of one.
//!
//! The rule is any condition over the table's columns. `now()` in it is
//! the time of the move, the same for every row of one move.
//!
//! A row that another table's foreign key references stays while it is
//! referenced: its DELETE here would take or blank the rows that reference
//! it. The job's row in `pg_rdb_analytics_jobs` says how many stay.
//!
//! With replication one node's job settles, the one that is told to
//! ([`SETTLE_HERE`]); its rows travel as any others.
//!
//! A dump carries the rule as an option of the table (`WITH (settle_when =
//! '…')`, [`carried`]). A restored table is held: its rows stay until its
//! owner says `SETTLE TABLE` or gives it a rule, for the foreign keys come
//! last in a dump and need the rows where they are.
//!
//! What is not carried to the settled side: keys (a settled row's id may be
//! given to a new row). A table with a `JSON` column is refused; `JSONB` is
//! taken. An `ALTER TABLE` that adds, renames or drops a column is done to both tables
//! and to the view of both.

use super::analytics::Own;
use super::*;

/// The settling tables of a database: each one's name, its rule, and the
/// names of the table its settled rows are in and of the view of both.
pub(crate) const TABLE: &str = "__rdb_settling";
const TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_settling (tbl TEXT PRIMARY KEY, rule TEXT NOT NULL, settled TEXT NOT NULL, whole TEXT NOT NULL)";

/// The rules that came with a dump and wait for the table's owner ([`TABLE`]'s
/// columns). In a table of their own: nothing that settles rows reads it, a
/// server of before there were held rules neither.
const HELD: &str = "__rdb_settling_held";
const HELD_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_settling_held (tbl TEXT PRIMARY KEY, rule TEXT NOT NULL, settled TEXT NOT NULL, whole TEXT NOT NULL)";

const USAGE: &str = "CREATE SETTLING TABLE name (columns) SETTLE WHEN (condition); ALTER SETTLING TABLE name SETTLE WHEN (condition); \
                     SETTLE TABLE name; UNSETTLE TABLE name WHERE (condition); DROP SETTLING TABLE [IF EXISTS] name";

pub(crate) enum Statement {
    Create { name: String, body: String, rule: String, if_not_exists: bool },
    /// A dump's `CREATE TABLE … WITH (settle_when = '…')`: `create` is the
    /// statement without the options that are read here.
    Carried { name: String, create: String, rule: String, settled: String, whole: String, if_not_exists: bool },
    Alter { name: String, rule: String },
    Settle { name: String },
    Unsettle { name: String, condition: String },
    Drop { name: String, if_exists: bool },
}

fn syntax(message: impl Into<String>) -> Failure {
    refuse("42601", message)
}

/// The statement `sql` is, when it is one of these.
pub(crate) fn parse(sql: &str) -> Option<Result<Statement, Failure>> {
    let head = sql.trim_start();
    let first = head.split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or_default().to_ascii_uppercase();
    if !matches!(first.as_str(), "CREATE" | "ALTER" | "DROP" | "SETTLE" | "UNSETTLE") {
        return None;
    }
    if first == "CREATE"
        && crate::core::sql_scan::contains_ignore_ascii_case(sql, b"settle_when")
        && let Some(carried) = carried(sql)
    {
        return Some(carried);
    }
    let (tokens, spans) = lock_set::tokens_spanned(sql);
    let tokens: Vec<_> = tokens.iter().zip(&spans).filter(|(t, _)| **t != Tok::Punct(';')).collect();
    let kw = |i: usize, word: &str| matches!(tokens.get(i), Some((Tok::Word { text, quoted: false }, _)) if text.eq_ignore_ascii_case(word));
    let settle = matches!(first.as_str(), "SETTLE" | "UNSETTLE");
    if settle {
        if !kw(1, "TABLE") {
            return None;
        }
    } else if !(kw(1, "SETTLING") && kw(2, "TABLE")) {
        return None;
    }
    let name = |i: &mut usize| -> Option<String> {
        let Some((Tok::Word { text, quoted }, _)) = tokens.get(*i) else { return None };
        let mut name = if *quoted { lock_set::word_text(text, true) } else { text.to_ascii_lowercase() };
        *i += 1;
        if let (Some((Tok::Punct('.'), _)), Some((Tok::Word { text, quoted }, _))) = (tokens.get(*i), tokens.get(*i + 1)) {
            name = if *quoted { lock_set::word_text(text, true) } else { text.to_ascii_lowercase() };
            *i += 2;
        }
        Some(name)
    };
    // The bracket that closes the one at `open`.
    let closing = |open: usize| -> Option<usize> {
        let mut depth = 0usize;
        for (at, (t, _)) in tokens.iter().enumerate().skip(open) {
            match t {
                Tok::Punct('(') => depth += 1,
                Tok::Punct(')') => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(at);
                    }
                }
                _ => {}
            }
        }
        None
    };
    // `(condition)` from `i` to the statement's end: the condition.
    let bracketed = |i: usize| -> Option<String> {
        if !matches!(tokens.get(i), Some((Tok::Punct('('), _))) {
            return None;
        }
        let close = closing(i).filter(|close| *close + 1 == tokens.len())?;
        let text = sql[tokens[i].1.end..tokens[close].1.start].trim();
        (!text.is_empty()).then(|| text.to_string())
    };
    let rule = |i: usize| if kw(i, "SETTLE") && kw(i + 1, "WHEN") { bracketed(i + 2) } else { None };
    let bad = || Some(Err(syntax(format!("expected {USAGE}"))));
    let mut i = if settle { 2 } else { 3 };
    let mut flag = false;
    if first == "CREATE" && kw(i, "IF") && kw(i + 1, "NOT") && kw(i + 2, "EXISTS") {
        flag = true;
        i += 3;
    } else if first == "DROP" && kw(i, "IF") && kw(i + 1, "EXISTS") {
        flag = true;
        i += 2;
    }
    let Some(name) = name(&mut i) else { return bad() };
    Some(Ok(match first.as_str() {
        "CREATE" => {
            if !matches!(tokens.get(i), Some((Tok::Punct('('), _))) {
                return bad();
            }
            let Some(close) = closing(i) else { return bad() };
            let body = sql[tokens[i].1.start..tokens[close].1.end].to_string();
            let Some(rule) = rule(close + 1) else { return bad() };
            Statement::Create { name, body, rule, if_not_exists: flag }
        }
        "ALTER" => match rule(i) {
            Some(rule) => Statement::Alter { name, rule },
            None => return bad(),
        },
        "UNSETTLE" => match bracketed(i + 1).filter(|_| kw(i, "WHERE")).and_then(|text| condition(&text)) {
            Some(condition) => Statement::Unsettle { name, condition },
            None => return bad(),
        },
        _ if i != tokens.len() => return bad(),
        "DROP" => Statement::Drop { name, if_exists: flag },
        _ => Statement::Settle { name },
    }))
}

/// A `CREATE TABLE name (columns) … WITH (settle_when = 'rule')`, as a dump
/// holds a settling table: its rule, and the names of what is beside it
/// where they are not the ones it is made with (`settled_table`,
/// `whole_view`). `None` for any other statement: a partitioned table or one
/// made of a query takes no rule, and its parser refuses the option.
fn carried(sql: &str) -> Option<Result<Statement, Failure>> {
    let (tokens, spans) = lock_set::tokens_spanned(sql);
    let kw = |i: usize, word: &str| tokens.get(i).is_some_and(|t| lock_set::is_kw(t, word));
    let punct = |i: usize, c: char| tokens.get(i) == Some(&Tok::Punct(c));
    let word = |i: usize| match tokens.get(i) {
        Some(Tok::Word { text, quoted: true }) => Some(lock_set::word_text(text, true)),
        Some(Tok::Word { text, quoted: false }) => Some(text.to_ascii_lowercase()),
        _ => None,
    };
    if !(kw(0, "CREATE") && kw(1, "TABLE")) {
        return None;
    }
    let if_not_exists = kw(2, "IF") && kw(3, "NOT") && kw(4, "EXISTS");
    let mut i = if if_not_exists { 5 } else { 2 };
    let mut name = word(i)?;
    i += 1;
    if punct(i, '.') {
        name = word(i + 1)?;
        i += 2;
    }
    if !punct(i, '(') {
        return None;
    }
    // The group of the options, the first `WITH (` past the column list.
    let mut depth = 0usize;
    let mut with = None;
    let mut group = None;
    for at in i..tokens.len() {
        match tokens[at] {
            Tok::Punct('(') => {
                if depth == 0 && at > i && with.is_none() && kw(at - 1, "WITH") {
                    with = Some(at);
                }
                depth += 1;
            }
            Tok::Punct(')') => {
                depth = depth.checked_sub(1)?;
                if depth == 0
                    && group.is_none()
                    && let Some(open) = with
                {
                    group = Some((open, at));
                }
            }
            _ if depth == 0 && (kw(at, "PARTITION") || kw(at, "AS")) => return None,
            _ => {}
        }
    }
    let (open, close) = group?;
    let mut options: Vec<std::ops::Range<usize>> = Vec::new();
    let mut from = open + 1;
    for at in open + 1..=close {
        match tokens[at] {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') if at < close => depth -= 1,
            Tok::Punct(',') if depth == 0 => {
                options.push(from..at);
                from = at + 1;
            }
            _ => {}
        }
    }
    options.push(from..close);
    let mut kept = Vec::new();
    let mut given: [Option<String>; 3] = [None, None, None];
    for option in options {
        if option.is_empty() {
            return Some(Err(syntax("syntax error: an empty parameter")));
        }
        let text = |from: usize| &sql[spans[from].start..spans[option.end - 1].end];
        let named = word(option.start).unwrap_or_default();
        let Some(which) = ["settle_when", "settled_table", "whole_view"].iter().position(|n| *n == named) else {
            kept.push(text(option.start));
            continue;
        };
        let value = match punct(option.start + 1, '=') && option.end == option.start + 3 {
            true => word(option.start + 2).or_else(|| string(text(option.start + 2))),
            false => None,
        };
        let Some(value) = value.filter(|v| !v.trim().is_empty()) else {
            return Some(Err(refuse("22023", format!("invalid value for \"{named}\""))));
        };
        if given[which].replace(value).is_some() {
            return Some(Err(refuse("22023", format!("parameter \"{named}\" specified more than once"))));
        }
    }
    let [rule, settled, whole] = given;
    let rule = match condition(&rule?) {
        Some(rule) => rule,
        None => return Some(Err(refuse("22023", "invalid value for \"settle_when\": it is not one condition"))),
    };
    let settled = settled.unwrap_or_else(|| format!("{name}_settled"));
    let whole = whole.unwrap_or_else(|| format!("{name}_all"));
    if [settled.as_str(), whole.as_str()].contains(&name.as_str()) || settled == whole {
        return Some(Err(refuse("22023", "a settling table, its \"settled_table\" and its \"whole_view\" are three relations")));
    }
    let mut create = sql[..spans[open - 1].start].trim_end().to_string();
    if !kept.is_empty() {
        create.push_str(&format!(" WITH ({})", kept.join(", ")));
    }
    create.push_str(&sql[spans[close].end..]);
    Some(Ok(Statement::Carried { name, create, rule, settled, whole, if_not_exists }))
}

/// The text of a string constant, however it is quoted.
fn string(text: &str) -> Option<String> {
    use crate::core::value_codec::{unescape_e_string, unquote_sql};
    match text.as_bytes().first()? {
        b'\'' if text.len() >= 2 && text.ends_with('\'') => Some(unquote_sql(text).into_owned()),
        b'E' | b'e' if text.len() >= 3 && text.ends_with('\'') => unescape_e_string(&text[2..text.len() - 1]).ok(),
        b'$' => {
            let tag = text[1..].find('$')? + 2;
            Some(text.get(tag..text.len().checked_sub(tag)?)?.to_string())
        }
        _ => None,
    }
}

/// `text` as the condition of a rule, without its comments; `None` when it
/// is more or less than what stands between two brackets.
fn condition(text: &str) -> Option<String> {
    let text = crate::core::rql::lexer_s1::strip_sql_comments(text);
    if lock_set::tokens_spanned(&text).0.contains(&Tok::Punct(';')) {
        return None;
    }
    match parse(&format!("ALTER SETTLING TABLE t SETTLE WHEN ({text})")) {
        Some(Ok(Statement::Alter { rule, .. })) => Some(rule),
        _ => None,
    }
}

pub(in crate::pgwire) async fn statement<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S, stmt: &str) -> io::Result<Option<()>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let Some(parsed) = parse(stmt) else {
        return match altered(database, state, stmt).await? {
            Some(Ok(())) => send_command_complete(stream, "ALTER TABLE").await.map(Some),
            Some(Err((code, message))) => fail_statement(state, stream, &code, &message).await.map(Some),
            None => Ok(None),
        };
    };
    match work(database, state, parsed).await? {
        Ok(tag) => send_command_complete(stream, &tag).await,
        Err((code, message)) => fail_statement(state, stream, &code, &message).await,
    }
    .map(Some)
}

/// What the statement does, in a block of its own unless one is open; named
/// as `Send` here, as `crdb::work` is.
fn work<'a>(
    database: &'a Arc<Database>,
    state: &'a mut SessionState,
    parsed: Result<Statement, Failure>,
) -> analytics::Boxed<'a, io::Result<Result<String, Failure>>> {
    Box::pin(async move {
        // What it says is said with its answer, as `crdb::work` does: the
        // COMMIT of its own block dropped it, so it came inside BEGIN only.
        let _notices = crate::core::notice::hold();
        let statement = match parsed {
            Ok(statement) => statement,
            Err(failure) => return Ok(Err(failure)),
        };
        if read_only(state) {
            return Ok(Err(refuse("25006", "cannot execute a settling table statement in a read-only transaction")));
        }
        // What the statement does, asked as a statement that needs as much.
        if state.role_rights() {
            let probe = match &statement {
                Statement::Create { name, body, .. } => format!("CREATE TABLE {} {body}", quote_ident(name)),
                Statement::Carried { create, .. } => create.clone(),
                Statement::Alter { name, .. } | Statement::Drop { name, .. } => format!("DROP TABLE {}", quote_ident(name)),
                Statement::Settle { name } => format!("DELETE FROM {}", quote_ident(name)),
                // (Of the settled side it is asked with its name: `unsettle`.)
                Statement::Unsettle { name, .. } => format!("INSERT INTO {} DEFAULT VALUES", quote_ident(name)),
            };
            let known = match &statement {
                Statement::Create { .. } | Statement::Carried { .. } => true,
                Statement::Alter { name, .. }
                | Statement::Drop { name, .. }
                | Statement::Settle { name }
                | Statement::Unsettle { name, .. } => database.has_table(name),
            };
            if known && let Some((code, message)) = privilege_statements::check(database, state, &probe).await {
                return Ok(Err((code.to_string(), message)));
            }
            // Its table is made by a step of its own, which asks nothing: of
            // the defaults its columns' domains bring either.
            if matches!(statement, Statement::Create { .. } | Statement::Carried { .. }) {
                let written = match Box::pin(crate::core::rql::user_types::rewrite(database, &probe, state.current_tx())).await {
                    Ok(written) => written,
                    Err((code, message)) => return Ok(Err(refuse(code, message))),
                };
                let written = written.as_deref().unwrap_or(&probe);
                if let Some((code, message)) = Box::pin(sequence_statements::declared_refusal(database, state.current_tx(), written)).await {
                    return Ok(Err(refuse(code, message)));
                }
            }
            // The move is the engine's, over every row of the table.
            if matches!(statement, Statement::Settle { .. })
                && known
                && let Some((code, message)) =
                    policy_paths::held_refusal(database, state, &[probe], "SETTLE TABLE is not supported on a table with row-level security for this role").await
            {
                return Ok(Err(refuse(code, message)));
            }
        }
        if let Statement::Settle { name } = &statement {
            // In a block it is a statement of that block: it sees what the
            // block did, and is undone with it.
            let held = match entry(database, name, state.current_tx()).await {
                Ok(found) => found.is_some_and(|found| found.held),
                Err(failure) => return Ok(Err(failure)),
            };
            let moved = match state.transaction.is_some() {
                _ if held => settle_held(database, state, name).await?,
                true => move_rows(database, name, &mut Runner::Block(&mut *state)).await,
                false => settle(database, name).await,
            };
            return Ok(moved.and_then(|moved| {
                let moved = moved.ok_or_else(|| not_settling(name))?;
                if let Some(staying) = moved.staying {
                    crate::core::notice::push("NOTICE", "00000", staying);
                }
                Ok(format!("SETTLE {}", moved.rows))
            }));
        }
        let own_block = match begin_own(database, state).await? {
            Ok(own) => own,
            Err(failure) => return Ok(Err(failure)),
        };
        let mut result = match statement {
            Statement::Create { name, body, rule, if_not_exists } => create(database, state, &name, &body, &rule, if_not_exists).await?,
            Statement::Carried { name, create, rule, settled, whole, if_not_exists } => {
                let found = Entry { rule, settled, whole, held: true };
                carry(database, state, &name, &create, &found, if_not_exists).await?
            }
            Statement::Alter { name, rule } => alter(database, state, &name, &rule).await?,
            Statement::Drop { name, if_exists } => drop_table(database, state, &name, if_exists).await?,
            Statement::Unsettle { name, condition } => unsettle(database, state, &name, &condition).await.map(|n| format!("UNSETTLE {n}")),
            Statement::Settle { .. } => Ok("SETTLE 0".to_string()),
        };
        if own_block {
            let end = if result.is_ok() { "COMMIT" } else { "ROLLBACK" };
            let ended = run_internal(database, state, end).await?;
            if result.is_ok()
                && let Err(e) = ended
            {
                result = Err(engine(e));
            }
        }
        Ok(result)
    })
}

fn not_settling(name: &str) -> Failure {
    refuse("42809", format!("\"{name}\" is not a settling table"))
}

macro_rules! tri {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(failure) => return Ok(Err(failure)),
        }
    };
}

/// A settling table's rule and the names beside it.
struct Entry {
    rule: String,
    settled: String,
    whole: String,
    /// It came with a dump, and nothing settles until the table's owner says
    /// so ([`HELD`]).
    held: bool,
}

impl Entry {
    /// The catalogue table it is a row of.
    fn table(&self) -> &'static str {
        if self.held { HELD } else { TABLE }
    }

    /// Stores it as the one of settling table `name`.
    async fn store(&self, database: &Arc<Database>, name: &str, tx: TxId) -> Result<(), Failure> {
        let table = self.table();
        if !database.has_table(table) {
            // A statement of its own: an empty table outliving a rolled-back
            // block holds nothing.
            let made = dp::run(database, if self.held { HELD_DDL } else { TABLE_DDL }, None).await;
            crate::core::rql::user_types::there_now(database, table, made).map_err(engine)?;
        }
        let quote = crate::auth::quote;
        let (rule, settled, whole) = (quote(&self.rule), quote(&self.settled), quote(&self.whole));
        let row = format!("INSERT INTO {table} (tbl, rule, settled, whole) VALUES ({}, {rule}, {settled}, {whole})", quote(name));
        dp::run(database, &row, Some(tx)).await.map(|_| ()).map_err(engine)
    }
}

/// Every settling table with its entry, by name.
async fn entries(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<(String, Entry)>, String> {
    let mut out = Vec::new();
    for (table, held) in [(TABLE, false), (HELD, true)] {
        if !database.has_table(table) {
            continue;
        }
        for row in dp::rows(database, &format!("SELECT tbl, rule, settled, whole FROM {table}"), tx).await? {
            if let Ok([name, rule, settled, whole]) = <[String; 4]>::try_from(row) {
                out.push((name, Entry { rule, settled, whole, held }));
            }
        }
    }
    out.sort_by(|(a, _), (b, _)| a.cmp(b));
    Ok(out)
}

async fn entry(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Option<Entry>, Failure> {
    for (table, held) in [(TABLE, false), (HELD, true)] {
        if !database.has_table(table) {
            continue;
        }
        let sql = format!("SELECT rule, settled, whole FROM {table} WHERE tbl = {}", crate::auth::quote(name));
        let mut rows = dp::rows(database, &sql, tx).await.map_err(engine)?;
        if let Some(Ok([rule, settled, whole])) = rows.pop().map(<[String; 3]>::try_from) {
            return Ok(Some(Entry { rule, settled, whole, held }));
        }
    }
    Ok(None)
}

/// [`entry`] for an `ALTER TABLE`: none of a table without its settled side,
/// restored so or since that one was dropped, which is altered as any other.
/// What another role made under the side's name is not altered with it.
async fn sided(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Option<Entry>, Failure> {
    let Some(found) = entry(database, name, tx).await?.filter(|found| database.has_table(&found.settled)) else { return Ok(None) };
    // (Of a held one, `owns_beside` refuses what is not the session's.)
    let its = found.held || {
        let acl = crate::core::rql::privileges::load_shared(database, tx).await.map_err(engine)?;
        is_its_side(database, &acl, name, &found, tx).await?
    };
    Ok(its.then_some(found))
}

/// `name` as the settling tables' catalogue has it in `column`. A table made
/// as "Carts" is kept so, and is found by any spelling: looked up in small
/// letters, its ALTER changed one side alone. In small letters when it is not
/// there.
async fn as_stored(database: &Arc<Database>, column: &str, name: &str, tx: Option<TxId>) -> String {
    let mut other_case = None;
    for table in [TABLE, HELD] {
        if !database.has_table(table) {
            continue;
        }
        for stored in dp::rows(database, &format!("SELECT {column} FROM {table}"), tx).await.unwrap_or_default().into_iter().flatten() {
            if stored == name {
                return stored;
            }
            if stored.eq_ignore_ascii_case(name) {
                other_case = Some(stored);
            }
        }
    }
    other_case.unwrap_or_else(|| name.to_ascii_lowercase())
}

/// The settling table whose settled rows `name` holds, if it holds any's: a
/// table another role made under the name of a side that is gone holds none.
async fn settled_of(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Option<String> {
    let name = &as_stored(database, "settled", name, tx).await;
    for table in [TABLE, HELD] {
        if !database.has_table(table) {
            continue;
        }
        let sql = format!("SELECT tbl FROM {table} WHERE settled = {}", crate::auth::quote(name));
        for of in dp::rows(database, &sql, tx).await.ok()?.into_iter().flatten() {
            let Ok(Some(found)) = entry(database, &of, tx).await else { continue };
            let acl = crate::core::rql::privileges::load_shared(database, tx).await.ok()?;
            if is_its_side(database, &acl, &of, &found, tx).await.unwrap_or(true) {
                return Some(of);
            }
        }
    }
    None
}

/// Whether `name` is a settling table or the table beside one, whose
/// columns are not altered as another table's are.
pub(in crate::pgwire) async fn is_one(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> bool {
    if !database.has_table(TABLE) && !database.has_table(HELD) {
        return false;
    }
    let name = as_stored(database, "tbl", name, tx).await;
    matches!(sided(database, &name, tx).await, Ok(Some(_))) || settled_of(database, &name, tx).await.is_some()
}

impl Entry {
    /// The name the view of both was made under.
    fn made_whole(&self) -> String {
        self.settled.strip_suffix("_settled").map_or_else(|| self.whole.clone(), |table| format!("{table}_all"))
    }

    /// Whether the settled side of `name` was dropped since the two were made
    /// ([`after_table_ddl`] marks it): a view of both proves nothing then.
    /// (Another name than [`Entry::made_whole`] is no mark: a view may be
    /// renamed, and a dump names its own.)
    fn is_marked(&self, name: &str) -> bool {
        self.whole == name
    }
}

/// Whether `view` is over table `name`.
fn reads(view: &crate::core::rql::views::ViewDef, name: &str) -> bool {
    view.deps.iter().any(|d| d.eq_ignore_ascii_case(name))
}

/// The view of both of settling table `name`, when there is one. For a marked
/// entry ([`Entry::is_marked`]), whose view went with its settled side, that
/// is a view the table's owner has made again under the name.
async fn view_of_both(
    database: &Arc<Database>,
    acl: &[crate::core::rql::privileges::AclRow],
    name: &str,
    found: &Entry,
    tx: Option<TxId>,
) -> Result<Option<crate::core::rql::views::ViewDef>, Failure> {
    use crate::core::rql::privileges::owner_of;
    use crate::core::rql::views::{ViewKind, lookup};
    let marked = found.is_marked(name);
    let whole = if marked { found.made_whole() } else { found.whole.clone() };
    let view = lookup(database, &whole, tx).await.map_err(engine)?;
    Ok(view.filter(|v| reads(v, name) && (!marked || (v.kind == ViewKind::View && owner_of(acl, &whole) == owner_of(acl, name)))))
}

/// Whether the table named `found.settled` is the settled side of `name`
/// still, and not one another role made under that name once the side was
/// dropped: the owner of `name` acts as its owner, or, where one of the two
/// was given to another role, the view of both reads them. (The side is not
/// dropped before that view, and [`after_table_ddl`] marks the entry then.)
async fn is_its_side(
    database: &Arc<Database>,
    acl: &[crate::core::rql::privileges::AclRow],
    name: &str,
    found: &Entry,
    tx: Option<TxId>,
) -> Result<bool, Failure> {
    use crate::core::rql::privileges::{owner_of, owns};
    let same = match (owner_of(acl, name), owner_of(acl, &found.settled)) {
        (None, None) => true,
        (Some(owner), Some(_)) => owns(acl, owner, &found.settled),
        _ => false,
    };
    if same {
        return Ok(true);
    }
    if found.is_marked(name) {
        return Ok(false);
    }
    let view = crate::core::rql::views::lookup(database, &found.whole, tx).await.map_err(engine)?;
    Ok(view.is_some_and(|v| reads(&v, name) && reads(&v, &found.settled)))
}

/// Refuses the move of `name`'s rows to a table that is not its settled side
/// ([`is_its_side`]): they would be another role's. A superuser's may be, who
/// reads them where they are.
///
/// `tx` is the block the move is made in, if it is not the job's own: what
/// the block did counts, and so does a side dropped since it began.
async fn check_side(database: &Arc<Database>, name: &str, found: &Entry, tx: Option<TxId>) -> Result<(), Failure> {
    use crate::core::rql::privileges;
    if tx.is_some()
        && !found.is_marked(name)
        && entry(database, name, None).await?.is_some_and(|now| now.is_marked(name))
    {
        return Err(refuse("40001", format!("could not serialize access: the settled side of \"{name}\" was dropped")));
    }
    let acl = privileges::load_settled(database, tx).await.map_err(engine)?;
    if is_its_side(database, &acl, name, found, tx).await? {
        return Ok(());
    }
    if let Some(owner) = privileges::owner_of(&acl, &found.settled)
        && crate::auth::lookup_role_in(database, owner, tx).await.is_some_and(|r| r.is_superuser)
    {
        return Ok(());
    }
    Err(refuse(
        "42501",
        format!(
            "the rows of \"{name}\" are not settled: \"{}\" is another role's table (ALTER TABLE … OWNER TO gives it to the owner of \"{name}\")",
            found.settled
        ),
    ))
}

/// The columns of a table, in order.
struct Columns {
    /// As a table of its own declares them.
    declared: Vec<String>,
    /// Their names, quoted and as they are.
    names: Vec<String>,
    plain: Vec<String>,
    /// Their types, without a length or a precision.
    types: Vec<&'static str>,
}

fn columns_of(database: &Database, name: &str) -> Result<Columns, Failure> {
    let Some(view) = database.schema_view(name) else {
        return Err(refuse("42P01", format!("relation \"{name}\" does not exist")));
    };
    let schema = view.schema().clone();
    drop(view);
    let mut columns = Columns { declared: Vec::new(), names: Vec::new(), plain: Vec::new(), types: Vec::new() };
    for f in visible_fields(&schema) {
        let ty = crate::core::introspect::declared_type(&f, &schema);
        // A `json` value is text the view of both cannot look into, and one
        // that `json_shadow_tables` took apart is rows of another table.
        let refused = if schema.json_columns.iter().any(|c| !c.is_deleted && c.column.eq_ignore_ascii_case(&f.name)) {
            Some("is JSON kept in a table of its own (json_shadow_tables)")
        } else if ty.eq_ignore_ascii_case("JSON") {
            Some("is JSON")
        } else {
            None
        };
        if let Some(refused) = refused {
            // (Taken apart, it is a JSONB column again once its documents are back.)
            let what = if refused == "is JSON" {
                "a settling table takes JSONB columns, not JSON".to_string()
            } else {
                format!("ALTER TABLE {} SET (json_storage = inline) brings its documents back into the rows", quote_ident(name))
            };
            return Err(refuse("0A000", format!("column \"{}\" of \"{name}\" {refused}: {what}", f.name)));
        }
        columns.declared.push(format!("{} {ty}", quote_ident(&f.name)));
        columns.names.push(quote_ident(&f.name));
        columns.types.push(crate::core::introspect::sql_type_name(&f.literal_type()));
        columns.plain.push(f.name);
    }
    Ok(columns)
}

/// The query of the view of both.
fn both(name: &str, settled: &str, names: &[String]) -> String {
    let names = names.join(", ");
    format!("SELECT {names} FROM {} UNION ALL SELECT {names} FROM {}", quote_ident(name), quote_ident(settled))
}

fn view_of(name: &str, settled: &str, whole: &str, names: &[String]) -> String {
    format!("CREATE VIEW {} AS {}", quote_ident(whole), both(name, settled, names))
}

/// The session the statements of a move, or of what goes with it, are run by.
enum Runner<'a> {
    /// One of the engine's own.
    Own(&'a mut Own),
    /// The one that asked, in the transaction it has open.
    Block(&'a mut SessionState),
}

impl Runner<'_> {
    fn state(&mut self) -> &mut SessionState {
        match self {
            Runner::Own(own) => &mut own.state,
            Runner::Block(state) => state,
        }
    }

    /// Runs `sql`, the engine's own text.
    fn run<'s>(&'s mut self, database: &'s Arc<Database>, sql: &'s str) -> analytics::Boxed<'s, Result<(), Failure>> {
        match self {
            Runner::Own(own) => own.run(sql),
            Runner::Block(state) => Box::pin(async move {
                let ddl = ["ALTER", "CREATE", "DROP"].iter().any(|w| crate::core::sql_scan::starts_with_keyword(sql.trim_start(), w));
                let was = std::mem::replace(&mut state.partition_internal, true);
                let ran = if ddl { run_internal_ddl(database, state, sql).await } else { run_internal(database, state, sql).await };
                state.partition_internal = was;
                in_block(state, ran)
            }),
        }
    }

    /// [`Runner::run`] for an `INSERT` or a `DELETE` of a move: as `who`, for
    /// it fires the triggers of either side, whose bodies are a client's.
    /// `allowed` is what was asked for with the move, over every row of the
    /// tables it names: the settled side may be another's. `job` says the
    /// move is the engine's, in a client's block too: a superuser's table
    /// runs its triggers' functions as their owners then.
    async fn write_as(&mut self, database: &Arc<Database>, who: &Principal, allowed: &[(&str, u8)], job: bool, sql: &str) -> Result<(), Failure> {
        let state = self.state();
        let rights = crate::core::rights::Rights::of(&who.name, state.temp_session);
        for &(table, bits) in allowed {
            rights.note(table, bits);
            rights.note_free(table);
        }
        let around = std::mem::replace(&mut state.rights, Some(rights));
        let filled = std::mem::replace(&mut state.fills, job.then(String::new));
        let was_job = std::mem::replace(&mut state.engines_job, job);
        let before = std::mem::replace(&mut state.principal, who.clone());
        // (Who logged in is still who did, to what a trigger runs.)
        let login = state.session_user.clone();
        if login.is_none() && !was_job && before.name != who.name {
            state.session_user = Some(before.clone());
        }
        let ran = match self {
            Runner::Own(own) => {
                own.state.system_catalog = false;
                let ran = own.run(sql).await;
                own.state.system_catalog = true;
                ran
            }
            Runner::Block(state) => {
                let was = std::mem::replace(&mut state.partition_internal, true);
                state.names_resolved = true;
                let ran = crate::pgwire::view_statements::run_as_caller(database, state, sql).await;
                state.names_resolved = false;
                state.partition_internal = was;
                in_block(state, ran)
            }
        };
        let state = self.state();
        state.session_user = login;
        state.principal = before;
        state.engines_job = was_job;
        state.fills = filled;
        state.rights = around;
        ran
    }
}

/// How a statement run in the block of `state` went. Its own SQLSTATE where
/// it has one: a client retries on some.
fn in_block(state: &mut SessionState, ran: io::Result<Result<String, String>>) -> Result<(), Failure> {
    match ran {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(message)) => {
            let code = state.statement_sqlstate.take().filter(|c| state.statement_failed && c != "XX000");
            Err(match code {
                Some(code) => (code, message),
                None => engine(message),
            })
        }
        Err(e) => Err(engine(e.to_string())),
    }
}

/// The rule, checked against the table it is over: one the table cannot
/// evaluate is refused with what the engine said of it.
async fn check_rule(database: &Arc<Database>, state: &mut SessionState, name: &str, rule: &str) -> io::Result<Result<(), Failure>> {
    // The moves ask it as a superuser: over another table, or through a
    // function, it told its author what the author may not read.
    if policy_paths::held_role(state)
        && (policy_paths::holds_a_query(rule) || policy_paths::calls_a_routine(database, rule).await)
    {
        return Ok(Err(refuse("0A000", "a SETTLE WHEN condition with a query or a CREATE FUNCTION function in it is a superuser's to write")));
    }
    let probe = format!("SELECT count(*) FROM {} WHERE ({rule})", quote_ident(name));
    Ok(match run_plain(database, state, &probe, false).await? {
        Ok(_) => Ok(()),
        Err((code, message)) => Err((code, format!("the SETTLE WHEN condition is not one \"{name}\" can be asked: {message}"))),
    })
}

async fn create(
    database: &Arc<Database>,
    state: &mut SessionState,
    name: &str,
    body: &str,
    rule: &str,
    if_not_exists: bool,
) -> io::Result<Result<String, Failure>> {
    let Some(tx) = state.current_tx() else { return Ok(Err(engine("no transaction to make the table in".to_string()))) };
    let (settled, whole) = (format!("{name}_settled"), format!("{name}_all"));
    // (Nor under a view's or a sequence's name: the owner written below would
    // be that one's.)
    if database.has_table(name) || tri!(sequence_statements::taken_for_a_table(database, state, name).await.map_err(engine)) {
        return Ok(if if_not_exists {
            crate::core::notice::push("NOTICE", "42P07", format!("relation \"{name}\" already exists, skipping"));
            Ok("CREATE TABLE".to_string())
        } else {
            Err(refuse("42P07", format!("relation \"{name}\" already exists")))
        });
    }
    for beside in [&settled, &whole] {
        if database.has_table(beside)
            || database.schema_view(beside).is_some()
            || tri!(sequence_statements::taken_for_a_table(database, state, beside).await.map_err(engine))
        {
            return Ok(Err(refuse("42P07", format!("relation \"{beside}\" already exists: a settling table \"{name}\" makes one of that name"))));
        }
    }
    let make = format!("CREATE TABLE {} {body}", quote_ident(name));
    // (Its rows go into row groups, which hold a JSON column whole or not at all.)
    tri!(crate::core::rql::json_map::storing_whole(true, run_plain(database, state, &make, true)).await?);
    // All three are the role's that made them, as a table of its `CREATE
    // TABLE` is: with no owner, only a superuser could use any of them. Each
    // table's as it is made: the rule is asked of the one, and the view made
    // of both, with the role's right to read them.
    privilege_statements::record_owner(database, state, name).await;
    let Columns { declared, names, .. } = tri!(columns_of(database, name));
    tri!(check_rule(database, state, name, rule).await?);
    let make = format!("CREATE TABLE {} ({}) USING column_only", quote_ident(&settled), declared.join(", "));
    tri!(run_plain(database, state, &make, true).await?);
    privilege_statements::record_owner(database, state, &settled).await;
    tri!(run_plain(database, state, &view_of(name, &settled, &whole, &names), true).await?);
    let found = Entry { rule: rule.to_string(), settled, whole, held: false };
    tri!(found.store(database, name, tx).await);
    privilege_statements::record_owner(database, state, &found.whole).await;
    Ok(Ok("CREATE TABLE".to_string()))
}

/// Makes the table a dump had with a rule, and keeps the rule for its owner:
/// neither what the rule names nor what is beside the table need be there
/// yet.
async fn carry(
    database: &Arc<Database>,
    state: &mut SessionState,
    name: &str,
    create: &str,
    found: &Entry,
    if_not_exists: bool,
) -> io::Result<Result<String, Failure>> {
    let Some(tx) = state.current_tx() else { return Ok(Err(engine("no transaction to make the table in".to_string()))) };
    if database.has_table(name) || tri!(sequence_statements::taken_for_a_table(database, state, name).await.map_err(engine)) {
        return Ok(if if_not_exists {
            crate::core::notice::push("NOTICE", "42P07", format!("relation \"{name}\" already exists, skipping"));
            Ok("CREATE TABLE".to_string())
        } else {
            Err(refuse("42P07", format!("relation \"{name}\" already exists")))
        });
    }
    tri!(crate::core::rql::json_map::storing_whole(true, run_plain(database, state, create, true)).await?);
    privilege_statements::record_owner(database, state, name).await;
    tri!(found.store(database, name, tx).await);
    crate::core::notice::push(
        "WARNING",
        "01000",
        format!("settling table \"{name}\" is held: none of its rows settles until its owner runs SETTLE TABLE {}", quote_ident(name)),
    );
    Ok(Ok("CREATE TABLE".to_string()))
}

/// Refuses a session that does not own what a held entry says is beside its
/// table: an option of a `CREATE TABLE` names it, and may name another
/// role's.
async fn owns_beside(database: &Arc<Database>, state: &SessionState, found: &Entry) -> Result<(), Failure> {
    if !found.held || !state.role_rights() {
        return Ok(());
    }
    if database.has_table(&found.settled)
        && let Some((code, message)) = privilege_statements::check(database, state, &format!("DROP TABLE {}", quote_ident(&found.settled))).await
    {
        return Err(refuse(code, message));
    }
    match privilege_statements::require_view_owner(database, state, std::slice::from_ref(&found.whole)).await {
        Some((code, message)) => Err(refuse(code, message)),
        None => Ok(()),
    }
}

/// Lets the rows of `name`, held since a restore, settle by `rule` from now
/// on: what was not looked at when the dump was read is looked at here.
async fn release(database: &Arc<Database>, state: &mut SessionState, name: &str, found: Entry, rule: &str) -> io::Result<Result<(), Failure>> {
    let Some(tx) = state.current_tx() else { return Ok(Err(engine("no transaction to change the table in".to_string()))) };
    if state.role_rights()
        && let Some((code, message)) = privilege_statements::check(database, state, &format!("DROP TABLE {}", quote_ident(name))).await
    {
        return Ok(Err(refuse(code, message)));
    }
    tri!(owns_beside(database, state, &found).await);
    let view = tri!(crate::core::rql::views::lookup(database, &found.whole, Some(tx)).await.map_err(engine));
    for (missing, what) in [(!database.has_table(&found.settled), &found.settled), (view.is_none(), &found.whole)] {
        if missing {
            return Ok(Err(refuse(
                "55000",
                format!("settling table \"{name}\" is held: \"{what}\", which is beside it, was not restored"),
            )));
        }
    }
    tri!(check_rule(database, state, name, rule).await?);
    let sql = format!("DELETE FROM {HELD} WHERE tbl = {}", crate::auth::quote(name));
    tri!(dp::run(database, &sql, Some(tx)).await.map_err(engine));
    let found = Entry { rule: rule.to_string(), held: false, ..found };
    Ok(found.store(database, name, tx).await)
}

/// `SETTLE TABLE` of a held table: it is held no longer, and its rows are
/// moved, or neither.
async fn settle_held(database: &Arc<Database>, state: &mut SessionState, name: &str) -> io::Result<Result<Option<Moved>, Failure>> {
    let own_block = tri!(begin_own(database, state).await?);
    let mut result = release_and_move(database, state, name).await?;
    if own_block {
        // The locks it kept go with the block.
        state.kept_ddl_locks = false;
        let ended = Box::pin(end_own_block(database, state, result.is_ok())).await;
        if result.is_ok()
            && let Err((code, message)) = ended
        {
            result = Err(refuse(code, message));
        }
    }
    Ok(result)
}

async fn release_and_move(database: &Arc<Database>, state: &mut SessionState, name: &str) -> io::Result<Result<Option<Moved>, Failure>> {
    let Some(tx) = state.current_tx() else { return Ok(Err(engine("no transaction to move rows in".to_string()))) };
    let Some(found) = tri!(entry(database, name, Some(tx)).await) else { return Ok(Ok(None)) };
    if found.held {
        // The rule is asked as a superuser from now on, whoever wrote it: the
        // table's owner may have, in the text of the CREATE TABLE.
        let rule = found.rule.clone();
        if (policy_paths::holds_a_query(&rule) || policy_paths::calls_a_routine(database, &rule).await)
            && !tri!(writer(database, name, tx).await).superuser
        {
            return Ok(Err(refuse(
                "0A000",
                format!(
                    "settling table \"{name}\" is held: its rule has a query or a CREATE FUNCTION function in it, and its owner is no \
                     superuser; a superuser may give it the rule with ALTER SETTLING TABLE"
                ),
            )));
        }
        tri!(release(database, state, name, found, &rule).await?);
    }
    Ok(move_rows(database, name, &mut Runner::Block(state)).await)
}

async fn alter(database: &Arc<Database>, state: &mut SessionState, name: &str, rule: &str) -> io::Result<Result<String, Failure>> {
    let Some(tx) = state.current_tx() else { return Ok(Err(engine("no transaction to change the table in".to_string()))) };
    let Some(found) = tri!(entry(database, name, Some(tx)).await) else { return Ok(Err(not_settling(name))) };
    if found.held {
        tri!(release(database, state, name, found, rule).await?);
        return Ok(Ok("ALTER TABLE".to_string()));
    }
    tri!(check_rule(database, state, name, rule).await?);
    let quote = crate::auth::quote;
    let sql = format!("UPDATE {TABLE} SET rule = {} WHERE tbl = {}", quote(rule), quote(name));
    tri!(dp::run(database, &sql, Some(tx)).await.map_err(engine));
    Ok(Ok("ALTER TABLE".to_string()))
}

async fn drop_table(database: &Arc<Database>, state: &mut SessionState, name: &str, if_exists: bool) -> io::Result<Result<String, Failure>> {
    let Some(tx) = state.current_tx() else { return Ok(Err(engine("no transaction to drop the table in".to_string()))) };
    let Some(found) = tri!(entry(database, name, Some(tx)).await) else {
        return Ok(if if_exists {
            crate::core::notice::push("NOTICE", "00000", format!("settling table \"{name}\" does not exist, skipping"));
            Ok("DROP TABLE".to_string())
        } else {
            Err(not_settling(name))
        });
    };
    tri!(owns_beside(database, state, &found).await);
    // Only what is this table's: another role may have made a relation of its
    // own under a name that was free again, and that one stays, with its
    // owner, grants and policies. (A view is refused to any but its owner.)
    let acl = tri!(crate::core::rql::privileges::load_shared(database, Some(tx)).await.map_err(engine));
    let mut dropped = Vec::new();
    let view = tri!(view_of_both(database, &acl, name, &found, Some(tx)).await);
    if let Some(view) = &view {
        dropped.push(("VIEW", view.name.as_str()));
    }
    if database.has_table(&found.settled) {
        if tri!(is_its_side(database, &acl, name, &found, Some(tx)).await) {
            dropped.push(("TABLE", found.settled.as_str()));
        } else {
            crate::core::notice::push("NOTICE", "00000", format!("table \"{}\" is another role's and is not dropped", found.settled));
        }
    }
    if database.has_table(name) {
        dropped.push(("TABLE", name));
    }
    for (what, gone) in &dropped {
        tri!(run_plain(database, state, &format!("DROP {what} IF EXISTS {}", quote_ident(gone)), true).await?);
    }
    let sql = format!("DELETE FROM {} WHERE tbl = {}", found.table(), crate::auth::quote(name));
    tri!(dp::run(database, &sql, Some(tx)).await.map_err(engine));
    // Their owner, grants and policies go with them (`catalog_guards` does
    // it for a client's own `DROP TABLE`): a table made later under one of
    // the names took them over.
    for (_, gone) in dropped {
        tri!(crate::core::rql::privileges::forget_relation(database, gone, Some(tx)).await.map_err(engine));
        if database.has_table(crate::core::rql::policies::POLICY_TABLE) {
            tri!(crate::core::rql::policies::remove(database, gone, None, Some(tx)).await.map_err(engine));
        }
    }
    Ok(Ok("DROP TABLE".to_string()))
}

/// Whether an `ALTER COLUMN` with this detail gives a generated column
/// another expression.
fn computes_anew(detail: &str) -> bool {
    crate::core::rql::executor::set_expression::clause(detail).is_some()
}

/// Whether an `ALTER COLUMN` with this detail gives the column another type.
fn retypes(detail: &str) -> bool {
    let detail = detail.trim_start();
    let starts = |word: &str| crate::core::sql_scan::starts_with_keyword(detail, word);
    starts("TYPE") || starts("SET") && crate::core::sql_scan::starts_with_keyword(detail[3..].trim_start(), "DATA")
}

/// Whether column `column` has one type in `name` and another in `settled`.
fn apart(database: &Database, name: &str, settled: &str, column: &str) -> bool {
    let of = |table: &str| {
        let columns = columns_of(database, table).ok()?;
        let at = columns.plain.iter().position(|c| c.eq_ignore_ascii_case(column))?;
        Some(columns.types[at])
    };
    matches!((of(name), of(settled)), (Some(one), Some(other)) if one != other)
}

/// An `ALTER TABLE` of a settling table: done to the settled rows' table and
/// to the view of both too, all of it or none. Over a column one of them did
/// not follow, the settled rows read NULL. `None` for a statement that does
/// not concern them.
fn altered<'a>(database: &'a Arc<Database>, state: &'a mut SessionState, stmt: &'a str) -> analytics::Boxed<'a, io::Result<Option<Result<(), Failure>>>> {
    Box::pin(async move {
        use crate::core::rql::lexer_alter::{AlterAction, parse_alter_table_actions};
        use crate::core::rql::views::TableDdl;
        if !crate::core::sql_scan::starts_with_keyword(stmt.trim_start(), "ALTER")
            || !(database.has_table(TABLE) || database.has_table(HELD))
            // (The peer sends what it did to either table.)
            || analytics::is_of_a_peer()
        {
            return Ok(None);
        }
        let Some(TableDdl::Alter { name, rename_to: None }) = crate::core::rql::views::table_ddl(stmt) else { return Ok(None) };
        let name = as_stored(database, "tbl", &name, state.current_tx()).await;
        let text = crate::core::rql::lexer_s1::strip_sql_comments(stmt);
        let Ok(actions) = parse_alter_table_actions(&crate::core::sql_scan::fold_core_statement(&text)) else { return Ok(None) };
        let actions: Vec<AlterAction> = actions.into_iter().map(|a| a.action).collect();
        let Ok(found) = sided(database, &name, state.current_tx()).await else { return Ok(None) };
        // (Whoever may not change the table is told that.)
        if state.role_rights() && privilege_statements::check(database, state, stmt).await.is_some() {
            return Ok(None);
        }
        let of_columns = |a: &AlterAction| {
            matches!(a, AlterAction::RenameColumn { .. } | AlterAction::DropColumn { .. } | AlterAction::AddColumn { .. })
                || matches!(a, AlterAction::AlterColumn { detail, .. } if retypes(detail) || computes_anew(detail))
        };
        if !actions.iter().any(of_columns) {
            return Ok(None);
        }
        let Some(found) = found else {
            // The table beside one: what its columns are is said by the first.
            return Ok(settled_of(database, &name, state.current_tx()).await.map(|of| {
                Err(refuse(
                    "0A000",
                    format!("\"{name}\" holds the settled rows of \"{of}\", and its columns follow that table's: ALTER TABLE {} instead", quote_ident(&of)),
                ))
            }));
        };
        if let Err(failure) = owns_beside(database, state, &found).await {
            return Ok(Some(Err(failure)));
        }
        // What it calls and reads, for its parts are run as the engine's own.
        let refused = match policy_paths::called_refusal(database, state, stmt).await {
            None if policy_paths::works_out_values(database, stmt) => policy_paths::kept_values_refusal(database, state, stmt).await,
            refused => refused,
        };
        if let Some((code, message)) = refused {
            return Ok(Some(Err(refuse(code, message))));
        }
        if let Some(what) = actions.iter().enumerate().find_map(|(at, a)| unfollowed(&actions[..at], a)) {
            return Ok(Some(Err(refuse(
                "0A000",
                format!("{what} on settling table \"{name}\" is not supported yet: its settled rows, in \"{}\", would not follow it", found.settled),
            ))));
        }
        if actions.len() > 1 && actions.iter().any(|a| matches!(a, AlterAction::RenameColumn { .. })) {
            return Ok(Some(Err(refuse("0A000", format!("RENAME COLUMN of settling table \"{name}\" is not supported beside other actions: write it alone")))));
        }
        if read_only(state) {
            return Ok(Some(Err(refuse("25006", read_only_message("ALTER TABLE")))));
        }
        // A policy that cannot follow the rename refuses it.
        if let Some((table, from, to)) = renamed_column(database, stmt)
            && let Err((code, message)) =
                crate::core::rql::policies::rename_column(database, &table, &from, &to, state.current_tx(), false).await
        {
            return Ok(Some(Err(refuse(code, message))));
        }
        // What is said on the way is said with the statement's own completion.
        let notices = crate::core::notice::hold();
        let own_block = match begin_own(database, state).await? {
            Ok(own) => own,
            Err(failure) => return Ok(Some(Err(failure))),
        };
        let mut result = alter_both(database, state, stmt, &name, &actions).await;
        if own_block {
            // The locks it kept go with the block.
            state.kept_ddl_locks = false;
            let ended = Box::pin(end_own_block(database, state, result.is_ok())).await;
            if result.is_ok()
                && let Err((code, message)) = ended
            {
                result = Err(refuse(code, message));
            }
        }
        drop(notices);
        Ok(Some(result))
    })
}

/// What of an `ALTER TABLE` the settled rows cannot follow; `before` are the
/// actions written before it.
fn unfollowed(
    before: &[crate::core::rql::lexer_alter::AlterAction],
    action: &crate::core::rql::lexer_alter::AlterAction,
) -> Option<&'static str> {
    use crate::core::db_type::DbType;
    use crate::core::rql::lexer_alter::AlterAction;
    match action {
        AlterAction::AlterColumn { name: column, detail }
            if retypes(detail)
                && before.iter().any(|b| matches!(b, AlterAction::AddColumn { name, .. } if name.eq_ignore_ascii_case(column))) =>
        {
            Some("ALTER COLUMN TYPE of a column the same statement adds")
        }
        AlterAction::AlterColumn { detail, .. } if computes_anew(detail) => Some("ALTER COLUMN SET EXPRESSION"),
        // (One that `json_shadow_tables` takes apart is refused by `align`.)
        AlterAction::AddColumn { json: false, db_type: DbType::JSONTEXT, .. } => Some("ADD COLUMN of a JSON column, but for a JSONB one,"),
        _ => None,
    }
}

/// What is done to the settled side for one action of an `ALTER TABLE`.
enum Beside<'a> {
    Run(String),
    /// A column added to the table: its type is the one it has there by then.
    Add { column: &'a str, nullable: bool, default: Option<&'a str>, generated: Option<&'a str> },
}

/// The statements that give table `settled`, whose rows have settled, the
/// column `declared` (its name and type) with the values an `ADD COLUMN` gives
/// the rows there are. The column is a plain one after them, as the others of
/// a settled side are: the moves bring its values.
fn added_beside(settled: &str, column: &str, declared: &str, nullable: bool, default: Option<&str>, generated: Option<&str>) -> Vec<String> {
    let alter = format!("ALTER TABLE {settled} ALTER COLUMN {column}");
    let default = default.filter(|d| !d.trim().eq_ignore_ascii_case("NULL"));
    let mut out = Vec::new();
    match generated {
        None => {
            let default_clause = default.map(|d| format!(" DEFAULT {d}")).unwrap_or_default();
            let not_null = if nullable { "" } else { " NOT NULL" };
            out.push(format!("ALTER TABLE {settled} ADD COLUMN {declared}{default_clause}{not_null}"));
            if default.is_some() {
                out.push(format!("{alter} DROP DEFAULT"));
            }
        }
        Some(expression) => {
            out.push(format!("ALTER TABLE {settled} ADD COLUMN {declared}"));
            let of_type = declared.strip_prefix(column).unwrap_or(declared);
            out.push(format!("{alter} TYPE{of_type} USING ({expression})"));
            if !nullable {
                out.push(format!("{alter} SET NOT NULL"));
            }
        }
    }
    if !nullable {
        out.push(format!("{alter} DROP NOT NULL"));
    }
    out
}

/// Refuses an `ALTER COLUMN … TYPE` after which the rule of `name` can no
/// longer be asked. One a superuser wrote that reads more than the row is not
/// asked here, for the session may not read as much.
async fn rule_still_asked(database: &Arc<Database>, state: &mut SessionState, name: &str, found: &Entry) -> Result<(), Failure> {
    if found.held || policy_paths::holds_a_query(&found.rule) || policy_paths::calls_a_routine(database, &found.rule).await {
        return Ok(());
    }
    check_rule(database, state, name, &found.rule).await.map_err(|e| engine(e.to_string()))?
}

async fn alter_both(
    database: &Arc<Database>,
    state: &mut SessionState,
    stmt: &str,
    name: &str,
    actions: &[crate::core::rql::lexer_alter::AlterAction],
) -> Result<(), Failure> {
    use crate::core::rql::lexer_alter::AlterAction;
    use crate::core::rql::views::{self, columns};
    use crate::pgwire::view_statements::{ColumnChange, after_columns_change, before_columns_change, column_change};
    // The table first and then what is beside it, as a move locks them.
    let settled = match entry(database, name, state.current_tx()).await? {
        Some(found) => found.settled,
        None => return Err(not_settling(name)),
    };
    for table in [name, settled.as_str()] {
        let lock = format!("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE", quote_ident(table));
        Runner::Block(&mut *state).run(database, &lock).await?;
    }
    let tx = state.current_tx();
    let Some(found) = entry(database, name, tx).await? else { return Err(not_settling(name)) };
    let settled = quote_ident(&found.settled);
    let has = columns_of(database, &found.settled)?.plain;
    // The columns of either side as the actions go on.
    let same = |a: &String, b: &str| a.eq_ignore_ascii_case(b);
    let (mut there, mut there_settled) = (columns_of(database, name)?.plain, has.clone());
    let had = |column: &str| has.iter().any(|h| h.eq_ignore_ascii_case(column));
    // The rule follows a rename, and keeps the column it names from a drop.
    let mut rule = None;
    let mut beside = Vec::new();
    let mut retyped = false;
    for action in actions {
        match action {
            AlterAction::RenameColumn { from, to } => {
                let shown = |table: &str| columns_of(database, table).ok().map(|c| c.plain);
                let rename = columns::Rename { tables: &[name], from, to, columns: &shown };
                rule = columns::rename_in_expression(&found.rule, name, name, &rename).map_err(|_| {
                    refuse(
                        "0A000",
                        format!(
                            "cannot rename column \"{from}\" of settling table \"{name}\": its rule names it in a way this cannot follow; \
                             give it another with ALTER SETTLING TABLE first"
                        ),
                    )
                })?;
                if had(from) {
                    beside.push(Beside::Run(format!("ALTER TABLE {settled} RENAME COLUMN {} TO {}", quote_ident(from), quote_ident(to))));
                }
            }
            AlterAction::DropColumn { name: column, .. } => {
                let of = |relation: &str, column: &str| {
                    columns_of(database, relation).is_ok_and(|c| c.plain.iter().any(|c| c.eq_ignore_ascii_case(column)))
                };
                let asked = format!("SELECT 1 FROM {} WHERE ({})", quote_ident(name), found.rule);
                if of(name, column) && views::names_column(&asked, name, column, &of) {
                    return Err(refuse(
                        "2BP01",
                        format!(
                            "cannot drop column {column} of table {name} because other objects depend on it: its SETTLE WHEN condition names \
                             it; give it another with ALTER SETTLING TABLE first"
                        ),
                    ));
                }
                if had(column) && there_settled.iter().any(|c| same(c, column)) {
                    beside.push(Beside::Run(format!("ALTER TABLE {settled} DROP COLUMN {}", quote_ident(column))));
                }
                there.retain(|c| !same(c, column));
                there_settled.retain(|c| !same(c, column));
            }
            // (Two columns that differ already are made alike by it, or
            // refused by `align`.)
            AlterAction::AlterColumn { name: column, detail } if retypes(detail) => {
                retyped = true;
                if had(column) && !apart(database, name, &found.settled, column) {
                    beside.push(Beside::Run(format!("ALTER TABLE {settled} ALTER COLUMN {} {detail}", quote_ident(column))));
                }
            }
            AlterAction::AddColumn { name: column, nullable, if_not_exists, default, generated, .. } => {
                if *if_not_exists && there.iter().any(|c| same(c, column)) {
                    continue;
                }
                there.push(column.clone());
                let valued = !nullable || generated.is_some() || default.as_deref().is_some_and(|d| !d.trim().eq_ignore_ascii_case("NULL"));
                // (`align` looks at a plain one that is there already.)
                if valued || !there_settled.iter().any(|c| same(c, column)) {
                    beside.push(Beside::Add { column, nullable: *nullable, default: default.as_deref(), generated: generated.as_deref() });
                }
                there_settled.push(column.clone());
            }
            _ => {}
        }
    }
    // The views over any of the three, but the one that is made again.
    let of = [name, found.settled.as_str(), found.whole.as_str()];
    let change = column_change(database, stmt, &of, Some(&found.whole), tx).await;
    if let ColumnChange::Refused(code, message) = &change {
        return Err(refuse(code, message.clone()));
    }
    before_columns_change(database, state, &change).await.map_err(|e| engine(e.to_string()))??;
    let mut runner = Runner::Block(&mut *state);
    runner.run(database, stmt).await?;
    let columns = columns_of(database, name)?;
    for one in &beside {
        let statements = match one {
            Beside::Run(sql) => vec![sql.clone()],
            Beside::Add { column, nullable, default, generated } => match columns.plain.iter().position(|c| same(c, column)) {
                Some(at) => added_beside(&settled, &columns.names[at], &columns.declared[at], *nullable, *default, *generated),
                None => Vec::new(),
            },
        };
        for sql in &statements {
            runner.run(database, sql).await?;
        }
    }
    align(database, &mut runner, name, &found, true).await?;
    if retyped {
        rule_still_asked(database, state, name, &found).await?;
    }
    if let Some(rule) = rule {
        let quote = crate::auth::quote;
        let sql = format!("UPDATE {} SET rule = {} WHERE tbl = {}", found.table(), quote(&rule), quote(name));
        dp::run(database, &sql, tx).await.map_err(engine)?;
    }
    after_columns_change(database, tx, &change).await
}

/// `rule` with every `now()` (and what else names the current time) as the
/// one instant `at`: what a move asks twice, of the same rows.
pub(super) fn at_instant(rule: &str, at: &str) -> String {
    let (tokens, spans) = lock_set::tokens_spanned(rule);
    let word = |i: usize| match tokens.get(i) {
        Some(Tok::Word { text, quoted: false }) => text.to_ascii_lowercase(),
        _ => String::new(),
    };
    // (The cast's spelling: the one every path of the engine reads.)
    let constant = format!("{}::timestamptz", crate::auth::quote(at));
    let mut out = String::with_capacity(rule.len() + 32);
    let mut from = 0;
    let mut i = 0;
    while i < tokens.len() {
        let called = tokens.get(i + 1) == Some(&Tok::Punct('(')) && tokens.get(i + 2) == Some(&Tok::Punct(')'));
        // (Not a column of that name: `t.now` is not the time.)
        let qualified = i > 0 && tokens[i - 1] == Tok::Punct('.');
        let end = match word(i).as_str() {
            "now" | "transaction_timestamp" | "statement_timestamp" | "clock_timestamp" if called && !qualified => Some(i + 2),
            "current_timestamp" if !qualified => Some(if called { i + 2 } else { i }),
            _ => None,
        };
        match end {
            Some(end) => {
                out.push_str(&rule[from..spans[i].start]);
                out.push_str(&constant);
                from = spans[end].end;
                i = end + 1;
            }
            None => i += 1,
        }
    }
    out.push_str(&rule[from..]);
    out
}

/// Microseconds since 1970 as a `timestamptz` is written.
pub(super) fn instant(us: i64) -> String {
    let (days, rem) = (us.div_euclid(86_400_000_000), us.rem_euclid(86_400_000_000));
    let (y, m, d) = crate::core::value_codec::civil_from_days(days);
    let (h, mi, se, f) = (rem / 3_600_000_000, rem / 60_000_000 % 60, rem / 1_000_000 % 60, rem % 1_000_000);
    format!("{y:04}-{m:02}-{d:02} {h:02}:{mi:02}:{se:02}.{f:06}+00")
}

/// The settled side given the columns the table has gained since, and the
/// view of both made again over them when it changed (or `changed` says so).
/// The names of the columns both have.
async fn align(database: &Arc<Database>, runner: &mut Runner<'_>, name: &str, found: &Entry, changed: bool) -> Result<Vec<String>, Failure> {
    use crate::core::rql::views;
    let columns = columns_of(database, name)?;
    let has = columns_of(database, &found.settled)?;
    let mut changed = changed || has.names.iter().any(|h| !columns.names.contains(h));
    for (at, column) in columns.names.iter().enumerate() {
        match has.names.iter().position(|h| h == column) {
            None => {
                let sql = format!("ALTER TABLE {} ADD COLUMN {}", quote_ident(&found.settled), columns.declared[at]);
                runner.run(database, &sql).await?;
                changed = true;
            }
            Some(there) if has.types[there] != columns.types[at] => {
                return Err(refuse(
                    "42804",
                    format!(
                        "column {column} is {} in \"{name}\" and {} in \"{}\", where its settled rows are: make them alike with \
                         ALTER TABLE {} ALTER COLUMN {column} TYPE {}",
                        columns.types[at],
                        has.types[there],
                        found.settled,
                        quote_ident(name),
                        has.types[there]
                    ),
                ));
            }
            Some(_) => {}
        }
    }
    if changed {
        // The view names the columns it was made over. In its place, so its
        // owner, its grants and the views over it stay.
        let tx = runner.state().current_tx();
        let marked = found.is_marked(name);
        let whole = if marked { found.made_whole() } else { found.whole.clone() };
        let view = views::lookup(database, &whole, tx).await.map_err(engine)?;
        // (One of the name that is not over the table is not its view. One
        // its owner made again is when it shows what this one did: another
        // query of theirs is not written over.)
        let its = match &view {
            Some(view) if marked => {
                let acl = crate::core::rql::privileges::load_shared(database, tx).await.map_err(engine)?;
                let plain = |sql: &str| sql.replace(|c: char| c == '"' || c.is_whitespace(), "").to_lowercase();
                let shown: Vec<String> = view.columns.iter().map(|c| quote_ident(c)).collect();
                plain(&view.definition) == plain(&both(name, &found.settled, &shown))
                    && view_of_both(database, &acl, name, found, tx).await?.is_some()
            }
            Some(view) => reads(view, name),
            None => !marked && !database.has_table(&whole) && database.schema_view(&whole).is_none(),
        };
        match view {
            _ if !its => {}
            Some(view) if view.columns == columns.plain => {}
            Some(mut view) => {
                view.definition = both(name, &found.settled, &columns.names);
                view.deps = views::query_deps(&view.definition);
                view.columns = columns.plain;
                views::store(database, &view, true, tx).await.map_err(engine)?;
            }
            None => runner.run(database, &view_of(name, &found.settled, &whole, &columns.names)).await?,
        }
    }
    Ok(columns.names)
}

/// What a move did: how many rows settled, and what is to be said of those
/// that meet the rule and stay.
pub(crate) struct Moved {
    pub(crate) rows: u64,
    pub(crate) staying: Option<String>,
}

/// The rows one statement of a move names, by a key of one column (an `IN`
/// list, answered by the key's index) and of several.
const NAMED_AT_ONCE: usize = 1_000;
const NAMED_AT_ONCE_BY_SEVERAL: usize = 128;

/// A column a table's rows are named by.
pub(super) struct KeyColumn {
    pub(super) name: String,
    pub(super) quoted: String,
    /// What a value of it is cast to.
    cast: Option<&'static str>,
    nullable: bool,
}

/// The columns that name a row of a table of `schema`; none when it has no
/// key.
pub(super) fn key_columns(schema: &TableSchema) -> Vec<KeyColumn> {
    let Some(found) = crate::core::row::identifying_key::identifying_key(schema) else { return Vec::new() };
    let mut key = Vec::with_capacity(found.fields.len());
    for f in &found.fields {
        // (A key over a column with a collation of its own is kept on a
        // column beside it.)
        let name = crate::core::rql::collation::base_of_key(&f.name);
        key.push(KeyColumn {
            quoted: quote_ident(&name),
            cast: field(&schema.fields, &name).and_then(cast_of),
            nullable: crate::core::rql::nullable::is_nullable(&name, &schema.fields),
            name,
        });
    }
    key
}

/// The condition that names `rows` of a table whose rows are named by
/// `key`, each the values of it.
pub(super) fn named(key: &[KeyColumn], rows: &[Vec<Option<String>>]) -> String {
    let value = |at: usize, row: &Vec<Option<String>>| literal_in_list(row.get(at).and_then(Option::as_deref), key[at].cast);
    if let [only] = key {
        let values: Vec<String> = rows.iter().map(|row| value(0, row)).collect();
        return format!("{} IN ({})", only.quoted, values.join(", "));
    }
    let each: Vec<String> = rows
        .iter()
        .map(|row| {
            let terms: Vec<String> = key.iter().enumerate().map(|(at, column)| format!("{} = {}", column.quoted, value(at, row))).collect();
            format!("({})", terms.join(" AND "))
        })
        .collect();
    format!("({})", each.join(" OR "))
}

/// How many rows one statement names.
pub(super) fn named_at_once(key: &[KeyColumn]) -> usize {
    if key.len() == 1 { NAMED_AT_ONCE } else { NAMED_AT_ONCE_BY_SEVERAL }
}

/// Which of the rows that meet the rule may go. One that a foreign key
/// references stays: the move deletes it here, and that DELETE would be
/// refused, or would delete or blank the rows that reference it. So does one
/// with no value in its key, when rows are named by it.
struct Choice {
    /// The columns a row is named by. None: the table has no key to name a
    /// row by.
    key: Vec<KeyColumn>,
    /// The tables whose foreign keys point at the table, itself not among
    /// them, by name.
    children: Vec<String>,
    /// Whether one of its own does.
    itself: bool,
    /// What a row that may go meets beside the rule: empty, or ` AND …`.
    free: String,
    /// Whether the rows are to be named by their keys though all may go.
    by_key: bool,
}

impl Choice {
    async fn of(database: &Arc<Database>, name: &str, rule: &str) -> Result<Choice, Failure> {
        // (What it reads the table's owner may have no right to.)
        let reads_more = policy_paths::holds_a_query(rule) || policy_paths::calls_a_routine(database, rule).await;
        use crate::core::rql::collation::base_of_key;
        let Some(view) = database.schema_view(name) else {
            return Err(refuse("42P01", format!("relation \"{name}\" does not exist")));
        };
        let schema = view.schema().clone();
        drop(view);
        let table = quote_ident(name);
        let key = key_columns(&schema);
        let mut free = String::new();
        let set: String = key.iter().filter(|c| c.nullable).map(|c| format!(" AND {} IS NOT NULL", c.quoted)).collect();
        let mut children = Vec::new();
        let mut itself = false;
        for (child, fk) in dp::referencing(database, name) {
            if fk.is_deleted || !database.has_table(&child) {
                continue;
            }
            let pairs: Vec<(String, String)> = fk
                .columns
                .iter()
                .zip(&fk.parent_columns)
                .map(|(c, p)| (quote_ident(&base_of_key(c)), quote_ident(&base_of_key(p))))
                .collect();
            // A row that is taken for free and is not would take others with
            // it: only what compares as the foreign key itself does.
            if !fk.on_delete.blocks() && fk.columns.iter().chain(&fk.parent_columns).any(|c| base_of_key(c) != *c) {
                return Err(refuse(
                    "0A000",
                    format!(
                        "the rows of \"{name}\" are not settled: \"{child}\" references it ON DELETE {} by a column with a collation of its own",
                        fk.on_delete.sql()
                    ),
                ));
            }
            if child.eq_ignore_ascii_case(name) {
                itself = true;
                let list = |of: Vec<&String>| of.into_iter().map(String::as_str).collect::<Vec<_>>().join(", ");
                let (from, to) = (list(pairs.iter().map(|(c, _)| c).collect()), list(pairs.iter().map(|(_, p)| p).collect()));
                let given: Vec<String> = pairs.iter().map(|(c, _)| format!("{c} IS NOT NULL")).collect();
                let to = if pairs.len() == 1 { to } else { format!("({to})") };
                free.push_str(&format!(" AND NOT ({to} IN (SELECT {from} FROM {table} WHERE {}))", given.join(" AND ")));
                continue;
            }
            let same: Vec<String> = pairs.iter().map(|(c, p)| format!("rdb_child.{c} = {table}.{p}")).collect();
            free.push_str(&format!(
                " AND NOT EXISTS (SELECT 1 FROM {} AS rdb_child WHERE {})",
                quote_ident(&child),
                same.join(" AND ")
            ));
            children.push(child);
        }
        children.sort();
        children.dedup();
        // A peer runs the DELETE against its own rows: by the rule, it took
        // one that had come to meet it there and was never settled here.
        let replicating = database.replication.is_active();
        if replicating && key.is_empty() {
            return Err(refuse(
                "0A000",
                format!("the rows of \"{name}\" are not settled: with replication a move names its rows by a key, and it has none"),
            ));
        }
        let by_key = !key.is_empty() && (replicating || reads_more && set.is_empty());
        if replicating || !free.is_empty() {
            free.insert_str(0, &set);
        }
        Ok(Choice { key, children, itself, free, by_key })
    }

    /// What is said of `n` rows of `name` that meet the rule and stay.
    fn staying(&self, name: &str, n: u64) -> Option<String> {
        if n == 0 {
            return None;
        }
        let mut by: Vec<String> = self.children.iter().map(|c| format!("\"{c}\"")).collect();
        if self.itself {
            by.push(format!("\"{name}\" itself"));
        }
        Some(match by.is_empty() {
            true => format!("{n} rows of \"{name}\" meet the rule and stay: their key holds a NULL"),
            false => format!("{n} rows of \"{name}\" meet the rule and stay while rows of {} reference them", by.join(", ")),
        })
    }
}

/// `value` as a statement compares a key column of type `cast` with it: bare,
/// for a cast there keeps the key's index from answering.
fn literal_in_list(value: Option<&str>, cast: Option<&str>) -> String {
    let Some(value) = value else { return "NULL".to_string() };
    let digits = value.strip_prefix('-').unwrap_or(value);
    let number = digits.starts_with(|c: char| c.is_ascii_digit())
        && digits.ends_with(|c: char| c.is_ascii_digit())
        && digits.bytes().all(|b| b.is_ascii_digit() || b == b'.');
    match cast {
        Some("smallint" | "integer" | "bigint" | "numeric") if number => value.to_string(),
        Some("boolean") if value == "t" => "TRUE".to_string(),
        Some("boolean") => "FALSE".to_string(),
        _ => crate::auth::quote(value),
    }
}

/// The rows of `sql`, asked by the job itself, which may read what the
/// table's owner may not; through the path a client's query takes, for it
/// may join, and its values come as text. (Boxed and named, as [`Own::run`]
/// is.)
fn asked<'a, 'r: 'a>(
    database: &'a Arc<Database>,
    runner: &'a mut Runner<'r>,
    sql: &'a str,
) -> analytics::Boxed<'a, Result<Vec<Vec<Option<String>>>, Failure>> {
    Box::pin(async move {
        if let Runner::Own(own) = runner {
            own.state.message_us = crate::core::statement_clock::wall_us();
        }
        let state = runner.state();
        // (A table that references this one may be a partitioned one.)
        let was = std::mem::replace(&mut state.partition_internal, false);
        // In a client's block too it is the job that asks. (Its functions run
        // as their owners.)
        let job = Principal { name: "rdb_analytics".to_string(), superuser: true, authenticated: true };
        let before = std::mem::replace(&mut state.principal, job);
        let was_job = std::mem::replace(&mut state.engines_job, true);
        let filled = std::mem::replace(&mut state.fills, Some(String::new()));
        let ran = query(database, state, sql).await;
        state.fills = filled;
        state.engines_job = was_job;
        state.principal = before;
        state.partition_internal = was;
        Ok(ran.map_err(|e| engine(e.to_string()))?.map_err(engine)?.rows)
    })
}

async fn number(database: &Arc<Database>, runner: &mut Runner<'_>, sql: &str) -> Result<u64, Failure> {
    let rows = asked(database, runner, sql).await?;
    rows.first()
        .and_then(|r| r.first())
        .and_then(|n| n.as_deref())
        .and_then(|n| n.parse().ok())
        .ok_or_else(|| engine(format!("no count came of: {sql}")))
}

/// Moves the rows of settling table `name` for which its rule holds, and
/// which no other row references, to its settled side, as one transaction.
/// `None`: it is no settling table.
pub(crate) async fn settle(database: &Arc<Database>, name: &str) -> Result<Option<Moved>, Failure> {
    let mut own = Own::new(database, "rdb_analytics");
    own.state.partition_internal = true;
    let moved = move_rows(database, name, &mut Runner::Own(&mut own)).await;
    let moved = match moved {
        Ok(Some(moved)) if moved.rows > 0 => match own.run("COMMIT").await {
            Ok(()) => Ok(Some(moved)),
            Err(e) => Err(e),
        },
        moved => moved,
    };
    // Whatever is open yet moved nothing.
    own.rollback().await;
    if let Ok(Some(moved)) = &moved
        && moved.rows > 0
        && let Ok(Some(found)) = entry(database, name, None).await
    {
        // Few rows wait in the settled side's row files until there are
        // enough of them for a row group.
        analytics::move_waiting_soon(database.clone(), found.settled);
    }
    moved
}

/// The move, in the transaction of the block `runner` has open, or in one it
/// opens and leaves open when there are rows to move.
async fn move_rows(database: &Arc<Database>, name: &str, runner: &mut Runner<'_>) -> Result<Option<Moved>, Failure> {
    let nothing = Moved { rows: 0, staying: None };
    // (A block's own: what it did is seen, a rule it gave the table too.)
    let tx = runner.state().current_tx();
    let Some(found) = entry(database, name, tx).await? else { return Ok(None) };
    if found.held || !database.has_table(name) || !database.has_table(&found.settled) {
        return Ok(Some(nothing));
    }
    // Rows its policies guard are not moved to where none does.
    let acl = crate::core::rql::privileges::load_shared(database, tx).await.map_err(engine)?;
    let guarded = |table: &str| crate::core::rql::policies::rls_state(&acl, table).0;
    if guarded(name) && !guarded(&found.settled) {
        return Err(refuse(
            "0A000",
            format!("the rows of \"{name}\" are not settled: it has row-level security and \"{}\" does not", found.settled),
        ));
    }
    let table = quote_ident(name);
    let count = |condition: &str| format!("SELECT count(*)::text FROM {table} WHERE {condition}");
    // Nothing to move, most times: asked without a lock.
    let meeting = counted(dp::rows(database, &count(&format!("({})", found.rule)), tx).await.map_err(engine)?);
    if meeting == 0 {
        return Ok(Some(nothing));
    }
    // Nor is a lock taken for rows that all stay: readers wait for it.
    let choice = Choice::of(database, name, &found.rule).await?;
    if !choice.free.is_empty() && number(database, runner, &count(&format!("({}){}", found.rule, choice.free))).await? == 0 {
        return Ok(Some(Moved { rows: 0, staying: choice.staying(name, meeting) }));
    }
    if matches!(runner, Runner::Own(_)) {
        runner.run(database, "BEGIN").await?;
    }
    move_in(database, runner, name, &found).await.map(Some)
}

fn counted(rows: Vec<Vec<String>>) -> u64 {
    rows.first().and_then(|r| r.first()).and_then(|n| n.parse::<u64>().ok()).unwrap_or(0)
}

/// Whom the rows of `name` are moved as: the table's owner, no superuser
/// unless it is one, or the job itself where the table has none.
async fn writer(database: &Arc<Database>, name: &str, tx: TxId) -> Result<Principal, Failure> {
    let acl = crate::core::rql::privileges::load_shared(database, Some(tx)).await.map_err(engine)?;
    Ok(match crate::core::rql::privileges::owner_of(&acl, name) {
        Some(owner) => {
            let superuser = crate::auth::is_superuser(database, owner, Some(tx)).await;
            Principal { name: owner.to_string(), superuser, authenticated: true }
        }
        None => Principal { name: "rdb_analytics".to_string(), superuser: true, authenticated: true },
    })
}

async fn move_in(database: &Arc<Database>, runner: &mut Runner<'_>, name: &str, found: &Entry) -> Result<Moved, Failure> {
    let Some(tx) = runner.state().current_tx() else { return Err(engine("no transaction to move rows in".to_string())) };
    let (table, settled) = (quote_ident(name), quote_ident(&found.settled));
    // Before the side is locked, and again once it is and once it is written.
    let asked_in = matches!(runner, Runner::Block(_)).then_some(tx);
    check_side(database, name, found, asked_in).await?;
    // The tables that reference this one first, and in one order: no row that
    // references one of these comes while they are chosen and deleted.
    let children = Choice::of(database, name, &found.rule).await?.children;
    if !children.is_empty() {
        let list: Vec<String> = children.iter().map(|c| quote_ident(c)).collect();
        runner.run(database, &format!("LOCK TABLE {} IN SHARE MODE", list.join(", "))).await?;
    }
    // No row comes, goes or changes between what is written and what is
    // deleted.
    runner.run(database, &format!("LOCK TABLE {table} IN EXCLUSIVE MODE")).await?;
    runner.run(database, &format!("LOCK TABLE {settled} IN ROW EXCLUSIVE MODE")).await?;
    // As they are under the locks: a foreign key made since is of a table
    // that is not locked.
    let choice = Choice::of(database, name, &found.rule).await?;
    if choice.children.iter().any(|c| !children.contains(c)) {
        return Err(refuse("40001", format!("could not serialize access: a foreign key onto \"{name}\" was made while its rows were to settle")));
    }
    check_side(database, name, found, asked_in).await?;
    let names = align(database, runner, name, found, false).await?.join(", ");
    let now = &instant(crate::core::rql::analytics::now());
    let rule = format!("({})", at_instant(&found.rule, now));
    let count = |from: &str, condition: &str| format!("SELECT count(*)::text FROM {from} WHERE {condition}");
    let meeting = counted(dp::rows(database, &count(&table, &rule), Some(tx)).await.map_err(engine)?);
    if meeting == 0 {
        return Ok(Moved { rows: 0, staying: None });
    }
    // The rule names the rows where it says the same twice and every row that
    // meets it goes. Otherwise they are chosen here, once, and named by their
    // keys: the owner, as whom they are moved, may have no right to read what
    // the choice reads.
    let may_go = match choice.free.is_empty() {
        true => meeting,
        false => number(database, runner, &count(&table, &format!("{rule}{}", choice.free))).await?,
    };
    if choice.key.is_empty() && may_go != meeting {
        return Err(refuse(
            "0A000",
            format!("the rows of \"{name}\" are not settled: some of them are referenced, and it has no key to name the others by"),
        ));
    }
    let conditions: Vec<String> = match choice.by_key || may_go != meeting {
        false => vec![rule.clone()],
        true => {
            let columns: Vec<&str> = choice.key.iter().map(|column| column.quoted.as_str()).collect();
            let sql = format!("SELECT {} FROM {table} WHERE {rule}{}", columns.join(", "), choice.free);
            let chosen = asked(database, runner, &sql).await?;
            if chosen.len() as u64 != may_go {
                return Err(refuse("40001", format!("could not serialize access: the rows of \"{name}\" that settle changed as they were chosen")));
            }
            chosen.chunks(named_at_once(&choice.key)).map(|rows| named(&choice.key, rows)).collect()
        }
    };
    let rows = may_go;
    let staying = choice.staying(name, meeting.saturating_sub(rows));
    if rows == 0 {
        return Ok(Moved { rows, staying });
    }
    let before = format!("SELECT count(*)::text FROM {settled}");
    let had = counted(dp::rows(database, &before, Some(tx)).await.map_err(engine)?);
    let who = writer(database, name, tx).await?;
    // The statements were asked for with the move, over every row of the
    // table: the settled side may be another's.
    use crate::core::rights::{DELETE, INSERT, READ};
    let allowed = [(name, READ | DELETE), (found.settled.as_str(), READ | INSERT)];
    for condition in &conditions {
        let insert = format!("INSERT INTO {settled} ({names}) SELECT {names} FROM {table} WHERE {condition}");
        runner.write_as(database, &who, &allowed, true, &insert).await?;
        runner.write_as(database, &who, &allowed, true, &format!("DELETE FROM {table} WHERE {condition}")).await?;
    }
    check_side(database, name, found, asked_in).await?;
    // Each row on one side: as many came as were asked for, and none is left.
    let mut left = 0;
    for condition in &conditions {
        left += counted(dp::rows(database, &count(&table, condition), Some(tx)).await.map_err(engine)?);
    }
    let has = counted(dp::rows(database, &before, Some(tx)).await.map_err(engine)?);
    if left != 0 || has != had + rows {
        return Err(refuse(
            "40001",
            format!("could not serialize access: {rows} rows of \"{name}\" were to settle, {} arrived and {left} stayed", has.saturating_sub(had)),
        ));
    }
    Ok(Moved { rows, staying })
}

/// Takes the settled rows of `name` that meet `condition` back into it, in
/// the transaction the session has open, where they can be changed: as the
/// session's role, for it is an `INSERT` and a `DELETE` of its own.
async fn unsettle(database: &Arc<Database>, state: &mut SessionState, name: &str, condition: &str) -> Result<u64, Failure> {
    let Some(tx) = state.current_tx() else { return Err(engine("no transaction to move rows in".to_string())) };
    let Some(found) = entry(database, name, Some(tx)).await? else { return Err(not_settling(name)) };
    if !database.has_table(&found.settled) {
        return Err(refuse("42P01", format!("relation \"{}\" does not exist", found.settled)));
    }
    if database.replication.is_active() {
        return Err(refuse(
            "0A000",
            "UNSETTLE TABLE is not supported while the database replicates: a peer that has not settled the row yet would have it twice",
        ));
    }
    // The condition is asked twice, before a row came back and after: what
    // reads other rows, or answers anew each time, would name others.
    let condition = at_instant(condition, &instant(crate::core::rql::analytics::now()));
    if policy_paths::holds_a_query(&condition)
        || crate::core::rql::replicated_values::calls_volatile(&condition)
        || crate::core::rql::generated::moves_a_sequence(&condition)
        || policy_paths::calls_a_routine(database, &condition).await
    {
        return Err(refuse(
            "0A000",
            "an UNSETTLE TABLE condition is one over the row's own columns: no query, no volatile function and no CREATE FUNCTION function",
        ));
    }
    let (table, settled) = (quote_ident(name), quote_ident(&found.settled));
    let delete = format!("DELETE FROM {settled} WHERE ({condition})");
    if state.role_rights() {
        let read = format!("SELECT * FROM {settled} WHERE ({condition})");
        for asked in [&read, &delete] {
            if let Some((code, message)) = privilege_statements::check(database, state, asked).await {
                return Err(refuse(code, message));
            }
        }
        let message = "UNSETTLE TABLE is not supported on a table with row-level security for this role";
        if let Some((code, message)) = policy_paths::held_refusal(database, state, &[format!("SELECT * FROM {table}"), read], message).await {
            return Err(refuse(code, message));
        }
    }
    let who = state.principal.clone();
    let mut runner = Runner::Block(&mut *state);
    // In the order a move takes them, and neither side written meanwhile:
    // the rows of both are counted before and after.
    for table in [&table, &settled] {
        runner.run(database, &format!("LOCK TABLE {table} IN EXCLUSIVE MODE")).await?;
    }
    let generated: Vec<String> = match database.schema_view(name) {
        Some(view) => view.schema().generated.iter().filter(|g| !g.is_deleted).map(|g| g.column.clone()).collect(),
        None => return Err(refuse("42P01", format!("relation \"{name}\" does not exist"))),
    };
    let has = columns_of(database, &found.settled)?.names;
    let columns = columns_of(database, name)?;
    let (mut names, mut values) = (Vec::new(), Vec::new());
    for (quoted, plain) in columns.names.iter().zip(&columns.plain) {
        // (A generated one is computed again.)
        if generated.iter().any(|g| g.eq_ignore_ascii_case(plain)) {
            continue;
        }
        names.push(quoted.as_str());
        // (A column of after the last move reads NULL in a settled row.)
        values.push(if has.contains(quoted) { quoted.as_str() } else { "NULL" });
    }
    let (names, values) = (names.join(", "), values.join(", "));
    let before = both_counted(database, &table, &settled, tx).await?;
    let insert =
        format!("INSERT INTO {table} ({names}) OVERRIDING SYSTEM VALUE SELECT {values} FROM {settled} WHERE ({condition})");
    // (Asked for above, for a role: of either side, and of its policies.)
    use crate::core::rights::{DELETE, INSERT, READ};
    let allowed = [(name, INSERT), (found.settled.as_str(), READ | DELETE)];
    runner.write_as(database, &who, &allowed, false, &insert).await?;
    runner.write_as(database, &who, &allowed, false, &delete).await?;
    let after = both_counted(database, &table, &settled, tx).await?;
    let (came, went) = (after.0.saturating_sub(before.0), before.1.saturating_sub(after.1));
    if came != went {
        return Err(refuse(
            "40001",
            format!("could not serialize access: {went} rows left \"{}\" and {came} arrived in \"{name}\"", found.settled),
        ));
    }
    if came > 0 && !found.held {
        let meeting = format!("SELECT count(*)::text FROM {table} WHERE ({})", found.rule);
        let n = counted(dp::rows(database, &meeting, Some(tx)).await.map_err(engine)?);
        if n > 0 {
            let said = format!("{n} rows of \"{name}\" meet its rule, and settle with the next move unless they are changed");
            crate::core::notice::push("NOTICE", "00000", said);
        }
    }
    Ok(came)
}

/// How many rows either side has.
async fn both_counted(database: &Arc<Database>, table: &str, settled: &str, tx: TxId) -> Result<(u64, u64), Failure> {
    let count = |of: &str| format!("SELECT count(*)::text FROM {of}");
    let here = counted(dp::rows(database, &count(table), Some(tx)).await.map_err(engine)?);
    let there = counted(dp::rows(database, &count(settled), Some(tx)).await.map_err(engine)?);
    Ok((here, there))
}

/// The settling tables, for the list of the background jobs.
pub(super) async fn listed(database: &Arc<Database>, tx: Option<TxId>) -> Vec<String> {
    if !database.has_table(TABLE) {
        return Vec::new();
    }
    let rows = dp::rows(database, &format!("SELECT tbl FROM {TABLE} ORDER BY tbl"), tx).await.unwrap_or_default();
    rows.into_iter().filter_map(|row| row.into_iter().next()).collect()
}

/// The rows of `pg_rdb_settling_tables`.
pub(super) async fn shown(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<Vec<crate::core::rql::catalog_model::V>>, String> {
    use crate::core::rql::catalog_model::V;
    let mut out = Vec::new();
    for (name, found) in entries(database, tx).await? {
        let rows = match database.has_table(&found.settled) {
            true => {
                let counted = analytics::counted(database, &found.settled, tx).await?;
                V::I((counted.rows + counted.outside) as i64)
            }
            false => V::N,
        };
        let ran = analytics::ran(database.id, &name, "settle");
        let at = ran.as_ref().map(|r| {
            let second = r.at / 1_000_000 * 1_000_000;
            crate::core::rql::analytics::printed(crate::core::rql::declared_partitions::Kind::TimestampTz, second)
        });
        out.push(vec![
            V::T(name),
            V::T(found.rule),
            V::T(found.settled),
            V::T(found.whole),
            rows,
            V::B(found.held),
            at.map_or(V::N, V::T),
            ran.and_then(|r| r.error).map_or(V::N, V::T),
        ]);
    }
    Ok(out)
}

/// The options that make each settling table one again when its dump is
/// restored ([`carried`]). None with `RDB_DUMP_SETTLE_RULE=0`: PostgreSQL,
/// and a server of before they were read, refuse the `CREATE TABLE` that has
/// them.
pub(in crate::pgwire) async fn dumped(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<(String, Vec<String>)>, String> {
    if std::env::var("RDB_DUMP_SETTLE_RULE").is_ok_and(|v| v == "0") {
        return Ok(Vec::new());
    }
    let options = |(name, found): (String, Entry)| {
        let mut options = vec![format!("settle_when={}", found.rule)];
        if found.settled != format!("{name}_settled") {
            options.push(format!("settled_table={}", found.settled));
        }
        if found.whole != format!("{name}_all") {
            options.push(format!("whole_view={}", found.whole));
        }
        (name, options)
    };
    Ok(entries(database, tx).await?.into_iter().map(options).collect())
}

/// Whether this node's background job settles rows while the database
/// replicates (`analytics.settle_here`). Two nodes that settle the same row
/// each send it to the other: it was on the settled side twice.
pub(crate) static SETTLE_HERE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// One pass over the database's settling tables: each one's rows moved.
pub(super) async fn pass(database: &Arc<Database>) {
    if !database.has_table(TABLE) {
        return;
    }
    let Ok(tables) = dp::rows(database, &format!("SELECT tbl FROM {TABLE} ORDER BY tbl"), None).await else { return };
    for name in tables.into_iter().filter_map(|row| row.into_iter().next()) {
        let started = std::time::Instant::now();
        // The rows a client's block settled, which wait in the settled
        // side's row files since its COMMIT.
        if let Ok(Some(found)) = entry(database, &name, None).await
            && let Some(crate::core::database::relation::Relation::Plain(settled)) = database.relation(&found.settled)
            && crate::core::columnar::store::waiting(&settled).await.is_some()
        {
            drop(settled);
            analytics::move_waiting_soon(database.clone(), found.settled);
        }
        if database.replication.is_active() && !SETTLE_HERE.load(std::sync::atomic::Ordering::Relaxed) {
            let said = "nothing is settled on this node: with replication one node settles, the one where SET CONFIG analytics.settle_here = on is given";
            analytics::said(database.id, &name, "settle", started, 0, Some(said.to_string()));
            continue;
        }
        // In a Raft group every member is sent the rows that one settles.
        #[cfg(feature = "sharding_raft")]
        if !crate::core::shard::members::does_upkeep() {
            let said = "nothing is settled on this member: the leader of its Raft group settles";
            analytics::said(database.id, &name, "settle", started, 0, Some(said.to_string()));
            continue;
        }
        match settle(database, &name).await {
            // (Dropped since the list was read.)
            Ok(None) => {}
            Ok(Some(Moved { rows, staying })) => {
                if rows > 0 {
                    log::info!("settling: moved {rows} rows of {name} to its settled side");
                }
                analytics::said(database.id, &name, "settle", started, rows, staying);
            }
            Err((_, e)) => analytics::note(database.id, &name, "settle", started, Err(e)),
        }
    }
}

/// The catalogue after a table was dropped or renamed: a dropped settling
/// table is one no longer (what was beside it stays, for `DROP TABLE` to
/// take), a renamed one keeps its rule, and so does one whose settled side is
/// renamed. One whose settled side was dropped is marked
/// ([`Entry::is_marked`]): the table's own name stands for that of the view of
/// both, so that no view made later under the name is taken for it
/// ([`is_its_side`]). The mark follows the table's name: another role's table
/// may have the old one. (A name is one table's in any case:
/// no `"Carts"` is made beside `carts`.)
pub(super) async fn after_table_ddl(database: &Arc<Database>, tx: Option<TxId>, ddl: &crate::core::rql::views::TableDdl) {
    use crate::auth::quote;
    use crate::core::rql::views::TableDdl;
    let mut statements: Vec<String> = Vec::new();
    for table in [TABLE, HELD] {
        if !database.has_table(table) {
            continue;
        }
        match ddl {
            TableDdl::Drop { names, .. } => {
                for name in names {
                    let name = as_stored(database, "tbl", name, tx).await;
                    statements.push(format!("DELETE FROM {table} WHERE tbl = {}", quote(&name)));
                }
                // (What a held one says is beside it is asked for as it is let go.)
                for name in names.iter().filter(|_| table == TABLE) {
                    let name = as_stored(database, "settled", name, tx).await;
                    statements.push(format!("UPDATE {table} SET whole = tbl WHERE settled = {}", quote(&name)));
                }
            }
            TableDdl::Alter { name, rename_to: Some(to) } => {
                // As the table has it now: "Carts" keeps its capital.
                let now = database.schema_view(to).map(|v| v.schema().name.clone()).filter(|now| now.eq_ignore_ascii_case(to));
                let to = quote(&now.unwrap_or_else(|| to.to_ascii_lowercase()));
                let from = quote(&as_stored(database, "tbl", name, tx).await);
                statements.push(format!("UPDATE {table} SET whole = {to} WHERE tbl = {from} AND whole = tbl"));
                statements.push(format!("UPDATE {table} SET tbl = {to} WHERE tbl = {from}"));
                // (A marked one's side is gone: a table of its name is another.)
                let from = quote(&as_stored(database, "settled", name, tx).await);
                statements.push(format!("UPDATE {table} SET settled = {to} WHERE settled = {from} AND whole <> tbl"));
            }
            _ => {}
        }
    }
    for sql in statements {
        if let Err(e) = dp::run(database, &sql, tx).await {
            crate::core::notice::push("WARNING", "01000", format!("the settling tables' catalogue did not follow the statement: {e}"));
        }
    }
}

/// The catalogue after the view `from` was renamed: the view of both sides
/// of a settling table is known by its new name. By the old one the next
/// change of a column made a second view, and a dump named one that is gone.
pub(in crate::pgwire) async fn view_renamed(database: &Arc<Database>, tx: Option<TxId>, from: &str, to: &str) -> Result<(), String> {
    use crate::auth::quote;
    for table in [TABLE, HELD] {
        if database.has_table(table) {
            let name = quote(&as_stored(database, "whole", from, tx).await);
            dp::run(database, &format!("UPDATE {table} SET whole = {} WHERE whole = {name}", quote(to)), tx).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_statements_are_read() {
        let Some(Ok(Statement::Create { name, body, rule, if_not_exists })) =
            parse("create settling table if not exists Carts (id bigint primary key, note text default '(') settle when (status = ')' and (not open))")
        else {
            panic!("not read")
        };
        assert_eq!((name.as_str(), if_not_exists), ("carts", true));
        assert_eq!(body, "(id bigint primary key, note text default '(')");
        assert_eq!(rule, "status = ')' and (not open)");
        assert!(matches!(parse("ALTER SETTLING TABLE c SETTLE WHEN (done)"), Some(Ok(Statement::Alter { .. }))));
        assert!(matches!(parse("SETTLE TABLE public.c;"), Some(Ok(Statement::Settle { name })) if name == "c"));
        assert!(
            matches!(parse("unsettle table public.c where (id = 1);"), Some(Ok(Statement::Unsettle { name, condition })) if name == "c" && condition == "id = 1")
        );
        assert!(matches!(parse("DROP SETTLING TABLE IF EXISTS c"), Some(Ok(Statement::Drop { if_exists: true, .. }))));
        for bad in [
            "CREATE SETTLING TABLE c (id int)",
            "CREATE SETTLING TABLE c (id int) SETTLE WHEN ()",
            "CREATE SETTLING TABLE c (id int) SETTLE WHEN (a) extra",
            "SETTLE TABLE c now",
            "UNSETTLE TABLE c",
            "UNSETTLE TABLE c WHERE id = 1",
            "UNSETTLE TABLE c WHERE ()",
            "UNSETTLE TABLE c WHERE (a) OR (b)",
        ] {
            assert!(matches!(parse(bad), Some(Err(_))), "{bad}");
        }
        for other in ["CREATE TABLE c (id int, settle_when text)", "CREATE TABLE c (id int)", "DROP TABLE c", "SELECT 1", "ALTER TABLE c ADD COLUMN x int"] {
            assert!(parse(other).is_none(), "{other}");
        }
    }

    #[test]
    fn a_dumps_rule_is_read() {
        let read = |sql: &str| match parse(sql) {
            Some(Ok(Statement::Carried { name, create, rule, settled, whole, .. })) => [name, create, rule, settled, whole],
            Some(Err((code, message))) => panic!("{sql}: {code} {message}"),
            _ => panic!("{sql}: not read"),
        };
        assert_eq!(
            read("CREATE TABLE public.carts (\n    id integer,\n    note text\n)\nWITH (settle_when='note = ''it''''s'' OR at < now()');"),
            [
                "carts",
                "CREATE TABLE public.carts (\n    id integer,\n    note text\n);",
                "note = 'it''s' OR at < now()",
                "carts_settled",
                "carts_all"
            ]
        );
        assert_eq!(
            read("CREATE TABLE c (id int) USING heap WITH (fillfactor=70, settle_when=done, settled_table=\"Old\", whole_view='every') TABLESPACE x"),
            ["c", "CREATE TABLE c (id int) USING heap WITH (fillfactor=70) TABLESPACE x", "done", "Old", "every"]
        );
        assert_eq!(read("CREATE TABLE c (d int) WITH (settle_when = $$d = 1 -- one\n$$)")[2], "d = 1");
        assert_eq!(read(r"CREATE TABLE c (d text) WITH (settle_when = E'd = \'x\'')")[2], "d = 'x'");
        for bad in [
            "settle_when",
            "settle_when = ''",
            "settle_when = 'a) OR (b'",
            "settle_when = 'a; DROP TABLE c'",
            "settle_when = 'a = ''b'",
            "settle_when = 'a', settle_when = 'b'",
            "settle_when = 'a', settled_table = c",
            "settle_when = 'a', settled_table = d, whole_view = d",
        ] {
            assert!(matches!(parse(&format!("CREATE TABLE c (a bool) WITH ({bad})")), Some(Err(_))), "{bad}");
        }
        for other in [
            "CREATE TABLE c (a int) PARTITION BY RANGE (a) WITH (settle_when = 'a')",
            "CREATE TABLE c (a int) WITH (settle_when = 'a') AS SELECT 1",
            "CREATE TEMP TABLE c (a int) WITH (settle_when = 'a')",
        ] {
            assert!(parse(other).is_none(), "{other}");
        }
    }

    #[test]
    fn the_time_of_a_move_is_one_instant() {
        let at = "2026-12-18 10:00:00+00";
        assert_eq!(
            at_instant("created_at < now() - INTERVAL '72 hours' OR note = 'now()' OR t.now", at),
            "created_at < '2026-12-18 10:00:00+00'::timestamptz - INTERVAL '72 hours' OR note = 'now()' OR t.now"
        );
        assert_eq!(at_instant("x < CURRENT_TIMESTAMP AND y < Now ( )", at), format!("x < '{at}'::timestamptz AND y < '{at}'::timestamptz"));
        assert_eq!(at_instant("done AND NOT open", at), "done AND NOT open");
        assert_eq!(instant(1_797_588_000_123_456), "2026-12-18 10:00:00.123456+00");
    }
}

//! Settling tables: one declaration, two tables, and rows that move from
//! the one that changes to the one that does not.
//!
//! ```text
//! CREATE SETTLING TABLE carts (id BIGINT PRIMARY KEY, status TEXT, open BOOLEAN, created_at TIMESTAMPTZ)
//!     SETTLE WHEN (status = 'submitted' AND NOT open OR created_at < now() - INTERVAL '72 hours')
//! ALTER SETTLING TABLE carts SETTLE WHEN (…)
//! SETTLE TABLE carts            -- now; the background job does it every pass
//! DROP SETTLING TABLE carts
//! ```
//!
//! `carts` is a row table as declared: keys, indexes, updates. Beside it
//! are `carts_settled`, a column-only table of the same columns, and
//! `carts_all`, a view of both. A row for which the rule holds is moved
//! from `carts` to `carts_settled` by one transaction (the analytics job's
//! pass, or `SETTLE TABLE`): a snapshot sees it on one side or the other,
//! never both and never neither. A settled row is no longer changed: its
//! table takes no `UPDATE`.
//!
//! The rule is any condition over the table's columns. `now()` in it is
//! the time of the move, the same for every row of one move.
//!
//! What is not carried to the settled side: keys (a settled row's id may be
//! given to a new row) and JSON columns (a table with one is refused). A
//! column added to the table is added to the settled side by the next move.

use super::analytics::Own;
use super::*;

/// The settling tables of a database: each one's name, its rule, and the
/// names of the table its settled rows are in and of the view of both.
pub(crate) const TABLE: &str = "__rdb_settling";
const TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_settling (tbl TEXT PRIMARY KEY, rule TEXT NOT NULL, settled TEXT NOT NULL, whole TEXT NOT NULL)";

const USAGE: &str = "CREATE SETTLING TABLE name (columns) SETTLE WHEN (condition); ALTER SETTLING TABLE name SETTLE WHEN (condition); \
                     SETTLE TABLE name; DROP SETTLING TABLE [IF EXISTS] name";

pub(crate) enum Statement {
    Create { name: String, body: String, rule: String, if_not_exists: bool },
    Alter { name: String, rule: String },
    Settle { name: String },
    Drop { name: String, if_exists: bool },
}

fn syntax(message: impl Into<String>) -> Failure {
    refuse("42601", message)
}

/// The statement `sql` is, when it is one of these.
pub(crate) fn parse(sql: &str) -> Option<Result<Statement, Failure>> {
    let head = sql.trim_start();
    let first = head.split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or_default().to_ascii_uppercase();
    if !matches!(first.as_str(), "CREATE" | "ALTER" | "DROP" | "SETTLE") {
        return None;
    }
    let (tokens, spans) = lock_set::tokens_spanned(sql);
    let tokens: Vec<_> = tokens.iter().zip(&spans).filter(|(t, _)| **t != Tok::Punct(';')).collect();
    let kw = |i: usize, word: &str| matches!(tokens.get(i), Some((Tok::Word { text, quoted: false }, _)) if text.eq_ignore_ascii_case(word));
    let settle = first == "SETTLE";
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
    // `SETTLE WHEN (condition)` from `i` to the statement's end: the condition.
    let rule = |i: usize| -> Option<String> {
        if !(kw(i, "SETTLE") && kw(i + 1, "WHEN") && matches!(tokens.get(i + 2), Some((Tok::Punct('('), _)))) {
            return None;
        }
        let close = closing(i + 2).filter(|close| *close + 1 == tokens.len())?;
        let text = sql[tokens[i + 2].1.end..tokens[close].1.start].trim();
        (!text.is_empty()).then(|| text.to_string())
    };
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
        _ if i != tokens.len() => return bad(),
        "DROP" => Statement::Drop { name, if_exists: flag },
        _ => Statement::Settle { name },
    }))
}

pub(in crate::pgwire) async fn statement<S>(database: &Arc<Database>, state: &mut SessionState, stream: &mut S, stmt: &str) -> io::Result<Option<()>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let Some(parsed) = parse(stmt) else { return Ok(None) };
    match work(database, state, parsed).await? {
        Ok(tag) => send_command_complete(stream, &tag).await,
        Err((code, message)) if state.transaction.is_some() => fail_statement(state, stream, &code, &message).await,
        Err((code, message)) => refuse_message(&mut state.error_in_batch, stream, &code, &message).await,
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
                Statement::Alter { name, .. } | Statement::Drop { name, .. } => format!("DROP TABLE {}", quote_ident(name)),
                Statement::Settle { name } => format!("DELETE FROM {}", quote_ident(name)),
            };
            let known = match &statement {
                Statement::Create { .. } => true,
                Statement::Alter { name, .. } | Statement::Drop { name, .. } | Statement::Settle { name } => database.has_table(name),
            };
            if known && let Some((code, message)) = privilege_statements::check(database, state, &probe).await {
                return Ok(Err((code.to_string(), message)));
            }
            // Its table is made by a step of its own, which asks nothing: of
            // the defaults its columns' domains bring either.
            if matches!(statement, Statement::Create { .. }) {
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
            if state.transaction.is_some() {
                return Ok(Err(refuse("25001", "SETTLE TABLE cannot run inside a transaction block: the move is a transaction of its own")));
            }
            return Ok(match entry(database, name, None).await {
                Ok(Some(_)) => move_rows(database, name).await.map(|n| format!("SETTLE {n}")),
                Ok(None) => Err(not_settling(name)),
                Err(e) => Err(e),
            });
        }
        let own_block = match begin_own(database, state).await? {
            Ok(own) => own,
            Err(failure) => return Ok(Err(failure)),
        };
        let mut result = match statement {
            Statement::Create { name, body, rule, if_not_exists } => create(database, state, &name, &body, &rule, if_not_exists).await?,
            Statement::Alter { name, rule } => alter(database, state, &name, &rule).await?,
            Statement::Drop { name, if_exists } => drop_table(database, state, &name, if_exists).await?,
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
}

async fn entry(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> Result<Option<Entry>, Failure> {
    if !database.has_table(TABLE) {
        return Ok(None);
    }
    let sql = format!("SELECT rule, settled, whole FROM {TABLE} WHERE tbl = {}", crate::auth::quote(name));
    let mut rows = dp::rows(database, &sql, tx).await.map_err(engine)?;
    Ok(rows.pop().and_then(|row| {
        let mut row = row.into_iter();
        Some(Entry { rule: row.next()?, settled: row.next()?, whole: row.next()? })
    }))
}

impl Entry {
    /// The name the view of both was made under.
    fn made_whole(&self) -> String {
        self.settled.strip_suffix("_settled").map_or_else(|| self.whole.clone(), |table| format!("{table}_all"))
    }

    /// Whether the settled side of `name` was dropped, or given another name,
    /// since the two were made ([`after_table_ddl`] marks it): a view of
    /// both proves nothing then.
    fn is_marked(&self, name: &str) -> bool {
        self.whole == name || self.whole != self.made_whole()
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
async fn check_side(database: &Arc<Database>, name: &str, found: &Entry) -> Result<(), Failure> {
    use crate::core::rql::privileges;
    let acl = privileges::load_shared(database, None).await.map_err(engine)?;
    if is_its_side(database, &acl, name, found, None).await? {
        return Ok(());
    }
    if let Some(owner) = privileges::owner_of(&acl, &found.settled)
        && crate::auth::lookup_role_in(database, owner, None).await.is_some_and(|r| r.is_superuser)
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

/// The columns of `name` as a table of its own declares them, and their
/// names alone.
fn columns_of(database: &Database, name: &str) -> Result<(Vec<String>, Vec<String>), Failure> {
    let Some(view) = database.schema_view(name) else {
        return Err(refuse("42P01", format!("relation \"{name}\" does not exist")));
    };
    let schema = view.schema().clone();
    drop(view);
    let mut declared = Vec::new();
    let mut names = Vec::new();
    for f in visible_fields(&schema) {
        let ty = crate::core::introspect::declared_type(&f, &schema);
        if ty.to_ascii_uppercase().starts_with("JSON") {
            return Err(refuse(
                "0A000",
                format!("column \"{}\" of \"{name}\" is {ty}: a settling table has no JSON column, for its settled rows are kept in columns", f.name),
            ));
        }
        declared.push(format!("{} {ty}", quote_ident(&f.name)));
        names.push(quote_ident(&f.name));
    }
    Ok((declared, names))
}

fn view_of(name: &str, settled: &str, whole: &str, names: &[String]) -> String {
    format!("CREATE VIEW {} AS {}", quote_ident(whole), query_of_both(name, settled, names))
}

fn query_of_both(name: &str, settled: &str, names: &[String]) -> String {
    let names = names.join(", ");
    format!("SELECT {names} FROM {} UNION ALL SELECT {names} FROM {}", quote_ident(name), quote_ident(settled))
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
    tri!(run_plain(database, state, &format!("CREATE TABLE {} {body}", quote_ident(name)), true).await?);
    // All three are the role's that made them, as a table of its `CREATE
    // TABLE` is: with no owner, only a superuser could use any of them. Each
    // table's as it is made: the rule is asked of the one, and the view made
    // of both, with the role's right to read them.
    privilege_statements::record_owner(database, state, name).await;
    let (declared, names) = tri!(columns_of(database, name));
    tri!(check_rule(database, state, name, rule).await?);
    let make = format!("CREATE TABLE {} ({}) USING column_only", quote_ident(&settled), declared.join(", "));
    tri!(run_plain(database, state, &make, true).await?);
    privilege_statements::record_owner(database, state, &settled).await;
    tri!(run_plain(database, state, &view_of(name, &settled, &whole, &names), true).await?);
    if !database.has_table(TABLE) {
        // A statement of its own: an empty table outliving a rolled-back
        // block holds nothing.
        tri!(dp::run(database, TABLE_DDL, None).await.map_err(engine));
    }
    let quote = crate::auth::quote;
    let row = format!("INSERT INTO {TABLE} (tbl, rule, settled, whole) VALUES ({}, {}, {}, {})", quote(name), quote(rule), quote(&settled), quote(&whole));
    tri!(dp::run(database, &row, Some(tx)).await.map_err(engine));
    privilege_statements::record_owner(database, state, &whole).await;
    Ok(Ok("CREATE TABLE".to_string()))
}

async fn alter(database: &Arc<Database>, state: &mut SessionState, name: &str, rule: &str) -> io::Result<Result<String, Failure>> {
    let Some(tx) = state.current_tx() else { return Ok(Err(engine("no transaction to change the table in".to_string()))) };
    if tri!(entry(database, name, Some(tx)).await).is_none() {
        return Ok(Err(not_settling(name)));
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
    let sql = format!("DELETE FROM {TABLE} WHERE tbl = {}", crate::auth::quote(name));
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
/// view of both made again over them.
async fn align(database: &Arc<Database>, own: &mut Own, name: &str, found: &Entry) -> Result<Vec<String>, Failure> {
    let (declared, names) = columns_of(database, name)?;
    let (_, has) = columns_of(database, &found.settled)?;
    let mut added = false;
    for (column, name) in declared.iter().zip(&names) {
        if !has.contains(name) {
            own.run(&format!("ALTER TABLE {} ADD COLUMN {column}", quote_ident(&found.settled))).await?;
            added = true;
        }
    }
    if added || has.iter().any(|h| !names.contains(h)) {
        // The view names the columns it was made over.
        use crate::core::rql::privileges;
        let tx = own.state.current_tx();
        let marked = found.is_marked(name);
        let whole = &if marked { found.made_whole() } else { found.whole.clone() };
        let shown = database.schema_view(whole).map(|v| visible_fields(v.schema()).iter().map(|f| quote_ident(&f.name)).collect::<Vec<_>>());
        // (One of the name that is not over the table is not its view. One
        // its owner made again is when it shows what this one did: another
        // query of theirs is not written over.)
        let its = if marked {
            let acl = privileges::load(database, tx).await.map_err(engine)?;
            let plain = |sql: &str| sql.replace(|c: char| c == '"' || c.is_whitespace(), "").to_lowercase();
            let was = plain(&query_of_both(name, &found.settled, &has));
            view_of_both(database, &acl, name, found, tx).await?.is_some_and(|v| plain(&v.definition) == was)
        } else {
            match crate::core::rql::views::lookup(database, whole, tx).await.map_err(engine)? {
                Some(view) => reads(&view, name),
                None => shown.is_none(),
            }
        };
        if its && shown.as_ref() != Some(&names) {
            // The same view still: its owner and its grants stay.
            let mut kept = privileges::load(database, tx).await.map_err(engine)?;
            kept.retain(|r| r.relation == *whole);
            own.run(&format!("DROP VIEW IF EXISTS {}", quote_ident(whole))).await?;
            own.run(&view_of(name, &found.settled, whole, &names)).await?;
            if !kept.is_empty() {
                // (The job's, which has just made it.)
                privileges::delete_where(database, &format!("relation = {}", crate::auth::quote(whole)), tx).await.map_err(engine)?;
                for row in &kept {
                    privileges::put(database, row, tx).await.map_err(engine)?;
                }
            }
        }
    }
    Ok(names)
}

/// Moves the rows of settling table `name` for which its rule holds to its
/// settled side, as one transaction: how many.
pub(crate) async fn move_rows(database: &Arc<Database>, name: &str) -> Result<u64, Failure> {
    let Some(found) = entry(database, name, None).await? else { return Ok(0) };
    if !database.has_table(name) || !database.has_table(&found.settled) {
        return Ok(0);
    }
    // Rows its policies guard are not moved to where none does.
    let acl = crate::core::rql::privileges::load_shared(database, None).await.map_err(engine)?;
    let guarded = |table: &str| crate::core::rql::policies::rls_state(&acl, table).0;
    if guarded(name) && !guarded(&found.settled) {
        return Err(refuse(
            "0A000",
            format!("the rows of \"{name}\" are not settled: it has row-level security and \"{}\" does not", found.settled),
        ));
    }
    let table = quote_ident(name);
    let count = |rule: &str| format!("SELECT count(*)::text FROM {table} WHERE ({rule})");
    let counted = |rows: Vec<Vec<String>>| rows.first().and_then(|r| r.first()).and_then(|n| n.parse::<u64>().ok()).unwrap_or(0);
    // Nothing to move, most times: asked without a lock.
    if counted(dp::rows(database, &count(&found.rule), None).await.map_err(engine)?) == 0 {
        return Ok(0);
    }
    let mut own = Own::new(database, "rdb_analytics");
    own.state.partition_internal = true;
    own.run("BEGIN").await?;
    let moved = move_in(database, &mut own, name, &found, &count, &counted).await;
    match moved {
        Ok(n) if n > 0 => {
            if let Err(e) = own.run("COMMIT").await {
                own.rollback().await;
                return Err(e);
            }
            // Few rows wait in the settled side's row files until there
            // are enough of them for a row group.
            analytics::move_waiting_soon(database.clone(), found.settled.clone());
            Ok(n)
        }
        Ok(_) => {
            own.rollback().await;
            Ok(0)
        }
        Err(e) => {
            own.rollback().await;
            Err(e)
        }
    }
}

async fn move_in(
    database: &Arc<Database>,
    own: &mut Own,
    name: &str,
    found: &Entry,
    count: &impl Fn(&str) -> String,
    counted: &impl Fn(Vec<Vec<String>>) -> u64,
) -> Result<u64, Failure> {
    let Some(tx) = own.state.current_tx() else { return Err(engine("no transaction to move rows in".to_string())) };
    // Before the side is given a column, and again once the move has it locked.
    check_side(database, name, found).await?;
    let names = align(database, own, name, found).await?.join(", ");
    // No row comes, goes or changes between what is written and what is
    // deleted; readers go on.
    own.run(&format!("LOCK TABLE {} IN EXCLUSIVE MODE", quote_ident(name))).await?;
    let now = &instant(crate::core::rql::analytics::now());
    let rule = at_instant(&found.rule, now);
    let rows = counted(dp::rows(database, &count(&rule), Some(tx)).await.map_err(engine)?);
    if rows == 0 {
        return Ok(0);
    }
    let before = format!("SELECT count(*)::text FROM {}", quote_ident(&found.settled));
    let had = counted(dp::rows(database, &before, Some(tx)).await.map_err(engine)?);
    // As the table's owner, no superuser unless it is one: these fire the
    // triggers of either side, whose bodies are a client's.
    let acl = crate::core::rql::privileges::load_shared(database, None).await.map_err(engine)?;
    let mut job = None;
    if let Some(owner) = crate::core::rql::privileges::owner_of(&acl, name) {
        let superuser = crate::auth::lookup_role_in(database, owner, None).await.is_some_and(|r| r.is_superuser);
        let as_owner = Principal { name: owner.to_string(), superuser, authenticated: true };
        // The two statements were asked for with the move, over every row of
        // the table: the settled side may be another's.
        use crate::core::rights::{DELETE, INSERT, READ, Rights};
        let rights = Rights::of(owner, own.state.temp_session);
        for (table, bits) in [(name, READ | DELETE), (found.settled.as_str(), READ | INSERT)] {
            rights.note(table, bits);
            rights.note_free(table);
        }
        own.state.rights = Some(rights);
        job = Some(std::mem::replace(&mut own.state.principal, as_owner));
    }
    own.state.system_catalog = false;
    // (The job's still: a superuser's table runs its triggers' functions as
    // their owners.)
    own.state.fills = Some(String::new());
    let mut moved =
        own.run(&format!("INSERT INTO {} ({names}) SELECT {names} FROM {} WHERE ({rule})", quote_ident(&found.settled), quote_ident(name))).await;
    if moved.is_ok() {
        moved = own.run(&format!("DELETE FROM {} WHERE ({rule})", quote_ident(name))).await;
    }
    own.state.fills = None;
    own.state.system_catalog = true;
    if let Some(job) = job {
        own.state.principal = job;
        own.state.rights = None;
    }
    moved?;
    check_side(database, name, found).await?;
    // Each row on one side: as many came as were asked for, and none is left.
    let left = counted(dp::rows(database, &count(&rule), Some(tx)).await.map_err(engine)?);
    let has = counted(dp::rows(database, &before, Some(tx)).await.map_err(engine)?);
    if left != 0 || has != had + rows {
        return Err(refuse(
            "40001",
            format!("could not serialize access: {rows} rows of \"{name}\" were to settle, {} arrived and {left} stayed", has.saturating_sub(had)),
        ));
    }
    Ok(rows)
}

/// One pass over the database's settling tables: each one's rows moved.
pub(super) async fn pass(database: &Arc<Database>) {
    if !database.has_table(TABLE) {
        return;
    }
    let Ok(tables) = dp::rows(database, &format!("SELECT tbl FROM {TABLE} ORDER BY tbl"), None).await else { return };
    for name in tables.into_iter().filter_map(|row| row.into_iter().next()) {
        let started = std::time::Instant::now();
        let moved = move_rows(database, &name).await;
        if let Ok(n) = &moved
            && *n > 0
        {
            log::info!("settling: moved {n} rows of {name} to its settled side");
        }
        analytics::note(database.id, &name, "settle", started, moved.map_err(|(_, e)| e));
    }
}

/// The catalogue after a table was dropped or renamed: a dropped settling
/// table is one no longer (what was beside it stays, for `DROP TABLE` to
/// take), a renamed one keeps its rule. One whose settled side was dropped or
/// renamed is marked ([`Entry::is_marked`]): the table's own name stands for
/// that of the view of both, so that no view made later under the name is
/// taken for it ([`is_its_side`]). The mark follows the table's name: another
/// role's table may have the old one. (A name is one table's in any case:
/// no `"Carts"` is made beside `carts`.)
pub(super) async fn after_table_ddl(database: &Arc<Database>, tx: Option<TxId>, ddl: &crate::core::rql::views::TableDdl) {
    use crate::auth::quote;
    use crate::core::rql::views::TableDdl;
    if !database.has_table(TABLE) {
        return;
    }
    let statements: Vec<String> = match ddl {
        TableDdl::Drop { names, .. } => names
            .iter()
            .map(|n| quote(&n.to_ascii_lowercase()))
            .flat_map(|n| [format!("DELETE FROM {TABLE} WHERE lower(tbl) = {n}"), format!("UPDATE {TABLE} SET whole = tbl WHERE lower(settled) = {n}")])
            .collect(),
        TableDdl::Alter { name, rename_to: Some(to) } => {
            let (from, to) = (quote(&name.to_ascii_lowercase()), quote(to));
            vec![
                format!("UPDATE {TABLE} SET whole = {to} WHERE lower(tbl) = {from} AND lower(whole) = {from}"),
                format!("UPDATE {TABLE} SET tbl = {to} WHERE lower(tbl) = {from}"),
                format!("UPDATE {TABLE} SET whole = tbl WHERE lower(settled) = {from}"),
            ]
        }
        _ => Vec::new(),
    };
    for sql in statements {
        if let Err(e) = dp::run(database, &sql, tx).await {
            crate::core::notice::push("WARNING", "01000", format!("the settling tables' catalogue did not follow the statement: {e}"));
        }
    }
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
        assert!(matches!(parse("DROP SETTLING TABLE IF EXISTS c"), Some(Ok(Statement::Drop { if_exists: true, .. }))));
        for bad in [
            "CREATE SETTLING TABLE c (id int)",
            "CREATE SETTLING TABLE c (id int) SETTLE WHEN ()",
            "CREATE SETTLING TABLE c (id int) SETTLE WHEN (a) extra",
            "SETTLE TABLE c now",
        ] {
            assert!(matches!(parse(bad), Some(Err(_))), "{bad}");
        }
        for other in ["CREATE TABLE c (id int)", "DROP TABLE c", "SELECT 1", "ALTER TABLE c ADD COLUMN x int"] {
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

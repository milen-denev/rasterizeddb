//! Row-level security (roles plan R3): `CREATE/ALTER/DROP POLICY`, `ALTER
//! TABLE … ENABLE/DISABLE/FORCE/NO FORCE ROW LEVEL SECURITY`, and the
//! predicates a statement is given for the tables that have it.
//!
//! Policies are rows of [`POLICY_TABLE`]. Whether a table has RLS on (and
//! forced) is a marker in the ACL (`RLS`, `RLS FORCE` on the table's key,
//! held by no role), so a statement that touches no such table pays one
//! read of the cached ACL and nothing else.
//!
//! As in PostgreSQL: a table with RLS on and no policy for the command
//! shows a role nothing and lets it write nothing. Permissive policies are
//! ORed, restrictive ones ANDed onto them. Its owner is exempt unless the
//! table is forced, as are superusers and roles with BYPASSRLS. A policy
//! without `WITH CHECK` checks new rows with its `USING`.
//!
//! The predicates go in before the scan (`apply`): a read of the table
//! becomes a read of `(SELECT * FROM t WHERE …)`, and an UPDATE's or a
//! DELETE's own WHERE gains the predicate, so the prefilter and the indexes
//! still serve it. New rows are checked as they are stored, by the
//! row-at-a-time write path (`trigger_exec`), so a default is seen filled.
//!
//! A policy names relations of the database, never what the statement it is
//! put into calls by the same name: a `WITH` item of such a name is given
//! another (`renamed_items`), and the session's temporary tables of one are
//! out of the way while the rows are written (`Applied::names`). What it
//! calls and reads is resolved, and the querying role's privileges on it
//! asked, by [`context`].

use super::privileges::{self, AclRow};
use crate::core::database::Database;
use crate::core::mvcc::TxId;
use crate::core::rql::view_marks::Who;
use rclite::Arc;

pub const POLICY_TABLE: &str = "__rdb_policy";

const POLICY_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS __rdb_policy (\
     id TEXT NOT NULL, \
     tbl TEXT NOT NULL, \
     name TEXT NOT NULL, \
     command TEXT NOT NULL, \
     permissive BOOL NOT NULL, \
     roles TEXT NOT NULL, \
     using_expr TEXT, \
     check_expr TEXT)";

/// The ACL markers on a table's key: RLS on, and on for its owner too.
pub const RLS: &str = "RLS";
pub const RLS_FORCE: &str = "RLS FORCE";

pub type Refusal = (&'static str, String);

/// One policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Policy {
    pub table: String,
    pub name: String,
    /// `ALL`, `SELECT`, `INSERT`, `UPDATE` or `DELETE`.
    pub command: String,
    pub permissive: bool,
    /// The roles it applies to; `public` for all.
    pub roles: Vec<String>,
    pub using: Option<String>,
    pub check: Option<String>,
}

/// A policy statement, parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyStatement {
    Create(Policy),
    /// `ALTER POLICY name ON t …`: what it changes, `None` where it says
    /// nothing; `rename` for `RENAME TO`.
    Alter { table: String, name: String, rename: Option<String>, roles: Option<Vec<String>>, using: Option<String>, check: Option<String> },
    Drop { table: String, name: String, if_exists: bool },
    /// `ALTER TABLE t ENABLE|DISABLE|FORCE|NO FORCE ROW LEVEL SECURITY`.
    Toggle { table: String, marker: &'static str, on: bool },
}

fn ident(word: &str) -> String {
    let w = word.trim().trim_end_matches(';');
    let w = crate::core::sql_scan::last_name_segment(w);
    if w.starts_with('"') && w.ends_with('"') && w.len() > 1 {
        w[1..w.len() - 1].replace("\"\"", "\"")
    } else {
        w.to_ascii_lowercase()
    }
}

/// The parenthesised expression starting at `text` (after its keyword):
/// its inside and the rest after it.
fn paren_expr(text: &str) -> Option<(String, &str)> {
    let t = text.trim_start();
    if !t.starts_with('(') {
        return None;
    }
    let close = crate::core::sql_scan::matching_close(t, 0)?;
    Some((t[1..close].trim().to_string(), &t[close + 1..]))
}

/// The word at the start of `text` and what follows it.
fn next_word(text: &str) -> (&str, &str) {
    let t = text.trim_start();
    let end = if t.starts_with('"') {
        t[1..].find('"').map_or(t.len(), |e| e + 2)
    } else {
        t.find(|c: char| c.is_whitespace() || c == '(' || c == ',').unwrap_or(t.len())
    };
    (&t[..end], &t[end..])
}

fn starts_kw(text: &str, kw: &str) -> Option<usize> {
    let t = text.trim_start();
    let skipped = text.len() - t.len();
    (t.len() >= kw.len() && t[..kw.len()].eq_ignore_ascii_case(kw) && t[kw.len()..].starts_with(|c: char| c.is_whitespace() || c == '(') || t.len() == kw.len() && t.eq_ignore_ascii_case(kw))
        .then_some(skipped + kw.len())
}

/// The clauses after `ON t` of CREATE or ALTER POLICY.
#[derive(Default)]
struct Clauses {
    permissive: Option<bool>,
    command: Option<String>,
    roles: Option<Vec<String>>,
    using: Option<String>,
    check: Option<String>,
    rename: Option<String>,
}

fn clauses(mut rest: &str) -> Result<Clauses, Refusal> {
    let mut c = Clauses::default();
    let syntax = |what: &str| ("42601", format!("syntax error in POLICY at {what}"));
    loop {
        let t = rest.trim_start();
        if t.is_empty() || t == ";" {
            return Ok(c);
        }
        if let Some(n) = starts_kw(t, "AS") {
            let (w, after) = next_word(&t[n..]);
            c.permissive = Some(match w.to_ascii_uppercase().as_str() {
                "PERMISSIVE" => true,
                "RESTRICTIVE" => false,
                _ => return Err(syntax(w)),
            });
            rest = after;
        } else if let Some(n) = starts_kw(t, "FOR") {
            let (w, after) = next_word(&t[n..]);
            let w = w.to_ascii_uppercase();
            if !matches!(w.as_str(), "ALL" | "SELECT" | "INSERT" | "UPDATE" | "DELETE") {
                return Err(syntax(&w));
            }
            c.command = Some(w);
            rest = after;
        } else if let Some(n) = starts_kw(t, "TO") {
            let mut after = &t[n..];
            let mut roles = Vec::new();
            loop {
                let (w, more) = next_word(after);
                if w.is_empty() {
                    return Err(syntax("TO"));
                }
                let role = match w.to_ascii_uppercase().as_str() {
                    "PUBLIC" => "public".to_string(),
                    _ => ident(w),
                };
                roles.push(role);
                let more_t = more.trim_start();
                if let Some(m) = more_t.strip_prefix(',') {
                    after = m;
                } else {
                    after = more;
                    break;
                }
            }
            c.roles = Some(roles);
            rest = after;
        } else if let Some(n) = starts_kw(t, "USING") {
            let (expr, after) = paren_expr(&t[n..]).ok_or_else(|| syntax("USING"))?;
            c.using = Some(expr);
            rest = after;
        } else if let Some(n) = starts_kw(t, "WITH") {
            let after = &t[n..];
            let Some(m) = starts_kw(after, "CHECK") else {
                return Err(syntax("WITH"));
            };
            let (expr, after) = paren_expr(&after[m..]).ok_or_else(|| syntax("WITH CHECK"))?;
            c.check = Some(expr);
            rest = after;
        } else if let Some(n) = starts_kw(t, "RENAME") {
            let after = &t[n..];
            let Some(m) = starts_kw(after, "TO") else {
                return Err(syntax("RENAME"));
            };
            let (w, after) = next_word(&after[m..]);
            c.rename = Some(ident(w));
            rest = after;
        } else {
            return Err(syntax(t.split_whitespace().next().unwrap_or(t)));
        }
    }
}

/// Parses a policy statement, or `None` for any other statement.
pub fn parse_policy_statement(sql: &str) -> Option<Result<PolicyStatement, Refusal>> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    // Asked of every statement, whose words may be millions: the first one
    // says whether it can be one of these.
    let first = text.split_whitespace().next()?;
    if !["CREATE", "ALTER", "DROP"].iter().any(|w| first.eq_ignore_ascii_case(w)) {
        return None;
    }
    let upper = text.to_ascii_uppercase();
    let words: Vec<&str> = upper.split_whitespace().collect();
    // ALTER TABLE t … ROW LEVEL SECURITY
    if words.len() >= 6 && words[0] == "ALTER" && words[1] == "TABLE" && upper.ends_with("ROW LEVEL SECURITY") {
        let mut at = 2;
        if words.get(2) == Some(&"IF") {
            at = 4;
        }
        if words.get(at) == Some(&"ONLY") {
            at += 1;
        }
        let table = ident(text.split_whitespace().nth(at)?);
        let action: Vec<&str> = words[at + 1..words.len() - 3].to_vec();
        let (marker, on) = match action.as_slice() {
            ["ENABLE"] => (RLS, true),
            ["DISABLE"] => (RLS, false),
            ["FORCE"] => (RLS_FORCE, true),
            ["NO", "FORCE"] => (RLS_FORCE, false),
            _ => return None,
        };
        return Some(Ok(PolicyStatement::Toggle { table, marker, on }));
    }
    let verb = *words.first()?;
    if words.get(1) != Some(&"POLICY") || !matches!(verb, "CREATE" | "ALTER" | "DROP") {
        return None;
    }
    let body = text.splitn(3, char::is_whitespace).nth(2)?.trim_start();
    Some((|| {
        let mut body = body;
        let mut if_exists = false;
        if verb == "DROP"
            && let Some(n) = starts_kw(body, "IF")
            && let Some(m) = starts_kw(&body[n..], "EXISTS")
        {
            if_exists = true;
            body = &body[n + m..];
        }
        let (name, rest) = next_word(body);
        let name = ident(name);
        let Some(n) = starts_kw(rest, "ON") else {
            return Err(("42601", "POLICY needs ON table".to_string()));
        };
        let (table, rest) = next_word(&rest[n..]);
        let table = ident(table);
        match verb {
            "DROP" => {
                let r = rest.trim().to_ascii_uppercase();
                if !(r.is_empty() || r == "CASCADE" || r == "RESTRICT") {
                    return Err(("42601", format!("syntax error in DROP POLICY at {r}")));
                }
                Ok(PolicyStatement::Drop { table, name, if_exists })
            }
            "CREATE" => {
                let c = clauses(rest)?;
                if c.rename.is_some() {
                    return Err(("42601", "CREATE POLICY takes no RENAME".to_string()));
                }
                let command = c.command.unwrap_or_else(|| "ALL".to_string());
                if command == "INSERT" && c.using.is_some() {
                    return Err(("42601", "only WITH CHECK expression allowed for INSERT".to_string()));
                }
                if matches!(command.as_str(), "SELECT" | "DELETE") && c.check.is_some() {
                    return Err(("42601", "WITH CHECK cannot be applied to SELECT or DELETE".to_string()));
                }
                Ok(PolicyStatement::Create(Policy {
                    table,
                    name,
                    command,
                    permissive: c.permissive.unwrap_or(true),
                    roles: c.roles.unwrap_or_else(|| vec!["public".to_string()]),
                    using: c.using,
                    check: c.check,
                }))
            }
            _ => {
                let c = clauses(rest)?;
                if c.permissive.is_some() || c.command.is_some() {
                    return Err(("42601", "ALTER POLICY cannot change AS or FOR: drop and create it again".to_string()));
                }
                Ok(PolicyStatement::Alter { table, name, rename: c.rename, roles: c.roles, using: c.using, check: c.check })
            }
        }
    })())
}

async fn run(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Vec<u8>, String> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let purpose = recognize_query_purpose(sql).ok_or_else(|| format!("could not parse: {sql}"))?;
    let response = match tx {
        Some(tx) => crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, executor::execute_in_txn(purpose, database.clone(), tx)).await,
        None => crate::core::rights::engine_step(crate::core::rights::Step::Catalogue, executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database.clone())).await,
    };
    if response.first() == Some(&3) {
        return Err(String::from_utf8_lossy(&response[1..]).to_string());
    }
    Ok(response)
}

fn opt_literal(value: &Option<String>) -> String {
    value.as_deref().map_or("NULL".to_string(), crate::auth::quote)
}

/// The policies `tx` sees, of `table` or of every table.
pub async fn load(database: &Arc<Database>, table: Option<&str>, tx: Option<TxId>) -> Result<Vec<Policy>, String> {
    if !database.has_table(POLICY_TABLE) {
        return Ok(Vec::new());
    }
    let filter = table.map(|t| format!(" WHERE tbl = {}", crate::auth::quote(t))).unwrap_or_default();
    let sql = format!("SELECT tbl, name, command, permissive, roles, using_expr, check_expr FROM {POLICY_TABLE}{filter}");
    let response = Box::pin(privileges::as_of_now(database, tx, run(database, &sql, tx))).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let text = |i: usize| {
                row.columns.get(i).and_then(|c| {
                    (c.column_type != crate::core::db_type::DbType::NULL).then(|| String::from_utf8_lossy(c.data.into_slice()).into_owned())
                })
            };
            Policy {
                table: text(0).unwrap_or_default(),
                name: text(1).unwrap_or_default(),
                command: text(2).unwrap_or_default(),
                permissive: row.columns.get(3).is_some_and(|c| c.data.into_slice().first().copied().unwrap_or(0) != 0),
                roles: text(4).unwrap_or_default().split(',').filter(|r| !r.is_empty()).map(str::to_string).collect(),
                using: text(5),
                check: text(6),
            }
        })
        .collect())
}

/// Writes `policy`, replacing one of its table and name.
pub async fn store(database: &Arc<Database>, policy: &Policy, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    for expression in [&policy.using, &policy.check].into_iter().flatten() {
        database.may_keep_calls(expression)?;
    }
    if !database.has_table(POLICY_TABLE) {
        crate::core::rql::user_types::there_now(database, POLICY_TABLE, run(database, POLICY_TABLE_DDL, None).await)?;
    }
    let id = format!("{}\u{1}{}", policy.table, policy.name);
    run(database, &format!("DELETE FROM {POLICY_TABLE} WHERE id = {}", quote(&id)), tx).await?;
    let sql = format!(
        "INSERT INTO {POLICY_TABLE} (id, tbl, name, command, permissive, roles, using_expr, check_expr) VALUES ({}, {}, {}, {}, {}, {}, {}, {})",
        quote(&id),
        quote(&policy.table),
        quote(&policy.name),
        quote(&policy.command),
        policy.permissive,
        quote(&policy.roles.join(",")),
        opt_literal(&policy.using),
        opt_literal(&policy.check),
    );
    run(database, &sql, tx).await?;
    note_change(database);
    Ok(())
}

/// Removes the policy `name` of `table`, or every policy of `table` for
/// `None` (the table was dropped).
pub async fn remove(database: &Arc<Database>, table: &str, name: Option<&str>, tx: Option<TxId>) -> Result<(), String> {
    use crate::auth::quote;
    if !database.has_table(POLICY_TABLE) {
        return Ok(());
    }
    let filter = match name {
        Some(n) => format!("id = {}", quote(&format!("{table}\u{1}{n}"))),
        None => format!("tbl = {}", quote(table)),
    };
    run(database, &format!("DELETE FROM {POLICY_TABLE} WHERE {filter}"), tx).await?;
    note_change(database);
    Ok(())
}

/// Bumped by every policy change: a statement's rewrite for one generation
/// is not reused under another.
static GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn note_change(_database: &Database) {
    GENERATION.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// The policy generation, for a cache that keys on it.
pub fn generation() -> u64 {
    GENERATION.load(std::sync::atomic::Ordering::Relaxed)
}

/// Whether `table` has RLS on, and whether it is forced on its owner.
pub fn rls_state(rows: &[AclRow], table: &str) -> (bool, bool) {
    let on = rows.iter().any(|r| r.relation == table && r.privilege == RLS);
    let forced = rows.iter().any(|r| r.relation == table && r.privilege == RLS_FORCE);
    (on, forced)
}

/// Who a statement runs as, for the policies.
pub struct Actor<'a> {
    pub role: &'a str,
    pub superuser: bool,
}

/// Whether `role` has BYPASSRLS (`auth::RoleAttrs`).
fn bypasses(rows: &[AclRow], role: &str) -> bool {
    rows.iter().any(|r| r.relation == crate::auth::ROLE_ATTR_RELATION && r.grantee == role && r.privilege == "BYPASSRLS")
}

/// Whether `actor` is held to `table`'s policies.
fn held(rows: &[AclRow], actor: &Actor, table: &str) -> bool {
    let (on, forced) = rls_state(rows, table);
    if !on || actor.superuser || bypasses(rows, actor.role) {
        return false;
    }
    forced || !privileges::owns(rows, actor.role, table)
}

/// Whether `policy` is one of `command`'s for a role acting as `acting`.
fn applies(policy: &Policy, acting: &[String], command: &str) -> bool {
    (policy.command == "ALL" || policy.command == command) && policy.roles.iter().any(|r| r == "public" || acting.contains(r))
}

/// The predicate the policies of `command` give `actor` on its table, from
/// the USING or (`check`) the WITH CHECK of each, a policy's USING standing
/// in for a missing WITH CHECK. `FALSE` when no permissive one applies: one
/// without the expression asked for (only a WITH CHECK, for a read) admits
/// nothing, and a restrictive one without it takes nothing away.
fn predicate(policies: &[Policy], rows: &[AclRow], actor: &Actor, command: &str, check: bool) -> String {
    let acting = privileges::roles_of(rows, actor.role);
    let expr = |p: &Policy| -> Option<String> {
        let e = if check { p.check.as_ref().or(p.using.as_ref()) } else { p.using.as_ref() };
        e.map(|e| format!("({e})"))
    };
    let of = |permissive: bool| -> Vec<String> {
        policies.iter().filter(|p| p.permissive == permissive && applies(p, &acting, command)).filter_map(expr).collect()
    };
    let permissive = of(true);
    if permissive.is_empty() {
        return "FALSE".to_string();
    }
    let mut out = format!("({})", permissive.join(" OR "));
    for r in of(false) {
        out.push_str(&format!(" AND {r}"));
    }
    out
}

/// `pred`, a policy of `from`, with its `from.column`s naming `to`, a
/// partition of it or the alias it is read under, as SQL writes the name.
/// Not in a subquery that reads a relation under the name `from` itself:
/// there the name is that relation's.
pub(crate) fn requalified(pred: String, from: &str, to: &str) -> String {
    use crate::core::rql::lock_set::{column_key, tokens_spanned, Tok};
    if crate::core::rql::views::quote_ident(from) == to || !pred.contains('.') {
        return pred;
    }
    let (toks, spans) = tokens_spanned(&pred);
    let bound = names_bound(&pred, &toks, &spans, from);
    let mut out = pred.clone();
    for i in (0..toks.len()).rev() {
        if let Tok::Word { text, quoted } = &toks[i]
            && matches!(toks.get(i + 1), Some(Tok::Punct('.')))
            && !(i > 0 && matches!(toks[i - 1], Tok::Punct('.')))
            && column_key(text, *quoted) == from
            && !bound.iter().any(|query| query.contains(&i))
        {
            out.replace_range(spans[i].clone(), to);
        }
    }
    out
}

/// `expr`, a condition on a relation read as `alias`, as one on the table
/// `table` written to alone, by its own name.
pub(crate) fn renamed_outside(expr: String, alias: &str, table: &str) -> String {
    let bare = alias.trim_matches('"');
    let to = crate::core::rql::views::quote_ident(table);
    let renamed = requalified(expr, bare, &to);
    // An alias written in capitals is folded by the names that use it.
    let folded = bare.to_ascii_lowercase();
    if folded == bare { renamed } else { requalified(renamed, &folded, &to) }
}

/// `sql`, a statement held to policies, with the commas of each `FROM` list
/// that holds a derived table as `CROSS JOIN`s, `None` when it has none: a
/// relation under a policy is a derived table now. One before a comma kept
/// that comma, and `EXISTS (SELECT 1 FROM tb, free WHERE …)` held of every
/// row; one after it was refused.
///
/// `Err` for such a list with a `RIGHT` or `FULL JOIN` in it: a comma binds
/// looser than a join, so `a, b RIGHT JOIN c` is not `(a x b) RIGHT JOIN c`.
/// Not one before the first comma. A list that is in `written`, the
/// statement before the policies, is left as it is.
pub(crate) fn comma_joins(sql: &str, written: &str) -> Result<Option<String>, String> {
    use crate::core::rql::lock_set::{is_kw, tokens_spanned, Tok};
    const ENDS: [&str; 14] = [
        "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "WINDOW", "UNION", "INTERSECT", "EXCEPT",
        "RETURNING", "SELECT",
    ];
    if !sql.contains(',') {
        return Ok(None);
    }
    let (toks, spans) = tokens_spanned(sql);
    let is = |i: usize, word: &str| toks.get(i).is_some_and(|t| is_kw(t, word));
    let open = |i: usize| toks.get(i) == Some(&Tok::Punct('('));
    let mut commas: Vec<usize> = Vec::new();
    // For each open bracket, whether a SELECT there still waits for its FROM.
    let mut waiting = vec![false];
    for at in 0..toks.len() {
        match &toks[at] {
            Tok::Punct('(') => waiting.push(false),
            Tok::Punct(')') if waiting.len() > 1 => {
                waiting.pop();
            }
            Tok::Punct(';') => waiting = vec![false],
            t if is_kw(t, "SELECT") => *waiting.last_mut().expect("never empty") = true,
            t if is_kw(t, "FROM") && *waiting.last().expect("never empty") && !(at > 0 && is(at - 1, "DISTINCT")) => {
                *waiting.last_mut().expect("never empty") = false;
                let (mut depth, mut derived, mut outer) = (0usize, false, false);
                let mut here: Vec<usize> = Vec::new();
                let mut i = at + 1;
                while i < toks.len() {
                    match &toks[i] {
                        Tok::Punct('(') => {
                            derived |= depth == 0 && is(i + 1, "SELECT") && (i == at + 1 || toks[i - 1] == Tok::Punct(',') || is(i - 1, "JOIN"));
                            depth += 1;
                        }
                        Tok::Punct(')') if depth == 0 => break,
                        Tok::Punct(')') => depth -= 1,
                        _ if depth > 0 => {}
                        Tok::Punct(';') => break,
                        Tok::Punct(',') => here.push(i),
                        t if ENDS.iter().any(|w| is_kw(t, w)) || (is_kw(t, "ON") && is(i + 1, "CONFLICT")) => break,
                        t if is_kw(t, "RIGHT") || is_kw(t, "FULL") => {
                            outer |= !here.is_empty() && (is(i + 1, "JOIN") || is(i + 1, "OUTER"));
                        }
                        _ => {}
                    }
                    i += 1;
                }
                if !derived || here.is_empty() || written.contains(&sql[spans[at].end..spans[i - 1].end]) {
                    continue;
                }
                if outer {
                    return Err("a RIGHT or FULL JOIN beside a comma in FROM is not supported over a table with row-level \
                                security policies: write the comma as a CROSS JOIN after it"
                        .to_string());
                }
                // Not before a function's rows, a LATERAL or a bracketed join.
                commas.extend(here.into_iter().filter(|c| {
                    let mut next = c + 1;
                    if open(next) {
                        return is(next + 1, "SELECT");
                    }
                    if is(next, "LATERAL") || is(next, "ROWS") && is(next + 1, "FROM") {
                        return false;
                    }
                    while toks.get(next + 1) == Some(&Tok::Punct('.')) {
                        next += 2;
                    }
                    !open(next + 1)
                }));
            }
            _ => {}
        }
    }
    if commas.is_empty() {
        return Ok(None);
    }
    commas.sort_unstable();
    let mut out = String::with_capacity(sql.len() + commas.len() * 12);
    let mut copied = 0;
    for c in commas {
        out.push_str(&sql[copied..spans[c].start]);
        out.push_str(" CROSS JOIN ");
        copied = spans[c].end;
    }
    out.push_str(&sql[copied..]);
    Ok(Some(out))
}

/// The queries inside the expression `pred` whose FROM gives a relation, a
/// derived table or a function the name `name`, as tokens.
fn names_bound(
    pred: &str,
    toks: &[crate::core::rql::lock_set::Tok<'_>],
    spans: &[std::ops::Range<usize>],
    name: &str,
) -> Vec<std::ops::Range<usize>> {
    use crate::core::rql::lock_set::{column_key, function_references, is_kw, label_of, query_around, relation_references, Tok};
    let mut out: Vec<std::ops::Range<usize>> = Vec::new();
    for r in relation_references(pred).iter().chain(&function_references(pred)) {
        let Some(at) = token_at(spans, r.span.start) else { continue };
        let next = spans.partition_point(|s| s.start < r.span.end);
        if label_of(toks, next, &r.name) == name {
            out.push(query_around(toks, at));
        }
    }
    // A derived table's: `(SELECT …) [AS] name`.
    for i in 1..toks.len() {
        let after_paren = toks[i - 1] == Tok::Punct(')') || (is_kw(&toks[i - 1], "AS") && i > 1 && toks[i - 2] == Tok::Punct(')'));
        if after_paren
            && let Tok::Word { text, quoted } = &toks[i]
            && column_key(text, *quoted) == name
        {
            out.push(query_around(toks, i));
        }
    }
    out
}

/// The condition `pred` with another label for what its queries call `alias`
/// (as SQL writes it): written there, the columns of the row under that alias
/// would be theirs. `None` where a word may be the label or a column's name.
fn relabelled(pred: &str, alias: &str) -> Option<String> {
    use crate::core::rql::lock_set::{column_key, function_references, is_kw, label_of, relation_references, tokens_spanned, Tok};
    let name = column_key(alias.trim_matches('"'), alias.starts_with('"'));
    let (toks, spans) = tokens_spanned(pred);
    let bound = names_bound(pred, &toks, &spans, &name);
    if bound.is_empty() {
        return Some(pred.to_string());
    }
    let label = (0..).map(|n| format!("policy_row_{n}")).find(|label| !pred.contains(label.as_str()) && *label != name)?;
    let mut edits: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    // The tokens that name a relation, or are a label.
    let mut told: Vec<usize> = Vec::new();
    for r in relation_references(pred).iter().chain(&function_references(pred)) {
        let at = token_at(&spans, r.span.start)?;
        let next = spans.partition_point(|s| s.start < r.span.end);
        told.extend(at..next);
        if label_of(&toks, next, &r.name) != name {
            continue;
        }
        let own = next + usize::from(toks.get(next).is_some_and(|t| is_kw(t, "AS")));
        match toks.get(own) {
            Some(Tok::Word { text, quoted }) if r.aliased && column_key(text, *quoted) == name => {
                told.push(own);
                edits.push((spans[own].clone(), label.clone()));
            }
            _ => edits.push((r.span.end..r.span.end, format!(" AS {label}"))),
        }
    }
    for i in 0..toks.len() {
        let Tok::Word { text, quoted } = &toks[i] else { continue };
        let of_another = i > 0 && toks[i - 1] == Tok::Punct('.');
        if told.contains(&i) || of_another || column_key(text, *quoted) != name || !bound.iter().any(|query| query.contains(&i)) {
            continue;
        }
        let closes = |at: usize| toks.get(at) == Some(&Tok::Punct(')'));
        let of_derived = i > 1 && (closes(i - 1) || is_kw(&toks[i - 1], "AS") && closes(i - 2));
        if !of_derived && toks.get(i + 1) != Some(&Tok::Punct('.')) {
            return None;
        }
        edits.push((spans[i].clone(), label.clone()));
    }
    edits.sort_by(|(a, _), (b, _)| b.start.cmp(&a.start));
    let mut out = pred.to_string();
    for (span, text) in edits {
        out.replace_range(span, &text);
    }
    Some(out)
}

/// Whether the expression `expr` reads a column by the name `name` that is
/// not the name of a relation in a subquery of its own: `s.x`, but not in
/// `EXISTS (SELECT 1 FROM s WHERE s.x = 1)`.
pub(crate) fn reads_from_outside(expr: &str, name: &str) -> bool {
    use crate::core::rql::lock_set::{column_key, tokens_spanned, Tok};
    let (toks, spans) = tokens_spanned(expr);
    let folded = name.to_ascii_lowercase();
    // By either spelling: which of them the caller has is not known here.
    [name, folded.as_str()].iter().any(|name| {
        let bound = names_bound(expr, &toks, &spans, name);
        (0..toks.len()).any(|i| {
            matches!(&toks[i], Tok::Word { text, quoted } if column_key(text, *quoted) == *name)
                && matches!(toks.get(i + 1), Some(Tok::Punct('.')))
                && !(i > 0 && matches!(toks[i - 1], Tok::Punct('.')))
                && !bound.iter().any(|query| query.contains(&i))
        })
    })
}

/// The token that begins at byte `at`.
fn token_at(spans: &[std::ops::Range<usize>], at: usize) -> Option<usize> {
    spans.binary_search_by_key(&at, |s| s.start).ok()
}

/// `pred`, the policies of the table `r` names, as a condition on its rows
/// read alone under `alias`. One with a subquery names the rows by key: a
/// subquery that names the row makes the statement a join, whose rows are
/// not locked.
fn own_rows(ctx: &Context, r: &crate::core::rql::lock_set::RelationRef, alias: &str, pred: String) -> Result<String, Refusal> {
    if crate::core::sql_scan::contains_ignore_ascii_case(&pred, b"SELECT") {
        return key_in_policy(ctx, r, alias, &pred);
    }
    Ok(requalified(pred, &r.name, alias))
}

/// `pred`, the policies of the table `r` names, as a condition on the rows of
/// a write to it alone under `alias`: the policy itself, tested on each row.
/// Where a subquery of it uses the alias as a name of its own, the row's
/// columns written under that alias would be read there (`m.team = m.team`),
/// so its rows are named by key instead.
fn aliased_rows(ctx: &Context, r: &crate::core::rql::lock_set::RelationRef, alias: &str, pred: String) -> Result<String, Refusal> {
    use crate::core::rql::lock_set::{tokens_spanned, word_text, Tok};
    let names = |text: &str| -> Vec<String> {
        tokens_spanned(text)
            .0
            .iter()
            .filter_map(|t| match t {
                Tok::Word { text, quoted } => Some(word_text(text, *quoted)),
                _ => None,
            })
            .collect()
    };
    if crate::core::sql_scan::contains_ignore_ascii_case(&pred, b"SELECT") {
        let own = names(alias);
        if names(&pred).iter().any(|n| own.iter().any(|a| a.eq_ignore_ascii_case(n))) {
            let view = ctx.database.schema_view(&r.name);
            let named = view.is_some_and(|view| crate::core::rql::triggers::naming_columns(view.schema()).is_some());
            if !named && let Some(apart) = relabelled(&pred, alias) {
                return Ok(requalified(apart, &r.name, alias));
            }
            return key_in_policy(ctx, r, alias, &pred);
        }
    }
    Ok(requalified(pred, &r.name, alias))
}

/// `pred`, the policies of the table `r` names, as a condition on the rows of
/// a write under `qualifier` that is joined to other relations, whose columns
/// the policy's own names could be too. The rows are named by their key; those
/// of a table without one that names a row are held to the policy itself, its
/// columns written by the qualifier.
fn joined_rows(ctx: &Context, r: &crate::core::rql::lock_set::RelationRef, qualifier: &str, pred: &str) -> Result<String, Refusal> {
    use crate::core::rql::{triggers::key_columns, view_targets::target_of, whole_rows::Column};
    if !ctx.database.schema_view(&r.name).is_some_and(|view| key_columns(view.schema()).is_some()) {
        let columns_of = |name: &str| -> Option<Vec<Column>> {
            let view = ctx.database.schema_view(name)?;
            Some(crate::core::rql::nullable::visible_fields(&view.schema().fields).iter().map(|f| Column::new(&f.name, false)).collect())
        };
        // Read as the condition of a view of the table is, no query in it
        // giving the qualifier to what it reads.
        let apart = relabelled(pred, qualifier);
        let pred = apart.as_deref().unwrap_or(pred);
        let query = format!("SELECT 1 AS x FROM {} WHERE {pred}", crate::core::rql::views::quote_ident(&r.name));
        if let Some(condition) = target_of(&query, &["x".to_string()], &columns_of).ok().and_then(|target| target.condition)
            && !condition.calls_something(qualifier)
        {
            return Ok(condition.written(Some(qualifier)));
        }
    }
    key_in_policy(ctx, r, qualifier, pred)
}

/// The rows of the table `r` names that `pred` admits, by their key, as a
/// condition on the relation `qualifier`.
fn key_in_policy(ctx: &Context, r: &crate::core::rql::lock_set::RelationRef, qualifier: &str, pred: &str) -> Result<String, Refusal> {
    let view = ctx.database.schema_view(&r.name);
    let key = view.as_ref().and_then(|view| crate::core::rql::triggers::naming_columns(view.schema())).ok_or_else(|| {
        ("0A000", format!("table \"{}\" needs a primary key for this statement under row-level security", r.name))
    })?;
    let quote = crate::core::rql::views::quote_ident;
    // The values a subquery answers are not compared with these types'
    // columns ("subquery returned a STRING value that cannot be compared"):
    // both sides are read as text, which is one text for each value.
    let as_text = |k: &str| {
        use crate::core::db_type::DbType as D;
        view.as_ref().and_then(|view| view.schema().fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(k))).is_some_and(|f| {
            matches!(f.db_type, D::BYTEA | D::BIT | D::VARBIT | D::ARRAY | D::ARRAYOF(_)) || crate::core::rql::pg_functions::is_range(&f.db_type)
        })
    };
    let named = |k: &str, column: String| if as_text(k) { format!("CAST({column} AS text)") } else { column };
    let own: Vec<String> = key.iter().map(|k| named(k, format!("{qualifier}.{}", quote(k)))).collect();
    let read: Vec<String> = key.iter().map(|k| named(k, quote(k))).collect();
    let own = if own.len() == 1 { own[0].clone() } else { format!("({})", own.join(", ")) };
    Ok(format!("{own} IN (SELECT {} FROM {} WHERE {pred})", read.join(", "), quote(&r.name)))
}

/// For a query `SELECT … FROM t [alias] …`, the tokens `query` of `stmt`,
/// that reads the relation `r` (at token `at`) and no other: the name its
/// columns go by, where its `WHERE`'s condition begins, and where the
/// `WHERE` ends or would. `None` when it reads another beside it.
fn lone_relation(
    stmt: &str,
    toks: &[crate::core::rql::lock_set::Tok<'_>],
    spans: &[std::ops::Range<usize>],
    query: std::ops::Range<usize>,
    at: usize,
    r: &crate::core::rql::lock_set::RelationRef,
) -> Option<(String, Option<usize>, usize)> {
    use crate::core::rql::lock_set::{find_at_depth, is_kw, Tok};
    let from = find_at_depth(toks, query.clone(), |i| {
        is_kw(&toks[i], "FROM") && !(i > 0 && is_kw(&toks[i - 1], "DISTINCT"))
    })?;
    if from + 1 != at && !(from + 2 == at && is_kw(&toks[from + 1], "ONLY")) {
        return None;
    }
    let next = spans.partition_point(|s| s.start < r.span.end);
    let end = find_at_depth(toks, next..query.end, |i| ENDS.iter().any(|kw| is_kw(&toks[i], kw))).unwrap_or(query.end);
    let condition = find_at_depth(toks, next..end, |i| is_kw(&toks[i], "WHERE"));
    let alias = match &toks[next..condition.unwrap_or(end)] {
        [] => crate::core::rql::views::quote_ident(&r.name),
        [Tok::Word { .. }] => stmt[spans[next].clone()].to_string(),
        [as_kw, Tok::Word { .. }] if is_kw(as_kw, "AS") => stmt[spans[next + 1].clone()].to_string(),
        _ => return None,
    };
    // A query to the statement's end, or to the parenthesis around it, ends
    // with its last token (a comment may follow it).
    let ends = if end < query.end { spans[end].start } else { spans[end - 1].end };
    Some((alias, condition.map(|w| spans[w].end), ends))
}

/// The words that end a query's `WHERE`.
const ENDS: [&str; 11] =
    ["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT"];

/// How the policies of a table that `search(...)` reads are put into its
/// query ([`held_search`]).
enum HeldSearch {
    /// In the query's own `WHERE`, ahead of its conditions: the name the
    /// table's columns go by, where the conditions begin and end.
    Beside { alias: String, from: usize, to: usize },
    /// In a derived table, as for any other read, which this condition of
    /// the query holds as well.
    Within(String),
}

/// How the read of `r` (token `at` of `stmt`), a table with `search_text`
/// columns held to policies, is written when its query searches it.
///
/// A derived table's rows are the visible columns of a table, copied: a
/// search over them has no index to find rows by, and has to read every row
/// the policies let through. So the search is asked of the table itself:
///
/// - of a query of this table alone whose every other condition is a plain
///   comparison (`search::sql::held_conditions`), the policies join the
///   query's own `WHERE`. No condition there can say anything of a hidden
///   row: the search and the comparisons call nothing of the statement's
///   and raise nothing, whatever the order they are asked in, and what the
///   query selects, sorts, groups and marks is worked out for the rows the
///   whole `WHERE` kept;
/// - of any other query that makes every row meet the search, the derived
///   table is held to the policies and to the search, and the query's own
///   conditions are asked of its rows, as without a search.
///
/// `None`: the plain derived table, whose rows are given what a search
/// reads (`cte::materialize_derived`).
fn held_search(
    ctx: &Context,
    stmt: &str,
    toks: &[crate::core::rql::lock_set::Tok<'_>],
    spans: &[std::ops::Range<usize>],
    query: std::ops::Range<usize>,
    at: usize,
    r: &crate::core::rql::lock_set::RelationRef,
    label: &str,
    inline: bool,
) -> Option<HeldSearch> {
    use crate::core::rql::lock_set::{find_at_depth, is_kw};
    let view = ctx.database.schema_view(&r.name)?;
    let next = spans.partition_point(|s| s.start < r.span.end);
    // The one `SELECT` of a `UNION` the read stands in.
    const COMBINES: [&str; 3] = ["UNION", "INTERSECT", "EXCEPT"];
    let combines = |i: usize| COMBINES.iter().any(|kw| is_kw(&toks[i], kw));
    let mut query = query;
    while let Some(i) = find_at_depth(toks, query.start..at, combines) {
        query.start = i + 1;
    }
    query.end = find_at_depth(toks, at..query.end, combines).unwrap_or(query.end);
    // The `WHERE` of the read's own `SELECT`: one past another query's
    // beginning (`UNION`) is not it.
    // What follows an `INSERT`'s query is not the query's: the `WHERE` of
    // `ON CONFLICT … DO UPDATE` says nothing of the rows to insert.
    let after = |i: usize| is_kw(&toks[i], "RETURNING") || (is_kw(&toks[i], "ON") && toks.get(i + 1).is_some_and(|t| is_kw(t, "CONFLICT")));
    let condition = find_at_depth(toks, next..query.end, |i| is_kw(&toks[i], "WHERE") || after(i) || ENDS.iter().any(|kw| is_kw(&toks[i], kw)))
        .filter(|&i| is_kw(&toks[i], "WHERE"))?;
    // `INSERT … SELECT … RETURNING`, `… ON CONFLICT`: what follows makes the
    // last condition none of those read below, and the plain form is used.
    let end = find_at_depth(toks, condition + 1..query.end, |i| ENDS.iter().any(|kw| is_kw(&toks[i], kw))).unwrap_or(query.end);
    let lone = lone_relation(stmt, toks, spans, query.clone(), at, r);
    let held = crate::core::search::sql::held_conditions(stmt, toks, spans, condition + 1..end, label, lone.is_some(), view.schema());
    let search = held.search?;
    // A subquery of the select list may be worked out ahead of the `WHERE`.
    // And the query is a `SELECT`: an `UPDATE … FROM` reads its target too,
    // whose columns may go by the names the policies write.
    let selects = toks[query.clone()].iter().find(|t| !is_kw(t, "ALL") && !is_kw(t, "DISTINCT")).is_some_and(|t| is_kw(t, "SELECT"));
    let one_query = selects && toks[query].iter().filter(|t| is_kw(t, "SELECT")).count() == 1;
    match lone {
        Some((alias, Some(from), to)) if inline && one_query && held.plain => Some(HeldSearch::Beside { alias, from, to }),
        _ => Some(HeldSearch::Within(search)),
    }
}

/// Refuses the locking query `query` of `table` where a subquery of its own
/// that names the row would be joined to the table: the rows of a join are
/// not locked, and it is worked out before the policies are asked.
fn lockable_alone(
    ctx: &Context,
    stmt: &str,
    toks: &[crate::core::rql::lock_set::Tok<'_>],
    spans: &[std::ops::Range<usize>],
    query: std::ops::Range<usize>,
    table: &str,
) -> Result<(), Refusal> {
    use crate::core::rql::lock_set::{find_at_depth, is_kw};
    let from = spans.get(query.start).map_or(0, |s| s.start);
    let clause = find_at_depth(toks, query, |i| is_kw(&toks[i], "FOR")).map_or(stmt.len(), |i| spans[i].start);
    let read = stmt.get(from..clause).unwrap_or(stmt);
    if crate::core::sql_scan::contains_ignore_ascii_case(read, b"SELECT")
        && crate::core::rql::held_rows::joined_beside(&ctx.database, read)
    {
        return Err((
            "0A000",
            format!(
                "a locking clause on table {table} with row-level security is not supported beside a subquery that names the row: \
                 lock the rows by their key"
            ),
        ));
    }
    Ok(())
}

/// What [`rewrite`] made of a statement.
#[derive(Default)]
pub struct Applied {
    /// The statement with the read and write predicates in it; `None` when
    /// it needed none.
    pub text: Option<String>,
    /// What the rows a write stores must pass, for each write of the
    /// statement that stores some: the row-at-a-time path stores them.
    pub checks: Vec<RowChecks>,
    /// Every name the policies' text writes, lowercased: what a later pass
    /// over that text must not read as the session's own.
    pub names: std::collections::HashSet<String>,
    /// The relations the policies' text reads. The role's privileges were
    /// asked on what the policies name, a view as the view: a write run a
    /// row at a time is not to ask them again of the tables under it.
    pub reads: std::collections::HashSet<String>,
    /// A table a view reads stands in the text by itself again: what the
    /// rewrites of a statement's text do for a table they have still to do.
    pub bare: bool,
    /// The relations the text, or the check, now holds to the policies on
    /// them, those a policy reads among them.
    pub held: std::collections::HashSet<String>,
    /// What [`row_condition`] is made of.
    pub steps: Vec<Step>,
}

/// The policies the rows one write stores are held to.
pub struct RowChecks {
    /// The `WITH` item that writes, by its place in the clause; `None` for
    /// the statement itself.
    pub part: Option<usize>,
    pub table: String,
    /// The tables whose policies these are, a partition before its parents;
    /// none where only views ask. A refusal names the first.
    pub held_by: Vec<String>,
    /// What a new row must pass, or a changed one of an `UPDATE`.
    pub new: String,
    /// What `new` is made of, asked of a row it refuses.
    pub new_steps: Vec<Step>,
    /// An `INSERT … ON CONFLICT DO UPDATE`'s two more.
    pub conflict: Option<ConflictChecks>,
    /// The conditions of the views it was written through that ask it
    /// (`WITH CHECK OPTION`), in the order they are asked.
    pub views: Vec<crate::core::rql::view_targets::ViewCheck>,
    /// Those of every view it was written through: what the row an `ON
    /// CONFLICT DO UPDATE` changes must pass, or the view does not show it.
    pub shown: Vec<crate::core::rql::view_targets::ViewCheck>,
    /// What the rows an `UPDATE` or a `DELETE` works on must meet before the
    /// rest is asked of them, where the statement's `WHERE` cannot say so.
    pub rows: Option<crate::core::rql::held_rows::HeldRows>,
}

/// What `ON CONFLICT DO UPDATE` holds the row it changes to. The client
/// named that row by its key and gets an error, not a row left out: skipped,
/// the statement would look as if it had written.
pub struct ConflictChecks {
    /// What the row there must pass before its values are read.
    pub there: String,
    /// What it must pass once changed.
    pub updated: String,
    /// What each is made of, as in [`RowChecks::new_steps`].
    pub there_steps: Vec<Step>,
    pub updated_steps: Vec<Step>,
}

impl RowChecks {
    /// The table a refusal of a row names.
    pub(crate) fn named(&self) -> &str {
        self.held_by.first().unwrap_or(&self.table)
    }

    /// For a partition written by a statement that names a parent of it: as
    /// that parent's rows are held, so they are refused.
    pub(crate) fn by_the_parent(&mut self) {
        self.held_by.drain(..self.held_by.len().saturating_sub(1));
    }

    /// The text of each.
    fn texts(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.new.as_str())
            .chain(self.conflict.iter().flat_map(|c| [c.there.as_str(), c.updated.as_str()]))
            .chain(self.rows.iter().flat_map(|rows| rows.conditions.iter().map(|(_, condition)| condition.as_str())))
    }
}

/// Who a write writes its table as, where that is a view's owner, and
/// whether it reads the table too.
#[derive(Debug, Clone)]
pub(crate) struct Writer {
    /// Which write of the statement, as in [`RowChecks::part`].
    pub part: Option<usize>,
    pub who: Who,
    pub reads: bool,
}

/// What [`rewrite`] needs, read by [`context`]: the ACL and the policies.
pub struct Context {
    /// A locking read is held to what a read is, not to the UPDATE policies
    /// too: `MERGE` locks the rows it matches and asks those itself.
    pub locks_read: bool,
    rows: std::sync::Arc<Vec<AclRow>>,
    /// What the privilege functions the policies call are answered from.
    rights: crate::pgwire::Rights,
    /// Every role something is read as: the statement's first, then the
    /// owners of the views it reads (`view_marks`).
    seats: Vec<Seat>,
    /// The seat of each [`Writer`] of the statement, and whether it reads, by
    /// the write it is of.
    writes_as: Vec<(Option<usize>, usize, bool)>,
    /// Whether a policy holds one of them on something.
    holds: bool,
    /// The marks of the views the policies read, good while this is there.
    marks: crate::core::rql::view_marks::Marks,
    /// The relations the policies that may apply name.
    pub(crate) policies_read: Vec<String>,
    /// Each partition, by its lowercase name, to its parent (see
    /// [`governing`]).
    parents: std::collections::HashMap<String, String>,
    database: Arc<Database>,
}

/// A role, and the policies as its reads are held to them: what a policy
/// reads itself is asked for its privileges.
struct Seat {
    who: Who,
    /// Who `current_user` is where it reads, if not the statement's role
    /// (`view_marks::Read::user`).
    user: Option<Who>,
    policies: Vec<Policy>,
    /// The policies (by table and name) this role's statements cannot be
    /// held to, and why: one reads a table it may not, or calls a function
    /// that cannot be put into the statement.
    refused: std::collections::HashMap<(String, String), Refusal>,
}

/// Where a relation read by a view stands in a text.
struct Marked {
    read: crate::core::rql::view_marks::Read,
    /// The token that is its mark.
    label: usize,
    /// The mark is the relation's own alias, and not that of a derived table
    /// around it (a partitioned table's partitions).
    own: bool,
}

/// For each of `references`, in `text`, whether a view reads it. Empty when
/// none is.
fn marks_in(
    database: &Database,
    parents: &std::collections::HashMap<String, String>,
    text: &str,
    references: &[crate::core::rql::lock_set::RelationRef],
) -> Vec<Option<Marked>> {
    use crate::core::rql::lock_set::{column_key, is_kw, past_parens, tokens_spanned, Tok};
    use crate::core::rql::view_marks;
    if !view_marks::may_be_in(text) {
        return Vec::new();
    }
    let (toks, spans) = tokens_spanned(text);
    // The alias at `next` that is a mark.
    let mark_at = |next: usize| -> Option<(view_marks::Read, usize)> {
        let at = if toks.get(next).is_some_and(|t| is_kw(t, "AS")) { next + 1 } else { next };
        let Some(Tok::Word { text, quoted }) = toks.get(at) else { return None };
        Some((view_marks::read_of(database, &column_key(text, *quoted))?, at))
    };
    // Each derived table that is a mark's: its tokens, and the mark.
    let mut derived: Vec<(std::ops::Range<usize>, view_marks::Read, usize)> = Vec::new();
    for open in 0..toks.len() {
        if toks[open] == Tok::Punct('(') && toks.get(open + 1).is_some_and(|t| is_kw(t, "SELECT")) {
            let past = past_parens(&toks, open);
            if let Some((read, label)) = mark_at(past) {
                derived.push((open..past, read, label));
            }
        }
    }
    // The table the view names, or a partition of it.
    let is_of = |name: &str, relation: &str| {
        let mut at = name.to_ascii_lowercase();
        for _ in 0..32 {
            if at.eq_ignore_ascii_case(relation) {
                return true;
            }
            match parents.get(&at) {
                Some(parent) => at = parent.to_ascii_lowercase(),
                None => return false,
            }
        }
        false
    };
    references
        .iter()
        .map(|r| {
            let next = spans.partition_point(|s| s.start < r.span.end);
            if let Some((read, label)) = mark_at(next) {
                return is_of(&r.name, &read.relation).then_some(Marked { read, label, own: true });
            }
            let at = token_at(&spans, r.span.start)?;
            // The innermost one around it.
            let (_, read, label) = derived.iter().filter(|(toks, ..)| toks.contains(&at)).max_by_key(|(toks, ..)| toks.start)?;
            is_of(&r.name, &read.relation).then(|| Marked { read: read.clone(), label: *label, own: false })
        })
        .collect()
}

impl Context {
    /// The privileges as they were when the policies were read.
    pub(crate) fn rights(&self) -> &crate::pgwire::Rights {
        &self.rights
    }

    fn seat(&self, who: &Who, user: Option<&Who>) -> Option<usize> {
        self.seats.iter().position(|s| s.who == *who && s.user.as_ref() == user)
    }

    /// The seat of the statement's role.
    fn own_seat(&self, actor: &Actor<'_>) -> Result<usize, Refusal> {
        self.seat(&Who { role: actor.role.to_string(), superuser: actor.superuser }, None)
            .ok_or_else(|| ("0A000", format!("the row-level security policies were not read for role \"{}\"", actor.role)))
    }

    fn actor(&self, seat: usize) -> Actor<'_> {
        let who = &self.seats[seat].who;
        Actor { role: &who.role, superuser: who.superuser }
    }

    /// The seat of `who`, made when it has none yet, with `policies`.
    fn seat_of(&mut self, who: &Who, user: Option<&Who>, policies: &[Policy]) -> usize {
        self.seat(who, user).unwrap_or_else(|| {
            self.seats.push(Seat {
                who: who.clone(),
                user: user.cloned(),
                policies: policies.to_vec(),
                refused: std::collections::HashMap::new(),
            });
            self.seats.len() - 1
        })
    }

    /// Who the functions a policy of `seat` calls run as.
    fn reader(&self, seat: usize) -> crate::core::rql::read_as::Reader {
        let user = self.seats[seat].user.as_ref();
        crate::core::rql::read_as::Reader { who: user.unwrap_or(&self.seats[0].who).clone(), apart: user.is_some() }
    }

    /// The seats of who reads or writes each of `references`, which stand in
    /// `text`, a statement of `seat`'s; what a view reads is its owner's.
    fn readers(
        &mut self,
        seat: usize,
        text: &str,
        references: &[crate::core::rql::lock_set::RelationRef],
        policies: &[Policy],
    ) -> Vec<Vec<usize>> {
        let marks = marks_in(&self.database, &self.parents, text, references);
        let mut out = Vec::with_capacity(references.len());
        for (n, r) in references.iter().enumerate() {
            let mut seats = vec![match marks.get(n).and_then(Option::as_ref) {
                Some(marked) => self.seat_of(&marked.read.owner, marked.read.user.as_ref(), policies),
                None => seat,
            }];
            // (Which of the writes it is, [`rewrite`] tells.)
            if r.is_written() {
                seats.extend(self.writes_as.iter().map(|(_, seat, _)| *seat));
            }
            out.push(seats);
        }
        out
    }

    /// Whether no policy holds `seat` on `table`, by any name it may be kept
    /// under.
    fn is_free(&self, seat: usize, table: &str) -> bool {
        let who = &self.seats[seat].who;
        let kept = self.database.resolve_key(table);
        let names = [Some(table.to_string()), Some(table.to_ascii_lowercase()), kept];
        who.superuser || !names.iter().flatten().any(|name| holds(&self.rows, &self.parents, &who.role, name))
    }

    /// Adds to `tables` those whose policies hold what `text` reads, each
    /// with the seat of who reads it; one a view reads is its owner's.
    fn note_reads(&mut self, seat: usize, text: &str, policies: &[Policy], tables: &mut Vec<(usize, String)>) {
        let references = crate::core::rql::lock_set::relation_references(text);
        let readers = self.readers(seat, text, &references, policies);
        for (seats, r) in readers.iter().zip(&references) {
            // Some callers ask before the statement's names are folded.
            for (seat, name) in seats.iter().flat_map(|seat| [(*seat, r.name.clone()), (*seat, r.name.to_ascii_lowercase())]) {
                for g in self.holding(&self.actor(seat), &name) {
                    if !tables.iter().any(|(s, t)| *s == seat && *t == g) {
                        tables.push((seat, g));
                    }
                }
            }
        }
    }

    /// The policies of `table` for `command`, or why the role cannot be held
    /// to one of them.
    fn policies_for(&self, table: &str, seat: usize, command: &str) -> Result<Vec<Policy>, Refusal> {
        let seat = &self.seats[seat];
        let acting = privileges::roles_of(&self.rows, &seat.who.role);
        let mut out = Vec::new();
        for p in seat.policies.iter().filter(|p| p.table == table && applies(p, &acting, command)) {
            if let Some(refusal) = seat.refused.get(&(p.table.clone(), p.name.clone())) {
                return Err(refusal.clone());
            }
            out.push(p.clone());
        }
        Ok(out)
    }

    /// The tables whose policies hold `actor` on `table`.
    fn holding(&self, actor: &Actor<'_>, table: &str) -> Vec<String> {
        #[cfg(any(test, feature = "test_tokens"))]
        if crate::core::rights::test_hooks::passed_over(table) {
            return Vec::new();
        }
        let mut out = governing(&self.rows, &self.parents, &privileges::held_name(&self.rows, table));
        // By the name it is kept under too: some callers ask of a text whose
        // quoted names are as the client wrote them.
        if out.is_empty()
            && let Some(kept) = self.database.resolve_key(table).filter(|kept| kept != table)
        {
            out = governing(&self.rows, &self.parents, &privileges::held_name(&self.rows, &kept));
        }
        out.retain(|g| held(&self.rows, actor, g));
        out
    }
}

/// Whether row-level security is on for `table`, its own or its parent's.
/// For a path that takes rows past the statement's own scan and store (a
/// bulk load), whoever runs it. An unreadable catalogue says yes.
pub async fn governed(database: &Arc<Database>, rows: &[AclRow], table: &str, tx: Option<TxId>) -> bool {
    if !rows.iter().any(|r| r.privilege == RLS) {
        return false;
    }
    match parents_of(database, tx, [table]).await {
        Ok(parents) => !governing(rows, &parents, &privileges::held_name(rows, table)).is_empty(),
        Err(_) => true,
    }
}

/// Those of `names` whose rows some row-level security governs, the parent's
/// of a partition too, whoever reads them.
pub(crate) async fn governed_among(
    database: &Arc<Database>,
    rows: &[AclRow],
    names: &[String],
    tx: Option<TxId>,
) -> Result<std::collections::HashSet<String>, String> {
    let parents = parents_of(database, tx, names.iter().map(String::as_str)).await?;
    Ok(names.iter().filter(|name| !governing(rows, &parents, name).is_empty()).cloned().collect())
}

/// Those of `names` whose policies hold one of `readers`.
pub(crate) async fn held_among(
    database: &Arc<Database>,
    rows: &[AclRow],
    names: std::collections::HashSet<String>,
    readers: &[&Who],
    tx: Option<TxId>,
) -> Result<std::collections::HashSet<String>, String> {
    if names.is_empty() || readers.iter().all(|who| who.superuser) {
        return Ok(std::collections::HashSet::new());
    }
    let parents = parents_of(database, tx, names.iter().map(String::as_str)).await?;
    let is_held = |table: &str| {
        let governing = governing(rows, &parents, table);
        readers.iter().any(|who| governing.iter().any(|g| held(rows, &Actor { role: &who.role, superuser: who.superuser }, g)))
    };
    Ok(names.into_iter().filter(|name| is_held(name)).collect())
}

/// Whether some table's policies may hold `role`: any has row-level security
/// on, and the role is not exempt from all of it.
pub(crate) fn may_hold(rows: &[AclRow], role: &str) -> bool {
    rows.iter().any(|r| r.privilege == RLS) && !bypasses(rows, role)
}

/// Whether policies hold `role` on `table`, its own or those of a parent
/// above it in `parents` ([`all_parents`]).
pub(crate) fn holds(rows: &[AclRow], parents: &std::collections::HashMap<String, String>, role: &str, table: &str) -> bool {
    let actor = Actor { role, superuser: false };
    governing(rows, parents, &privileges::held_name(rows, table)).iter().any(|g| held(rows, &actor, g))
}

/// Every partition's parent, by the partition's lowercase name, as `tx`
/// reads them and as committed ([`parents_of`]).
pub(crate) async fn all_parents(database: &Arc<Database>, tx: Option<TxId>) -> Result<std::collections::HashMap<String, String>, String> {
    let mut parents = partition_parents(database, tx).await?;
    if tx.is_some() {
        for (name, parent) in partition_parents(database, None).await? {
            parents.entry(name).or_insert(parent);
        }
    }
    Ok(parents)
}

/// What an `UPDATE` or a `DELETE` (without its `RETURNING`) writes: the
/// target as a `FROM` item, alias included, without `ONLY` and `*`, the name
/// its columns go by, the `FROM` or `USING` list it is joined to, and its
/// `SET` list.
pub(crate) struct WriteTarget<'a> {
    pub text: String,
    pub qualifier: String,
    pub joined: Option<&'a str>,
    pub set: &'a str,
}

/// [`WriteTarget`] of `head`; `None` for any other statement.
pub(crate) fn write_target(head: &str) -> Option<WriteTarget<'_>> {
    use crate::core::rql::join::find_keyword;
    let from = head.len() - head.trim_start().len();
    let verb = head[from..].split_whitespace().next()?;
    let condition = find_keyword(head, "WHERE", from).unwrap_or(head.len());
    let (text, joined, set) = if verb.eq_ignore_ascii_case("UPDATE") {
        let set_at = find_keyword(head, "SET", from)?;
        let values = set_at + "SET".len();
        // Not the FROM of `IS [NOT] DISTINCT FROM`.
        let mut at = values;
        let list = loop {
            match find_keyword(head, "FROM", at).filter(|&f| f < condition) {
                Some(f) if head[..f].trim_end().to_ascii_uppercase().ends_with("DISTINCT") => at = f + "FROM".len(),
                found => break found,
            }
        };
        (&head[from + verb.len()..set_at], list, &head[values..list.unwrap_or(condition)])
    } else if verb.eq_ignore_ascii_case("DELETE") {
        let start = find_keyword(head, "FROM", from)? + "FROM".len();
        let using = find_keyword(head, "USING", start).filter(|&u| u < condition);
        (&head[start..using.unwrap_or(condition)], using, "")
    } else {
        return None;
    };
    // Past the keyword by its length: `FROM(SELECT …) s` has no space.
    let keyword = if verb.eq_ignore_ascii_case("UPDATE") { "FROM".len() } else { "USING".len() };
    let joined = joined.map(|at| head[at + keyword..condition].trim());
    let text = text.trim();
    let (toks, spans) = crate::core::rql::lock_set::tokens_spanned(text);
    let last = toks.iter().rposition(|t| matches!(t, crate::core::rql::lock_set::Tok::Word { .. }))?;
    let only = matches!(toks.as_slice(), [first, crate::core::rql::lock_set::Tok::Word { .. }, ..] if crate::core::rql::lock_set::is_kw(first, "ONLY"));
    let start = if only { spans[1].start } else { 0 };
    let item = match toks.iter().position(|t| matches!(t, crate::core::rql::lock_set::Tok::Punct('*'))) {
        Some(star) => format!("{}{}", &text[start..spans[star].start], &text[spans[star].end..]),
        None => text[start..].to_string(),
    };
    Some(WriteTarget { text: item, qualifier: text[spans[last].clone()].to_string(), joined, set })
}

/// The tables whose row-level security governs `table`: its own when it has
/// any, and that of every parent above it that has it on. A parent's
/// statements run on its partitions (`declared_partitions`), and new
/// partitions come by themselves, so the parent's policies are read for
/// every partition, now and later, and for a partition read on its own too.
/// A row has to pass them all: by the time a statement is held, a partition
/// read through its parent and one read by name are written alike.
fn governing(rows: &[AclRow], parents: &std::collections::HashMap<String, String>, table: &str) -> Vec<String> {
    let mut out = Vec::new();
    if rls_state(rows, table).0 {
        out.push(table.to_string());
    }
    let mut at = table.to_ascii_lowercase();
    // As deep as partitions of partitions go, and no cycle followed for ever.
    for _ in 0..32 {
        let Some(parent) = parents.get(&at) else { break };
        if let Some(r) = rows.iter().find(|r| r.privilege == RLS && r.relation.eq_ignore_ascii_case(parent))
            && !out.contains(&r.relation)
        {
            out.push(r.relation.clone());
        }
        at = parent.to_ascii_lowercase();
    }
    out
}

/// Every partition's parent, by the partition's lowercase name. Read from
/// the catalogue, never judged by the registry of parents' names: that one
/// may not know a parent yet (a replica's, or one whose first read failed),
/// and a parent missing here leaves its partitions unheld. Asked only in a
/// database where some table has row-level security on.
async fn partition_parents(database: &Arc<Database>, tx: Option<TxId>) -> Result<std::collections::HashMap<String, String>, String> {
    use crate::core::rql::declared_partitions as dp;
    let mut out = std::collections::HashMap::new();
    if !database.has_table(dp::PART_TABLE) {
        return Ok(out);
    }
    let sql = format!("SELECT name, parent FROM {} WHERE parent <> ''", dp::PART_TABLE);
    for row in Box::pin(privileges::as_of_now(database, tx, dp::rows(database, &sql, tx))).await? {
        if let [name, parent] = row.as_slice() {
            out.insert(name.to_ascii_lowercase(), parent.clone());
        }
    }
    Ok(out)
}

/// [`partition_parents`] as transaction `tx` reads them and, when one of
/// `names` is a table that is no partition there, as committed too. A block
/// that keeps one snapshot does not see a partition made since, by another
/// session or beside itself (an analytics table's, for a new week), and yet
/// writes to it: its rows were held to no policy.
async fn parents_of<'a>(
    database: &Arc<Database>,
    tx: Option<TxId>,
    names: impl IntoIterator<Item = &'a str>,
) -> Result<std::collections::HashMap<String, String>, String> {
    let mut parents = partition_parents(database, tx).await?;
    let unknown = |name: &str| {
        let name = name.to_ascii_lowercase();
        !parents.contains_key(&name) && database.has_table(&name)
    };
    if tx.is_some() && names.into_iter().any(unknown) {
        for (name, parent) in partition_parents(database, None).await? {
            parents.entry(name).or_insert(parent);
        }
    }
    Ok(parents)
}

/// Reads what holding `stmt` to its tables' policies takes; `None` when
/// none of them holds `actor` (no table has RLS on, or none it names, or it
/// is exempt), the usual case, which costs one read of the cached ACL.
///
/// Said of every relation named, a `WITH` item's of a held table's name
/// too: which of the two a reference reads is [`rewrite`]'s to tell. What a
/// view reads, where the views were written out with marks (`view_marks`), is
/// said of its owner.
pub async fn context(database: &Arc<Database>, stmt: &str, actor: &Actor<'_>, tx: Option<TxId>) -> Result<Option<Context>, Refusal> {
    context_noted(database, stmt, actor, tx, None).await
}

/// [`context`], with each table `stmt` names whose policies do not hold who
/// reads it noted in `rights`.
pub(crate) async fn context_noted(
    database: &Arc<Database>,
    stmt: &str,
    actor: &Actor<'_>,
    tx: Option<TxId>,
    rights: Option<&crate::core::rights::Rights>,
) -> Result<Option<Context>, Refusal> {
    Ok(written_context(database, stmt, actor, &[], tx, rights).await?.filter(|ctx| ctx.holds))
}

/// [`context`], and also when nobody is held but `stmt` has marks, which
/// [`rewrite`] then takes out.
pub(crate) async fn marked_context(
    database: &Arc<Database>,
    stmt: &str,
    actor: &Actor<'_>,
    tx: Option<TxId>,
) -> Result<Option<Context>, Refusal> {
    written_context(database, stmt, actor, &[], tx, None).await
}

/// [`marked_context`] of a statement whose writes are done as `writers`, with
/// what [`context_noted`] notes in `rights`.
pub(crate) async fn written_context(
    database: &Arc<Database>,
    stmt: &str,
    actor: &Actor<'_>,
    writers: &[Writer],
    tx: Option<TxId>,
    rights: Option<&crate::core::rights::Rights>,
) -> Result<Option<Context>, Refusal> {
    let marked = crate::core::rql::view_marks::may_be_in(stmt);
    if actor.superuser && !marked && writers.is_empty() {
        return Ok(None);
    }
    let rows = privileges::load_shared(database, tx).await.map_err(|e| crate::core::rql::privileges::unreadable("privilege", &e.to_string()))?;
    let any = rows.iter().any(|r| r.privilege == RLS);
    // (A view's owner may be held where the statement's role is not.)
    let nobody = !any || !marked && writers.is_empty() && bypasses(&rows, actor.role);
    if nobody && let Some(rights) = rights {
        rights.note_no_policy();
    }
    if nobody && !marked {
        return Ok(None);
    }
    let references = crate::core::rql::lock_set::relation_references(stmt);
    if references.is_empty() {
        return Ok(None);
    }
    let parents = parents_of(database, tx, references.iter().map(|r| r.name.as_str())).await.map_err(|e| ("XX000", e))?;
    let mut ctx = Context {
        locks_read: false,
        rights: crate::pgwire::Rights { acl: rows.clone(), roles: None },
        rows,
        seats: Vec::new(),
        writes_as: Vec::new(),
        holds: false,
        marks: crate::core::rql::view_marks::Marks::new(database),
        policies_read: Vec::new(),
        parents,
        database: database.clone(),
    };
    let mut tables: Vec<(usize, String)> = Vec::new();
    ctx.seat_of(&Who { role: actor.role.to_string(), superuser: actor.superuser }, None, &[]);
    for writer in writers {
        let seat = ctx.seat_of(&writer.who, None, &[]);
        ctx.writes_as.push((writer.part, seat, writer.reads));
    }
    ctx.note_reads(0, stmt, &[], &mut tables);
    if let Some(rights) = rights {
        // Free only where none of those who read it is held.
        let readers = ctx.readers(0, stmt, &references, &[]);
        let mut asked: std::collections::HashSet<String> = std::collections::HashSet::new();
        for (seats, r) in readers.iter().zip(&references) {
            if !seats.iter().all(|seat| ctx.is_free(*seat, &r.name)) {
                asked.insert(r.name.to_ascii_lowercase());
            }
        }
        for r in references.iter().filter(|r| !asked.contains(&r.name.to_ascii_lowercase())) {
            rights.note_free(&r.name);
        }
    }
    if tables.is_empty() {
        return Ok(marked.then_some(ctx));
    }
    ctx.holds = true;
    let policies = load(database, None, tx).await.map_err(|e| ("XX000", e))?;
    ctx.seats.iter_mut().for_each(|seat| seat.policies = policies.clone());
    // Each policy that may apply, and those of what it reads in turn.
    let mut at = 0;
    let mut roles_read = false;
    while at < tables.len() {
        let (seat, table) = tables[at].clone();
        at += 1;
        let (who, reader) = (ctx.seats[seat].who.clone(), ctx.reader(seat));
        let acting = privileges::roles_of(&ctx.rows, &who.role);
        for n in 0..ctx.seats[seat].policies.len() {
            let policy = ctx.seats[seat].policies[n].clone();
            if policy.table != table || !policy.roles.iter().any(|r| r == "public" || acting.contains(r)) {
                continue;
            }
            for (check, expr) in [(false, policy.using.clone()), (true, policy.check.clone())] {
                let Some(expr) = expr else { continue };
                match Box::pin(resolved(database, &who, &reader, tx, &table, &expr, &ctx.marks)).await {
                    Ok(expr) => {
                        ctx.note_reads(seat, &expr, &policies, &mut tables);
                        ctx.policies_read.extend(crate::core::rql::lock_set::relation_references(&expr).into_iter().map(|r| r.name));
                        if !roles_read && let Some(roles) = crate::pgwire::roles_asked_of(database, tx, &expr, &ctx.rows).await {
                            (ctx.rights.roles, roles_read) = (Some(roles), true);
                        }
                        if check {
                            ctx.seats[seat].policies[n].check = Some(expr);
                        } else {
                            ctx.seats[seat].policies[n].using = Some(expr);
                        }
                    }
                    // Said only when a statement needs this policy.
                    Err(refusal) => {
                        ctx.seats[seat].refused.insert((policy.table.clone(), policy.name.clone()), refusal);
                    }
                }
            }
        }
    }
    Ok(Some(ctx))
}

/// `expr`, a policy's expression on `table`, as a statement can hold it:
/// its names folded, the functions it calls and the views it reads written
/// out, which the statement's own passes did before the policy was put in.
/// It is held for `who`, whose privileges are asked on what it names itself,
/// as PostgreSQL asks them: a `SECURITY DEFINER` function and a view read with
/// their owners'. Any other function is called and reads as `reader`, who is
/// another role where `who` is a view's owner (`rql::read_as`).
async fn resolved(
    database: &Arc<Database>,
    who: &Who,
    reader: &crate::core::rql::read_as::Reader,
    tx: Option<TxId>,
    table: &str,
    expr: &str,
    marks: &crate::core::rql::view_marks::Marks,
) -> Result<String, Refusal> {
    use crate::core::rql::{functions, read_as, views};
    use crate::pgwire::privilege_statements;
    let whole = |text: &str| match crate::core::rql::lock_set::unclosed(text, true) {
        Some(problem) => Err(("42601", format!("{problem} in a policy for table \"{table}\""))),
        None => Ok(()),
    };
    whole(expr)?;
    let head = format!("SELECT 1 FROM {}", views::quote_ident(table));
    // The condition of `head WHERE …`, which every pass below leaves so.
    let condition = |text: &str| -> Result<String, Refusal> {
        let plain = |s: &str| s.chars().filter(|c| !c.is_whitespace() && *c != '"').collect::<String>().to_ascii_lowercase();
        crate::core::rql::join::find_keyword(text, "WHERE", 0)
            .filter(|&at| plain(&text[..at]) == plain(&head))
            .map(|at| text[at + "WHERE".len()..].trim().to_string())
            .ok_or_else(|| ("0A000", format!("a policy for table \"{table}\" cannot be put into a statement: {expr}")))
    };
    let mut text = crate::core::sql_scan::fold_core_statement(&format!("{head} WHERE {expr}")).into_owned();
    if !expr.contains('(') {
        return condition(&text);
    }
    // (The statement was asked for the engine's catalogues without this text.)
    let refuse = |refusal: Option<Refusal>| refusal.map_or(Ok(()), Err);
    let mut changed = false;
    let same = reader.who == *who;
    let read = std::sync::atomic::AtomicUsize::new(0);
    let bodies = read_as::Bodies { marks, reader, callers: !same, ask: read_as::Ask::Each, temporaries: read_as::Temporaries::Unseen, within: &[], read: &read, writers: &[], asked: None };
    let caller = (!reader.who.superuser).then_some(reader.who.role.as_str());
    // The table's owner wrote it (`functions::marked_for`).
    text = functions::marked_for_relation(database, text, table, tx).await.map_err(|e| ("XX000", e))?;
    if same
        && let Some(role) = caller
        && let Some(inlined) = functions::inline_apart(database, &text, tx, role).await?
    {
        refuse(privileges::bodies_refusal(&text, &inlined))?;
        text = inlined;
        changed = true;
    }
    // Asked with the views still named, and the functions of another role; and
    // with the tables named as they are once the text of the functions is
    // rewritten, as it is below.
    let names = format!("SELECT 1 WHERE {}", condition(&text)?);
    let rewritten = match crate::pgwire::rewrite_statement_text(database, &names) {
        Ok(rewritten) => Some(rewritten.into_owned()).filter(|rewritten| *rewritten != names),
        Err(refusal) if changed => return Err(refusal),
        Err(_) => None,
    };
    for names in std::iter::once(&names).chain(&rewritten) {
        if !crate::core::rql::lock_set::relation_references(names).is_empty()
            && let Some(refusal) = privilege_statements::check_role_read_by(database, &who.role, caller, tx, names).await
        {
            return Err(refusal);
        }
    }
    if let Some(refusal) = privilege_statements::definer_refusal_of(database, caller, tx, &text, read_as::Temporaries::Unseen).await {
        return Err(refusal);
    }
    if let Some(inlined) = functions::inline_calls_as(database, &text, tx, caller, &bodies).await? {
        refuse(privileges::bodies_refusal(&text, &inlined))?;
        text = inlined;
        changed = true;
    }
    let options = views::ExpandOptions { marks: Some(marks), user: reader.user(), invokers: (!same).then_some(&reader.who), ..Default::default() };
    if let Some(expanded) = views::expand(database, &text, tx, options).await? {
        // A function a view's query calls is its reader's to be allowed, and
        // what it reads is read as that role.
        if let Some(refusal) = privilege_statements::definer_refusal_of(database, caller, tx, &expanded, read_as::Temporaries::Unseen).await {
            return Err(refusal);
        }
        let bodies = read_as::Bodies { callers: true, ..bodies };
        text = match functions::inline_calls_as(database, &expanded, tx, caller, &bodies).await? {
            Some(inlined) => {
                refuse(privileges::bodies_refusal(&expanded, &inlined))?;
                inlined
            }
            None => expanded,
        };
        changed = true;
    }
    if changed {
        // New text: the rewrites every statement's text gets.
        text = crate::pgwire::rewrite_statement_text(database, &text)?.into_owned();
    }
    // With every body in it, a SECURITY DEFINER function's too.
    if let Some(refusal) = privilege_statements::policy_calls_refusal(database, tx, &text).await {
        return Err(refusal);
    }
    let out = condition(&text)?;
    whole(&out)?;
    Ok(out)
}

/// The statement `stmt` held to the policies of the tables it names
/// (module comment). `substitute` puts the session's values in a policy's
/// expression (`current_user`), which runs as part of the statement.
pub fn rewrite(ctx: &Context, stmt: &str, actor: &Actor<'_>, substitute: &dyn Fn(&str) -> String) -> Result<Applied, Refusal> {
    rewrite_locked(ctx, stmt, actor, substitute, &[])
}

/// [`rewrite`], for a query whose locking clause was run ahead of it and
/// taken out: `locked` are the relations it locked, each with the name its
/// columns go by. PostgreSQL reads those rows under the UPDATE policies too.
pub fn rewrite_locked(
    ctx: &Context,
    stmt: &str,
    actor: &Actor<'_>,
    substitute: &dyn Fn(&str) -> String,
    locked: &[(String, String)],
) -> Result<Applied, Refusal> {
    rewrite_within(ctx, stmt, ctx.own_seat(actor)?, substitute, locked, &mut Vec::new())
}

/// The policies of `table` for `command` (their `USING`) as a condition on
/// one row of it, in [`Applied::text`], with the names it writes and the
/// relations it reads; `None` when none holds `actor`.
pub fn row_condition(
    ctx: &Context,
    table: &str,
    actor: &Actor<'_>,
    substitute: &dyn Fn(&str) -> String,
    command: &str,
) -> Result<Option<Applied>, Refusal> {
    let governed = ctx.holding(actor, table);
    if governed.is_empty() {
        return Ok(None);
    }
    let seat = ctx.own_seat(actor)?;
    let held_now = std::cell::RefCell::new(std::collections::HashSet::from([table.to_string()]));
    let mut policy = |command: &str, check: bool, only: Only<'_>| {
        policies_on(ctx, seat, substitute, &mut Vec::new(), &governed, table, command, check, only, &held_now)
    };
    let text = policy(command, false, Only::All)?;
    let steps = steps_of(ctx, seat, &governed, &[(command, false)], &mut policy)?;
    let names = names_written(std::iter::once(text.as_str()));
    let reads = relations_read(std::iter::once(text.as_str()));
    Ok(Some(Applied { text: Some(text), names, reads, steps, held: held_now.into_inner(), ..Applied::default() }))
}

/// Every name `texts` write, lowercased.
fn names_written<'a>(texts: impl Iterator<Item = &'a str>) -> std::collections::HashSet<String> {
    texts.flat_map(crate::core::rql::lock_set::named_words).map(|w| w.name.to_ascii_lowercase()).collect()
}

/// Every relation `texts` read.
fn relations_read<'a>(texts: impl Iterator<Item = &'a str>) -> std::collections::HashSet<String> {
    texts.flat_map(crate::core::rql::lock_set::relation_references).map(|r| r.name).collect()
}

/// `pred`, a policy's expression, where `user` is `current_user`.
fn read_by(pred: String, user: &Who) -> String {
    let probe = format!("SELECT {pred}");
    match crate::pgwire::with_user(&probe, &user.role) {
        Some(text) => text.strip_prefix("SELECT ").map(str::to_string).unwrap_or(text),
        None => pred,
    }
}

/// Which policies' condition is asked for.
#[derive(Clone, Copy)]
enum Only<'a> {
    All,
    Permissive,
    /// The restrictive one of this name.
    Restrictive(&'a str),
}

/// A condition a row must pass and the policy a refusal names for it: a
/// restrictive one's name, none for what the permissive ones make together.
pub type Step = (Option<String>, String);

/// The conditions of `commands`, each with whether its WITH CHECK is asked, one
/// by one as PostgreSQL asks them: the permissive policies of a command, then
/// its restrictive ones by name. Empty where no policy could be named.
fn steps_of(
    ctx: &Context,
    seat: usize,
    governed: &[String],
    commands: &[(&str, bool)],
    policy: &mut dyn FnMut(&str, bool, Only<'_>) -> Result<String, Refusal>,
) -> Result<Vec<Step>, Refusal> {
    let mut named = Vec::with_capacity(commands.len());
    for (command, _) in commands {
        let mut names = std::collections::BTreeSet::new();
        for table in governed {
            names.extend(ctx.policies_for(table, seat, command)?.into_iter().filter(|p| !p.permissive).map(|p| p.name));
        }
        named.push(names);
    }
    if named.iter().all(|names| names.is_empty()) {
        return Ok(Vec::new());
    }
    let mut steps = Vec::new();
    for ((command, check), names) in commands.iter().zip(named) {
        steps.push((None, policy(command, *check, Only::Permissive)?));
        for name in names {
            let condition = policy(command, *check, Only::Restrictive(&name))?;
            if !condition.is_empty() {
                steps.push((Some(name), condition));
            }
        }
    }
    Ok(steps)
}

/// The policies of `command` on the tables `governed`, `relation` being the
/// one they hold, with the session's values in them and their own reads held
/// (added to `held_now`).
#[allow(clippy::too_many_arguments)]
fn policies_on(
    ctx: &Context,
    seat: usize,
    substitute: &dyn Fn(&str) -> String,
    within: &mut Vec<String>,
    governed: &[String],
    relation: &str,
    command: &str,
    check: bool,
    only: Only<'_>,
    held_now: &std::cell::RefCell<std::collections::HashSet<String>>,
) -> Result<String, Refusal> {
    let mut all = Vec::with_capacity(governed.len());
    for table in governed {
        let mut policies = ctx.policies_for(table, seat, command)?;
        let pred = match only {
            Only::All => predicate(&policies, &ctx.rows, &ctx.actor(seat), command, check),
            Only::Permissive => {
                policies.retain(|p| p.permissive);
                predicate(&policies, &ctx.rows, &ctx.actor(seat), command, check)
            }
            Only::Restrictive(name) => {
                let found = policies.iter().find(|p| !p.permissive && p.name == name);
                match found.and_then(|p| if check { p.check.as_ref().or(p.using.as_ref()) } else { p.using.as_ref() }) {
                    Some(expression) => format!("({expression})"),
                    None => continue,
                }
            }
        };
        let pred = requalified(pred, table, &crate::core::rql::views::quote_ident(relation));
        let pred = match &ctx.seats[seat].user {
            Some(user) => read_by(pred, user),
            None => pred,
        };
        let pred = substitute(&pred);
        if !crate::core::sql_scan::contains_ignore_ascii_case(&pred, b"SELECT") {
            all.push(pred);
            continue;
        }
        let key = table.to_ascii_lowercase();
        if within.contains(&key) {
            return Err(("42P17", format!("infinite recursion detected in policy for relation \"{table}\"")));
        }
        within.push(key);
        let probe = format!("SELECT 1 WHERE {pred}");
        let inner = rewrite_within(ctx, &probe, seat, substitute, &[], within);
        within.pop();
        let inner = inner?;
        held_now.borrow_mut().extend(inner.held);
        all.push(match inner.text {
            Some(text) => text
                .strip_prefix("SELECT 1 WHERE ")
                .map(str::to_string)
                .ok_or_else(|| ("0A000", format!("the policies of table \"{table}\" cannot be held to those of what they read")))?,
            None => pred,
        });
    }
    Ok(all.join(" AND "))
}

/// Where a write stands in a statement.
struct WritePlace {
    /// Its tokens, from its first word on.
    toks: std::ops::Range<usize>,
    /// The `WITH` item it is, by its place; `None` for the statement itself.
    part: Option<usize>,
}

/// The write whose target stands at token `at`: the statement itself, the one
/// after its `WITH`, or an item of that. `None` anywhere else (deeper, or
/// under a `WITH` of the item's own), which nothing holds row by row.
fn write_place(
    toks: &[crate::core::rql::lock_set::Tok<'_>],
    items: &[crate::core::rql::lock_set::CteItem],
    at: usize,
) -> Option<WritePlace> {
    use crate::core::rql::lock_set::{is_kw, query_around, Tok};
    let writes = |i: usize| toks.get(i).is_some_and(|t| ["INSERT", "UPDATE", "DELETE"].iter().any(|kw| is_kw(t, kw)));
    let around = query_around(toks, at);
    if !toks.first().is_some_and(|t| is_kw(t, "WITH")) {
        return (around.start == 0 && writes(0)).then_some(WritePlace { toks: around, part: None });
    }
    // The first item is the statement's own: its last scope is what follows
    // the clause.
    let main = items.first()?.scopes.last()?.clone();
    if around.start == 0 {
        return (main.contains(&at) && writes(main.start)).then_some(WritePlace { toks: main, part: None });
    }
    let open = around.start.checked_sub(1)?;
    let depth = toks[..open].iter().fold(0i64, |depth, t| match t {
        Tok::Punct('(') => depth + 1,
        Tok::Punct(')') => depth - 1,
        _ => depth,
    });
    if depth != 0 || around.start >= main.start || !writes(around.start) {
        return None;
    }
    let own = |item: &&crate::core::rql::lock_set::CteItem| item.scopes.last().is_some_and(|s| s.start == main.start);
    let part = items.iter().filter(own).filter(|item| item.name_at < open).count().checked_sub(1)?;
    Some(WritePlace { toks: around, part: Some(part) })
}

/// Which write of `stmt` writes `relation`, the first that does, as in
/// [`RowChecks::part`]; `None` where that is one [`write_place`] does not read.
pub(crate) fn write_part(stmt: &str, relation: &str) -> Option<Option<usize>> {
    use crate::core::rql::lock_set::{cte_items, relation_references, tokens_spanned};
    let (toks, spans) = tokens_spanned(stmt);
    let written = relation_references(stmt).into_iter().find(|r| r.is_written() && r.name == relation)?;
    let at = token_at(&spans, written.span.start)?;
    write_place(&toks, &cte_items(&toks), at).map(|place| place.part)
}

/// Which write of `stmt` names its target at the byte `at`, as [`write_part`]
/// has it, and the table.
pub(crate) fn write_at(stmt: &str, at: usize) -> Option<(Option<usize>, String)> {
    use crate::core::rql::lock_set::{cte_items, relation_references, tokens_spanned};
    let written = relation_references(stmt).into_iter().find(|r| r.is_written() && r.span.start == at)?;
    let (toks, spans) = tokens_spanned(stmt);
    let place = write_place(&toks, &cte_items(&toks), token_at(&spans, at)?)?;
    Some((place.part, written.name))
}

/// The write `part` of `stmt`, and the table it writes.
pub(crate) fn write_of(stmt: &str, part: Option<usize>) -> Option<(&str, String)> {
    use crate::core::rql::lock_set::{cte_items, relation_references, tokens_spanned};
    let (toks, spans) = tokens_spanned(stmt);
    let items = cte_items(&toks);
    relation_references(stmt).into_iter().filter(|r| r.is_written()).find_map(|r| {
        let place = write_place(&toks, &items, token_at(&spans, r.span.start)?).filter(|place| place.part == part)?;
        let end = spans.get(place.toks.end).map_or(stmt.len(), |s| s.start);
        Some((stmt.get(spans.get(place.toks.start)?.start..end)?, r.name))
    })
}

/// What an `INSERT`'s `ON CONFLICT` clause, if it has one among the tokens
/// `query`, asks: whether it names the key or constraint (which reads the
/// table, as PostgreSQL has it), and whether it may change a row.
fn conflict_clause(toks: &[crate::core::rql::lock_set::Tok<'_>], query: std::ops::Range<usize>) -> (bool, bool) {
    use crate::core::rql::lock_set::{find_at_depth, is_kw, Tok};
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| is_kw(t, kw));
    let clause = |i: usize| {
        i > 0
            && is(i, "CONFLICT")
            && is(i - 1, "ON")
            && (toks.get(i + 1) == Some(&Tok::Punct('(')) || is(i + 1, "ON") || is(i + 1, "DO"))
    };
    let (mut named, mut updates, mut from) = (false, false, query.start);
    // A join's `ON conflict(…)` is taken for one too: held to more, not less.
    while let Some(at) = find_at_depth(toks, from..query.end, clause) {
        named |= !is(at + 1, "DO");
        updates |= find_at_depth(toks, at + 1..query.end, |i| is(i, "DO") && is(i + 1, "UPDATE")).is_some();
        from = at + 1;
    }
    (named, updates)
}

/// [`rewrite_locked`] inside the policies of the tables in `within`: a
/// policy's expression is run with the querying role's rights, as in
/// PostgreSQL, so a table it reads is held to that table's own policies, and
/// a policy that comes back to a table it is already inside is refused
/// (42P17).
fn rewrite_within(
    ctx: &Context,
    stmt: &str,
    seat: usize,
    substitute: &dyn Fn(&str) -> String,
    locked: &[(String, String)],
    within: &mut Vec<String>,
) -> Result<Applied, Refusal> {
    crate::core::stack_limit::must();
    use crate::core::rql::lock_set::{cte_at, cte_items, find_at_depth, is_kw, label_of, locks_relation, query_around, tokens_spanned};
    use crate::core::rql::views::quote_ident;
    // What is added at the end stands before an extended statement's `;`.
    let stmt = stmt.trim_end().trim_end_matches(';').trim_end();
    // The predicates go beside the statement's own conditions, in
    // parentheses: a `)` that closes nothing would end those, and what
    // follows it would be held to nothing.
    if let Some(problem) = crate::core::rql::lock_set::unclosed(stmt, true) {
        return Err(("42601", problem));
    }
    let (toks, spans) = tokens_spanned(stmt);
    let references = crate::core::rql::lock_set::relation_references(stmt);
    let items = cte_items(&toks);
    if items.is_empty() && crate::core::rql::cte::has_with_clause(stmt) {
        // Its items may be read as such later on, and stand in for a table.
        return Err(("42601", "syntax error in the WITH clause".to_string()));
    }
    // The relations the text now holds to their policies, for `Applied`.
    let held_now = std::cell::RefCell::new(std::collections::HashSet::<String>::new());
    // What a policy reads is read as its own seat.
    let writers: &[(Option<usize>, usize, bool)] = if within.is_empty() { &ctx.writes_as } else { &[] };
    let mut policy = |seat: usize, governed: &[String], relation: &str, command: &str, check: bool, only: Only<'_>| -> Result<String, Refusal> {
        policies_on(ctx, seat, substitute, within, governed, relation, command, check, only, &held_now)
    };
    let marks = marks_in(&ctx.database, &ctx.parents, stmt, &references);
    // Where the views' tables stand: no `WITH` item of the reader's is read
    // there.
    let mut viewed: Vec<usize> = Vec::new();
    let mut replaced: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let mut checks: Vec<RowChecks> = Vec::new();
    // The tables written, which are written again by their bare names.
    let mut targets: Vec<String> = Vec::new();
    // Written by the rewrite of `search(...)`, before this one.
    let searches = stmt.contains(crate::core::search::MATCH_FUNCTION);
    // Whether a table held to policies may be one that is searched.
    let mut searches_held = false;
    let searchable = |name: &str| {
        ctx.database.schema_view(name).is_some_and(|view| view.schema().fields.iter().any(|f| crate::core::search::is_companion(&f.name)))
    };
    // The items a reference to a held table's name reads.
    let mut shadowing: Vec<usize> = Vec::new();
    // What the queries group by besides, where a table became a derived one.
    let mut grouped: Vec<(std::ops::Range<usize>, String)> = Vec::new();
    let mut bare = false;
    for (n, r) in references.iter().enumerate() {
        if let Some(marked) = marks.get(n).and_then(Option::as_ref) {
            // A view's read: its owner's policies, or none.
            let read = &marked.read;
            let owner = Actor { role: &read.owner.role, superuser: read.owner.superuser };
            let governed = ctx.holding(&owner, &r.name);
            let seat = ctx.seat(&read.owner, read.user.as_ref());
            // Every way on from here puts the predicates in, or refuses; and
            // where no policy holds its owner, there is none to put in.
            if !governed.is_empty() || seat.is_some_and(|seat| ctx.is_free(seat, &r.name)) {
                held_now.borrow_mut().insert(r.name.clone());
            }
            searches_held |= searches && !governed.is_empty() && searchable(&r.name);
            let quoted = quote_ident(&r.name);
            let whole = if marked.own { whole_read(&toks, marked.label) } else { None };
            viewed.extend(token_at(&spans, r.span.start));
            if governed.is_empty()
                && let Some(whole) = &whole
            {
                // The table itself, as the view names it: with its key, its
                // indexes and its system columns.
                let table = if whole.only { format!("ONLY {quoted}") } else { quoted.clone() };
                let mut end = spans[whole.toks.end - 1].end;
                if named_alike(&toks, whole.toks.end, &r.name) {
                    end = spans[whole.toks.end + 1].end;
                }
                replaced.push((spans[whole.toks.start].start..end, table));
                bare = true;
                continue;
            }
            let mut held = |command: &str| -> Result<String, Refusal> {
                let seat = seat.ok_or_else(|| {
                    ("0A000", format!("the row-level security policies of table \"{}\" were not read for role \"{}\"", r.name, read.owner.role))
                })?;
                policy(seat, &governed, &r.name, command, false, Only::All)
            };
            if !governed.is_empty()
                && let Some(whole) = &whole
            {
                let query = query_around(&toks, whole.toks.start);
                let label = label_of(&toks, whole.toks.end, &r.name);
                if locks_relation(&toks, &query, &label) {
                    // In the view's own WHERE, as below: the rows of a derived
                    // table are not locked.
                    let read = crate::core::rql::lock_set::RelationRef {
                        span: spans[whole.toks.start].start..spans[whole.toks.end - 1].end,
                        ..r.clone()
                    };
                    let whole_query = query.clone();
                    let Some((alias, condition, end)) = lone_relation(stmt, &toks, &spans, query, whole.toks.start, &read) else {
                        return Err((
                            "0A000",
                            format!(
                                "a locking clause of a view on table {} with row-level security is supported only in a query that reads it alone",
                                r.name
                            ),
                        ));
                    };
                    lockable_alone(ctx, stmt, &toks, &spans, whole_query, &r.name)?;
                    let mut pred = held("SELECT")?;
                    if !ctx.locks_read {
                        pred = format!("{pred} AND {}", held("UPDATE")?);
                    }
                    let pred = own_rows(ctx, r, &alias, pred)?;
                    replaced.push((read.span, if whole.only { format!("ONLY {quoted}") } else { quoted }));
                    match condition {
                        Some(at) => {
                            replaced.push((at..at, format!(" {pred} AND (")));
                            replaced.push((end..end, ") ".to_string()));
                        }
                        None => replaced.push((end..end, format!(" WHERE {pred} "))),
                    }
                    continue;
                }
            }
            let condition = match governed.is_empty() {
                true => String::new(),
                false if read.locks && !ctx.locks_read => format!(" WHERE {} AND {}", held("SELECT")?, held("UPDATE")?),
                false => format!(" WHERE {}", held("SELECT")?),
            };
            let alone = matches!(toks.get(marked.label + 1), None | Some(crate::core::rql::lock_set::Tok::Punct(')')));
            // (One whose rows are locked is asked for its key by the mark.)
            replaced.push(match marked.own && alone && !read.locks {
                // All of `(SELECT * FROM t AS mark)`.
                true => (r.span.start..spans[marked.label].end, format!("{quoted}{condition}")),
                false => {
                    let alias = if r.aliased { String::new() } else { format!(" AS {quoted}") };
                    (r.span.clone(), format!("(SELECT * FROM {quoted}{condition}){alias}"))
                }
            });
            if let Some(whole) = whole {
                grouped.extend(grouped_whole(ctx, stmt, &toks, &spans, whole.toks.start, whole.toks.end, &r.name));
            }
            continue;
        }
        let writes_as = if writers.is_empty() || !r.is_written() {
            None
        } else {
            let place = token_at(&spans, r.span.start).and_then(|at| write_place(&toks, &items, at)).ok_or_else(|| {
                ("0A000", format!("a write to table {} through a view is not supported under a WITH of its own", r.name))
            })?;
            writers.iter().find(|(part, ..)| *part == place.part).map(|(_, seat, reads)| (*seat, *reads))
        };
        let seat = writes_as.map_or(seat, |(seat, _)| seat);
        let governed = ctx.holding(&ctx.actor(seat), &r.name);
        if governed.is_empty() {
            // (Not the statement's role, which the seat of the first is, but
            // an owner whom no policy holds.)
            if seat != 0 && ctx.is_free(seat, &r.name) {
                held_now.borrow_mut().insert(r.name.clone());
            }
            continue;
        }
        searches_held |= searches && searchable(&r.name);
        let Some(at) = token_at(&spans, r.span.start) else {
            return Err(("0A000", format!("table {} with row-level security is read in a way that cannot be held to its policies", r.name)));
        };
        let one_word = spans[at] == r.span;
        if one_word
            && !r.is_written()
            && let Some(item) = cte_at(&items, &r.name, at)
        {
            shadowing.push(item);
            continue;
        }
        // Every way on from here puts the predicates in, or refuses.
        held_now.borrow_mut().insert(r.name.clone());
        let next = spans.partition_point(|s| s.start < r.span.end);
        let label = label_of(&toks, next, &r.name);
        // A query's locking clause (`FOR UPDATE`, `FOR SHARE`) takes a row
        // lock, not a write: the rows are those it may read and, as in
        // PostgreSQL, those its UPDATE policies let it change.
        let query = query_around(&toks, at);
        if r.locking && locks_relation(&toks, &query, &label) {
            // In the query's own WHERE: the rows of a derived table are
            // not locked, and a lock that takes nothing hands every session
            // the same rows.
            let whole_query = query.clone();
            let Some((alias, condition, end)) = lone_relation(stmt, &toks, &spans, query, at, r) else {
                return Err((
                    "0A000",
                    format!("a locking clause on table {} with row-level security is supported only in a query that reads it alone", r.name),
                ));
            };
            lockable_alone(ctx, stmt, &toks, &spans, whole_query, &r.name)?;
            let mut pred = policy(seat, &governed, &r.name, "SELECT", false, Only::All)?;
            if !ctx.locks_read {
                pred = format!("{pred} AND {}", policy(seat, &governed, &r.name, "UPDATE", false, Only::All)?);
            }
            let pred = own_rows(ctx, r, &alias, pred)?;
            match condition {
                Some(at) => {
                    replaced.push((at..at, format!(" {pred} AND (")));
                    replaced.push((end..end, ") ".to_string()));
                }
                None => replaced.push((end..end, format!(" WHERE {pred} "))),
            }
            continue;
        }
        if !r.is_written() {
            let mut pred = policy(seat, &governed, &r.name, "SELECT", false, Only::All)?;
            // By its label where the table is read more than once; a
            // partition by its parent's name, whose label it lost.
            let alone = references.iter().filter(|x| x.name == r.name).count() == 1;
            let was_locked = locked.iter().any(|(name, of)| {
                (*name == r.name && (alone || *of == label)) || governed.iter().any(|g| g == name && *g != r.name)
            });
            if was_locked && !ctx.locks_read {
                pred = format!("{pred} AND {}", policy(seat, &governed, &r.name, "UPDATE", false, Only::All)?);
            }
            let quoted = quote_ident(&r.name);
            let mut held = String::new();
            if searches {
                // Inside the query's own `WHERE`, a subquery of the policy
                // would make it a join of its own.
                let inline = !was_locked && !crate::core::sql_scan::contains_ignore_ascii_case(&pred, b"SELECT");
                match held_search(ctx, stmt, &toks, &spans, query, at, r, &label, inline) {
                    Some(HeldSearch::Beside { alias, from, to }) => {
                        let pred = own_rows(ctx, r, &alias, pred)?;
                        replaced.push((from..from, format!(" {pred} AND (")));
                        replaced.push((to..to, ") ".to_string()));
                        continue;
                    }
                    Some(HeldSearch::Within(search)) => held = format!(" AND {search}"),
                    None => {}
                }
            }
            let derived = format!("(SELECT * FROM {quoted} WHERE {pred}{held})");
            replaced.push((r.span.clone(), if r.aliased { derived } else { format!("{derived} AS {quoted}") }));
            grouped.extend(grouped_whole(ctx, stmt, &toks, &spans, at, next, &r.name));
            continue;
        }
        // The target of the statement, or of an item of its WITH: anything
        // else is refused rather than half held.
        let place = write_place(&toks, &items, at).filter(|place| {
            let first = references.iter().find(|x| x.is_written() && x.span.start >= spans[place.toks.start].start);
            first.is_some_and(|x| x.span == r.span)
        });
        let Some(WritePlace { toks: write, part }) = place else {
            return Err((
                "0A000",
                format!(
                    "a write to table {} with row-level security is supported as the statement itself or an item of its WITH, \
                     not under a WITH of that item's own",
                    r.name
                ),
            ));
        };
        targets.push(r.name.clone());
        let head = ["INSERT", "UPDATE", "DELETE"].into_iter().find(|kw| is_kw(&toks[write.start], kw)).unwrap_or("");
        let returning = find_at_depth(&toks, write.clone(), |i| is_kw(&toks[i], "RETURNING"));
        // The write alone, and where its `RETURNING` or it ends.
        let (began, ended) = (spans[write.start].start, spans.get(write.end).map_or(stmt.len(), |s| s.start));
        let end = returning.map_or(ended, |i| spans[i].start);
        let target = write_target(&stmt[began..end]);
        // The SELECT policies hold the rows a statement reads, and a new row
        // it could read back, as in PostgreSQL: one that reads no column of
        // the table needs no right to read it.
        let of_write = crate::core::rql::lock_set::RelationRef { span: r.span.start - began..r.span.end - began, ..r.clone() };
        // (The condition of a view it is written through is not its own.)
        let mut reads = match writes_as {
            Some((_, reads)) => reads,
            None => reads_target(ctx, &of_write, target.as_ref(), &stmt[began..ended], returning.map(|i| spans[i].end - began)),
        };
        let (named, updates) = if head == "INSERT" { conflict_clause(&toks, write.clone()) } else { (false, false) };
        // The key it looks for is read, and the row a DO UPDATE changes.
        reads |= named || updates;
        let mut held = |command: &str, check: bool| -> Result<String, Refusal> {
            let mut pred = policy(seat, &governed, &r.name, command, check, Only::All)?;
            if reads {
                pred = format!("{pred} AND {}", policy(seat, &governed, &r.name, "SELECT", false, Only::All)?);
            }
            Ok(pred)
        };
        if head == "INSERT" {
            let new = held("INSERT", true)?;
            let updated = match updates {
                true => Some((held("UPDATE", false)?, held("UPDATE", true)?)),
                false => None,
            };
            let mut steps = |command: &str, check: bool| {
                let commands = [(command, check), ("SELECT", false)];
                let mut policy = |command: &str, check: bool, only: Only<'_>| policy(seat, &governed, &r.name, command, check, only);
                steps_of(ctx, seat, &governed, &commands[..1 + usize::from(reads)], &mut policy)
            };
            let new_steps = steps("INSERT", true)?;
            let conflict = match updated {
                Some((there, updated)) => {
                    Some(ConflictChecks { there, updated, there_steps: steps("UPDATE", false)?, updated_steps: steps("UPDATE", true)? })
                }
                None => None,
            };
            checks.push(RowChecks { part, table: r.name.clone(), held_by: governed.clone(), new, new_steps, conflict, views: Vec::new(), shown: Vec::new(), rows: None });
            continue;
        }
        if head == "UPDATE" {
            let new = held("UPDATE", true)?;
            let mut policy = |command: &str, check: bool, only: Only<'_>| policy(seat, &governed, &r.name, command, check, only);
            let new_steps = steps_of(ctx, seat, &governed, &[("UPDATE", true), ("SELECT", false)][..1 + usize::from(reads)], &mut policy)?;
            checks.push(RowChecks { part, table: r.name.clone(), held_by: governed.clone(), new, new_steps, conflict: None, views: Vec::new(), shown: Vec::new(), rows: None });
        }
        let mut pred = policy(seat, &governed, &r.name, head, false, Only::All)?;
        if reads {
            // The rows it changes are rows it can see.
            pred = format!("{pred} AND {}", policy(seat, &governed, &r.name, "SELECT", false, Only::All)?);
        }
        // Beside another relation the policy's own column names would be
        // ambiguous: its rows are named by their key instead, or they are
        // written by its qualifier ([`joined_rows`]). Under an alias they
        // are written by it.
        let own = pred.clone();
        let pred = match &target {
            Some(target) if target.joined.is_some() => joined_rows(ctx, r, &target.qualifier, &pred)?,
            Some(target) if r.aliased => aliased_rows(ctx, r, &target.qualifier, pred)?,
            _ => pred,
        };
        let condition = find_at_depth(&toks, write.start..returning.unwrap_or(write.end), |i| is_kw(&toks[i], "WHERE"));
        if let Some(target) = &target {
            use crate::core::rql::held_rows::{asked_too_soon, Asking, HeldRows, UNHELD};
            let from = target.joined.map_or_else(|| target.text.clone(), |list| format!("{}, {list}", target.text));
            let client = condition.map_or("", |at| &stmt[spans[at].end..end]);
            let whole = if condition.is_some() { format!("{pred} AND ({client})") } else { pred.clone() };
            let write = Asking {
                table: &r.name,
                from: &from,
                joined: target.joined.is_some(),
                set: target.set,
                condition: &whole,
                client,
                beside_items: !items.is_empty(),
            };
            if asked_too_soon(&ctx.database, &write) {
                let rows = Some(HeldRows { conditions: vec![(r.name.clone(), own)], written: Some(pred.clone()) });
                match checks.last_mut().filter(|_| head == "UPDATE") {
                    Some(check) => check.rows = rows,
                    None => {
                        let new = UNHELD.to_string();
                        checks.push(RowChecks { part, table: r.name.clone(), held_by: governed.clone(), new, new_steps: Vec::new(), conflict: None, views: Vec::new(), shown: Vec::new(), rows });
                    }
                }
            }
        }
        match condition {
            Some(at) => {
                let after = spans[at].end;
                replaced.push((after..after, format!(" {pred} AND (")));
                replaced.push((end..end, ") ".to_string()));
            }
            None => replaced.push((end..end, format!(" WHERE {pred} "))),
        }
    }
    // The marks left are the names of derived tables.
    if !marks.is_empty() {
        for (t, span) in toks.iter().zip(&spans) {
            if let crate::core::rql::lock_set::Tok::Word { text, .. } = t
                && crate::core::rql::view_marks::read_of(&ctx.database, text).is_some()
                && !replaced.iter().any(|(r, _)| r.start <= span.start && span.end <= r.end)
            {
                replaced.push((span.clone(), crate::core::rql::view_marks::TAKEN.to_string()));
            }
        }
    }
    if replaced.is_empty() && checks.is_empty() && shadowing.is_empty() {
        return Ok(Applied { held: held_now.into_inner(), ..Applied::default() });
    }
    let added = || replaced.iter().map(|(_, text)| text.as_str()).chain(checks.iter().flat_map(RowChecks::texts));
    let mut names = names_written(added());
    let reads = relations_read(added());
    names.extend(targets.iter().map(|table| table.to_ascii_lowercase()));
    replaced.extend(grouped);
    if searches_held {
        // The figures a score is worked out with are of every row.
        replaced.extend(crate::core::search::sql::unmeasured(stmt, &toks, &spans));
    }
    replaced.extend(renamed_items(stmt, &toks, &spans, &references, &items, &names, &shadowing, &viewed));
    // Every edit at its place in the original text, applied from the last:
    // a replacement may stand after the WHERE (a subquery in it) as well as
    // before it (a FROM or USING list).
    let mut text = stmt.to_string();
    replaced.sort_by(|(a, _), (b, _)| b.start.cmp(&a.start).then(b.end.cmp(&a.end)));
    for (span, value) in replaced {
        text.replace_range(span, &value);
    }
    Ok(Applied { text: Some(text.trim_end().to_string()), checks, names, reads, bare, steps: Vec::new(), held: held_now.into_inner() })
}

/// All of a `(SELECT * FROM t AS mark)`.
struct WholeRead {
    toks: std::ops::Range<usize>,
    /// It is `ONLY t`.
    only: bool,
}

/// The derived table that is whole rows of the one relation whose mark is the
/// token `label`; `None` when it is anything else by now.
fn whole_read(toks: &[crate::core::rql::lock_set::Tok<'_>], label: usize) -> Option<WholeRead> {
    use crate::core::rql::lock_set::{is_kw, Tok};
    if toks.get(label + 1) != Some(&Tok::Punct(')')) {
        return None;
    }
    let open = toks[..label].iter().rposition(|t| *t == Tok::Punct('('))?;
    let from = (open..label).find(|&i| is_kw(&toks[i], "FROM"))?;
    let list = &toks[open + 1..from];
    let own = crate::pgwire::TABLEOID_COLUMNS;
    let whole = match list {
        [select, Tok::Punct('*')] => is_kw(select, "SELECT"),
        [select, Tok::Punct('*'), Tok::Punct(','), oid, Tok::Punct(','), name] => {
            is_kw(select, "SELECT") && is_kw(oid, own[0]) && is_kw(name, own[1])
        }
        _ => false,
    };
    // Nothing between the table and its mark.
    let only = is_kw(&toks[from + 1], "ONLY");
    let table = from + 1 + usize::from(only);
    let named = toks[table..label].iter().all(|t| matches!(t, Tok::Word { .. } | Tok::Punct('.')));
    (whole && named).then_some(WholeRead { toks: open..label + 2, only })
}

/// Whether what follows at `next` is the alias `AS name`, without columns.
fn named_alike(toks: &[crate::core::rql::lock_set::Tok<'_>], next: usize, name: &str) -> bool {
    use crate::core::rql::lock_set::{column_key, is_kw, Tok};
    toks.get(next).is_some_and(|t| is_kw(t, "AS"))
        && matches!(toks.get(next + 1), Some(Tok::Word { text, quoted }) if column_key(text, *quoted) == name)
        && toks.get(next + 2) != Some(&Tok::Punct('('))
}

/// The columns to group by as well, where the query that reads the table
/// `name` (the tokens from `at` to `next`, its alias after them) groups by
/// its key: a derived table has none, and the others of its columns that the
/// query reads go with the key, as PostgreSQL has them.
fn grouped_whole(
    ctx: &Context,
    stmt: &str,
    toks: &[crate::core::rql::lock_set::Tok<'_>],
    spans: &[std::ops::Range<usize>],
    at: usize,
    next: usize,
    name: &str,
) -> Option<(std::ops::Range<usize>, String)> {
    use crate::core::rql::lock_set::{column_key, find_at_depth, is_kw, label_of, query_around, Tok};
    const ENDS: [&str; 10] = ["HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR", "UNION", "INTERSECT", "EXCEPT"];
    let query = query_around(toks, at);
    let is = |i: usize, kw: &str| toks.get(i).is_some_and(|t| is_kw(t, kw));
    let group = find_at_depth(toks, next..query.end, |i| is(i, "GROUP") && is(i + 1, "BY"))?;
    // Not that of the next query of a UNION.
    if find_at_depth(toks, next..group, |i| ENDS[7..].iter().any(|kw| is(i, kw))).is_some() {
        return None;
    }
    let end = find_at_depth(toks, group..query.end, |i| ENDS.iter().any(|kw| is(i, kw))).unwrap_or(query.end);
    let view = ctx.database.schema_view(name)?;
    let key = crate::core::rql::triggers::naming_columns(view.schema())?;
    let columns: Vec<String> = crate::core::rql::nullable::visible_fields(&view.schema().fields).iter().map(|f| f.name.clone()).collect();
    let label = label_of(toks, next, name);
    let word = |i: usize| match toks.get(i) {
        Some(Tok::Word { text, quoted }) => Some(column_key(text, *quoted)),
        _ => None,
    };
    let dot = |i: usize| toks.get(i) == Some(&Tok::Punct('.'));
    // The column of the table that an item of a list is, and nothing more.
    let column = |item: std::ops::Range<usize>| -> Option<String> {
        let at = match item.len() {
            1 => item.start,
            3 if dot(item.start + 1) && word(item.start)? == label => item.start + 2,
            _ => return None,
        };
        word(at).filter(|c| columns.contains(c))
    };
    let items = |list: std::ops::Range<usize>| -> Vec<std::ops::Range<usize>> {
        let (mut out, mut start, mut depth) = (Vec::new(), list.start, 0usize);
        for i in list.clone() {
            match toks[i] {
                Tok::Punct('(') => depth += 1,
                Tok::Punct(')') => depth = depth.saturating_sub(1),
                Tok::Punct(',') if depth == 0 => {
                    out.push(start..i);
                    start = i + 1;
                }
                _ => {}
            }
        }
        out.push(start..list.end);
        out
    };
    // The select list of the query that reads it: from the last SELECT before
    // it, of those a UNION has.
    let last = |word: &str, past: usize| {
        let (mut found, mut from) = (None, query.start);
        while let Some(i) = find_at_depth(toks, from..past, |i| is(i, word) && !(i > 0 && is(i - 1, "DISTINCT"))) {
            found = Some(i);
            from = i + 1;
        }
        found
    };
    let from = last("FROM", at)?;
    let select = last("SELECT", from)?;
    let first = select + 1 + usize::from(is(select + 1, "ALL") || is(select + 1, "DISTINCT"));
    let listed = items(first..from);
    let by: Vec<String> = items(group + 2..end)
        .into_iter()
        .filter_map(|item| {
            if item.len() != 1 || toks[item.start] != Tok::Other {
                return column(item);
            }
            // By its place in the list, without the alias it has there.
            let place = stmt[spans[item.start].clone()].trim().parse::<usize>().ok()?;
            let named = listed.get(place.checked_sub(1)?)?.clone();
            let aliased = named.len() > 2 && is(named.end - 2, "AS");
            column(if aliased { named.start..named.end - 2 } else { named })
        })
        .collect();
    if key.is_empty() || !key.iter().all(|k| by.iter().any(|b| b.eq_ignore_ascii_case(k))) {
        return None;
    }
    // Every column of it that the query names; a `*` names them all.
    let star = (query.start..query.end).any(|i| {
        toks[i] == Tok::Punct('*')
            && i > 0
            && (["SELECT", "DISTINCT", "ALL"].iter().any(|kw| is(i - 1, kw))
                || toks[i - 1] == Tok::Punct(',')
                || (i > 1 && dot(i - 1) && word(i - 2).is_some_and(|w| w == label)))
    });
    let named = |c: &String| star || (query.start..query.end).any(|i| word(i).as_ref() == Some(c));
    let more: Vec<String> = columns
        .iter()
        .filter(|c| !by.contains(c) && named(c))
        .map(|c| format!(", {}.{}", crate::core::rql::views::quote_ident(&label), crate::core::rql::views::quote_ident(c)))
        .collect();
    let past = spans[end - 1].end;
    (!more.is_empty()).then(|| (past..past, more.concat()))
}

/// `stmt` with another name for each of its `WITH` items, at any depth, that
/// is called as one of `names` (lowercased), the relations that a text about
/// to be put into it reads: a view's query or a `SECURITY DEFINER` function's
/// body, which reads the catalogue's and never the statement's items. An item
/// is put in by name over the whole text, and one called as a table that text
/// reads was read there in its place. `None` when none is.
pub(crate) fn with_items_renamed(stmt: &str, names: &std::collections::HashSet<String>) -> Result<Option<String>, Refusal> {
    if names.is_empty() || !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"WITH") {
        return Ok(None);
    }
    let (toks, spans) = crate::core::rql::lock_set::tokens_spanned(stmt);
    let items = crate::core::rql::lock_set::cte_items(&toks);
    // One that is read as an item later on and is none here. (A view's query
    // may be as it was written.)
    let has = |needle: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(stmt, needle);
    let mut plain = std::borrow::Cow::Borrowed(stmt);
    if has(b"--") || has(b"/*") {
        plain = crate::core::rql::lexer_s1::strip_sql_comments(&plain).into();
    }
    if has(b"materialized") {
        plain = crate::core::sql_scan::statement_shorthands(&plain).into_owned().into();
    }
    match crate::core::rql::cte::split_with(&plain) {
        // A name that is none (`WITH pg_catalog.t AS …`) may be made one.
        Err(problem) => return Err((if problem.contains("not supported") { "0A000" } else { "42601" }, problem)),
        Ok(Some((defs, _)))
            if defs.iter().any(|d| names.contains(&d.name.to_lowercase()) && !items.iter().any(|i| i.name.eq_ignore_ascii_case(&d.name))) =>
        {
            return Err(("42601", "syntax error in the WITH clause".to_string()));
        }
        _ => {}
    }
    if !items.iter().any(|item| names.contains(&item.name.to_ascii_lowercase()) || names.contains(&item.name.to_lowercase())) {
        return Ok(None);
    }
    let references = crate::core::rql::lock_set::relation_references(stmt);
    let mut edits = renamed_items(stmt, &toks, &spans, &references, &items, names, &[], &[]);
    edits.sort_by_key(|(span, _)| std::cmp::Reverse(span.start));
    let mut text = stmt.to_string();
    for (span, value) in edits {
        text.replace_range(span, &value);
    }
    Ok(Some(text))
}

/// The edits that give another name to each `WITH` item of `stmt` named
/// like something the policies' text writes (`names`), and to those in
/// `shadowing`. A `WITH` item is put in by name, over the whole text, so one
/// named like a table a policy reads was read in its place, and the client
/// chose which rows the policy admits. A reference keeps the old name as its
/// alias, so the statement's columns still read. Those at the tokens
/// `viewed` are a view's, and read no item.
#[allow(clippy::too_many_arguments)]
fn renamed_items(
    stmt: &str,
    toks: &[crate::core::rql::lock_set::Tok<'_>],
    spans: &[std::ops::Range<usize>],
    references: &[crate::core::rql::lock_set::RelationRef],
    items: &[crate::core::rql::lock_set::CteItem],
    names: &std::collections::HashSet<String>,
    shadowing: &[usize],
    viewed: &[usize],
) -> Vec<(std::ops::Range<usize>, String)> {
    use crate::core::rql::lock_set::{column_key, cte_at, Tok};
    let mut out = Vec::new();
    let mut n = 0usize;
    let renamed: Vec<Option<String>> = items
        .iter()
        .enumerate()
        .map(|(i, item)| {
            if !shadowing.contains(&i) && !names.contains(&item.name.to_ascii_lowercase()) && !names.contains(&item.name.to_lowercase()) {
                return None;
            }
            loop {
                n += 1;
                let name = format!("__with_item_{n}");
                if !stmt.contains(&name) && !names.contains(&name) {
                    return Some(name);
                }
            }
        })
        .collect();
    for (item, name) in items.iter().zip(&renamed) {
        if let Some(name) = name {
            out.push((spans[item.name_at].clone(), name.clone()));
        }
    }
    for r in references {
        let Some(at) = token_at(spans, r.span.start).filter(|&at| spans[at] == r.span && !r.is_written() && !viewed.contains(&at)) else { continue };
        let Tok::Word { text, quoted } = &toks[at] else { continue };
        if let Some(name) = cte_at(items, &column_key(text, *quoted), at).and_then(|i| renamed[i].as_ref()) {
            // (`TABLE t` takes no alias.)
            let bare = r.aliased || at > 0 && crate::core::rql::lock_set::is_kw(&toks[at - 1], "TABLE");
            let alias = if bare { String::new() } else { format!(" AS {}", &stmt[r.span.clone()]) };
            out.push((r.span.clone(), format!("{name}{alias}")));
        }
    }
    out
}

/// `stmt` with another name for each `WITH` item that has the name of a
/// relation (`is_relation`), `None` when none has. The right to that relation
/// is not asked for a reference to the item, and by the other name nothing
/// can read the relation in its place.
pub(crate) fn items_apart(stmt: &str, is_relation: &dyn Fn(&str) -> bool) -> Option<String> {
    use crate::core::rql::lock_set::{cte_items, relation_references, tokens_spanned};
    if !crate::core::sql_scan::contains_ignore_ascii_case(stmt, b"WITH") {
        return None;
    }
    // `TABLE t` takes no alias: as the SELECT it is.
    let written = crate::core::sql_scan::statement_shorthands(stmt);
    let stmt = written.as_ref();
    let (toks, spans) = tokens_spanned(stmt);
    let items = cte_items(&toks);
    let names: std::collections::HashSet<String> =
        items.iter().filter(|item| is_relation(&item.name)).map(|item| item.name.to_ascii_lowercase()).collect();
    if names.is_empty() {
        return None;
    }
    let mut edits = renamed_items(stmt, &toks, &spans, &relation_references(stmt), &items, &names, &[], &[]);
    edits.sort_by(|(a, _), (b, _)| b.start.cmp(&a.start));
    let mut text = stmt.to_string();
    for (span, value) in edits {
        text.replace_range(span, &value);
    }
    Some(text)
}

/// Whether the write `stmt` of the table `r` names reads a column of it: in
/// a `SET` value, a `FROM` or `USING` list, its `WHERE` or its `RETURNING`
/// (whose list begins at byte `returning`). What PostgreSQL asks SELECT for.
/// Said yes when it cannot be told.
fn reads_target(
    ctx: &Context,
    r: &crate::core::rql::lock_set::RelationRef,
    target: Option<&WriteTarget<'_>>,
    stmt: &str,
    returning: Option<usize>,
) -> bool {
    use crate::core::rql::lock_set::{column_key, is_kw, tokens_spanned, Tok};
    let Some(view) = ctx.database.schema_view(&r.name) else { return true };
    let columns: Vec<String> = view
        .schema()
        .fields
        .iter()
        .filter(|f| !f.is_deleted && !crate::core::rql::nullable::is_hidden(&f.name))
        .map(|f| f.name.to_ascii_lowercase())
        .collect();
    drop(view);
    let qualifier = target.map(|t| t.qualifier.trim_matches('"').to_ascii_lowercase());
    const SYSTEM: [&str; 6] = ["ctid", "xmin", "xmax", "cmin", "cmax", "tableoid"];
    let named_in = |text: &str| {
        let (toks, _) = tokens_spanned(text);
        toks.iter().enumerate().any(|(i, t)| match t {
            // `*` as a column list; not a product, nor `count(*)`'s.
            Tok::Punct('*') => i == 0 || matches!(toks[i - 1], Tok::Punct(',' | '.')),
            Tok::Word { text, quoted } if i == 0 || !is_kw(&toks[i - 1], "AS") => {
                let word = column_key(text, *quoted).to_ascii_lowercase();
                columns.contains(&word)
                    || SYSTEM.contains(&word.as_str())
                    || word.eq_ignore_ascii_case(&r.name)
                    || qualifier.as_deref() == Some(word.as_str())
            }
            _ => false,
        })
    };
    if returning.is_some_and(|at| named_in(&stmt[at..])) {
        return true;
    }
    if crate::core::sql_scan::starts_with_keyword(stmt.trim_start(), "INSERT") {
        return false;
    }
    let Some(target) = target else { return true };
    // Where a piece of `stmt` ends in it.
    let end_of = |piece: &str| (piece.as_ptr() as usize + piece.len()).checked_sub(stmt.as_ptr() as usize).filter(|&at| at <= stmt.len());
    let update = crate::core::sql_scan::starts_with_keyword(stmt.trim_start(), "UPDATE");
    let after = if update {
        end_of(target.set)
    } else {
        // Past the target and its alias.
        let (toks, spans) = tokens_spanned(stmt);
        let next = toks.iter().zip(&spans).find(|(t, s)| {
            s.start >= r.span.end && ["USING", "WHERE", "RETURNING"].iter().any(|kw| is_kw(t, kw))
        });
        Some(next.map_or(stmt.len(), |(_, s)| s.end))
    };
    let Some(rest) = after.and_then(|at| stmt.get(at..)) else { return true };
    if named_in(rest) {
        return true;
    }
    update
        && crate::core::sql_scan::split_top_level(target.set, b',').iter().any(|item| match item.split_once('=') {
            // The engine's own count of a row's versions is no read of it.
            Some((column, _)) if column.trim().trim_matches('"') == crate::core::rql::row_version::COLUMN => false,
            Some((column, value)) => column.matches('"').count() % 2 == 1 || named_in(value),
            None => true,
        })
}

/// `ALTER ROLE from RENAME TO to`, for the policies that name the role:
/// kept under the old name, a restrictive policy stopped holding it.
pub async fn rename_role(database: &Arc<Database>, from: &str, to: &str, tx: Option<TxId>) -> Result<(), String> {
    for mut policy in load(database, None, tx).await? {
        if policy.roles.iter().any(|r| r == from) {
            for r in &mut policy.roles {
                if r.as_str() == from {
                    *r = to.to_string();
                }
            }
            store(database, &policy, tx).await?;
        }
    }
    Ok(())
}

/// The first policy that names `role`, as `policy p on table t`.
pub async fn naming_role(database: &Arc<Database>, role: &str, tx: Option<TxId>) -> Result<Option<String>, String> {
    let all = load(database, None, tx).await?;
    Ok(all.iter().find(|p| p.roles.iter().any(|r| r == role)).map(|p| format!("policy {} on table {}", p.name, p.table)))
}

/// `DROP OWNED BY role`: the role taken out of the policies that name it,
/// and a policy that names no other dropped, as PostgreSQL does.
pub async fn forget_role(database: &Arc<Database>, role: &str, tx: Option<TxId>) -> Result<(), String> {
    for mut policy in load(database, None, tx).await? {
        if !policy.roles.iter().any(|r| r == role) {
            continue;
        }
        policy.roles.retain(|r| r != role);
        if policy.roles.is_empty() {
            remove(database, &policy.table, Some(&policy.name), tx).await?;
        } else {
            store(database, &policy, tx).await?;
        }
    }
    Ok(())
}

/// `ALTER TABLE table RENAME COLUMN from TO to`, for the policies that name
/// the column, `table`'s and those that read it: PostgreSQL's know a column
/// by number and follow it. Refused (0A000) where a policy names it in a way
/// the text does not tell apart. `store_them` false only asks.
pub async fn rename_column(
    database: &Arc<Database>,
    table: &str,
    from: &str,
    to: &str,
    tx: Option<TxId>,
    store_them: bool,
) -> Result<(), Refusal> {
    if store_them {
        // Its comment follows it too, whatever the policies say.
        crate::core::rql::comments::rename_column(database, table, from, to, tx).await.map_err(|e| ("XX000", e))?;
        crate::core::rql::privileges::rename_column(database, table, from, to, tx).await.map_err(|e| ("XX000", e))?;
        // And the partial and expression indexes over it.
        crate::core::rql::declared_indexes::rename_column(database, table, from, to, tx).await.map_err(|e| ("XX000", e))?;
    }
    let has = |relation: &str| {
        relation.eq_ignore_ascii_case(table)
            || database
                .schema_view(relation)
                .is_some_and(|v| v.schema().fields.iter().any(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(from)))
    };
    for mut policy in load(database, None, tx).await.map_err(|e| ("XX000", e))? {
        let mut changed = false;
        for expr in [&mut policy.using, &mut policy.check].into_iter().flatten() {
            match with_column_renamed(expr, &policy.table, table, from, to, &has) {
                Ok(None) => {}
                Ok(Some(text)) => {
                    *expr = text;
                    changed = true;
                }
                Err(()) => {
                    return Err((
                        "0A000",
                        format!(
                            "cannot rename column \"{from}\" of table \"{table}\": policy {} on table {} names it in a \
                             subquery this cannot follow; drop the policy first and create it again",
                            policy.name, policy.table
                        ),
                    ));
                }
            }
        }
        if changed && store_them {
            store(database, &policy, tx).await.map_err(|e| ("XX000", e))?;
        }
    }
    Ok(())
}

/// `expr`, a policy's expression on `base`, with the column `from` of
/// `table` named `to`; `None` when it names no such column, `Err` when it
/// cannot be told whose a name is. `has` says whether a relation has a
/// column of the old name.
fn with_column_renamed(
    expr: &str,
    base: &str,
    table: &str,
    from: &str,
    to: &str,
    has: &dyn Fn(&str) -> bool,
) -> Result<Option<String>, ()> {
    use crate::core::rql::lock_set::{column_key, cte_items, is_kw, label_of, query_around, relation_references, tokens_spanned, Tok};
    let (toks, spans) = tokens_spanned(expr);
    let is_from = |t: &Tok<'_>| matches!(t, Tok::Word { text, quoted } if column_key(text, *quoted).eq_ignore_ascii_case(from));
    if !toks.iter().any(is_from) {
        return Ok(None);
    }
    // Each relation read: the query it is read in, its label, its name.
    let mut read: Vec<(std::ops::Range<usize>, String, String)> = Vec::new();
    let mut names: Vec<usize> = Vec::new();
    for r in relation_references(expr) {
        let at = token_at(&spans, r.span.start).ok_or(())?;
        let next = spans.partition_point(|s| s.start < r.span.end);
        names.extend(at..next);
        read.push((query_around(&toks, at), label_of(&toks, next, &r.name).to_ascii_lowercase(), r.name));
    }
    let concerned = base.eq_ignore_ascii_case(table) || read.iter().any(|(_, _, name)| name.eq_ignore_ascii_case(table));
    if !concerned {
        return Ok(None);
    }
    // A derived table's or a WITH item's columns are named by its query.
    let derived = (1..toks.len().saturating_sub(1)).any(|i| {
        toks[i] == Tok::Punct('(')
            && ["SELECT", "WITH", "VALUES"].iter().any(|kw| is_kw(&toks[i + 1], kw))
            && (toks[i - 1] == Tok::Punct(',') || ["FROM", "JOIN", "LATERAL"].iter().any(|kw| is_kw(&toks[i - 1], kw)))
    });
    if derived || !cte_items(&toks).is_empty() {
        return Err(());
    }
    // The innermost query first.
    read.sort_by_key(|(query, _, _)| query.len());
    let mut edits: Vec<std::ops::Range<usize>> = Vec::new();
    for (i, t) in toks.iter().enumerate() {
        let before = i.checked_sub(1).map(|p| &toks[p]);
        if !is_from(t)
            || names.contains(&i)
            || matches!(toks.get(i + 1), Some(Tok::Punct('(' | '.')))
            || before == Some(&Tok::Punct(':'))
            || before.is_some_and(|b| is_kw(b, "AS"))
        {
            continue;
        }
        let owner = if before == Some(&Tok::Punct('.')) {
            let Some(Tok::Word { text, quoted }) = i.checked_sub(2).map(|p| &toks[p]) else { return Err(()) };
            let qualifier = column_key(text, *quoted).to_ascii_lowercase();
            match read.iter().find(|(query, label, _)| query.contains(&i) && *label == qualifier) {
                Some((_, _, name)) => name.as_str(),
                None if qualifier.eq_ignore_ascii_case(base) => base,
                None => return Err(()),
            }
        } else {
            read.iter().find(|(query, _, name)| query.contains(&i) && has(name)).map_or(base, |(_, _, name)| name.as_str())
        };
        if owner.eq_ignore_ascii_case(table) {
            edits.push(spans[i].clone());
        }
    }
    if edits.is_empty() {
        return Ok(None);
    }
    let mut out = expr.to_string();
    for span in edits.into_iter().rev() {
        out.replace_range(span, &crate::core::rql::views::quote_ident(to));
    }
    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r2r3_policy_statements_parse() {
        let Some(Ok(PolicyStatement::Create(p))) = parse_policy_statement(
            "CREATE POLICY own ON docs AS RESTRICTIVE FOR UPDATE TO alice, PUBLIC USING (owner = current_user) WITH CHECK (owner = 'x')",
        ) else {
            panic!()
        };
        assert_eq!((p.table.as_str(), p.name.as_str(), p.command.as_str(), p.permissive), ("docs", "own", "UPDATE", false));
        assert_eq!(p.roles, vec!["alice".to_string(), "public".to_string()]);
        assert_eq!(p.using.as_deref(), Some("owner = current_user"));
        assert_eq!(p.check.as_deref(), Some("owner = 'x'"));
        assert!(matches!(
            parse_policy_statement("ALTER TABLE docs FORCE ROW LEVEL SECURITY"),
            Some(Ok(PolicyStatement::Toggle { marker: RLS_FORCE, on: true, .. }))
        ));
        assert!(matches!(
            parse_policy_statement("ALTER TABLE docs NO FORCE ROW LEVEL SECURITY"),
            Some(Ok(PolicyStatement::Toggle { marker: RLS_FORCE, on: false, .. }))
        ));
        assert!(matches!(parse_policy_statement("DROP POLICY IF EXISTS own ON docs"), Some(Ok(PolicyStatement::Drop { if_exists: true, .. }))));
        // INSERT takes no USING, SELECT no WITH CHECK, as in PostgreSQL.
        assert!(matches!(parse_policy_statement("CREATE POLICY p ON t FOR INSERT USING (true)"), Some(Err(_))));
        assert!(matches!(parse_policy_statement("CREATE POLICY p ON t FOR SELECT WITH CHECK (true)"), Some(Err(_))));
        assert!(parse_policy_statement("ALTER TABLE t ADD COLUMN x INT").is_none());
    }

    #[test]
    fn a_label_of_a_policys_query_gives_way_to_the_alias_of_the_row() {
        for (pred, alias, apart) in [
            ("EXISTS (SELECT 1 FROM al a WHERE a.id = nk.id)", "a", Some("EXISTS (SELECT 1 FROM al policy_row_0 WHERE policy_row_0.id = nk.id)")),
            ("EXISTS (SELECT 1 FROM al AS a WHERE a.a = nk.id)", "A", Some("EXISTS (SELECT 1 FROM al AS policy_row_0 WHERE policy_row_0.a = nk.id)")),
            ("id IN (SELECT o.id FROM o)", "o", Some("id IN (SELECT policy_row_0.id FROM o AS policy_row_0)")),
            ("id IN (SELECT a.id FROM (SELECT id FROM o) a)", "a", Some("id IN (SELECT policy_row_0.id FROM (SELECT id FROM o) policy_row_0)")),
            ("id IN (SELECT x.id FROM a x)", "a", Some("id IN (SELECT x.id FROM a x)")),
            // The label's row, or a column.
            ("EXISTS (SELECT 1 FROM al a WHERE a IS NULL)", "a", None),
        ] {
            assert_eq!(relabelled(pred, alias).as_deref(), apart, "{pred}");
        }
    }

    fn policy(command: &str, permissive: bool, using: &str) -> Policy {
        Policy {
            table: "t".into(),
            name: format!("{command}{permissive}"),
            command: command.into(),
            permissive,
            roles: vec!["public".into()],
            using: Some(using.into()),
            check: None,
        }
    }

    #[test]
    fn r2r3_policies_combine_as_postgresql_does() {
        let actor = Actor { role: "u", superuser: false };
        let rows: Vec<AclRow> = Vec::new();
        assert_eq!(predicate(&[], &rows, &actor, "SELECT", false), "FALSE", "no permissive policy: nothing");
        let ps = vec![policy("ALL", true, "a"), policy("SELECT", true, "b"), policy("ALL", false, "c"), policy("DELETE", true, "d")];
        assert_eq!(predicate(&ps, &rows, &actor, "SELECT", false), "((a) OR (b)) AND (c)");
        // A restrictive policy alone admits nothing.
        assert_eq!(predicate(&[policy("ALL", false, "c")], &rows, &actor, "SELECT", false), "FALSE");
    }
}

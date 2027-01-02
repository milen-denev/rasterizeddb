//! Columns with a case-insensitive collation.
//!
//! The engine compares text by its bytes. A query that compares, groups or
//! sorts such a column is the row executor's, which has the column's key
//! ([`compares`]). The condition of a `DELETE` over row groups is no other
//! executor's to compute: there both sides of each comparison go through the
//! key function ([`on_keys`]).

use std::collections::{HashMap, HashSet};

use super::plan;
use crate::core::columnar::sql::ast::*;
use crate::core::database::Database;
use crate::core::rql::collation::{self, Strength};
use crate::core::row::schema::SchemaField;

/// The case-insensitive columns of a table, in lower case.
pub type Folded = HashMap<String, Strength>;

pub fn folded(fields: &[SchemaField]) -> Folded {
    if !collation::any(fields) {
        return Folded::new();
    }
    let live = fields.iter().filter(|f| !f.is_deleted);
    live.map(|f| (f.name.to_ascii_lowercase(), collation::of(&f.name, fields))).filter(|(_, s)| !s.is_binary()).collect()
}

fn column_of(e: &Expr) -> Option<String> {
    match e {
        Expr::Column { name, .. } => Some(name.folded().to_ascii_lowercase()),
        _ => None,
    }
}

/// Whether `q` may compare, group or sort such a column of one of `names`.
/// One that is only shown is read as any other.
pub fn compares(database: &Database, q: &Query, names: &HashSet<String>) -> bool {
    let mut columns = Folded::new();
    for name in names {
        if let Some(view) = database.schema_view(name) {
            columns.extend(folded(&view.schema().fields));
        }
    }
    if columns.is_empty() {
        return false;
    }
    let is_folded = |e: &Expr| column_of(e).is_some_and(|c| columns.contains_key(&c));
    let mut mentioned = 0usize;
    plan::each_expr(q, &mut |e| mentioned += usize::from(is_folded(e)));
    if mentioned == 0 && plan::wanted_columns(q).is_some() {
        return false;
    }
    // Shown as it is, by one SELECT that tells no rows apart.
    let SetExpr::Select(s) = &q.body else { return true };
    let told_apart = s.distinct || !s.distinct_on.is_empty() || s.group_all || !s.group_by.is_empty();
    if !q.with.is_empty() || told_apart || !s.from.iter().all(|t| matches!(t, TableRef::Table { .. })) {
        return true;
    }
    let mut shown = 0usize;
    let mut aliases: HashSet<String> = HashSet::new();
    for item in &s.items {
        if let SelectItem::Expr { expr, alias } = item
            && is_folded(expr)
        {
            shown += 1;
            aliases.extend(alias.iter().map(|a| a.folded().to_ascii_lowercase()));
        }
    }
    let by_another = |e: &Expr| column_of(e).is_some_and(|c| !aliases.contains(&c));
    mentioned != shown || !q.order_by.iter().all(|o| by_another(&o.expr))
}

/// Whether `sql` gives a text such a collation (`rql::collated::given_text`),
/// which its values do not say to this engine.
pub fn given(sql: &str) -> bool {
    [b"__rdb_ci_text(".as_slice(), b"__rdb_ci_ai_text("].iter().any(|f| crate::core::sql_scan::contains_ignore_ascii_case(sql, f))
}

/// What a text compares by: `None` when nothing it reads says.
#[derive(Clone, Copy, PartialEq)]
enum By {
    Key(Strength),
    /// An explicit `COLLATE "C"`, `CASE WHEN TRUE THEN x END`
    /// (`pgwire::byte_collations`).
    Bytes,
}

fn by(e: &Expr, columns: &Folded) -> Result<Option<By>, String> {
    crate::core::stack_limit::check()?;
    let parts: Vec<&Expr> = match e {
        Expr::Column { .. } => return Ok(column_of(e).and_then(|c| columns.get(&c)).map(|s| By::Key(*s))),
        Expr::Case { operand: None, whens, otherwise: None }
            if matches!(whens.as_slice(), [(Expr::Literal(Literal::Bool(true)), _)]) =>
        {
            return Ok(Some(By::Bytes));
        }
        Expr::Case { whens, otherwise, .. } => whens.iter().map(|(_, e)| e).chain(otherwise.iter().map(|e| &**e)).collect(),
        Expr::Binary { op: BinOp::Concat, left, right } => vec![&**left, &**right],
        Expr::Cast { expr, ty } if matches!(ty.name.as_str(), "TEXT" | "VARCHAR" | "CHAR" | "BPCHAR" | "CHARACTER VARYING" | "CHARACTER") => {
            vec![&**expr]
        }
        Expr::Substring { expr, .. } => vec![&**expr],
        Expr::Function { name, args, .. } if !name.starts_with("__RDB_CI") && !counts(name) => args.iter().collect(),
        _ => return Ok(None),
    };
    let mut found: Option<By> = None;
    for part in parts {
        match (by(part, columns)?, found) {
            (Some(By::Bytes), _) => return Ok(Some(By::Bytes)),
            (Some(a), Some(b)) if a != b => return Err(undecided()),
            (Some(a), _) => found = Some(a),
            (None, _) => {}
        }
    }
    Ok(found)
}

/// Functions of a text that answer something else.
fn counts(name: &str) -> bool {
    matches!(
        name,
        "LENGTH" | "CHAR_LENGTH" | "CHARACTER_LENGTH" | "OCTET_LENGTH" | "ASCII" | "MD5" | "SHA224" | "SHA256" | "SHA384" | "SHA512"
            | "CONVERT_TO"
    )
}

/// PostgreSQL's 42P22, two implicit collations that differ.
fn undecided() -> String {
    "could not determine which collation to use for string comparison".to_string()
}

/// `e` with both sides of each comparison under such a collation on their
/// keys. `Err` for a comparison this has no form for.
pub fn on_keys(e: &mut Expr, columns: &Folded) -> Result<(), String> {
    crate::core::stack_limit::check()?;
    for child in e.children_mut() {
        on_keys(child, columns)?;
    }
    // Its two comparisons may differ.
    if let Expr::Between { expr, low, high, .. } = &*e
        && by(expr, columns)? != Some(By::Bytes)
        && (by(low, columns)? == Some(By::Bytes)) != (by(high, columns)? == Some(By::Bytes))
    {
        return Err("a BETWEEN with COLLATE \"C\" on one of its bounds".into());
    }
    let mut sides: Vec<&mut Expr> = match e {
        Expr::Binary { op: BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge, .. }
        | Expr::Between { .. }
        | Expr::InList { .. }
        | Expr::Like { .. } => e.children_mut(),
        Expr::Case { operand: Some(operand), whens, .. } => {
            std::iter::once(&mut **operand).chain(whens.iter_mut().map(|(w, _)| w)).collect()
        }
        // Its own query would compare by the bytes.
        Expr::Exists { .. } | Expr::Subquery(_) | Expr::InSubquery { .. } => {
            return Err("a subquery beside a case-insensitive column".into());
        }
        // (A `strpos` finds its text by the collation too.)
        Expr::Function { name, args, .. }
            if matches!(
                name.as_str(),
                "NULLIF" | "GREATEST" | "LEAST" | "STRPOS" | "STARTS_WITH" | "REPLACE" | "SPLIT_PART" | "REGEXP_LIKE" | "__RDB_REGEXP"
                    | "REGEXP_REPLACE"
                    | "REGEXP_COUNT" | "REGEXP_SUBSTR"
            ) =>
        {
            for arg in args.iter() {
                if by(arg, columns)?.is_some_and(|b| b != By::Bytes) {
                    return Err(format!("{name} of a case-insensitive column"));
                }
            }
            return Ok(());
        }
        _ => return Ok(()),
    };
    let mut strength: Option<Strength> = None;
    for side in &sides {
        match (by(side, columns)?, strength) {
            (Some(By::Bytes), _) => return Ok(()),
            (Some(By::Key(a)), Some(b)) if a != b => return Err(undecided()),
            (Some(By::Key(a)), _) => strength = Some(a),
            (None, _) => {}
        }
    }
    let Some(function) = strength.and_then(Strength::function) else { return Ok(()) };
    for side in &mut sides {
        let value = std::mem::replace(&mut **side, Expr::Literal(Literal::Null));
        **side = Expr::Function { name: function.to_ascii_uppercase(), args: vec![value], distinct: false, star: false };
    }
    Ok(())
}

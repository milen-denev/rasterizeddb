//! Combining the branches of a `UNION` into one result.
//!
//! The executor runs each branch and hands its serialized rows here. This
//! removes duplicates from the branches that need it, then applies the
//! trailing `ORDER BY`, `OFFSET` and `LIMIT` to the combined rows.
//!
//! Two rows are duplicates when PostgreSQL's `=` calls every pair of their
//! values equal, and NULL equals NULL. That is not the same as their bytes
//! being equal. Each serialized cell carries the position of the column it was
//! read from, so `open` from the third column of one table and `open` from the
//! second of another were two rows. And a cell carries its own type, so an
//! `int` 1 and a `bigint` 1 were two rows, where PostgreSQL makes the column a
//! `bigint` and keeps one.
//!
//! That widening is also a matter of what the client is told. The column is
//! described by the first branch's type, and the wire encoder renders each
//! value by that description: a `bigint` value under an `int` description
//! did not fit and went out as NULL. So a column whose branches declare
//! integers of different widths is widened, in the rows and in the
//! description alike, by [`widened_integers`].

use std::cmp::Ordering;

use rclite::Arc;

use crate::core::database::Database;
use crate::core::db_type::DbType;
use crate::core::row::row::{serialized_cells, serialized_rows};
use crate::core::rql::join::UnionParts;

/// A branch with no `FROM` (`SELECT 1.5, 'z'`): each item's type as
/// PostgreSQL types the constant, and the places it was written with. An
/// integer is `integer` (`bigint` past it), a number with a point
/// `numeric`, a string `text`, `true`/`false` `boolean`, `NULL` unknown
/// (`DbType::NULL`); anything else (an expression) unknown (`None`). `None`
/// for a branch that has a `FROM`, or that this cannot read.
///
/// Without it, such a branch's types were unknown: a NUMERIC column beside it
/// was refused, and an integer column never learned of its `2.5`, which went
/// out as NULL under the integer's description.
pub fn constant_branch(branch: &str) -> Option<Vec<(Option<DbType>, u32)>> {
    // Without the parentheses around the whole branch, and only those: a
    // list ending in a call (`SELECT 3, CAST(NULL AS numeric)`) lost the
    // call's own, and was then no list this reads.
    let text = crate::core::sql_scan::without_outer_parentheses(branch);
    if text.len() < 7 || !text.as_bytes()[..7].eq_ignore_ascii_case(b"SELECT ") {
        return None;
    }
    let list = &text[7..];
    for keyword in ["FROM", "GROUP", "HAVING"] {
        if crate::core::rql::join::find_keyword(list, keyword, 0).is_some() {
            return None;
        }
    }
    // A constant `WHERE`, `ORDER BY`, `LIMIT` or `OFFSET` keeps it a branch
    // of constants (`no_from` runs them): `SELECT 'a' WHERE true UNION ALL
    // …` was described as a read of a relation named "", and refused. The
    // select list ends where the first of them begins.
    let end = ["WHERE", "ORDER", "LIMIT", "OFFSET"]
        .iter()
        .filter_map(|k| crate::core::rql::join::find_keyword(list, k, 0))
        .min()
        .unwrap_or(list.len());
    let list = &list[..end];
    let list = crate::core::rql::cte::without_set_quantifier(list);
    let mut items: Vec<(Option<DbType>, u32)> =
        crate::core::rql::lexer_ct::split_definitions(list)
            .iter()
            .map(|item| {
                let item = item.trim();
                let value = match crate::core::rql::join::find_keyword(item, "AS", 0) {
                    Some(at) => item[..at].trim(),
                    None => item,
                };
                if value.eq_ignore_ascii_case("NULL") {
                    (Some(DbType::NULL), 0)
                } else if is_cast_null(value) {
                    // Of its type: `SELECT NULL::bigint UNION ALL SELECT 15`
                    // is a `bigint`, and the 15 is widened to it.
                    (Some(cast_null_type(value)), 0)
                } else if value.eq_ignore_ascii_case("TRUE") || value.eq_ignore_ascii_case("FALSE") {
                    (Some(DbType::BOOL), 0)
                } else if value.len() >= 2 && value.starts_with('\'') && value.ends_with('\'') {
                    (Some(DbType::STRING), 0)
                } else if let Ok(n) = value.parse::<i64>() {
                    (Some(if i32::try_from(n).is_ok() { DbType::I32 } else { DbType::I64 }), 0)
                } else if value.trim_start_matches(['-', '+']).chars().all(|c| c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E' | '-' | '+'))
                    && value.chars().any(|c| c.is_ascii_digit())
                {
                    // `1.50`, `1e2`, `1.5e-3`: `numeric`, at the places
                    // PostgreSQL shows it with (`1e2` is 100, `1e-2` 0.01).
                    match crate::core::rql::pg_numeric::parse_text(value) {
                        Some(n) => (Some(DbType::DECIMAL), n.s),
                        None => (None, 0),
                    }
                } else {
                    (None, 0)
                }
            })
            .collect();
    // An item that computes its value (`round(2.567, 1)`, `1 + 1`,
    // `upper('x')`): typed as the statement run alone types it, at the scale
    // its one row is written at (`no_from`, which is what runs the branch).
    // Unknown, it was refused beside a NUMERIC column ("of a type this
    // cannot tell").
    if items.iter().any(|(t, _)| t.is_none())
        && let Some(Ok(select)) = crate::core::rql::no_from::parse(text)
    {
        let (columns, scales) = (select.columns(), select.scales());
        if columns.len() == items.len() {
            for (at, item) in items.iter_mut().enumerate() {
                if item.0.is_none() {
                    *item = (Some(columns[at].1.clone()), scales[at]);
                }
            }
        }
    }
    Some(items)
}

/// Whether `value` is a NULL with a type written on it: `NULL::numeric`,
/// `NULL::numeric(10,2)`, `CAST(NULL AS text)`: it is of that type
/// ([`cast_null_type`]). It was an expression of unknown type, and `SELECT
/// id, v FROM t EXCEPT SELECT 3, NULL::numeric` was refused for it.
fn is_cast_null(value: &str) -> bool {
    let value = value.trim();
    let type_name = |text: &str| {
        let text = text.trim();
        !text.is_empty()
            && text.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && text.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | ' ' | '(' | ')' | ',' | '[' | ']' | '.'))
    };
    if let Some((null, ty)) = value.split_once("::") {
        return null.trim().eq_ignore_ascii_case("NULL") && type_name(ty);
    }
    let Some(inner) = value
        .get(..4)
        .filter(|w| w.eq_ignore_ascii_case("CAST"))
        .and_then(|_| value[4..].trim_start().strip_prefix('('))
        .and_then(|rest| rest.strip_suffix(')'))
    else {
        return false;
    };
    match crate::core::rql::join::find_keyword(inner, "AS", 0) {
        Some(at) => inner[..at].trim().eq_ignore_ascii_case("NULL") && type_name(&inner[at + 2..]),
        None => false,
    }
}

/// The type of `value`, a NULL with a type written on it ([`is_cast_null`]);
/// `NULL` where the type is not one this knows by its name (a user's own), or
/// one of the `reg…` types, which stand beside an `oid`.
fn cast_null_type(value: &str) -> DbType {
    let of_reg_type = value
        .rsplit("::")
        .next()
        .and_then(|name| name.trim_start().get(..3))
        .is_some_and(|start| start.eq_ignore_ascii_case("reg"));
    if of_reg_type {
        return DbType::NULL;
    }
    match crate::core::rql::no_from::parse(&format!("SELECT {value}")) {
        Some(Ok(select)) => select.columns().first().map_or(DbType::NULL, |(_, t)| t.clone()),
        _ => DbType::NULL,
    }
}

/// Each output column's type in `branch`: as declared, else as its select
/// list types it, else as its constants are typed (`constant_branch`).
pub fn branch_types(
    branch: &str,
    database: &Arc<Database>,
    relations: &[(String, crate::core::rql::cte::ScratchFields)],
    in_later_branch: bool,
) -> Vec<Option<DbType>> {
    // A branch that is a set operation of its own.
    let whole = crate::core::sql_scan::without_outer_parentheses(branch);
    if let Some((inner, ops)) = crate::core::rql::join::union_operands(whole) {
        return resolved_types(&inner, &ops, database, relations);
    }
    if let Some(constants) = constant_branch(branch) {
        return constants.into_iter().map(|(t, _)| t).collect();
    }
    let mut types: Vec<Option<DbType>> = crate::core::rql::cte::declared_item_fields_among(branch, database, relations)
        .into_iter()
        .map(|f| f.map(|f| f.declared_type()))
        .collect();
    if let Some(own) = crate::core::rql::executor::of_select_list(branch, |p| {
        crate::core::rql::executor::query_output_types(p, database, in_later_branch)
    }) {
        types.resize(types.len().max(own.len()), None);
        for (at, t) in own.into_iter().enumerate() {
            if types[at].is_none() {
                types[at] = Some(t);
            }
        }
    }
    // A `NULL` item is a NULL over a join or a grouped query too.
    if (types.is_empty() || types.iter().any(Option::is_none))
        && let Some((_, list, _)) = branch_list(whole)
    {
        let items = crate::core::rql::lexer_ct::split_definitions(list);
        let null = |item: &String| {
            let value = crate::core::rql::lexer_query::split_alias(item.trim()).0;
            crate::core::sql_scan::without_outer_parentheses(value).eq_ignore_ascii_case("NULL")
        };
        if items.iter().any(null) && !items.iter().any(|item| item.trim_end().ends_with('*')) {
            types.resize(types.len().max(items.len()), None);
            for (held, item) in types.iter_mut().zip(&items) {
                if held.is_none() && null(item) {
                    *held = Some(DbType::NULL);
                }
            }
        }
    }
    types
}

/// What a branch gives one column of a set operation.
#[derive(Debug, Clone, PartialEq)]
enum Side {
    /// A bare `NULL`: of any type.
    Null,
    /// A quoted constant, `'1'`, which has no type of its own yet.
    Constant,
    /// Constants alone so far: `text`, as PostgreSQL resolves two of them.
    Text,
    Of(DbType),
    /// Of a type its text does not tell.
    Open,
}

/// The select list of `branch` past its `DISTINCT` or `ALL`, where it is in
/// `branch`, and whether it has a `DISTINCT`.
fn branch_list(branch: &str) -> Option<(usize, &str, bool)> {
    let list = crate::core::rql::cte::select_list_of(branch)?;
    let items = crate::core::rql::cte::without_set_quantifier(list);
    let distinct = crate::core::sql_scan::starts_with_keyword(list.trim_start(), "DISTINCT");
    Some((items.as_ptr() as usize - branch.as_ptr() as usize, items, distinct))
}

/// Whether `value` is one quoted constant: `'it''s'`.
fn is_quoted_constant(value: &str) -> bool {
    value.len() >= 2
        && value.starts_with('\'')
        && value.ends_with('\'')
        && !value[1..value.len() - 1].replace("''", "").contains('\'')
}

/// `branch` with each item that is a quoted constant or a `NULL` in
/// parentheses, `('5')`, written without them; `None` when it has none.
/// PostgreSQL reads the two alike: the constant takes its type from the
/// other branches. In parentheses it was text beside a number, and a
/// `(NULL)` described the column as text over the others' integers.
pub(crate) fn bare_constants(branch: &str) -> Option<String> {
    let bytes = branch.as_bytes();
    // `((NULL))` or `(('5'))`: what follows the last parenthesis.
    let may_be = memchr::memchr_iter(b'(', bytes).any(|at| {
        let inner = branch[at + 1..].trim_start();
        inner.starts_with('\'') || crate::core::sql_scan::starts_with_keyword(inner, "NULL")
    });
    if !may_be {
        return None;
    }
    let (start, list, _) = branch_list(branch)?;
    let mut items = crate::core::rql::lexer_ct::split_definitions(list);
    let mut changed = false;
    for item in &mut items {
        let text = item.trim();
        if !text.starts_with('(') {
            continue;
        }
        let Some(close) = crate::core::sql_scan::matching_close(text, 0) else { continue };
        let value = crate::core::sql_scan::without_outer_parentheses(&text[..=close]);
        if !is_quoted_constant(value) && !value.eq_ignore_ascii_case("NULL") {
            continue;
        }
        // An alias may follow. A cast or an operator is of the constant as
        // it stands.
        let rest = &text[close + 1..];
        if crate::core::rql::lexer_query::trailing_alias(rest).is_err() {
            continue;
        }
        *item = format!("{value} {}", rest.trim_start()).trim_end().to_string();
        changed = true;
    }
    let tail = branch[start + list.len()..].trim_start();
    changed.then(|| format!("{} {} {tail}", branch[..start].trim_end(), items.join(", ")).trim_end().to_string())
}

/// True when an item of `branch` is a quoted constant with no cast: one
/// under a cast has its type, and is refused as a column of it is.
fn has_quoted_item(branch: &str) -> bool {
    let Some((_, list, _)) = branch_list(branch) else { return true };
    crate::core::rql::lexer_ct::split_definitions(list)
        .iter()
        .any(|item| is_quoted_constant(crate::core::rql::lexer_query::split_alias(item.trim()).0.trim()))
}

/// Each output column of `branch` as the set operation takes it, `types`
/// being its [`branch_types`].
fn branch_sides(branch: &str, types: &[Option<DbType>]) -> Vec<Side> {
    let mut sides: Vec<Side> = types
        .iter()
        .map(|t| match t {
            Some(DbType::NULL) => Side::Null,
            Some(t) => Side::Of(t.clone()),
            None => Side::Open,
        })
        .collect();
    // A `DISTINCT` or an `ORDER BY` of the branch's own has made its
    // constants text.
    let Some((_, list, false)) = branch_list(branch) else { return sides };
    // (`NULL::date`: nothing separates the word from its type.)
    if !(list.contains('\'') || crate::core::sql_scan::contains_ignore_ascii_case(list, b"NULL"))
        || crate::core::rql::join::find_phrase(branch, &["ORDER", "BY"], 0).is_some()
    {
        return sides;
    }
    // A set operation in parentheses has the types it came to, not those of
    // its first branch.
    if crate::core::rql::join::union_branches(crate::core::sql_scan::without_outer_parentheses(branch)).is_some() {
        return sides;
    }
    for (at, item) in crate::core::rql::lexer_ct::split_definitions(list).iter().enumerate() {
        let item = item.trim();
        if item == "*" || item.ends_with(".*") {
            break;
        }
        let value = crate::core::rql::lexer_query::split_alias(item).0.trim();
        let side = if value.eq_ignore_ascii_case("NULL") {
            Side::Null
        } else if is_quoted_constant(value) {
            Side::Constant
        } else if is_cast_null(value) {
            // `NULL::int` has its type.
            match cast_null_type(value) {
                DbType::NULL => Side::Null,
                t => Side::Of(t),
            }
        } else {
            continue;
        };
        if sides.len() <= at {
            sides.resize(at + 1, Side::Open);
        }
        sides[at] = side;
    }
    sides
}

/// The one type two types have in a set operation, as far as the engine
/// converts them: numbers to the wider, a date to a timestamp, arrays by
/// their elements. `None` when they are left as they are.
fn common_type(a: &DbType, b: &DbType) -> Option<DbType> {
    let width = |t: &DbType| {
        Some(match t {
            DbType::I8 => 1,
            DbType::I16 | DbType::U8 => 2,
            DbType::I32 | DbType::U16 => 4,
            DbType::I64 | DbType::U32 => 8,
            _ => return None,
        })
    };
    if a == b {
        return Some(a.clone());
    }
    let number = |t: &DbType| width(t).is_some() || matches!(t, DbType::DECIMAL | DbType::F32 | DbType::F64);
    if number(a) && number(b) {
        let either = |t: DbType| *a == t || *b == t;
        return Some(if either(DbType::F64) {
            DbType::F64
        } else if either(DbType::F32) {
            DbType::F32
        } else if either(DbType::DECIMAL) {
            DbType::DECIMAL
        } else {
            match width(a).max(width(b)) {
                Some(1) => DbType::I8,
                Some(2) => DbType::I16,
                Some(4) => DbType::I32,
                _ => DbType::I64,
            }
        });
    }
    match (a, b) {
        (DbType::DATE, DbType::TIMESTAMP) | (DbType::TIMESTAMP, DbType::DATE) => Some(DbType::TIMESTAMP),
        (DbType::DATE | DbType::TIMESTAMP, DbType::DATETIME) | (DbType::DATETIME, DbType::DATE | DbType::TIMESTAMP) => {
            Some(DbType::DATETIME)
        }
        (DbType::ARRAYOF(x), DbType::ARRAYOF(y)) if times_and_intervals(*x, *y) => Some(DbType::ARRAYOF(DbType::INTERVAL.to_byte())),
        (DbType::ARRAYOF(x), DbType::ARRAYOF(y)) => {
            common_type(&DbType::from_byte(*x), &DbType::from_byte(*y)).map(|t| DbType::ARRAYOF(t.to_byte()))
        }
        _ => None,
    }
}

/// Whether arrays of these elements are a `time[]` and an `interval[]`, which
/// have a common type, the second, where a `time` and an `interval` have none.
pub(crate) fn times_and_intervals(x: u8, y: u8) -> bool {
    let (time, interval) = (DbType::TIME.to_byte(), DbType::INTERVAL.to_byte());
    (x, y) == (time, interval) || (x, y) == (interval, time)
}

/// PostgreSQL's refusal of `later` in a column, a `CASE` or a call whose
/// earlier values are a `first`: 42804 where the two are of two categories of
/// types, 42846 where they are of one and neither becomes the other.
pub(crate) fn no_common_type(construct: &str, first: &str, later: &str, families: (Option<u8>, Option<u8>)) -> String {
    // The dates and times, and what PostgreSQL has no category for.
    const CATEGORIES: [&[u8]; 2] = [&[4, 5, 6], &[7, 8, 12, 13]];
    match families {
        (Some(a), Some(b)) if CATEGORIES.iter().any(|c| c.contains(&a) && c.contains(&b)) => {
            let construct = if construct == "CASE" { "CASE/WHEN" } else { construct };
            format!("{construct} could not convert type {later} to {first}")
        }
        _ => format!("{construct} types {first} and {later} cannot be matched"),
    }
}

/// One column of an operand of a set operation: what it is so far, and the
/// branches whose quoted constant waits for a type.
type Operand = (Side, Vec<usize>);

/// The operand `a OP b`. `typed` is told the type each waiting constant
/// takes. An error where PostgreSQL has no type for the two and nothing
/// later would notice.
fn combine_sides(a: Operand, b: Operand, op: &str, typed: &mut dyn FnMut(usize, &DbType)) -> Result<Operand, String> {
    let ((a, mut waiting), (b, more)) = (a, b);
    let mut settle = |t: &DbType, waiting: Vec<usize>| {
        for branch in waiting {
            typed(branch, t);
        }
    };
    waiting.extend(more);
    let none = Vec::new;
    Ok(match (a, b) {
        (Side::Of(a), Side::Of(b)) => {
            if let (DbType::ARRAYOF(_), DbType::ARRAYOF(_)) = (&a, &b)
                && common_type(&a, &b).is_none()
            {
                return Err(format!("{op} could not convert type {} to {}", type_display(&b), type_display(&a)));
            }
            (Side::Of(common_type(&a, &b).unwrap_or(a)), none())
        }
        (Side::Of(t), Side::Null | Side::Constant | Side::Open) | (Side::Null | Side::Constant | Side::Open, Side::Of(t)) => {
            settle(&t, waiting);
            (Side::Of(t), none())
        }
        (Side::Of(t), Side::Text) | (Side::Text, Side::Of(t)) => match t {
            DbType::STRING | DbType::CHAR | DbType::BPCHAR(_) => (Side::Of(t), none()),
            t => return Err(format!("{op} types text and {} cannot be matched", type_display(&t))),
        },
        (Side::Null, Side::Null) => (Side::Null, none()),
        // What waits here goes on waiting: the other branch may be told yet.
        (Side::Open, _) | (_, Side::Open) => (Side::Open, waiting),
        (Side::Null | Side::Constant | Side::Text, _) => (Side::Text, none()),
    })
}

/// The whole column at `at` of a set operation whose branches give it `sides`,
/// `ops` between them: the `INTERSECT`s first, then from the left. `typed` as
/// for [`combine_sides`].
fn combine_column(
    sides: &[Vec<Side>],
    ops: &[crate::core::rql::join::SetOp],
    at: usize,
    typed: &mut dyn FnMut(usize, &DbType),
) -> Result<Operand, String> {
    use crate::core::rql::join::SetKind;
    let leaf = |branch: usize| -> Operand {
        let side = sides.get(branch).and_then(|s| s.get(at)).cloned().unwrap_or(Side::Open);
        let waiting = if side == Side::Constant { vec![branch] } else { Vec::new() };
        (side, waiting)
    };
    let mut terms = vec![leaf(0)];
    let mut between = Vec::new();
    for (n, op) in ops.iter().enumerate() {
        if op.kind == SetKind::Intersect {
            let left = terms.pop().unwrap_or((Side::Open, Vec::new()));
            terms.push(combine_sides(left, leaf(n + 1), "INTERSECT", typed)?);
        } else {
            between.push(if op.kind == SetKind::Except { "EXCEPT" } else { "UNION" });
            terms.push(leaf(n + 1));
        }
    }
    let mut terms = terms.into_iter();
    let mut whole = terms.next().unwrap_or((Side::Open, Vec::new()));
    for (name, term) in between.into_iter().zip(terms) {
        whole = combine_sides(whole, term, name, typed)?;
    }
    Ok(whole)
}

/// The type of each output column of a set operation over `branches`, `ops`
/// between them; a refusal of the types is left to the statement's run.
fn resolved_types(
    branches: &[String],
    ops: &[crate::core::rql::join::SetOp],
    database: &Arc<Database>,
    relations: &[(String, crate::core::rql::cte::ScratchFields)],
) -> Vec<Option<DbType>> {
    let types: Vec<Vec<Option<DbType>>> =
        branches.iter().enumerate().map(|(at, b)| branch_types(b, database, relations, at > 0)).collect();
    let sides: Vec<Vec<Side>> = branches.iter().zip(&types).map(|(b, t)| branch_sides(b, t)).collect();
    let width = sides.iter().map(Vec::len).max().unwrap_or(0);
    (0..width).map(|at| resolved_type(&sides, ops, at)).collect()
}

/// The type of the column at `at`, its branches taken as the statement's run
/// takes them: `'1' UNION '2' INTERSECT SELECT k` is of `k`'s type, which its
/// rows were sent as under a description as text.
fn resolved_type(sides: &[Vec<Side>], ops: &[crate::core::rql::join::SetOp], at: usize) -> Option<DbType> {
    match combine_column(sides, ops, at, &mut |_, _| {}).ok()?.0 {
        Side::Of(t) => Some(t),
        Side::Null | Side::Constant | Side::Text => Some(DbType::STRING),
        Side::Open => None,
    }
}

/// For each output column of a `UNION`, the integer type its values are
/// widened to, when its branches declare integers of different widths, as
/// PostgreSQL widens `int` and `bigint` to `bigint`. `None` where nothing
/// changes, or where any branch's type is not known: an expression's type is
/// not resolved here, and widening by a guess could disagree with the
/// description.
///
/// The executor widens the rows by this and the wire layer the description,
/// so both read it from here.
pub fn widened_integers(parts: &UnionParts, database: &Arc<Database>) -> Vec<Option<DbType>> {
    widened_branch_integers(&parts.branches, &parts.ops, database, &[])
}

/// [`widened_integers`] over the branches alone, where a branch may also read
/// one of `relations`: the CTEs and derived tables a describe resolved. The
/// executor runs the statement with those materialised into real relations,
/// so the describe has to type them the same way to reach the same answer.
pub fn widened_branch_integers(
    branches: &[String],
    ops: &[crate::core::rql::join::SetOp],
    database: &Arc<Database>,
    relations: &[(String, crate::core::rql::cte::ScratchFields)],
) -> Vec<Option<DbType>> {
    // A constant, an expression or an aggregate declares nothing; its type is
    // the select list's own. Unread, `SELECT i FROM nn UNION SELECT 1 FROM mm`
    // sent the constant's eight bytes under `i`'s int4 description, which
    // rendered empty.
    let declared: Vec<Vec<Option<DbType>>> =
        branches.iter().map(|branch| branch_types(branch, database, relations, false)).collect();
    widened_told_types(branches, ops, database, declared)
}

/// [`widened_branch_integers`] of branches whose [`branch_types`] are
/// `declared`.
pub(crate) fn widened_told_types(
    branches: &[String],
    ops: &[crate::core::rql::join::SetOp],
    database: &Arc<Database>,
    declared: Vec<Vec<Option<DbType>>>,
) -> Vec<Option<DbType>> {
    let width = declared.iter().map(Vec::len).min().unwrap_or(0);
    let sides: Vec<Vec<Side>> = branches.iter().zip(&declared).map(|(b, t)| branch_sides(b, t)).collect();
    // The column's type where the first branch, which describes it, has none
    // (a `NULL`, a constant that takes its type) or one the others make
    // another (a `timestamp` beside a `timestamptz`, a date, an array).
    let told = |at: usize| -> Option<DbType> {
        let own = sides.first()?.get(at)?;
        let whole = resolved_type(&sides, ops, at).filter(|t| !matches!(t, DbType::STRING | DbType::CHAR | DbType::BPCHAR(_)))?;
        match own {
            Side::Null | Side::Constant => Some(whole),
            Side::Of(own) if *own != whole && matches!(whole, DbType::TIMESTAMP | DbType::DATETIME | DbType::ARRAYOF(_)) => Some(whole),
            _ => None,
        }
    };
    // `character(n)` in the first branch and text in another: PostgreSQL
    // resolves the column to `bpchar` (the first branch's type wins where each
    // casts to the other), so the text values are read without trailing
    // spaces, and `'ab'` and `'ab  '` are one row. Marked `BPCHAR` here, which
    // `push_widened` applies to the cells.
    let padded: Vec<Vec<Option<u32>>> = if branches.len() > 1 {
        branches.iter().map(|b| branch_bpchar_widths(b, database)).collect()
    } else {
        Vec::new()
    };
    let widened = |at: usize| -> Option<DbType> {
            if let Some(first) = padded.first().and_then(|w| w.get(at).copied().flatten()) {
                let others: Vec<Option<u32>> = padded[1..].iter().map(|w| w.get(at).copied().flatten()).collect();
                let text_beside = declared[1..].iter().zip(&others).any(|(b, w)| {
                    w.is_none() && matches!(b.get(at), Some(Some(DbType::STRING)) | Some(None))
                });
                if text_beside {
                    return Some(DbType::bpchar(0));
                }
                // Of no length in every branch: the values, not the column,
                // may have their blanks (`char_blanks`), which tell no two
                // apart.
                if first == 0 && others.iter().all(|w| *w == Some(0)) {
                    return Some(DbType::bpchar(0));
                }
                // Lengths that differ: a `bpchar` of none, as PostgreSQL
                // resolves them, its values one with or without blanks.
                if others.iter().all(Option::is_some) && others.iter().any(|w| *w != Some(first)) {
                    return Some(DbType::bpchar(0));
                }
                if others.iter().any(|w| *w != Some(first)) {
                    return None;
                }
            }
            // A constant is of the column's type: only the others say it.
            let types: Vec<&DbType> = declared
                .iter()
                .zip(&sides)
                .filter(|(_, s)| s.get(at) != Some(&Side::Constant))
                .map(|(b, _)| b[at].as_ref())
                .collect::<Option<Vec<_>>>()?;
            // NUMERIC beside integers (or NULLs): PostgreSQL resolves the
            // column to `numeric`, and each cell is carried as one at its own
            // scale (`union_decimal_scales`). Described so whichever branch
            // came first: an integer's description dropped `2.5` as NULL.
            let integer = |t: &DbType| matches!(t, DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32);
            // A float beside other numbers: PostgreSQL resolves the column to
            // `double precision` where one branch is, and to `real` where the
            // widest float is one, every cell converted (`push_widened`).
            // `real` beside `real` stays so: widened, `0.1` was shown as
            // `0.10000000149011612`.
            let float = |t: &DbType| matches!(t, DbType::F32 | DbType::F64);
            let widest = if types.iter().any(|t| **t == DbType::F64) { DbType::F64 } else { DbType::F32 };
            if types.iter().any(|t| float(t))
                && !types.iter().all(|t| **t == widest || **t == DbType::NULL)
                && types.iter().all(|t| float(t) || **t == DbType::DECIMAL || **t == DbType::NULL || integer(t))
            {
                return Some(widest);
            }
            if types.iter().any(|t| **t == DbType::DECIMAL)
                && types.iter().all(|t| **t == DbType::DECIMAL || **t == DbType::NULL || integer(t))
            {
                return Some(DbType::DECIMAL);
            }
            // A NULL is of any type.
            let types: Vec<&DbType> = types.into_iter().filter(|t| **t != DbType::NULL).collect();
            if types.windows(2).all(|w| w[0] == w[1]) {
                return None;
            }
            // The narrowest signed type each one fits in, and the widest of those.
            let widest = types
                .iter()
                .map(|t| match t {
                    DbType::I8 => Some(1u8),
                    DbType::I16 | DbType::U8 => Some(2),
                    DbType::I32 | DbType::U16 => Some(4),
                    DbType::I64 | DbType::U32 => Some(8),
                    DbType::I128 | DbType::U64 => Some(16),
                    _ => None,
                })
                .collect::<Option<Vec<u8>>>()?
                .into_iter()
                .max()?;
            Some(match widest {
                1 => DbType::I8,
                2 => DbType::I16,
                4 => DbType::I32,
                8 => DbType::I64,
                _ => DbType::I128,
            })
    };
    let whole = sides.iter().map(Vec::len).max().unwrap_or(0);
    (0..whole).map(|at| (at < width).then(|| widened(at)).flatten().or_else(|| told(at))).collect()
}

/// The call [`crate::core::rql::char_blanks`] writes around an item.
const SHOWN: &str = "__rdb_shown(";

/// The `character(n)` length of each output column of `branch`, a `SELECT`
/// of one relation, where the column yields `character(n)` (`0` for a bare
/// `bpchar`): a column declared so, a cast to it, `MIN`/`MAX` of one. Empty
/// for a branch this cannot read (a join).
pub fn branch_bpchar_widths(branch: &str, database: &Arc<Database>) -> Vec<Option<u32>> {
    use crate::core::rql::aggregate::{AggFunc, SelectItem};
    use crate::core::rql::type_modifier::TextTypmod;
    // Of a branch not read below, the items `char_blanks` wrote.
    let shown = || -> Vec<Option<u32>> {
        if !branch.contains(SHOWN) {
            return Vec::new();
        }
        let Some((_, list, _)) = branch_list(branch) else { return Vec::new() };
        crate::core::sql_scan::split_top_level(list, b',').iter().map(|item| item.trim_start().starts_with(SHOWN).then_some(0)).collect()
    };
    let Some(purpose) = crate::core::rql::lexer_s1::recognize_query_purpose(branch) else {
        // One with no `FROM`: `SELECT NULL::char(4)`.
        return match crate::core::rql::no_from::parse(crate::core::sql_scan::without_outer_parentheses(branch)) {
            Some(Ok(select)) => select.bpchar_widths(),
            _ => Vec::new(),
        };
    };
    let crate::core::rql::lexer_s1::QueryPurpose::QueryRows(qr) = &purpose else { return Vec::new() };
    if crate::core::rql::join::statement_has_join(&qr.query) {
        return shown();
    }
    let Some(view) = database.schema_view(&qr.table_name) else { return shown() };
    let schema = view.schema();
    let Ok(parsed) = crate::core::rql::lexer_query::row_fetch_from_select_query(&purpose, &schema.fields) else {
        return shown();
    };
    let of_field = |f: &crate::core::row::schema::SchemaField| match (f.db_type == DbType::STRING, f.text_typmod()) {
        (true, Some(TextTypmod::Bpchar(n))) => Some(n),
        _ => None,
    };
    let of_item = |item: &SelectItem| match item {
        SelectItem::Column { field, .. } => of_field(field),
        SelectItem::RowExpr { expr, .. } => crate::core::rql::expr::bpchar_width(expr),
        SelectItem::Aggregate { func: AggFunc::Min | AggFunc::Max, arg: Some(field), arg_expr: None, .. } => of_field(field),
        _ => None,
    };
    if let Some(plan) = &parsed.aggregate {
        return plan.items.iter().map(of_item).collect();
    }
    if !parsed.select_items.is_empty() {
        return parsed.select_items.iter().map(of_item).collect();
    }
    parsed
        .requested_row_fetch
        .columns_fetching_data
        .iter()
        .take(parsed.visible_columns)
        .map(|c| {
            schema
                .fields
                .iter()
                .find(|f| f.write_order == c.schema_id)
                .or_else(|| schema.fields.get(c.schema_id as usize))
                .and_then(of_field)
        })
        .collect()
}

/// The bytes of `v` as the integer type `ty`, `None` when it does not fit.
fn integer_bytes(v: i128, ty: &DbType) -> Option<Vec<u8>> {
    Some(match ty {
        DbType::I8 => i8::try_from(v).ok()?.to_le_bytes().to_vec(),
        DbType::I16 => i16::try_from(v).ok()?.to_le_bytes().to_vec(),
        DbType::I32 => i32::try_from(v).ok()?.to_le_bytes().to_vec(),
        DbType::I64 => i64::try_from(v).ok()?.to_le_bytes().to_vec(),
        DbType::I128 => v.to_le_bytes().to_vec(),
        _ => return None,
    })
}

#[cfg(feature = "enable_long_row")]
fn push_row_length(out: &mut Vec<u8>, payload: usize) {
    out.extend_from_slice(&(payload as u64).to_le_bytes());
}
#[cfg(not(feature = "enable_long_row"))]
fn push_row_length(out: &mut Vec<u8>, payload: usize) {
    out.extend_from_slice(&(payload as u32).to_le_bytes());
}

/// For each output column of a `UNION` whose branches are NUMERIC at
/// different scales, or NUMERIC and integer, the scale each branch's cells are
/// stored at there: `rescale[branch][column]`. Such a column is described by
/// the first branch, at its scale, and its cells were all read at that scale:
/// `numeric(10,2) UNION ALL numeric(12,4)` showed 3.1415 as 314.15, and an
/// integer under a NUMERIC description went out empty. Each cell is then
/// carried at its own scale (`value_codec::decimal_cell_with_scale`), as
/// PostgreSQL shows each value of a `numeric` column at its own.
///
/// `Ok(None)` when no column needs it; refused when the first branch is an
/// integer and a later one NUMERIC, a column PostgreSQL makes `numeric` and
/// this would describe as the integer; `None` for a branch whose scales are
/// not known leaves that column as it was.
pub fn union_decimal_scales(
    declared: &[Vec<Option<DbType>>],
    scales: &[Option<Vec<u32>>],
) -> Result<Option<Vec<Vec<Option<u32>>>>, String> {
    let integer_type = |t: &DbType| {
        matches!(
            t,
            DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::I128 | DbType::U8 | DbType::U16 | DbType::U32
                | DbType::U64
        )
    };
    let width = declared.iter().map(Vec::len).max().unwrap_or(0);
    let mut out = vec![vec![None; width]; declared.len()];
    let mut any = false;
    for at in 0..width {
        let types: Vec<Option<&DbType>> = declared.iter().map(|b| b.get(at).and_then(Option::as_ref)).collect();
        if !types.iter().any(|t| *t == Some(&DbType::DECIMAL)) {
            continue;
        }
        let refuse = |why: &str| {
            Err(format!(
                "UNION column {} is NUMERIC in one branch and {why}, which is not supported: cast each branch's \
                 column to numeric",
                at + 1
            ))
        };
        // Never mixed: a branch whose type is not known, or one that is
        // neither NUMERIC nor an integer (a float, text), is refused rather
        // than read at another branch's layout (`numeric UNION float8`
        // rendered blanks or "}").
        if types.iter().any(Option::is_none) {
            return refuse("of a type this cannot tell in another (a constant with no FROM, a join)");
        }
        // A float makes the column `double precision` (`widened_branch_integers`):
        // its NUMERIC cells are carried at their own scale first, so the
        // conversion reads each at the right one.
        let float = |t: &DbType| matches!(t, DbType::F32 | DbType::F64);
        if let Some(other) = types
            .iter()
            .flatten()
            .find(|t| ***t != DbType::DECIMAL && ***t != DbType::NULL && !integer_type(t) && !float(t))
        {
            return refuse(&format!("{other} in another"));
        }
        // The scale each branch's cells are at: a column's declared one, an
        // expression's display scale or the engine's (`query_output_scales`).
        let at_scale: Option<Vec<u32>> = types
            .iter()
            .zip(scales)
            .map(|(t, s)| {
                // A NULL branch's cells are NULL, left as they are.
                if *t == Some(&DbType::DECIMAL) { s.as_ref().and_then(|s| s.get(at).copied()) } else { Some(0) }
            })
            .collect();
        let Some(at_scale) = at_scale else {
            return refuse("at a scale this cannot tell in another");
        };
        any = true;
        for (branch, scale) in at_scale.into_iter().enumerate() {
            out[branch][at] = Some(scale);
        }
    }
    Ok(any.then_some(out))
}

/// A float cell's value as the decimal it was written as, through its
/// shortest digits: a select list's numeric constant (`SELECT 1.25`) is
/// carried as a float, and in a NUMERIC column of a `UNION` it is that
/// number.
fn float_decimal(v: &[u8]) -> Option<(i128, u32)> {
    let f = f64::from_le_bytes(le::<8>(v)?);
    if !f.is_finite() {
        return None;
    }
    let text = format!("{f}");
    let (whole, frac) = text.split_once('.').unwrap_or((&text, ""));
    let scale = u32::try_from(frac.len()).ok().filter(|s| *s <= 38)?;
    Some((format!("{whole}{frac}").parse().ok()?, scale))
}

/// A NUMERIC cell's value and scale: one carrying its own (seventeen
/// bytes), or an ordinary one at `default`.
fn decimal_at(v: &[u8], default: u32) -> Option<(i128, u32)> {
    let (m, own) = crate::core::value_codec::split_decimal_cell(v)?;
    Some((m, own.unwrap_or(default)))
}

/// Appends `row` to `out` with each integer cell at a widened position
/// rewritten as the wider type, and each cell at a rescaled position as a
/// NUMERIC carrying its scale ([`union_decimal_scales`]), in the serialized
/// layout: the length header, then per cell its size, schema id, data and
/// type tag.
fn push_widened(
    row: &[u8],
    widen: &[Option<DbType>],
    rescale: Option<&[Option<u32>]>,
    blanks: bool,
    out: &mut Vec<u8>,
) -> std::io::Result<()> {
    let start = out.len();
    push_row_length(out, 0);
    let header = out.len() - start;
    for (position, cell) in serialized_cells(row)?.enumerate() {
        let cell = cell?;
        let scaled = rescale.and_then(|r| r.get(position).copied().flatten()).and_then(|scale| {
            let (m, scale) = match cell.column_type {
                DbType::DECIMAL => match decimal_at(cell.data, scale)? {
                    // Already carrying its own scale: kept.
                    (_, own) if cell.data.len() == 17 => return Some((DbType::DECIMAL, cell.data.to_vec())).filter(|_| own <= 38),
                    (m, _) => (m, scale),
                },
                DbType::F64 => float_decimal(cell.data)?,
                ref t => (integer(t, cell.data)?, scale),
            };
            Some((DbType::DECIMAL, crate::core::value_codec::decimal_cell_with_scale(m, scale)))
        });
        // A text cell of a column resolved to `bpchar` (`widened_branch_integers`)
        // is read as one: without its trailing spaces, but for the rows a
        // client is sent, whose blanks are its own (`blanks`).
        if !blanks && matches!(widen.get(position), Some(Some(DbType::BPCHAR(_)))) && cell.column_type == DbType::STRING {
            let end = cell.data.iter().rposition(|b| *b != b' ').map_or(0, |at| at + 1);
            let data = &cell.data[..end];
            out.extend_from_slice(&(data.len() as u64).to_le_bytes());
            out.extend_from_slice(&u64::from(cell.schema_id).to_le_bytes());
            out.extend_from_slice(data);
            out.push(cell.column_type.to_byte());
            continue;
        }
        let wide = scaled.or_else(|| {
            widen.get(position).and_then(|t| t.as_ref()).filter(|t| !matches!(**t, DbType::F32 | DbType::F64)).and_then(|ty| {
                let bytes = integer_bytes(integer(&cell.column_type, cell.data)?, ty)?;
                Some((ty.clone(), bytes))
            })
        });
        // A column resolved to a float: each number as one, a NUMERIC read at
        // the scale it carries (rescaled above).
        let wide = match widen.get(position) {
            Some(Some(to @ (DbType::F32 | DbType::F64))) => {
                let (ty, data) = match &wide {
                    Some((ty, bytes)) => (ty.clone(), bytes.as_slice()),
                    None => (cell.column_type.clone(), cell.data),
                };
                let value = match ty {
                    DbType::F64 => le::<8>(data).map(f64::from_le_bytes),
                    DbType::F32 => le::<4>(data).map(|b| f32::from_le_bytes(b) as f64),
                    DbType::DECIMAL => decimal_at(data, crate::core::value_codec::DECIMAL_SCALE)
                        .and_then(|(m, s)| format!("{m}e-{s}").parse::<f64>().ok()),
                    ref t => integer(t, data).map(|v| v as f64),
                };
                match value {
                    Some(v) if *to == DbType::F32 => Some((DbType::F32, (v as f32).to_le_bytes().to_vec())),
                    Some(v) => Some((DbType::F64, v.to_le_bytes().to_vec())),
                    None => wide,
                }
            }
            _ => wide,
        };
        let (ty, data) = match &wide {
            Some((ty, bytes)) => (ty, bytes.as_slice()),
            None => (&cell.column_type, cell.data),
        };
        out.extend_from_slice(&(data.len() as u64).to_le_bytes());
        out.extend_from_slice(&u64::from(cell.schema_id).to_le_bytes());
        out.extend_from_slice(data);
        out.push(ty.to_byte());
    }
    let payload = out.len() - start - header;
    let mut length = Vec::with_capacity(header);
    push_row_length(&mut length, payload);
    out[start..start + header].copy_from_slice(&length);
    Ok(())
}

/// One resolved key of the trailing `ORDER BY`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SortKey {
    /// Zero-based output column.
    position: usize,
    descending: bool,
    nulls_first: bool,
}

/// The family a value's type belongs to, as far as a stored cell tells it:
/// the types of one family combine in a set operation, as in PostgreSQL
/// (`int` with `numeric`, `text` with `varchar`), and two families do not.
/// `None` for a NULL and for a type this does not place.
///
/// `stored` is for a cell, whose type is the one it is carried as: a
/// document, a bit string, `character(n)`, `bytea` and an array of a
/// declared element type may each be carried as text, so there they are
/// text. A column's declared type (`stored` false) tells them apart.
pub(crate) fn type_family(t: &DbType, stored: bool) -> Option<u8> {
    Some(match t {
        DbType::I8 | DbType::I16 | DbType::I32 | DbType::I64 | DbType::I128 => 1,
        DbType::U8 | DbType::U16 | DbType::U32 | DbType::U64 | DbType::U128 => 1,
        DbType::F32 | DbType::F64 | DbType::DECIMAL => 1,
        DbType::STRING | DbType::CHAR | DbType::BPCHAR(_) => 2,
        DbType::BOOL => 3,
        DbType::DATE => 4,
        DbType::DATETIME | DbType::TIMESTAMP => 5,
        DbType::TIME | DbType::TIMETZ => 6,
        DbType::UUID => 7,
        DbType::INTERVAL => 10,
        DbType::INET | DbType::CIDR => 11,
        DbType::MACADDR | DbType::MACADDR8 => 12,
        DbType::BYTEA => if stored { 2 } else { 8 },
        DbType::ARRAY | DbType::ARRAYOF(_) => if stored { 2 } else { 9 },
        DbType::JSON | DbType::JSONB | DbType::JSONTEXT => if stored { 2 } else { 13 },
        DbType::BIT | DbType::VARBIT => if stored { 2 } else { 14 },
        _ => return None,
    })
}

/// The name of the operator before branch `branch`.
fn operator_name(ops: &[crate::core::rql::join::SetKind], branch: usize) -> &'static str {
    match branch.checked_sub(1).and_then(|at| ops.get(at)) {
        Some(crate::core::rql::join::SetKind::Intersect) => "INTERSECT",
        Some(crate::core::rql::join::SetKind::Except) => "EXCEPT",
        _ => "UNION",
    }
}

/// How many columns `branch` gives, where its text tells: not of a `*`.
pub(crate) fn column_count(branch: &str) -> Option<usize> {
    use crate::core::rql::lexer_ct::split_definitions;
    let whole = crate::core::sql_scan::without_outer_parentheses(branch);
    if let Some((inner, _)) = crate::core::rql::join::union_operands(whole) {
        return inner.first().and_then(|first| column_count(first));
    }
    if crate::core::sql_scan::starts_with_keyword(whole, "VALUES") {
        let open = whole.find('(')?;
        let close = crate::core::sql_scan::matching_close(whole, open)?;
        return Some(split_definitions(&whole[open + 1..close]).len());
    }
    let (_, list, _) = branch_list(whole)?;
    let items = split_definitions(list);
    (!items.is_empty() && !items.iter().any(|item| item.trim_end().ends_with('*'))).then_some(items.len())
}

pub(crate) fn unlike_counts(op: &str) -> String {
    format!("42601: each {op} query must have the same number of columns")
}

/// Refuses branches of unlike numbers of columns (42601). `counted` has those
/// whose text does not tell it (`executor::star_counts`); one that is not there
/// either is counted in its rows ([`Combined::same_families`]).
pub fn refuse_unlike_counts(parts: &UnionParts, counted: &[Option<usize>]) -> Result<(), String> {
    let mut first = None;
    for (branch, text) in parts.branches.iter().enumerate() {
        let Some(count) = column_count(text).or(counted.get(branch).copied().flatten()) else { continue };
        if *first.get_or_insert(count) != count {
            let ops: Vec<crate::core::rql::join::SetKind> = parts.ops.iter().map(|op| op.kind).collect();
            return Err(unlike_counts(operator_name(&ops, branch)));
        }
    }
    Ok(())
}

/// The type of each item of `branch` that is a NULL with a type written on it
/// (`NULL::text`, `true`), or a constant that has one (`15`, `'a'::text`):
/// what the cells of the first never tell, being NULL. A quoted constant
/// takes the other branch's.
fn written_types(branch: &str) -> Vec<Option<(DbType, bool)>> {
    let branch = crate::core::sql_scan::without_outer_parentheses(branch);
    let Some((_, list, _)) = branch_list(branch) else { return Vec::new() };
    if crate::core::rql::join::union_operands(branch).is_some() {
        return Vec::new();
    }
    let constants = constant_branch(branch);
    let items = crate::core::rql::lexer_ct::split_definitions(list);
    let of = |(at, item): (usize, &String)| {
        let value = crate::core::rql::lexer_query::split_alias(item.trim()).0.trim();
        if is_cast_null(value) {
            return Some((cast_null_type(value), true));
        }
        // (A `regclass` stands beside an `oid`, and is held as text.)
        if is_quoted_constant(value) || crate::core::sql_scan::contains_ignore_ascii_case(value, b"reg") {
            return None;
        }
        Some((constants.as_ref()?.get(at)?.0.clone()?, false))
    };
    if items.iter().any(|item| item.trim() == "*" || item.trim().ends_with(".*")) {
        return Vec::new();
    }
    items.iter().enumerate().map(of).collect()
}

/// Refuses a set operation whose branches read columns of different
/// families at one position, before a row is read: PostgreSQL's 42804,
/// `UNION types text and bigint cannot be matched`. Only columns are judged
/// here, by their declared types, which tell a `bytea`, a document and an
/// array from text where their cells do not, and a NULL with a type beside a
/// column or a constant, whose cell has none (`NULL::boolean` beside `15` was
/// true); everything else a branch can yield is judged on its cells
/// ([`Combined::same_families`]).
pub fn refuse_mismatched_columns(parts: &UnionParts, database: &Arc<Database>) -> Result<(), String> {
    let declared: Vec<Vec<Option<DbType>>> =
        parts.branches.iter().map(|b| crate::core::rql::cte::declared_item_types(b, database)).collect();
    // (Not in a MySQL or SQL Server session, whose own rules these are not.)
    let casts = |b: &String| {
        let has = |word: &[u8]| crate::core::sql_scan::contains_ignore_ascii_case(b, word);
        has(b"NULL") && (b.contains("::") || has(b"CAST"))
    };
    let written: Vec<Vec<Option<(DbType, bool)>>> =
        if parts.branches.iter().any(casts) && !crate::core::statement_clock::front_end() {
            parts.branches.iter().map(|b| written_types(b)).collect()
        } else {
            Vec::new()
        };
    let ops: Vec<crate::core::rql::join::SetKind> = parts.ops.iter().map(|op| op.kind).collect();
    // An array column's type with its elements', for the message.
    let shown = |branch: usize, position: usize, t: &DbType| {
        let whole = (*t == DbType::ARRAY)
            .then(|| crate::core::rql::cte::declared_item_fields_among(&parts.branches[branch], database, &[]))
            .and_then(|fields| fields.into_iter().nth(position).flatten());
        match whole.as_ref().and_then(|f| crate::core::rql::type_modifier::text_array_name(f.text_typmod())) {
            Some(name) => name.to_string(),
            None => type_display(whole.map(|f| f.declared_type()).as_ref().unwrap_or(t)),
        }
    };
    let width = declared.iter().map(Vec::len).chain(written.iter().map(Vec::len)).max().unwrap_or(0);
    for position in 0..width {
        // Its family and type, whether it is a column's, and a typed NULL's.
        let mut held: Option<(u8, &DbType)> = None;
        let mut held_in = 0;
        let mut held_by = (false, false);
        for (branch, types) in declared.iter().enumerate() {
            let own = written.get(branch).and_then(|w| w.get(position)).and_then(Option::as_ref);
            let column = types.get(position).and_then(Option::as_ref);
            let by = (column.is_some(), column.is_none() && own.is_some_and(|(_, null)| *null));
            let Some(t) = column.or(own.map(|(t, _)| t)) else {
                continue;
            };
            let Some(family) = type_family(t, false) else {
                continue;
            };
            match held {
                None => (held, held_by, held_in) = (Some((family, t)), by, branch),
                Some((first_family, _)) if first_family == family => {}
                // The cells of the two tell it.
                Some(_) if !(by.0 && held_by.0 || by.1 || held_by.1) => {}
                // A date beside a timestamp is one family to PostgreSQL;
                // said in its own words where the rows meet.
                Some((4, _)) if family == 5 => {}
                Some((5, _)) if family == 4 => {}
                Some((_, first)) => {
                    return Err(no_common_type(
                        operator_name(&ops, branch),
                        &shown(held_in, position, first),
                        &shown(branch, position, t),
                        (type_family(first, false), type_family(t, false)),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Whether the declared types of the branches have a `json` or an array in a
/// column that another type of the kind stands in too: what
/// [`refuse_unlike_kinds`] judges.
fn holds_unlike_kinds(t: &DbType) -> bool {
    matches!(t, DbType::JSONTEXT | DbType::JSON | DbType::JSONB | DbType::ARRAYOF(_))
}

/// The branches with a column of no known type (`None` in `declared`) in the
/// place of another branch's `json`, `jsonb` or array.
pub(crate) fn branches_beside_a_kind(declared: &[Vec<Option<DbType>>]) -> Vec<usize> {
    let width = declared.iter().map(Vec::len).max().unwrap_or(0);
    let judged: Vec<usize> = (0..width)
        .filter(|&at| declared.iter().any(|d| d.get(at).is_some_and(|t| t.as_ref().is_some_and(holds_unlike_kinds))))
        .collect();
    if judged.is_empty() {
        return Vec::new();
    }
    (0..declared.len()).filter(|&b| judged.iter().any(|&at| declared[b].get(at).is_none_or(Option::is_none))).collect()
}

/// Which of the `width` columns of `branch` are a `text[]` for certain: a
/// table's column declared so (as every array a `*` alone gives is), and an
/// item cast to it. [`DbType::ARRAY`] alone also stands for an array whose
/// elements nobody has told.
fn text_arrays(branch: &str, width: usize, database: &Arc<Database>) -> Vec<bool> {
    let branch = crate::core::sql_scan::without_outer_parentheses(branch);
    let Some((_, list, _)) = branch_list(branch) else { return Vec::new() };
    if crate::core::rql::join::union_operands(branch).is_some() {
        return Vec::new();
    }
    // (A relation made for the statement holds what its rows told.)
    let made = ["__cte_", "__cat_", "__rdb_"].iter().any(|name| crate::core::sql_scan::contains_ignore_ascii_case(branch, name.as_bytes()));
    let every = list.trim() == "*" || list.trim().ends_with(".*") && !list.contains(',');
    let mut of: Vec<bool> = if made {
        Vec::new()
    } else if every {
        vec![true; width]
    } else {
        crate::core::rql::cte::declared_item_fields_among(branch, database, &[])
            .iter()
            .map(|f| f.as_ref().is_some_and(|f| f.declared_type() == DbType::ARRAY))
            .collect()
    };
    for (at, item) in crate::core::rql::lexer_ct::split_definitions(list).iter().enumerate() {
        let item = item.trim();
        if item == "*" || item.ends_with(".*") {
            break;
        }
        let value = crate::core::rql::lexer_query::split_alias(item).0.trim().trim_end_matches(')').to_ascii_lowercase();
        let cast = value.strip_suffix("[]").map(str::trim_end).and_then(|v| v.strip_suffix("text")).map(str::trim_end);
        if cast.is_some_and(|v| v.ends_with("::") || v.ends_with(" as")) {
            if of.len() <= at {
                of.resize(at + 1, false);
            }
            of[at] = true;
        }
    }
    of
}

/// The family of the elements of an array of the type `code`
/// ([`type_family`]): arrays of two families are no one column or `CASE`.
pub(crate) fn element_family(code: u8) -> Option<u8> {
    match DbType::from_byte(code) {
        DbType::JSONTEXT => Some(100),
        // A date and a timestamp are one family.
        element => type_family(&element, false).map(|f| if f == 5 { 4 } else { f }),
    }
}

/// Refuses a `json` beside a `jsonb`, and arrays whose elements are of two
/// families: PostgreSQL's 42846, `UNION could not convert type jsonb to
/// json`. Their cells are one kind of bytes to [`Combined::same_families`],
/// and a `jsonb` came out as its stored bytes under `json`.
pub(crate) fn refuse_unlike_kinds(
    parts: &UnionParts,
    declared: &[Vec<Option<DbType>>],
    database: &Arc<Database>,
) -> Result<(), String> {
    // (A `NULL::json` declares nothing.)
    let written = |b: &String| crate::core::sql_scan::contains_ignore_ascii_case(b, b"json") || b.contains("[]");
    if !declared.iter().flatten().flatten().any(holds_unlike_kinds) && !parts.branches.iter().any(written) {
        return Ok(());
    }
    let ops: Vec<crate::core::rql::join::SetKind> = parts.ops.iter().map(|op| op.kind).collect();
    let mut sides: Vec<Vec<Side>> = parts.branches.iter().zip(declared).map(|(b, t)| branch_sides(b, t)).collect();
    let array = |side: &Side| matches!(side, Side::Of(DbType::ARRAYOF(_)));
    if sides.iter().flatten().any(array) {
        for (own, branch) in sides.iter_mut().zip(&parts.branches) {
            if !own.iter().any(|side| matches!(side, Side::Of(DbType::ARRAY))) {
                continue;
            }
            let of_text = text_arrays(branch, own.len(), database);
            for (side, of_text) in own.iter_mut().zip(of_text) {
                if of_text && matches!(side, Side::Of(DbType::ARRAY)) {
                    *side = Side::Of(DbType::ARRAYOF(DbType::STRING.to_byte()));
                }
            }
        }
    }
    // What each is read as here: a json, a jsonb, or an array of a family.
    let kind = |t: &DbType| match t {
        DbType::JSONTEXT => Some((0, 0)),
        DbType::JSON | DbType::JSONB => Some((1, 0)),
        DbType::ARRAYOF(code) => element_family(*code).map(|family| (2, family)),
        _ => None,
    };
    for at in 0..sides.iter().map(Vec::len).max().unwrap_or(0) {
        let mut held: Option<((u8, u8), &DbType)> = None;
        let mut held_in = 0;
        for (branch, own) in sides.iter().enumerate() {
            let Some(Side::Of(t)) = own.get(at) else { continue };
            let Some(kind) = kind(t) else { continue };
            match held {
                None => (held, held_in) = (Some((kind, t)), branch),
                Some((first, _)) if first == kind => {}
                Some((_, DbType::ARRAYOF(x))) if matches!(t, DbType::ARRAYOF(y) if times_and_intervals(*x, *y)) => {}
                // (A document beside an array is of two families.)
                Some((first, _)) if (first.0 == 2) != (kind.0 == 2) => {}
                Some((_, first)) => {
                    let shown = |branch: usize, t: &DbType| {
                        crate::core::rql::cte::declared_item_fields_among(&parts.branches[branch], database, &[])
                            .into_iter()
                            .nth(at)
                            .flatten()
                            .and_then(|f| crate::core::rql::type_modifier::text_array_name(f.text_typmod()))
                            .map_or_else(|| type_display(t), str::to_string)
                    };
                    return Err(format!(
                        "{} could not convert type {} to {}",
                        operator_name(&ops, branch),
                        shown(branch, t),
                        shown(held_in, first)
                    ));
                }
            }
        }
    }
    Ok(())
}

/// A type's name as PostgreSQL writes it in "types … cannot be matched".
pub(crate) fn type_display(t: &DbType) -> String {
    crate::core::rql::catalog_model::format_type(i64::from(t.pg_oid()), None).unwrap_or_else(|| format!("{t}"))
}

/// The type name a string constant is cast to, to be read as `t`; `None`
/// for text (it is one already) and for a type no constant is written for
/// here.
fn constant_cast(t: &DbType) -> Option<String> {
    crate::core::stack_limit::must();
    Some(
        match t {
            DbType::I8 | DbType::I16 => "smallint",
            DbType::I32 => "integer",
            DbType::I64 | DbType::U8 | DbType::U16 | DbType::U32 => "bigint",
            DbType::F32 => "real",
            DbType::F64 => "double precision",
            DbType::DECIMAL | DbType::I128 | DbType::U64 | DbType::U128 => "numeric",
            DbType::BOOL => "boolean",
            DbType::DATE => "date",
            DbType::DATETIME => "timestamptz",
            DbType::TIMESTAMP => "timestamp",
            DbType::TIME => "time",
            DbType::TIMETZ => "timetz",
            DbType::UUID => "uuid",
            DbType::BYTEA => "bytea",
            DbType::INTERVAL => "interval",
            DbType::INET => "inet",
            DbType::CIDR => "cidr",
            DbType::JSON | DbType::JSONB => "jsonb",
            DbType::JSONTEXT => "json",
            DbType::TSVECTOR => "tsvector",
            // (Of any length: `bit` alone is one of 1.)
            DbType::BIT | DbType::VARBIT => "bit varying",
            DbType::INT4RANGE => "int4range",
            DbType::INT8RANGE => "int8range",
            DbType::NUMRANGE => "numrange",
            DbType::TSRANGE => "tsrange",
            DbType::TSTZRANGE => "tstzrange",
            DbType::DATERANGE => "daterange",
            DbType::ARRAY => "text[]",
            // An array of a declared element type, when the element has a
            // name here.
            DbType::ARRAYOF(code) => {
                return match DbType::from_byte(*code) {
                    DbType::STRING => Some("text[]".to_string()),
                    element => constant_cast(&element).filter(|name| !name.ends_with(']')).map(|name| format!("{name}[]")),
                };
            }
            _ => return None,
        }
        .to_string(),
    )
}

/// Gives each column of the set operation the one type PostgreSQL gives it,
/// where a branch's item has to be written with it.
///
/// A quoted constant takes the type of the other operand: `SELECT '{1}' UNION
/// SELECT ia FROM t` reads it as an `integer[]`, and `'x' UNION SELECT k` is
/// refused as an integer. Read as text it was a date of garbage, `'false'`
/// was true, and a uuid or an array was blank, each with no error. Two
/// constants together are text, `INTERSECT` taken first. A date beside a
/// timestamp, and arrays of two number types, are cast to the common type.
///
/// The names of the first branch's items stay: an item written anew keeps its
/// alias, or gets the name it had. Returns the positions where a constant
/// stands beside a branch this cannot type, whose rows decide.
pub fn type_string_constants(parts: &mut UnionParts, database: &Arc<Database>) -> Result<Vec<usize>, String> {
    let types: Vec<Vec<Option<DbType>>> =
        parts.branches.iter().enumerate().map(|(at, b)| branch_types(b, database, &[], at > 0)).collect();
    let sides: Vec<Vec<Side>> = parts.branches.iter().zip(&types).map(|(b, t)| branch_sides(b, t)).collect();
    let width = sides.iter().map(Vec::len).max().unwrap_or(0);
    let mut open = Vec::new();
    let mut casts: Vec<Vec<(usize, DbType)>> = vec![Vec::new(); parts.branches.len()];
    for at in 0..width {
        let whole = combine_column(&sides, &parts.ops, at, &mut |branch, t| casts[branch].push((at, t.clone())))?;
        if !whole.1.is_empty() {
            open.push(at);
        }
        // What is not of the column's type, and is not made so as the rows
        // are combined.
        if let Side::Of(whole) = &whole.0 {
            for (branch, sides) in sides.iter().enumerate() {
                let Some(Side::Of(own)) = sides.get(at) else { continue };
                let cast = matches!(own, DbType::DATE) && matches!(whole, DbType::TIMESTAMP | DbType::DATETIME)
                    || matches!((own, whole), (DbType::ARRAYOF(a), DbType::ARRAYOF(b)) if a != b);
                if cast {
                    casts[branch].push((at, whole.clone()));
                }
            }
        }
    }
    for (branch, casts) in parts.branches.iter_mut().zip(&casts) {
        if !casts.is_empty()
            && let Some(text) = with_item_types(branch, casts)
        {
            *branch = text;
        }
    }
    Ok(open)
}

/// The refusal of a string constant at one of the positions `open`
/// ([`type_string_constants`]) beside a branch described as `columns`, one of
/// another type than text there.
pub fn refuse_open_constants(open: &[usize], columns: &[(String, DbType)]) -> Option<String> {
    open.iter().filter_map(|at| columns.get(*at)).find_map(|(_, t)| {
        (!matches!(t, DbType::STRING | DbType::CHAR | DbType::BPCHAR(_) | DbType::NULL)).then(|| {
            format!(
                "a string constant in a set operation, beside a column of type {}, is not supported here: write it with \
                 its type ('…'::{})",
                type_display(t),
                constant_cast(t).unwrap_or_else(|| "type".to_string())
            )
        })
    })
}

/// PostgreSQL's refusal of what tells `json` values apart: a set operation
/// but `UNION ALL`, `DISTINCT`, `GROUP BY` (42883).
pub const NO_JSON_EQUALITY: &str = "could not identify an equality operator for type json";

/// Its refusal of an `ORDER BY` a `json` value (42883).
pub const NO_JSON_ORDER: &str = "could not identify an ordering operator for type json";

/// `branch` with the items at the positions of `casts` cast to the types
/// there; `None` when it needs none written.
fn with_item_types(branch: &str, casts: &[(usize, DbType)]) -> Option<String> {
    let (start, list, _) = branch_list(branch)?;
    let mut items = crate::core::rql::lexer_ct::split_definitions(list);
    let mut changed = false;
    for (at, t) in casts {
        // Past a `*` a position is no item's.
        if items.iter().take(at + 1).any(|item| item.trim() == "*" || item.trim().ends_with(".*")) {
            continue;
        }
        let (Some(name), Some(written)) = (constant_cast(t), items.get(*at)) else { continue };
        let written = written.trim();
        let value = crate::core::rql::lexer_query::split_alias(written).0.trim();
        let alias = match written.get(value.len()..).map(str::trim) {
            Some(alias) if crate::core::sql_scan::starts_with_keyword(alias, "AS") => alias.to_string(),
            Some(alias) if !alias.is_empty() => format!("AS {alias}"),
            _ => format!("AS \"{}\"", crate::core::rql::distinct_on::figure_name(value).replace('"', "\"\"")),
        };
        let cast = if is_quoted_constant(value) { format!("{value}::{name}") } else { format!("({value})::{name}") };
        items[*at] = format!("{cast} {alias}");
        changed = true;
    }
    let tail = branch[start + list.len()..].trim_start();
    changed.then(|| format!("{} {} {tail}", branch[..start].trim_end(), items.join(", ")).trim_end().to_string())
}

/// The rows of a `UNION` as its branches arrive.
pub struct Combined {
    /// What the caller wants before the rows (the result marker), then each
    /// kept row's serialized bytes.
    out: Vec<u8>,
    /// Where each kept row starts in `out`.
    starts: Vec<usize>,
    /// The duplicate keys of the rows kept from distinct branches, back to
    /// back, and where each one starts. Only the distinct prefix has them. A
    /// row dropped from the page ([`Combined::drop_past_page`]) leaves its
    /// key, which its duplicates are still told by.
    keys: Vec<u8>,
    key_starts: Vec<usize>,
    seen: hashbrown::HashTable<u32>,
    state: ahash::RandomState,
    /// Which output columns hold documents, compared by value.
    documents: Vec<bool>,
    /// Each output column's nondeterministic collation: its rows are told
    /// apart by the key (`collation::set_op_collations`).
    collations: Vec<Option<crate::core::rql::collation::Strength>>,
    /// The declared type of each output column whose stored cells are tagged
    /// as text ([`stored_as_text`]).
    kinds: Vec<Option<DbType>>,
    /// The integer type each output column is widened to, if any.
    widen: Vec<Option<DbType>>,
    /// Whether the branches' `bpchar` values have their blanks, which the
    /// rows keep and no comparison counts ([`SHOWN`]).
    blanks: bool,
    /// Per branch, the scale each rescaled column's cells are at
    /// ([`union_decimal_scales`]).
    rescale: Option<Vec<Vec<Option<u32>>>>,
    sort: Vec<SortKey>,
    limit: Option<u64>,
    offset: u64,
    /// Which output columns are text in every branch ([`Combined::set_text`]).
    text: Vec<bool>,
    /// How many rows are held before those past the page are dropped.
    drop_at: usize,
    /// The operator before each branch after the first, for its name.
    ops: Vec<crate::core::rql::join::SetKind>,
    /// Which branches have no `FROM`.
    constant: Vec<bool>,
    /// Each output column's family, the type that set it, and whether that
    /// was a string constant ([`Combined::same_families`]).
    families: Vec<Option<(u8, DbType, bool)>>,
    /// How many columns the first branch with a row has.
    width: Option<usize>,
    /// The memory the kept rows and keys take.
    room: crate::core::large_memory::Growth,
}

impl Combined {
    /// `documents` says which output positions hold documents in any branch,
    /// and `names` are the first branch's output names, which a trailing
    /// `ORDER BY` may sort by. `widen` is [`widened_integers`]. `out` is what
    /// the result starts with.
    /// Each output column's nondeterministic collation, which tells its
    /// rows apart by key (`collation::set_op_collations`).
    pub fn set_collations(&mut self, collations: Vec<Option<crate::core::rql::collation::Strength>>) {
        self.collations = collations;
    }

    /// Each output column's type, as far as its branches tell one: what a
    /// stored cell of it, tagged as text, is compared by.
    pub fn set_types(&mut self, types: &[Option<DbType>]) {
        if self.documents.len() < types.len() {
            self.documents.resize(types.len(), false);
        }
        for (document, t) in self.documents.iter_mut().zip(types) {
            *document |= *t == Some(DbType::JSONB);
        }
        // (An array's cells say their elements' type themselves.)
        let kind = |t: &DbType| if matches!(t, DbType::ARRAYOF(_)) { DbType::ARRAY } else { t.clone() };
        self.kinds = types.iter().map(|t| t.as_ref().filter(|t| stored_as_text(t)).map(kind)).collect();
    }

    /// Which output columns every branch declares as text, `declared` being
    /// each branch's types: no cell of such a column is of another type, so
    /// its rows are compared alike whatever branches come after.
    pub fn set_text(&mut self, declared: &[Vec<Option<DbType>>]) {
        let width = declared.iter().map(Vec::len).min().unwrap_or(0);
        self.text = (0..width).map(|at| declared.iter().all(|branch| branch[at] == Some(DbType::STRING))).collect();
    }

    /// Whether the trailing `ORDER BY` sorts a column of type `json`, `types`
    /// being the columns' types: PostgreSQL has no order for one.
    pub fn sorts_json(&self, types: &[Option<DbType>]) -> bool {
        self.sort.iter().any(|key| types.get(key.position) == Some(&Some(DbType::JSONTEXT)))
    }

    pub fn new(
        parts: &UnionParts,
        documents: Vec<bool>,
        widen: Vec<Option<DbType>>,
        names: &[Option<String>],
        out: Vec<u8>,
    ) -> Result<Self, String> {
        let sort = match parts.order_by.as_deref() {
            Some(clause) => resolve_sort(clause, names)?,
            None => Vec::new(),
        };
        Ok(Combined {
            out,
            starts: Vec::new(),
            keys: Vec::new(),
            key_starts: Vec::new(),
            seen: hashbrown::HashTable::new(),
            state: ahash::RandomState::new(),
            documents,
            collations: Vec::new(),
            kinds: Vec::new(),
            widen,
            blanks: parts.branches.iter().any(|b| b.contains(SHOWN)),
            rescale: None,
            sort,
            limit: parts.limit,
            offset: parts.offset,
            text: Vec::new(),
            drop_at: 0,
            ops: parts.ops.iter().map(|op| op.kind).collect(),
            constant: parts.branches.iter().map(|b| constant_branch(b).is_some() && has_quoted_item(b)).collect(),
            families: Vec::new(),
            width: None,
            room: crate::core::large_memory::Growth::in_engine(),
        })
    }

    /// Refuses a branch whose values are of another family than the column
    /// already holds: PostgreSQL's 42804, `UNION types text and bigint
    /// cannot be matched`. Such a column was answered: a bigint under a
    /// text description went out blank, a text under an integer's as NULL,
    /// an integer under a date's as a date of garbage, and `SELECT name …
    /// UNION ALL SELECT big …` lost the row, each with no error.
    ///
    /// Judged on the cells, which is what a `*`, a join and an expression
    /// have in common with a column, and read only until each column of the
    /// branch has shown a value (its first row, unless that holds NULLs).
    /// PostgreSQL refuses before reading a row; this one refuses when a row
    /// of the second family arrives.
    fn same_families(&mut self, rows: &[u8], branch: usize) -> Result<(), String> {
        let read = |e: std::io::Error| format!("a set operation's rows could not be read: {}", e);
        let constant = self.constant.get(branch).copied().unwrap_or(false);
        let mut shown: Vec<bool> = Vec::new();
        for row in serialized_rows(rows) {
            let row = row.map_err(read)?;
            crate::core::cancel::turn(crate::core::cancel::A_ROW)?;
            if shown.is_empty() {
                let count = serialized_cells(row).map_err(read)?.count();
                if *self.width.get_or_insert(count) != count {
                    return Err(unlike_counts(operator_name(&self.ops, branch)));
                }
            }
            for (position, cell) in serialized_cells(row).map_err(read)?.enumerate() {
                let cell = cell.map_err(read)?;
                if shown.len() <= position {
                    shown.resize(position + 1, false);
                }
                if shown[position] || cell.column_type == DbType::NULL {
                    continue;
                }
                shown[position] = true;
                let Some(family) = type_family(&cell.column_type, true) else {
                    continue;
                };
                if self.families.len() <= position {
                    self.families.resize(position + 1, None);
                }
                let literal = constant && family == 2;
                let Some((held, first, first_literal)) = self.families[position].clone() else {
                    self.families[position] = Some((family, cell.column_type.clone(), literal));
                    continue;
                };
                if held == family {
                    continue;
                }
                let op = operator_name(&self.ops, branch);
                // A string constant is read as its column's type by
                // PostgreSQL; where that is not done here it is said so.
                if literal || first_literal {
                    let other = if literal { &first } else { &cell.column_type };
                    return Err(format!(
                        "a string constant in the first branch of a {op}, beside a column of type {}, is not supported: \
                         write it with its type ('…'::{})",
                        type_display(other),
                        constant_cast(other).unwrap_or_else(|| "type".to_string())
                    ));
                }
                // One family to PostgreSQL, which makes the date a
                // timestamp; the two are not converted here.
                if (held == 4 && family == 5) || (held == 5 && family == 4) {
                    return Err(format!(
                        "a {op} of a date and a timestamp is not supported yet: cast the date (d::timestamp) in its branch"
                    ));
                }
                let families = (type_family(&first, false), type_family(&cell.column_type, false));
                return Err(no_common_type(op, &type_display(&first), &type_display(&cell.column_type), families));
            }
            if !shown.is_empty() && shown.iter().all(|s| *s) {
                break;
            }
        }
        Ok(())
    }

    /// True when no later branch can change the answer: with no sort, the
    /// rows kept so far are the first rows of the result, and a later branch
    /// only adds rows after them.
    pub fn is_full(&self) -> bool {
        self.sort.is_empty()
            && self
                .limit
                .is_some_and(|n| self.starts.len() as u64 >= n.saturating_add(self.offset))
    }

    /// Sets [`union_decimal_scales`]'s answer, which [`Combined::push`] reads
    /// by branch.
    pub fn rescale(&mut self, rescale: Option<Vec<Vec<Option<u32>>>>) {
        self.rescale = rescale;
    }

    /// Whether its rows are the union's as they come: none is sorted, left
    /// out or counted.
    pub(crate) fn passes_on(&self) -> bool {
        self.sort.is_empty() && self.limit.is_none() && self.offset == 0
    }

    /// Whether its rows are the first of the union's, in their order.
    pub(crate) fn is_unsorted(&self) -> bool {
        self.sort.is_empty()
    }

    /// Whether the rows of branch `branch` are kept as they are given.
    pub(crate) fn leaves(&self, branch: usize) -> bool {
        !self.widen.iter().any(Option::is_some) && self.rescale.as_ref().and_then(|r| r.get(branch)).is_none()
    }

    /// Bytes it holds.
    pub(crate) fn held(&self) -> usize {
        self.out.len()
    }

    /// The rows kept so far, which go another way: only where it
    /// [`Self::passes_on`] them.
    pub(crate) fn take_rows(&mut self) -> Vec<u8> {
        let from = self.starts.first().copied().unwrap_or(self.out.len());
        self.starts.clear();
        self.out.split_off(from)
    }

    /// Those rows again, before any is added.
    pub(crate) fn give_back(&mut self, rows: Vec<u8>) {
        if !rows.is_empty() {
            self.starts.push(self.out.len());
            self.out.extend_from_slice(&rows);
        }
    }

    /// Adds one branch's serialized rows. `distinct` drops each row equal to
    /// one already kept; the branches for which it is set must come first.
    /// `branch` is its position among the UNION's branches.
    pub fn push(&mut self, rows: &[u8], distinct: bool, branch: usize) -> Result<(), String> {
        self.same_families(rows, branch)?;
        let rescale: Option<Vec<Option<u32>>> = self.rescale.as_ref().and_then(|r| r.get(branch)).cloned();
        let rescale = rescale.as_deref();
        let mut key = Vec::new();
        for row in serialized_rows(rows) {
            if self.is_full() {
                break;
            }
            let row = row.map_err(|e| format!("a UNION branch's rows could not be read: {}", e))?;
            crate::core::cancel::turn(crate::core::cancel::A_ROW + row.len())?;
            if distinct {
                key.clear();
                duplicate_key(row, &self.documents, &self.kinds, rescale, &self.widen, &self.collations, &mut key)
                    .map_err(|e| format!("a UNION branch's rows could not be read: {}", e))?;
                let hash = self.state.hash_one(&key[..]);
                let (keys, key_starts) = (&self.keys, &self.key_starts);
                let key_at = |i: u32| -> &[u8] {
                    let i = i as usize;
                    let end = key_starts.get(i + 1).copied().unwrap_or(keys.len());
                    &keys[key_starts[i]..end]
                };
                if self.seen.find(hash, |i| key_at(*i) == &key[..]).is_some() {
                    continue;
                }
                let state = &self.state;
                self.seen.insert_unique(hash, self.key_starts.len() as u32, |i| {
                    state.hash_one(key_at(*i))
                });
                self.key_starts.push(self.keys.len());
                self.keys.extend_from_slice(&key);
            }
            self.starts.push(self.out.len());
            if self.widen.iter().any(Option::is_some) || rescale.is_some() {
                push_widened(row, &self.widen, rescale, self.blanks, &mut self.out)
                    .map_err(|e| format!("a UNION branch's rows could not be read: {}", e))?;
            } else {
                self.out.extend_from_slice(row);
            }
            // With the branch's rows, which are read meanwhile.
            self.room.reach((rows.len() + self.out.capacity() + self.keys.capacity()) as u64)?;
            if !self.sort.is_empty() && self.starts.len() >= self.drop_at {
                self.drop_past_page()?;
            }
        }
        Ok(())
    }

    /// Of a sorted result cut by a `LIMIT`, drops the rows held so far that
    /// are already past its first `OFFSET + LIMIT`: no later row brings one
    /// back. The rest keep the order they came in, which ties are left in.
    ///
    /// Only where two rows compare the same whatever rows come later: how a
    /// column's cells compare can depend on all of them ([`sorted_as`]). And
    /// a sort column no row has is left to [`Combined::finish`] to refuse.
    fn drop_past_page(&mut self) -> Result<(), String> {
        const FEWEST: usize = 4096;
        let keep = self.limit.and_then(|n| usize::try_from(n.saturating_add(self.offset)).ok());
        let Some(keep) = keep.filter(|n| *n > 0) else {
            self.drop_at = usize::MAX;
            return Ok(());
        };
        let enough = keep.saturating_mul(2).max(FEWEST);
        let held = self.starts.len();
        if held < enough {
            self.drop_at = enough;
            return Ok(());
        }
        crate::core::rql::join::cancel_reason()?;
        let Some(kept) = self.page_so_far(keep)? else {
            // Asked again once there are twice as many.
            self.drop_at = held.saturating_mul(2);
            return Ok(());
        };
        let mut starts = Vec::with_capacity(enough);
        let mut to = self.starts[0];
        for i in kept {
            let from = self.starts[i];
            let end = self.starts.get(i + 1).copied().unwrap_or(self.out.len());
            self.out.copy_within(from..end, to);
            starts.push(to);
            to += end - from;
        }
        self.out.truncate(to);
        self.starts = starts;
        self.drop_at = enough;
        Ok(())
    }

    /// The rows held that are among the first `keep` (fewer than are held) in
    /// the sort's order, by their places, ascending. `None` where that is not
    /// settled yet.
    fn page_so_far(&self, keep: usize) -> Result<Option<Vec<usize>>, String> {
        let width = self.sort.len();
        let mut cells: Vec<(DbType, &[u8])> = Vec::with_capacity(self.starts.len() * width);
        // The one type each sort column's values have been of.
        let mut only: Vec<Option<DbType>> = vec![None; width];
        let mut row: Vec<(DbType, &[u8])> = Vec::new();
        for (i, start) in self.starts.iter().enumerate() {
            let end = self.starts.get(i + 1).copied().unwrap_or(self.out.len());
            row.clear();
            for cell in serialized_cells(&self.out[*start..end]).map_err(|e| e.to_string())? {
                let cell = cell.map_err(|e| e.to_string())?;
                row.push((cell.column_type, cell.data));
            }
            for (key, only) in self.sort.iter().zip(&mut only) {
                let Some((ty, data)) = row.get(key.position) else { return Ok(None) };
                if *ty != DbType::NULL {
                    match only {
                        Some(held) if held == ty => {}
                        Some(_) => return Ok(None),
                        None => *only = Some(ty.clone()),
                    }
                }
                cells.push((ty.clone(), *data));
            }
        }
        let settled = |key: &SortKey, only: &Option<DbType>| {
            let flag = |flags: &[bool]| flags.get(key.position).copied().unwrap_or(false);
            flag(&self.documents)
                || match self.kinds.get(key.position).and_then(Option::as_ref) {
                    Some(kind) => !matches!(kind, DbType::ARRAY | DbType::ARRAYOF(_)),
                    None => only.as_ref().is_none_or(|t| t.physical() != DbType::STRING || (flag(&self.text) && *t == DbType::STRING)),
                }
        };
        if !self.sort.iter().zip(&only).all(|(key, only)| settled(key, only)) {
            return Ok(None);
        }
        let compare = |a: &usize, b: &usize| {
            for (at, key) in self.sort.iter().enumerate() {
                let ord = compare_cells(
                    cells.get(a * width + at),
                    cells.get(b * width + at),
                    self.documents.get(key.position).copied().unwrap_or(false),
                    self.kinds.get(key.position).and_then(Option::as_ref),
                    self.collations.get(key.position).copied().flatten(),
                    key,
                );
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            a.cmp(b)
        };
        let mut order: Vec<usize> = (0..self.starts.len()).collect();
        order.select_nth_unstable_by(keep - 1, compare);
        order.truncate(keep);
        order.sort_unstable();
        Ok(Some(order))
    }

    /// Every branch's serialized rows, combined by `parts.ops` where they
    /// are not all `UNION`: `INTERSECT` binds tighter than `UNION` and
    /// `EXCEPT`, which apply from the left, as in PostgreSQL. Rows are equal
    /// as a bare `UNION` finds them ([`duplicate_key`]: NULL equals NULL, a
    /// document by value, integers and decimals in the column's common
    /// form). Without `ALL` each result is distinct; with it, a bag:
    /// `INTERSECT ALL` keeps a row as often as both sides have it, `EXCEPT
    /// ALL` as often as the left has it more.
    pub fn push_set_ops(&mut self, parts: &UnionParts, leaves: &[Vec<u8>]) -> Result<(), String> {
        use crate::core::rql::join::SetKind;
        let read = |e: std::io::Error| format!("a set operation's rows could not be read: {}", e);
        for (branch, bytes) in leaves.iter().enumerate() {
            self.same_families(bytes, branch)?;
        }
        let mut sets: Vec<Vec<SetRow<'_>>> = Vec::with_capacity(leaves.len());
        let mut room = crate::core::large_memory::Growth::in_engine();
        let mut held = 0u64;
        for (branch, bytes) in leaves.iter().enumerate() {
            let rescale = self.rescale.as_ref().and_then(|r| r.get(branch)).map(Vec::as_slice);
            let mut rows = Vec::new();
            for row in serialized_rows(bytes) {
                let row = row.map_err(read)?;
                crate::core::cancel::turn(2 * crate::core::cancel::A_ROW + row.len())?;
                let mut key = Vec::new();
                duplicate_key(row, &self.documents, &self.kinds, rescale, &self.widen, &self.collations, &mut key).map_err(read)?;
                // Its key again where it is looked for among the others.
                held += 2 * key.len() as u64 + 128;
                room.reach(held)?;
                rows.push(SetRow { branch, row, key });
            }
            sets.push(rows);
        }
        // The `INTERSECT` runs first, each into one term.
        let mut sets = sets.into_iter();
        let mut current = sets.next().unwrap_or_default();
        let mut terms: Vec<Vec<SetRow<'_>>> = Vec::new();
        let mut between = Vec::new();
        for (op, next) in parts.ops.iter().zip(sets) {
            if op.kind == SetKind::Intersect {
                current = intersect_rows(current, next, op.all);
            } else {
                terms.push(std::mem::take(&mut current));
                between.push(*op);
                current = next;
            }
        }
        terms.push(current);
        let mut terms = terms.into_iter();
        let mut result = terms.next().unwrap_or_default();
        for (op, next) in between.into_iter().zip(terms) {
            result = match op.kind {
                SetKind::Except => except_rows(result, next, op.all),
                _ => union_rows(result, next, op.all),
            };
        }
        for row in result {
            if self.is_full() {
                break;
            }
            self.keep(row.row, row.branch)?;
        }
        Ok(())
    }

    /// Keeps one row of branch `branch` as it is, widened or rescaled as the
    /// column says.
    fn keep(&mut self, row: &[u8], branch: usize) -> Result<(), String> {
        crate::core::cancel::turn(crate::core::cancel::A_ROW + row.len())?;
        let rescale: Option<Vec<Option<u32>>> = self.rescale.as_ref().and_then(|r| r.get(branch)).cloned();
        self.starts.push(self.out.len());
        if self.widen.iter().any(Option::is_some) || rescale.is_some() {
            push_widened(row, &self.widen, rescale.as_deref(), self.blanks, &mut self.out)
                .map_err(|e| format!("a set operation's rows could not be read: {}", e))?;
        } else {
            self.out.extend_from_slice(row);
        }
        self.room.reach(self.out.capacity() as u64)
    }

    /// The combined rows, sorted, offset and limited, after what `out` began
    /// with.
    pub fn finish(mut self) -> Result<Vec<u8>, String> {
        // Each row's cells while it is sorted, and the rows once more.
        let again = if self.limit.is_some() { 0 } else { self.out.len() };
        if !self.sort.is_empty() || self.offset > 0 {
            self.room.reach((self.out.capacity() + self.keys.capacity() + again + 128 * self.starts.len()) as u64)?;
        }
        let base = self.starts.first().copied().unwrap_or(self.out.len());
        let row_at = |i: usize| -> &[u8] {
            let end = self.starts.get(i + 1).copied().unwrap_or(self.out.len());
            &self.out[self.starts[i]..end]
        };
        let mut order: Vec<usize> = (0..self.starts.len()).collect();
        if !self.sort.is_empty() {
            // Each row's sort cells, read once rather than once per comparison.
            let mut cells: Vec<Vec<Option<(DbType, &[u8])>>> = Vec::with_capacity(order.len());
            for i in 0..self.starts.len() {
                crate::core::cancel::turn(crate::core::cancel::A_ROW)?;
                let mut row: Vec<Option<(DbType, &[u8])>> = Vec::new();
                for (position, cell) in serialized_cells(row_at(i)).map_err(|e| e.to_string())?.enumerate() {
                    let cell = cell.map_err(|e| e.to_string())?;
                    // A `bpchar` sorts without its blanks.
                    let data = match self.widen.get(position) {
                        Some(Some(DbType::BPCHAR(_))) if self.blanks && cell.column_type == DbType::STRING => {
                            &cell.data[..cell.data.iter().rposition(|b| *b != b' ').map_or(0, |at| at + 1)]
                        }
                        _ => cell.data,
                    };
                    row.push(Some((cell.column_type, data)));
                }
                if let Some(key) = self.sort.iter().find(|k| k.position >= row.len()) {
                    return Err(format!(
                        "ORDER BY position {} is not in select list",
                        key.position + 1
                    ));
                }
                cells.push(row);
            }
            let documents = &self.documents;
            let collations = &self.collations;
            let kinds: Vec<Option<DbType>> = self
                .sort
                .iter()
                .map(|key| sorted_as(self.kinds.get(key.position).cloned().flatten(), cells.iter().map(|row| row[key.position].as_ref())))
                .collect();
            // A stable sort, so rows the keys call equal keep the order the
            // branches produced them in.
            order.sort_by(|&a, &b| {
                for (key, kind) in self.sort.iter().zip(&kinds) {
                    crate::core::cancel::must_turn(32);
                    let document = documents.get(key.position).copied().unwrap_or(false);
                    let ord = compare_cells(
                        cells[a][key.position].as_ref(),
                        cells[b][key.position].as_ref(),
                        document,
                        kind.as_ref(),
                        collations.get(key.position).copied().flatten(),
                        key,
                    );
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                Ordering::Equal
            });
        }
        let skip = usize::try_from(self.offset).unwrap_or(usize::MAX);
        let take = self
            .limit
            .map_or(usize::MAX, |n| usize::try_from(n).unwrap_or(usize::MAX));
        let picked = order.iter().skip(skip).take(take);
        // Rows already in place need no copy: no sort and no offset leaves
        // the buffer as it is, cut after the last row kept.
        if self.sort.is_empty() && skip == 0 {
            let kept = order.len().min(take);
            let end = self.starts.get(kept).copied().unwrap_or(self.out.len());
            let mut out = self.out;
            out.truncate(end);
            return Ok(out);
        }
        let mut out = Vec::with_capacity(self.out.len());
        out.extend_from_slice(&self.out[..base]);
        for &i in picked {
            let row = row_at(i);
            crate::core::cancel::turn(crate::core::cancel::A_ROW + row.len())?;
            out.extend_from_slice(row);
        }
        Ok(out)
    }
}

/// Reads a `UNION`'s trailing `ORDER BY` into output positions.
///
/// PostgreSQL sorts a set operation by its output columns only: a position, or
/// a name the first branch gives a column. An expression is refused there, as
/// it is here, rather than sorted by something else.
/// One row of a set operation's operand: its branch, its bytes, and the key
/// it is compared by.
struct SetRow<'a> {
    branch: usize,
    row: &'a [u8],
    key: Vec<u8>,
}

impl SetRow<'_> {
    /// One look at this row by its key: a turn of the statement's.
    fn looked_at(&self) {
        crate::core::cancel::must_turn(crate::core::cancel::A_ROW + self.key.len());
    }
}

/// How many times each key appears in `rows`.
fn key_counts(rows: &[SetRow<'_>]) -> std::collections::HashMap<Vec<u8>, usize> {
    let mut counts = std::collections::HashMap::with_capacity(rows.len());
    for r in rows {
        r.looked_at();
        *counts.entry(r.key.clone()).or_insert(0) += 1;
    }
    counts
}

/// `a UNION [ALL] b`: each distinct row once, or every row of both.
fn union_rows<'a>(mut a: Vec<SetRow<'a>>, b: Vec<SetRow<'a>>, all: bool) -> Vec<SetRow<'a>> {
    a.extend(b);
    if all {
        return a;
    }
    let mut seen = std::collections::HashSet::with_capacity(a.len());
    a.into_iter()
        .filter(|r| {
            r.looked_at();
            seen.insert(r.key.clone())
        })
        .collect()
}

/// `a INTERSECT [ALL] b`: each row of `a` that `b` has, once; or as many
/// times as both have it.
///
/// Rows equal under the set operation can still print differently — 2.25
/// and 2.2500 are one NUMERIC — and PostgreSQL shows the row of whichever
/// input its plan reads first. For INTERSECT that is the input with fewer
/// distinct rows (by its estimate of the groups; the left on a tie), so a
/// matched row here is that side's, in `a`'s order. Keeping `a`'s always
/// printed 2.25 where PostgreSQL prints the one-row constant branch's
/// 2.2500. Counted here, where PostgreSQL estimates: a VALUES list, which it
/// has no statistics for, it takes to have as many groups as rows.
fn intersect_rows<'a>(a: Vec<SetRow<'a>>, b: Vec<SetRow<'a>>, all: bool) -> Vec<SetRow<'a>> {
    let groups = |rows: &[SetRow<'a>]| {
        rows.iter().inspect(|r| r.looked_at()).map(|r| &r.key).collect::<std::collections::HashSet<_>>().len()
    };
    if groups(&b) < groups(&a) {
        let mut from_b: std::collections::HashMap<Vec<u8>, std::collections::VecDeque<SetRow<'a>>> =
            std::collections::HashMap::with_capacity(b.len());
        for r in b {
            r.looked_at();
            from_b.entry(r.key.clone()).or_default().push_back(r);
        }
        return a
            .into_iter()
            .filter_map(|r| {
                r.looked_at();
                let rows = from_b.get_mut(&r.key)?;
                // Without ALL a key is taken once: its entry goes with it.
                if all { rows.pop_front() } else { from_b.remove(&r.key).and_then(|mut rows| rows.pop_front()) }
            })
            .collect();
    }
    let mut counts = key_counts(&b);
    let mut seen = std::collections::HashSet::new();
    a.into_iter()
        .inspect(|r| r.looked_at())
        .filter(|r| match counts.get_mut(&r.key) {
            Some(n) if *n > 0 => {
                if all {
                    *n -= 1;
                    true
                } else {
                    seen.insert(r.key.clone())
                }
            }
            _ => false,
        })
        .collect()
}

/// `a EXCEPT [ALL] b`: each row of `a` that `b` lacks, once; or as many
/// times as `a` has it more than `b`.
fn except_rows<'a>(a: Vec<SetRow<'a>>, b: Vec<SetRow<'a>>, all: bool) -> Vec<SetRow<'a>> {
    let mut counts = key_counts(&b);
    let mut seen = std::collections::HashSet::new();
    a.into_iter()
        .inspect(|r| r.looked_at())
        .filter(|r| match counts.get_mut(&r.key) {
            Some(n) if *n > 0 => {
                if all {
                    *n -= 1;
                }
                false
            }
            _ => all || seen.insert(r.key.clone()),
        })
        .collect()
}

fn resolve_sort(clause: &str, names: &[Option<String>]) -> Result<Vec<SortKey>, String> {
    let terms = crate::core::rql::order_by::parse(clause)?;
    let mut keys = Vec::with_capacity(terms.len());
    for term in terms {
        let token = term.token.trim();
        let position = if !token.is_empty() && token.bytes().all(|b| b.is_ascii_digit()) {
            match token.parse::<usize>() {
                Ok(n) if n >= 1 => n - 1,
                _ => {
                    return Err(format!(
                        "ORDER BY position {} is not in select list",
                        token
                    ));
                }
            }
        } else {
            let matching: Vec<usize> = names
                .iter()
                .enumerate()
                .filter(|(_, name)| name.as_deref().is_some_and(|n| n.eq_ignore_ascii_case(token)))
                .map(|(at, _)| at)
                .collect();
            match matching.as_slice() {
                [at] => *at,
                [] => {
                    return Err(format!(
                        "ORDER BY '{}' must name a column of the UNION's result, or give its position",
                        token
                    ));
                }
                _ => return Err(format!("ORDER BY \"{}\" is ambiguous", token.trim_matches('"'))),
            }
        };
        keys.push(SortKey {
            position,
            descending: term.descending,
            // PostgreSQL's default: NULL is the largest value.
            nulls_first: term.nulls_first.unwrap_or(term.descending),
        });
    }
    Ok(keys)
}

/// One sort key's order for two cells, NULLs placed as the key says.
fn compare_cells(
    a: Option<&(DbType, &[u8])>,
    b: Option<&(DbType, &[u8])>,
    document: bool,
    kind: Option<&DbType>,
    collation: Option<crate::core::rql::collation::Strength>,
    key: &SortKey,
) -> Ordering {
    let null = |c: Option<&(DbType, &[u8])>| c.is_none_or(|(t, _)| *t == DbType::NULL);
    let null_side = if key.nulls_first { Ordering::Less } else { Ordering::Greater };
    let ord = match (null(a), null(b)) {
        (true, true) => return Ordering::Equal,
        (true, false) => return null_side,
        (false, true) => return null_side.reverse(),
        (false, false) => {
            let (a, b) = (a.unwrap(), b.unwrap());
            match collation {
                // By the collation, then the value, as ORDER BY sorts such
                // a column.
                Some(strength) if text_like(&a.0) && text_like(&b.0) => {
                    crate::core::rql::collation::compare(a.1, b.1, strength)
                }
                _ => compare_values(a, b, document, kind),
            }
        }
    };
    if key.descending { ord.reverse() } else { ord }
}

/// Two non-NULL values of one output column, in PostgreSQL's order.
fn compare_values(a: &(DbType, &[u8]), b: &(DbType, &[u8]), document: bool, kind: Option<&DbType>) -> Ordering {
    let ((ta, va), (tb, vb)) = (a, b);
    // A stored document arrives typed as text and a computed one as `jsonb`;
    // both are documents and order as documents.
    if document || (*ta == DbType::JSONB && *tb == DbType::JSONB) {
        return crate::core::jsonb::order(va, vb);
    }
    // NUMERICs carrying their own scales (`union_decimal_scales`): compared
    // at the larger of the two.
    if *ta == DbType::DECIMAL
        && *tb == DbType::DECIMAL
        && (crate::core::rql::wide_numeric::is_wide_cell(va) || crate::core::rql::wide_numeric::is_wide_cell(vb))
        && let Some(o) = crate::core::value_codec::numeric_cell_cmp(va, vb)
    {
        return o;
    }
    if *ta == DbType::DECIMAL && *tb == DbType::DECIMAL && (va.len() == 17 || vb.len() == 17) {
        let nine = crate::core::value_codec::DECIMAL_SCALE;
        if let (Some((x, sx)), Some((y, sy))) = (decimal_at(va, nine), decimal_at(vb, nine)) {
            let up = |m: i128, by: u32| 10i128.checked_pow(by).and_then(|f| m.checked_mul(f));
            let aligned = if sx >= sy { up(y, sx - sy).map(|y| (x, y)) } else { up(x, sy - sx).map(|x| (x, y)) };
            return match aligned {
                Some((x, y)) => x.cmp(&y),
                // Past an i128 once aligned: apart by more than a float's
                // error, which is all the order needs.
                None => crate::core::processor::concurrent_processor::pg_float_cmp(
                    x as f64 / 10f64.powi(sx as i32),
                    y as f64 / 10f64.powi(sy as i32),
                ),
            };
        }
    }
    // A stored cell is tagged with the type it is stored as, a computed one
    // with its own (an array, a `timestamp`, a `cidr`): one type, whose order
    // is the declared one's, or the computed cell's where none is known.
    let stored = ta.physical();
    if stored == tb.physical() {
        let ty = match kind.filter(|_| stored == DbType::STRING) {
            Some(kind) => kind,
            None if *ta == DbType::STRING => tb,
            None => ta,
        };
        if let DbType::ARRAYOF(element) = ty {
            return crate::core::value_codec::array_order_as(va, vb, Some(&DbType::from_byte(*element)));
        }
        if va.is_empty() || vb.is_empty() {
            // Only text has an empty value, and it sorts first, as its bytes do.
            return va.len().cmp(&vb.len());
        }
        return crate::core::processor::concurrent_processor::compare_bytes_as_type(
            ty.clone(),
            va,
            vb,
        );
    }
    // Branches of different widths or kinds of number: PostgreSQL widens the
    // column to one type, and their values compare as numbers.
    if let (Some(x), Some(y)) = (integer(ta, va), integer(tb, vb)) {
        return x.cmp(&y);
    }
    if let (Some(x), Some(y)) = (number(ta, va), number(tb, vb)) {
        return crate::core::processor::concurrent_processor::pg_float_cmp(x, y);
    }
    if text_like(ta) && text_like(tb) {
        return va.cmp(vb);
    }
    // Types PostgreSQL would not have put in one column. A fixed order keeps
    // the sort total.
    ta.to_byte().cmp(&tb.to_byte()).then_with(|| va.cmp(vb))
}

/// Whether a stored cell of `ty` is tagged as text while a computed one has
/// its own tag: an array, a `bytea`, a bit string, a range and the like. (A
/// document is told by [`Combined`]'s `documents`.)
fn stored_as_text(ty: &DbType) -> bool {
    !matches!(ty, DbType::STRING | DbType::BPCHAR(_) | DbType::JSONB | DbType::JSONTEXT) && ty.physical() == DbType::STRING
}

/// The one type a sorted column's text-tagged cells are compared by: `kind`,
/// else a computed cell's own, and for arrays of several element types
/// (`int[]` beside a constant's `text[]`) the element type they share. By
/// each pair's own types they had no one order, which a sort may panic on.
fn sorted_as<'a, 'b: 'a>(kind: Option<DbType>, cells: impl Iterator<Item = Option<&'a (DbType, &'b [u8])>> + Clone) -> Option<DbType> {
    let kind = kind.or_else(|| {
        let own = |t: &DbType| *t == DbType::JSONB || stored_as_text(t);
        cells.clone().flatten().map(|(t, _)| t).find(|t| {
            crate::core::cancel::must_turn(8);
            own(t)
        })
        .cloned()
    })?;
    if !matches!(kind, DbType::ARRAY | DbType::ARRAYOF(_)) {
        return Some(kind);
    }
    let rank = |t: &DbType| [DbType::I16, DbType::I32, DbType::I64, DbType::DECIMAL, DbType::F32, DbType::F64].iter().position(|n| n == t);
    let (mut last, mut mixed, mut element) = (None, false, None::<DbType>);
    for (_, data) in cells.flatten() {
        crate::core::cancel::must_turn(8);
        // (An empty array may be of no type.)
        let Some(oid) = data.get(8..12).filter(|_| data[..4] != [0; 4]) else { continue };
        if last == Some(oid) {
            continue;
        }
        mixed |= last.is_some();
        last = Some(oid);
        let Some(t) = <[u8; 4]>::try_from(oid).ok().map(i32::from_be_bytes).and_then(crate::core::value_codec::element_type_of_oid) else {
            continue;
        };
        if element.as_ref().is_none_or(|held| rank(held).zip(rank(&t)).is_some_and(|(held, t)| held < t)) {
            element = Some(t);
        }
    }
    Some(element.filter(|_| mixed).map_or(DbType::ARRAY, |t| DbType::ARRAYOF(t.to_byte())))
}

/// What a text-tagged cell of type `ty` is told apart by: its value
/// (`pg_types::group_key`), and of an array not the element type it is
/// written under, which a constant's or an `int8[]` beside an `int4[]` is not.
fn value_key<'a>(ty: &DbType, data: &'a [u8]) -> std::borrow::Cow<'a, [u8]> {
    let mut key = crate::core::pg_types::group_key(ty, data);
    if matches!(ty, DbType::ARRAY | DbType::ARRAYOF(_))
        // (An array's own bytes, which begin with its dimensions.)
        && matches!(data, [0, 0, 0, 1..=6, ..])
        && matches!(key, std::borrow::Cow::Borrowed(_))
        && let Some(oid) = key.to_mut().get_mut(8..12)
    {
        oid.fill(0);
    }
    key
}

/// Each output column's type from its branches' (`types`): one stored as
/// text wins over a constant's `text`, which is read as it. The flag is
/// whether every column of the result has one.
pub fn column_types(branches: &[String], types: &[Vec<Option<DbType>>]) -> (Vec<Option<DbType>>, bool) {
    let mut out: Vec<Option<DbType>> = Vec::new();
    let mut whole = false;
    for (branch, types) in branches.iter().zip(types) {
        if out.len() < types.len() {
            out.resize(types.len(), None);
        }
        for (held, t) in out.iter_mut().zip(types) {
            let Some(t) = t.as_ref().filter(|t| **t != DbType::NULL) else { continue };
            if held.as_ref().is_none_or(|h| *h == DbType::STRING && *t != DbType::STRING) {
                *held = Some(t.clone());
            }
        }
        // A `*` is more columns than its branch's types say.
        whole |= !types.is_empty() && !has_star(branch);
    }
    let whole = whole && out.iter().all(Option::is_some);
    (out, whole)
}

/// Whether a `*` or `q.*` is among a branch's select items.
pub fn has_star(branch: &str) -> bool {
    crate::core::rql::cte::select_list_of(crate::core::sql_scan::without_outer_parentheses(branch)).is_none_or(|list| {
        list.contains('*')
            && crate::core::rql::lexer_ct::split_definitions(crate::core::rql::cte::without_set_quantifier(list))
                .iter()
                .any(|item| item.trim() == "*" || item.trim().ends_with(".*"))
    })
}

fn text_like(ty: &DbType) -> bool {
    matches!(ty, DbType::STRING | DbType::CHAR)
}

fn le<const N: usize>(b: &[u8]) -> Option<[u8; N]> {
    b.try_into().ok()
}

/// An integer cell's value, whatever its width.
fn integer(ty: &DbType, v: &[u8]) -> Option<i128> {
    Some(match ty {
        DbType::I8 => i8::from_le_bytes(le::<1>(v)?) as i128,
        DbType::I16 => i16::from_le_bytes(le::<2>(v)?) as i128,
        DbType::I32 => i32::from_le_bytes(le::<4>(v)?) as i128,
        DbType::I64 => i64::from_le_bytes(le::<8>(v)?) as i128,
        DbType::I128 => i128::from_le_bytes(le::<16>(v)?),
        DbType::U8 => u8::from_le_bytes(le::<1>(v)?) as i128,
        DbType::U16 => u16::from_le_bytes(le::<2>(v)?) as i128,
        DbType::U32 => u32::from_le_bytes(le::<4>(v)?) as i128,
        DbType::U64 => u64::from_le_bytes(le::<8>(v)?) as i128,
        DbType::U128 => i128::try_from(u128::from_le_bytes(le::<16>(v)?)).ok()?,
        _ => return None,
    })
}

/// An integer or floating-point cell's value as a float.
fn number(ty: &DbType, v: &[u8]) -> Option<f64> {
    match ty {
        DbType::F32 => Some(f32::from_le_bytes(le::<4>(v)?) as f64),
        DbType::F64 => Some(f64::from_le_bytes(le::<8>(v)?)),
        _ => integer(ty, v).map(|i| i as f64),
    }
}

/// Appends what one serialized row is deduplicated by: equal for two rows
/// exactly when every pair of their values is equal, NULL equal to NULL, and
/// independent of which column position each value was read from.
///
/// Each value is a marker and then its bytes, with variable-width ones
/// length-prefixed, so the values of a row cannot run into each other:
///
/// - NULL is its marker alone.
/// - A document is keyed by its value (`jsonb::push_group_key`), so
///   `{"a":1}` and `{"a":1.0}` are one, as `=` says.
/// - An integer of any width is its value. A float is too when it holds a
///   whole number, as `int` and `float8` unify to `float8` and 1 = 1.0; any
///   other float is its value as an `f64`, zero and NaN each spelled once.
/// - Text and a single character are their bytes, so `text` meets `varchar`.
/// - What is stored as text (an array, a `bytea`, a range) is keyed as text,
///   by its value: a stored cell is tagged so, a computed one is not. `kinds`
///   says the stored one's type.
/// - Anything else keeps the tag it is stored under with its bytes.
fn duplicate_key(
    row: &[u8],
    documents: &[bool],
    kinds: &[Option<DbType>],
    rescale: Option<&[Option<u32>]>,
    widen: &[Option<DbType>],
    collations: &[Option<crate::core::rql::collation::Strength>],
    out: &mut Vec<u8>,
) -> std::io::Result<()> {
    for (position, cell) in serialized_cells(row)?.enumerate() {
        let cell = cell?;
        let (ty, data) = (&cell.column_type, cell.data);
        if *ty == DbType::NULL {
            out.push(0);
            continue;
        }
        // Text under a nondeterministic collation: by its key, so 'Abc'
        // and 'abc' are one row. Length-prefixed, as text cannot end a key
        // part by itself.
        if let Some(strength) = collations.get(position).copied().flatten()
            && text_like(ty)
        {
            let key = crate::core::rql::collation::key_bytes(data, strength);
            out.push(8);
            out.extend_from_slice(&(key.len() as u64).to_le_bytes());
            out.extend_from_slice(&key);
            continue;
        }
        // A rescaled NUMERIC column (`union_decimal_scales`): by value, its
        // trailing zeros dropped, so 1.25 at two places meets 1.2500 at four
        // and an integer 7 meets 7.00, as `=` says.
        if let Some(scale) = rescale.and_then(|r| r.get(position).copied().flatten()) {
            let value = match ty {
                DbType::DECIMAL => decimal_at(data, scale),
                DbType::F64 => float_decimal(data),
                t => integer(t, data).map(|m| (m, 0)),
            };
            if let Some((mut m, mut scale)) = value {
                while scale > 0 && m % 10 == 0 {
                    m /= 10;
                    scale -= 1;
                }
                out.push(7);
                out.extend_from_slice(&m.to_le_bytes());
                out.extend_from_slice(&scale.to_le_bytes());
                continue;
            }
        }
        // A NUMERIC carrying its own scale, by value (1.5 is 1.50).
        if *ty == DbType::DECIMAL {
            if let Some((mut m, Some(mut scale))) = crate::core::value_codec::split_decimal_cell(data) {
                while scale > 0 && m % 10 == 0 {
                    m /= 10;
                    scale -= 1;
                }
                out.push(7);
                out.extend_from_slice(&m.to_le_bytes());
                out.extend_from_slice(&scale.to_le_bytes());
                continue;
            }
        }
        if *ty == DbType::JSONB || documents.get(position).copied().unwrap_or(false) {
            out.push(1);
            crate::core::jsonb::push_group_key(data, out);
            continue;
        }
        if let Some(v) = integer(ty, data) {
            out.push(2);
            out.extend_from_slice(&v.to_le_bytes());
            continue;
        }
        if let (DbType::F32 | DbType::F64, Some(v)) = (ty, number(ty, data)) {
            // Below 2^127 a whole float is exactly an `i128`.
            if v.is_finite() && v.fract() == 0.0 && v.abs() < 1.7e38 {
                out.push(2);
                out.extend_from_slice(&(v as i128).to_le_bytes());
            } else if v.is_nan() {
                out.push(3);
            } else {
                out.push(4);
                out.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            continue;
        }
        let text = match ty {
            // A column resolved to `bpchar` (`widened_branch_integers`): its
            // values compare without trailing spaces, so 'ab' and a text
            // branch's 'ab  ' are one row.
            DbType::STRING if matches!(widen.get(position), Some(Some(DbType::BPCHAR(_)))) => {
                let end = data.iter().rposition(|b| *b != b' ').map_or(0, |at| at + 1);
                Some(std::borrow::Cow::Borrowed(&data[..end]))
            }
            DbType::STRING => Some(match kinds.get(position).and_then(Option::as_ref) {
                Some(kind) => value_key(kind, data),
                None => std::borrow::Cow::Borrowed(data),
            }),
            DbType::CHAR => Some(std::borrow::Cow::Borrowed(
                crate::core::value_codec::legacy_char_text(data).as_bytes(),
            )),
            // By value: `{1.0}` is `{1}`.
            t if t.physical() == DbType::STRING => Some(value_key(t, data)),
            _ => None,
        };
        match text {
            Some(text) => {
                out.push(5);
                out.extend_from_slice(&(text.len() as u32).to_le_bytes());
                out.extend_from_slice(&text);
            }
            None => {
                // An interval by value: 1 day is 24 hours.
                let data = crate::core::pg_types::group_key(ty, data);
                out.push(6);
                // A stored `timestamp` is tagged as the `timestamptz` it is
                // stored as, a `cidr` as an `inet`.
                out.push(ty.physical().to_byte());
                out.extend_from_slice(&(data.len() as u32).to_le_bytes());
                out.extend_from_slice(&data);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_branch_with_no_from_is_typed_item_by_item() {
        // Constants as PostgreSQL types them, a typed NULL as a NULL.
        assert_eq!(
            constant_branch("SELECT 3, 1.50, 'x', NULL, NULL::numeric, CAST(NULL AS text)"),
            Some(vec![
                (Some(DbType::I32), 0),
                (Some(DbType::DECIMAL), 2),
                (Some(DbType::STRING), 0),
                (Some(DbType::NULL), 0),
                (Some(DbType::DECIMAL), 0),
                (Some(DbType::STRING), 0)
            ])
        );
        // An item that computes its value is typed as the statement types
        // it: it was unknown, and refused beside a NUMERIC column.
        let computed = constant_branch("(SELECT 9, round(2.567, 1), upper('x'))").expect("a branch with no FROM");
        assert_eq!(computed[0], (Some(DbType::I32), 0));
        assert_eq!(computed[1].0, Some(DbType::DECIMAL));
        assert_eq!(computed[2].0, Some(DbType::STRING));
        // A branch that reads a relation is not one.
        assert_eq!(constant_branch("SELECT id, round(v, 1) FROM t"), None);
        // Constant clauses keep a branch with no FROM one of constants.
        assert_eq!(constant_branch("SELECT 'a' WHERE true"), Some(vec![(Some(DbType::STRING), 0)]));
        assert_eq!(constant_branch("SELECT 1, 'x' WHERE 1 = 1 LIMIT 1").map(|c| c.len()), Some(2));
        assert_eq!(constant_branch("SELECT 1 FROM t WHERE true"), None);
        assert_eq!(constant_branch("SELECT 1 GROUP BY 1"), None);
    }
    use crate::core::row::row::{Column, Row};

    fn cell(schema_id: u32, ty: DbType, data: &[u8]) -> Column {
        let mut block = crate::memory_pool::MEMORY_POOL.acquire(data.len());
        if !data.is_empty() {
            block.into_slice_mut().copy_from_slice(data);
        }
        Column { schema_id, data: block, column_type: ty }
    }

    fn serialized(columns: Vec<Column>) -> Vec<u8> {
        let row = Row { columns: columns.into_iter().collect(), ..Default::default() };
        let mut out = Vec::new();
        row.extend_serialized(&mut out);
        out
    }

    fn key(columns: Vec<Column>, documents: &[bool]) -> Vec<u8> {
        let mut out = Vec::new();
        duplicate_key(&serialized(columns), documents, &[], None, &[], &[], &mut out).unwrap();
        out
    }

    #[test]
    fn a_stored_cell_and_a_computed_one_are_one_value() {
        // Every type stored under another's tag.
        for ty in [
            DbType::BYTEA,
            DbType::ARRAY,
            DbType::BIT,
            DbType::VARBIT,
            DbType::TSVECTOR,
            DbType::INT4RANGE,
            DbType::NUMRANGE,
            DbType::JSONTEXT,
            DbType::TIMESTAMP,
            DbType::CIDR,
        ] {
            let data = [0u8, 0, 0, 3, 7, 1, 9, 9];
            let stored = (ty.physical(), &data[..]);
            let computed = (ty.clone(), &data[..]);
            let kinds = [Some(ty.clone()).filter(stored_as_text)];
            let keyed = |(ty, data): &(DbType, &[u8])| {
                let mut out = Vec::new();
                duplicate_key(&serialized(vec![cell(1, ty.clone(), data)]), &[], &kinds, None, &[], &[], &mut out).unwrap();
                out
            };
            assert_eq!(keyed(&stored), keyed(&computed), "{ty}");
            assert_eq!(compare_values(&stored, &computed, false, None), Ordering::Equal, "{ty}");
        }
        // Two stored ones of a known type, by its order: B'1' after B'0001'.
        let (short, long) = ([0u8, 0, 0, 1, 0x80], [0u8, 0, 0, 4, 0x10]);
        let (short, long) = ((DbType::STRING, &short[..]), (DbType::STRING, &long[..]));
        assert_eq!(compare_values(&short, &long, false, Some(&DbType::VARBIT)), Ordering::Greater);
        assert_eq!(compare_values(&short, &long, false, None), Ordering::Less);
    }

    /// Arrays of several element types: equal ones are one row, and they have
    /// one order.
    #[test]
    fn arrays_of_two_element_types_are_compared_by_one() {
        let array = |oid: i32, element: &str| {
            let mut out = Vec::new();
            for n in [1, 0, oid, 1, 1, element.len() as i32] {
                out.extend_from_slice(&n.to_be_bytes());
            }
            out.extend_from_slice(element.as_bytes());
            out
        };
        let (int, long, text) = (array(23, "10"), array(20, "10"), array(25, "10"));
        let keyed = |ty: DbType, data: &[u8]| {
            let mut out = Vec::new();
            duplicate_key(&serialized(vec![cell(1, ty, data)]), &[], &[Some(DbType::ARRAY)], None, &[], &[], &mut out).unwrap();
            out
        };
        assert_eq!(keyed(DbType::STRING, &int), keyed(DbType::ARRAY, &long));
        assert_eq!(keyed(DbType::STRING, &int), keyed(DbType::ARRAY, &text));
        assert_ne!(keyed(DbType::STRING, &int), keyed(DbType::STRING, &array(23, "9")));

        let nine = array(25, "9");
        let cells = [(DbType::STRING, &int[..]), (DbType::ARRAY, &nine[..]), (DbType::ARRAY, &text[..])];
        let kind = sorted_as(None, cells.iter().map(Some));
        assert_eq!(kind, Some(DbType::ARRAYOF(DbType::I32.to_byte())));
        assert_eq!(compare_values(&cells[1], &cells[2], false, kind.as_ref()), Ordering::Less);
        assert_eq!(compare_values(&cells[1], &cells[0], false, kind.as_ref()), Ordering::Less);
        assert_eq!(compare_values(&cells[0], &cells[2], false, kind.as_ref()), Ordering::Equal);
        // Of one type they are read as they say, and text has no kind.
        assert_eq!(sorted_as(Some(DbType::ARRAY), cells[1..].iter().map(Some)), Some(DbType::ARRAY));
        assert_eq!(sorted_as(None, [(DbType::STRING, &b"a"[..])].iter().map(Some)), None);
    }

    #[test]
    fn a_columns_type_is_told_by_any_branch() {
        let of = |branches: &[&str], types: &[Vec<Option<DbType>>]| {
            column_types(&branches.iter().map(|b| b.to_string()).collect::<Vec<_>>(), types)
        };
        assert_eq!(
            of(&["SELECT 'x', b FROM t", "SELECT a, f(b) FROM t"], &[
                vec![Some(DbType::STRING), Some(DbType::BYTEA)],
                vec![Some(DbType::ARRAY), None],
            ]),
            (vec![Some(DbType::ARRAY), Some(DbType::BYTEA)], true)
        );
        // A star is columns nobody counted.
        assert!(!of(&["SELECT a, t.* FROM t"], &[vec![Some(DbType::ARRAY)]]).1);
        assert!(!of(&["SELECT * FROM t"], &[vec![]]).1);
        assert!(of(&["SELECT a * 2 FROM t"], &[vec![Some(DbType::I32)]]).1);
    }

    #[test]
    fn the_key_ignores_the_source_position() {
        let a = key(vec![cell(2, DbType::STRING, b"open")], &[]);
        let b = key(vec![cell(1, DbType::STRING, b"open")], &[]);
        assert_eq!(a, b);
    }

    #[test]
    fn integers_of_different_widths_are_one_value() {
        let a = key(vec![cell(3, DbType::I32, &1i32.to_le_bytes())], &[]);
        let b = key(vec![cell(2, DbType::I64, &1i64.to_le_bytes())], &[]);
        let c = key(vec![cell(2, DbType::F64, &1f64.to_le_bytes())], &[]);
        assert_eq!(a, b);
        assert_eq!(a, c);
        let d = key(vec![cell(2, DbType::I64, &2i64.to_le_bytes())], &[]);
        assert_ne!(a, d);
    }

    #[test]
    fn null_meets_null_and_never_an_empty_string() {
        let a = key(vec![cell(2, DbType::NULL, b"")], &[]);
        let b = key(vec![cell(1, DbType::NULL, b"")], &[]);
        let c = key(vec![cell(1, DbType::STRING, b"")], &[]);
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    fn split(sql: &str) -> UnionParts {
        crate::core::rql::join::split_union(sql).unwrap().unwrap()
    }

    #[test]
    fn the_distinct_part_is_the_prefix_up_to_the_last_bare_union() {
        assert_eq!(split("SELECT a FROM x UNION ALL SELECT a FROM y").distinct_prefix, 0);
        assert_eq!(split("SELECT a FROM x UNION SELECT a FROM y").distinct_prefix, 2);
        let p = split("SELECT a FROM x UNION SELECT a FROM y UNION ALL SELECT a FROM z");
        assert_eq!(p.distinct_prefix, 2);
        let p = split("SELECT a FROM x UNION ALL SELECT a FROM y UNION SELECT a FROM z");
        assert_eq!(p.distinct_prefix, 3);
    }

    #[test]
    fn trailing_clauses_belong_to_the_union() {
        let p = split("SELECT a FROM x UNION SELECT a FROM y WHERE a > 1 ORDER BY 1 DESC, a LIMIT 3 OFFSET 2");
        assert_eq!(p.branches, ["SELECT a FROM x", "SELECT a FROM y WHERE a > 1"]);
        assert_eq!(p.order_by.as_deref(), Some("1 DESC, a"));
        assert_eq!((p.limit, p.offset), (Some(3), 2));
        let p = split("SELECT a FROM x UNION SELECT a FROM y OFFSET 4");
        assert_eq!((p.order_by, p.limit, p.offset), (None, None, 4));
        let p = split("SELECT a FROM x UNION SELECT a FROM y LIMIT ALL");
        assert_eq!(p.limit, None);
        // The standard's spelling of the same page.
        let p = split("SELECT a FROM x UNION SELECT a FROM y ORDER BY 1 OFFSET 2 ROWS FETCH NEXT 3 ROWS ONLY");
        assert_eq!(p.branches, ["SELECT a FROM x", "SELECT a FROM y"]);
        assert_eq!(p.order_by.as_deref(), Some("1"));
        assert_eq!((p.limit, p.offset), (Some(3), 2));
        let p = split("SELECT a FROM x UNION ALL SELECT a FROM y FETCH FIRST ROW ONLY");
        assert_eq!(p.branches, ["SELECT a FROM x", "SELECT a FROM y"]);
        assert_eq!((p.order_by, p.limit, p.offset), (None, Some(1), 0));
    }

    #[test]
    fn a_parenthesised_branch_keeps_its_own_clauses() {
        let p = split("(SELECT a FROM x ORDER BY a LIMIT 2) UNION (SELECT a FROM y LIMIT 1) ORDER BY 1");
        assert_eq!(p.branches, ["SELECT a FROM x ORDER BY a LIMIT 2", "SELECT a FROM y LIMIT 1"]);
        assert_eq!(p.order_by.as_deref(), Some("1"));
        assert_eq!(p.limit, None);
    }

    #[test]
    fn an_unreadable_tail_is_refused_rather_than_left_on_the_last_branch() {
        for sql in [
            "SELECT a FROM x UNION SELECT a FROM y LIMIT $1",
            "SELECT a FROM x UNION SELECT a FROM y LIMIT 2 ORDER BY a",
            "SELECT a FROM x UNION SELECT a FROM y LIMIT 2 FOR UPDATE",
            "SELECT a FROM x UNION SELECT a FROM y ORDER BY 1 FETCH FIRST 2 ROWS WITH TIES",
            "SELECT a FROM x UNION SELECT a FROM y FETCH FIRST 2 ROWS",
        ] {
            assert!(crate::core::rql::join::split_union(sql).unwrap().is_err(), "{sql}");
        }
        assert!(crate::core::rql::join::split_union("SELECT a FROM x").is_none());
    }

    /// A row lock on a union's branch or tail is PostgreSQL's 0A000 refusal,
    /// whichever clause it is: the last branch's used to lock that branch's
    /// rows alone. (The statement path refuses it first, in
    /// `split_locking_clause`; this pins the split's own guard.)
    #[test]
    fn a_row_lock_on_a_union_is_refused_by_the_split() {
        for (sql, clause) in [
            ("SELECT a FROM x UNION SELECT a FROM y FOR UPDATE", "FOR UPDATE"),
            ("SELECT a FROM x UNION ALL SELECT a FROM y LIMIT 2 FOR NO KEY UPDATE", "FOR NO KEY UPDATE"),
            ("(SELECT a FROM x FOR SHARE) UNION SELECT a FROM y", "FOR SHARE"),
            ("SELECT a FROM x UNION SELECT a FROM y FOR KEY SHARE SKIP LOCKED", "FOR KEY SHARE"),
        ] {
            let e = crate::core::rql::join::split_union(sql).unwrap().expect_err(sql);
            assert_eq!(e, format!("{clause} is not allowed with UNION/INTERSECT/EXCEPT"), "{sql}");
        }
    }

    #[test]
    fn a_widened_row_reads_back_as_the_wider_type() {
        let row = serialized(vec![
            cell(3, DbType::I32, &(-7i32).to_le_bytes()),
            cell(1, DbType::STRING, b"open"),
            cell(2, DbType::NULL, b""),
        ]);
        let mut out = vec![2u8];
        push_widened(&row, &[Some(DbType::I64), None, Some(DbType::I64)], None, false, &mut out).unwrap();
        let back = Row::decode(&out[1..]).unwrap();
        assert_eq!(back.columns.len(), 3);
        assert_eq!(back.columns[0].column_type, DbType::I64);
        assert_eq!(back.columns[0].data.into_slice(), (-7i64).to_le_bytes());
        assert_eq!(back.columns[0].schema_id, 3);
        assert_eq!(back.columns[1].data.into_slice(), b"open");
        assert_eq!(back.columns[2].column_type, DbType::NULL);
        // Nothing is left over after the row.
        assert_eq!(serialized_rows(&out[1..]).count(), 1);
    }

    /// A page of a sorted UNION, whose rows past it are dropped while the
    /// branches come in, is the slice the whole sorted result has there.
    #[test]
    fn a_page_of_a_union_is_a_slice_of_the_whole_order() {
        // Eleven keys and NULLs, so that most rows tie; the second column
        // tells them apart.
        let branch = |from: i32| -> Vec<u8> {
            (from..from + 9000)
                .flat_map(|i| {
                    let key = i.wrapping_mul(7919) % 12;
                    let key = if key == 11 { cell(0, DbType::NULL, b"") } else { cell(0, DbType::I32, &key.to_le_bytes()) };
                    serialized(vec![key, cell(1, DbType::I32, &(i % 13_992).to_le_bytes())])
                })
                .collect()
        };
        for op in ["UNION ALL", "UNION"] {
            for order in ["a", "a DESC", "a NULLS FIRST", "a DESC NULLS LAST"] {
                let answer = |tail: &str| -> Vec<Vec<u8>> {
                    let parts = split(&format!("SELECT a, b FROM x {op} SELECT a, b FROM y ORDER BY {order}{tail}"));
                    let names = [Some("a".to_string()), Some("b".to_string())];
                    let mut combined = Combined::new(&parts, Vec::new(), Vec::new(), &names, vec![2u8]).unwrap();
                    for (at, from) in [0, 9000].into_iter().enumerate() {
                        combined.push(&branch(from), at < parts.distinct_prefix, at).unwrap();
                    }
                    if !tail.is_empty() {
                        assert!(combined.starts.len() < 9000, "{} rows are held", combined.starts.len());
                    }
                    let out = combined.finish().unwrap();
                    assert_eq!(out[0], 2);
                    serialized_rows(&out[1..]).map(|r| r.unwrap().to_vec()).collect()
                };
                let whole = answer("");
                for (limit, offset) in [(1usize, 0usize), (10, 5), (100, 2000), (3000, 1)] {
                    let page = answer(&format!(" LIMIT {limit} OFFSET {offset}"));
                    assert!(page == whole[offset..offset + limit], "{op} {order} LIMIT {limit} OFFSET {offset}");
                }
            }
        }
    }

    #[test]
    fn values_cannot_run_into_each_other() {
        let a = key(vec![cell(0, DbType::STRING, b"ab"), cell(1, DbType::STRING, b"c")], &[]);
        let b = key(vec![cell(0, DbType::STRING, b"a"), cell(1, DbType::STRING, b"bc")], &[]);
        assert_ne!(a, b);
    }
}

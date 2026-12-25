//! The evaluator's comparisons under a nondeterministic collation.
//!
//! A `WHERE` compares such a column by its key companion
//! (`tokenizer::collate_rewrite`). Everything else that compares is the
//! evaluator's: a select item, a `SET` value, a `CASE`, a `FILTER`, a sort
//! key. There both sides go through the key function as the comparison is
//! read, so `CASE WHEN name = 'bob'` holds for 'Bob' too.
//!
//! A text expression has the collation of the text it is made of, as in
//! PostgreSQL: `upper(name)`, `name || 'x'`, `coalesce(name, '')`.

use super::collation::{self, Strength};
use super::expr::{Cmp, Cond, Condition, Expr, TextFunc, static_type};
use crate::core::db_type::DbType;
use crate::core::row::schema::SchemaField;

/// What a text expression compares by.
#[derive(Clone, Copy, PartialEq)]
enum By {
    /// Nothing it reads says: the other side decides.
    Either,
    Key(Strength),
    /// An explicit `COLLATE "C"`: the bytes, whatever the other side.
    Bytes,
}

/// Whether a statement of this process has given a text a collation that no
/// column says (`x COLLATE rdb_ci` as `__rdb_ci_text(x)`,
/// `collation_given::given`). Until one has, a table without such a column is
/// asked nothing more.
static GIVEN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Says that a statement has given one.
pub(crate) fn mark_given() {
    GIVEN.store(true, std::sync::atomic::Ordering::Relaxed);
}

/// `value`, a text, under the collation `strength`: what the evaluator reads
/// as a column's of it.
pub(crate) fn given_text(value: &str, strength: Strength) -> Option<String> {
    let name = match strength {
        Strength::CaseInsensitive => "__rdb_ci_text",
        Strength::CaseAccentInsensitive => "__rdb_ci_ai_text",
        Strength::Binary | Strength::GuidOrder => return None,
    };
    mark_given();
    Some(format!("{name}({value})"))
}

/// The collation of `written` where it is one call of [`given_text`]'s.
pub(crate) fn strength_given(written: &str) -> Option<Strength> {
    let written = written.trim();
    let of = |name: &str| {
        written.get(..name.len()).is_some_and(|w| w.eq_ignore_ascii_case(name))
            && crate::core::sql_scan::matching_close(written, name.len() - 1) == Some(written.len() - 1)
    };
    match () {
        _ if of("__rdb_ci_text(") => Some(Strength::CaseInsensitive),
        _ if of("__rdb_ci_ai_text(") => Some(Strength::CaseAccentInsensitive),
        _ => None,
    }
}

/// The collation a call of [`given_text`]'s functions gives.
fn given_by(func: super::pg_functions::PgFunc) -> Option<Strength> {
    let super::pg_functions::PgFunc::More(index) = func else { return None };
    match super::pg_functions::more::MORE.get(usize::from(index))?.name {
        "__RDB_CI_TEXT" => Some(Strength::CaseInsensitive),
        "__RDB_CI_AI_TEXT" => Some(Strength::CaseAccentInsensitive),
        _ => None,
    }
}

/// Whether a text over `schema` may have a nondeterministic collation.
pub(crate) fn may_compare(schema: &[SchemaField]) -> bool {
    GIVEN.load(std::sync::atomic::Ordering::Relaxed) || collation::any(schema)
}

/// [`may_compare`] of a text not parsed yet, which may name the functions
/// [`given_text`] writes in a process that has not written them.
pub(crate) fn may_compare_in(written: &str, schema: &[SchemaField]) -> bool {
    may_compare(schema) || crate::core::sql_scan::contains_ignore_ascii_case(written, b"__rdb_ci_")
}

/// The nondeterministic collation of the text `written`, an expression over
/// `schema`.
pub(crate) fn strength_of_text(written: &str, schema: &[SchemaField]) -> Option<Strength> {
    if !may_compare_in(written, schema) {
        return None;
    }
    let expr = super::expr::parse(written, schema).ok()?;
    grouped_under(&expr, schema)
}

fn is_text(t: &DbType) -> bool {
    matches!(t, DbType::STRING | DbType::CHAR | DbType::BPCHAR(_))
}

/// `(CASE WHEN TRUE THEN x END)`: `x` under an explicit `COLLATE "C"`, as
/// `collate_rewrite` and the statement path write it.
fn by_the_bytes(whens: &[(Cond, Expr)], otherwise: &Option<Box<Expr>>) -> bool {
    let truth = |e: &Expr| matches!(e, Expr::Literal { bytes, db_type: DbType::BOOL } if bytes.as_slice() == [1]);
    otherwise.is_none()
        && matches!(
            whens,
            [(Cond::Cmp(Condition { left, cmp: Cmp::Eq, right: Some(right), .. }), _)] if truth(left) && truth(right)
        )
}

/// PostgreSQL's 42P22, two implicit collations that differ.
pub(crate) fn undecided() -> String {
    "could not determine which collation to use for string comparison".to_string()
}

fn of_all<'e>(parts: impl Iterator<Item = &'e Expr>, schema: &[SchemaField]) -> Result<By, String> {
    of_each(parts, &|part| by(part, schema))
}

fn of_each<'e>(parts: impl Iterator<Item = &'e Expr>, by: &dyn Fn(&Expr) -> Result<By, String>) -> Result<By, String> {
    let mut found = By::Either;
    for part in parts {
        match (by(part)?, found) {
            (By::Bytes, _) => return Ok(By::Bytes),
            (By::Key(a), By::Key(b)) if a != b => return Err(undecided()),
            (By::Key(a), _) => found = By::Key(a),
            (By::Either, _) => {}
        }
    }
    Ok(found)
}

fn by(expr: &Expr, schema: &[SchemaField]) -> Result<By, String> {
    crate::core::stack_limit::check()?;
    match expr {
        Expr::Column(f) if is_text(&f.db_type) => Ok(match collation::of(&f.name, schema) {
            Strength::Binary => By::Either,
            strength => By::Key(strength),
        }),
        Expr::Coalesce(args) | Expr::Least(args) | Expr::Greatest(args) => of_all(args.iter(), schema),
        Expr::NullIf(a, b) | Expr::Concat(a, b) => of_all([&**a, &**b].into_iter(), schema),
        Expr::Case { whens, otherwise } if by_the_bytes(whens, otherwise) => Ok(By::Bytes),
        Expr::Case { whens, otherwise } => of_all(whens.iter().map(|(_, e)| e).chain(otherwise.iter().map(|e| &**e)), schema),
        Expr::Cast(value, target) if is_text(target) => by(value, schema),
        Expr::TypmodCast { value, .. } => by(value, schema),
        Expr::Call(TextFunc::Pg(func), _) if given_by(*func).is_some() => Ok(given_by(*func).map_or(By::Either, By::Key)),
        // A key is compared as it is.
        Expr::Call(TextFunc::CiKey | TextFunc::CiAiKey | TextFunc::GuidKey, _) => Ok(By::Either),
        Expr::Call(_, args) if is_text(&static_type(expr)) => of_all(args.iter(), schema),
        _ => Ok(By::Either),
    }
}

/// What the elements of the array `expr` compare by: as the texts it is made
/// of. An array column has no collation.
fn elements_by(expr: &Expr, schema: &[SchemaField]) -> Result<By, String> {
    crate::core::stack_limit::check()?;
    let of = |part: &Expr| match static_type(part) {
        DbType::ARRAY => elements_by(part, schema),
        t if is_text(&t) => by(part, schema),
        _ => Ok(By::Either),
    };
    match expr {
        Expr::Call(_, args) | Expr::Coalesce(args) => of_each(args.iter(), &of),
        Expr::Concat(a, b) => of_each([&**a, &**b].into_iter(), &of),
        Expr::Cast(value, _) => elements_by(value, schema),
        _ => Ok(By::Either),
    }
}

/// The collation `expr` compares under, when it is a nondeterministic one.
pub(crate) fn strength_of(expr: &Expr, schema: &[SchemaField]) -> Option<Strength> {
    if !may_compare(schema) {
        return None;
    }
    match by(expr, schema) {
        Ok(By::Key(strength)) => Some(strength),
        _ => None,
    }
}

/// The collation `left` and `right` are compared under, when it is a
/// nondeterministic one and both are text. `Err` for two that differ.
fn between(left: &Expr, right: &Expr, schema: &[SchemaField]) -> Result<Option<Strength>, String> {
    if !may_compare(schema) {
        return Ok(None);
    }
    let strength = match (by(left, schema)?, by(right, schema)?) {
        (By::Bytes, _) | (_, By::Bytes) | (By::Either, By::Either) => return Ok(None),
        (By::Key(a), By::Key(b)) if a != b => return Err(undecided()),
        (By::Key(a), _) | (_, By::Key(a)) => a,
    };
    let text = |e: &Expr| matches!(e, Expr::Null) || is_text(&static_type(e));
    Ok((text(left) && text(right)).then_some(strength))
}

/// `expr`, a sort key, as what sorts it under its collation.
pub(crate) fn sorted_by(expr: Expr, schema: &[SchemaField]) -> Expr {
    match grouped_under(&expr, schema) {
        Some(strength) => key_of(expr, strength),
        None => expr,
    }
}

/// `expr` as the key it compares by.
fn key_of(expr: Expr, strength: Strength) -> Expr {
    let func = match strength {
        Strength::CaseInsensitive => TextFunc::CiKey,
        Strength::CaseAccentInsensitive => TextFunc::CiAiKey,
        Strength::Binary | Strength::GuidOrder => return expr,
    };
    match expr {
        Expr::Null => Expr::Null,
        Expr::Literal { bytes, db_type: DbType::STRING } => {
            Expr::Literal { bytes: collation::key_bytes(&bytes, strength), db_type: DbType::STRING }
        }
        other => Expr::Call(func, vec![other]),
    }
}

/// Puts the two sides of a comparison on their keys, when they compare
/// under a nondeterministic collation. Whether it did.
pub(crate) fn on_keys(left: &mut Expr, right: &mut Expr, schema: &[SchemaField]) -> Result<bool, String> {
    let Some(strength) = between(left, right, schema)? else { return arrays_on_keys(left, right, schema) };
    for side in [left, right] {
        let value = std::mem::replace(side, Expr::Null);
        *side = key_of(value, strength);
    }
    Ok(true)
}

/// Puts two arrays that are compared (`=`, `<`, `@>`, `&&`) on their elements'
/// keys, when a text one is made of has a nondeterministic collation. Whether
/// it did.
pub(crate) fn arrays_on_keys(left: &mut Expr, right: &mut Expr, schema: &[SchemaField]) -> Result<bool, String> {
    if !may_compare(schema) {
        return Ok(false);
    }
    let constant = |e: &Expr| matches!(e, Expr::Literal { db_type: DbType::STRING, .. });
    let is_array = |e: &Expr| static_type(e) == DbType::ARRAY;
    if !(is_array(left) && (is_array(right) || constant(right)) || constant(left) && is_array(right)) {
        return Ok(false);
    }
    let strength = match (elements_by(left, schema)?, elements_by(right, schema)?) {
        (By::Bytes, _) | (_, By::Bytes) | (By::Either, By::Either) => return Ok(false),
        (By::Key(a), By::Key(b)) if a != b => return Err(undecided()),
        (By::Key(a), _) | (_, By::Key(a)) => a,
    };
    for side in [left, right] {
        let value = super::expr::array_constant(std::mem::replace(side, Expr::Null), None)?;
        *side = keys_of_array(value, strength)?;
    }
    Ok(true)
}

/// The array `array` with each element as its key.
fn keys_of_array(array: Expr, strength: Strength) -> Result<Expr, String> {
    let Some(Ok(keys)) = super::pg_functions::lookup("__RDB_CI_KEYS", 2) else {
        return Err("an array under a case-insensitive collation is not supported yet".to_string());
    };
    Ok(Expr::Call(TextFunc::Pg(keys), vec![array, tag_of(strength)]))
}

fn compared(left: &Expr, cmp: Cmp, right: &Expr, schema: &[SchemaField]) -> Result<Cond, String> {
    let (mut left, mut right) = (left.clone(), right.clone());
    on_keys(&mut left, &mut right, schema)?;
    Ok(Cond::Cmp(Condition { left: Box::new(left), cmp, right: Some(Box::new(right)), wide: Default::default() }))
}

/// `NULLIF(value, other)` under a nondeterministic collation, as the `CASE`
/// it means; `None` under any other, which `Expr::NullIf` answers.
pub(crate) fn null_if(value: &Expr, other: &Expr, schema: &[SchemaField]) -> Result<Option<Expr>, String> {
    if between(value, other, schema)?.is_none() {
        return Ok(None);
    }
    Ok(Some(Expr::Case {
        whens: vec![(compared(value, Cmp::Eq, other, schema)?, Expr::Null)],
        otherwise: Some(Box::new(value.clone())),
    }))
}

/// The arguments of the function `name` (in capitals), which looks for one
/// text in another: under a nondeterministic collation what it looks for is
/// found without case, so the text it reads is given with those places
/// spelled as the text looked for is. `Err` for the functions PostgreSQL has
/// not under such a collation.
///
/// The MySQL and SQL Server front ends have rules of their own for these.
pub(crate) fn searched(name: &str, mut args: Vec<Expr>, schema: &[SchemaField]) -> Result<Vec<Expr>, String> {
    let of_an_array = matches!(name, "ARRAY_REMOVE" | "ARRAY_REPLACE" | "ARRAY_POSITION" | "ARRAY_POSITIONS");
    if of_an_array && args.len() >= 2 && may_compare(schema) && static_type(&args[0]) == DbType::ARRAY {
        return searched_array(name, args, schema);
    }
    let searches = matches!(name, "REPLACE" | "STRPOS" | "SPLIT_PART" | "STRING_TO_ARRAY");
    let refused = match name {
        "STARTS_WITH" => "substring searches",
        "REGEXP_LIKE" | "REGEXP_REPLACE" | "REGEXP_COUNT" | "REGEXP_INSTR" | "REGEXP_MATCH" | "REGEXP_SUBSTR"
        | "REGEXP_SPLIT_TO_ARRAY" | "__RDB_REGEXP_REPLACE_FROM" | "__RDB_SUBSTRING_REGEX" => "regular expressions",
        _ => "",
    };
    if !(searches || !refused.is_empty())
        || args.len() < 2
        || !may_compare(schema)
        || crate::core::statement_clock::front_end()
    {
        return Ok(args);
    }
    let By::Key(strength) = of_all(args.iter().take(2), schema)? else { return Ok(args) };
    if !searches {
        return Err(format!("nondeterministic collations are not supported for {refused}"));
    }
    let tag = tag_of(strength);
    let Some(Ok(spell)) = super::pg_functions::lookup("__RDB_CI_SPELL", 3) else { return Ok(args) };
    let text = std::mem::replace(&mut args[0], Expr::Null);
    args[0] = Expr::Call(TextFunc::Pg(spell), vec![text, args[1].clone(), tag]);
    Ok(args)
}

/// [`searched`] of the functions that look for a value among an array's
/// elements: those that tell its place look among the keys, those that give
/// the array back look in one whose equal elements are spelled as the value.
fn searched_array(name: &str, mut args: Vec<Expr>, schema: &[SchemaField]) -> Result<Vec<Expr>, String> {
    let given = |part: &Expr| match static_type(part) {
        DbType::ARRAY => elements_by(part, schema),
        t if is_text(&t) => by(part, schema),
        _ => Ok(By::Either),
    };
    let By::Key(strength) = of_each(args.iter(), &given)? else { return Ok(args) };
    if strength.orders_only() {
        return Ok(args);
    }
    let array = std::mem::replace(&mut args[0], Expr::Null);
    if name.starts_with("ARRAY_POSITION") {
        let value = std::mem::replace(&mut args[1], Expr::Null);
        args[0] = keys_of_array(array, strength)?;
        args[1] = key_of(value, strength);
        return Ok(args);
    }
    let Some(Ok(spell)) = super::pg_functions::lookup("__RDB_CI_SPELL_ARRAY", 3) else {
        return Err(format!("{} under a case-insensitive collation is not supported yet", name.to_ascii_lowercase()));
    };
    args[0] = Expr::Call(TextFunc::Pg(spell), vec![array, args[1].clone(), tag_of(strength)]);
    Ok(args)
}

/// Puts `left op ANY (array)` on keys, the array's elements too. An array
/// column has no collation, one made of texts has theirs.
pub(crate) fn on_keys_of_array(left: &mut Expr, array: &mut Expr, schema: &[SchemaField]) -> Result<(), String> {
    if !may_compare(schema) {
        return Ok(());
    }
    let elements = elements_by(array, schema)?;
    let strength = match (by(left, schema)?, elements) {
        (By::Bytes, _) | (_, By::Bytes) | (By::Either, By::Either) => return Ok(()),
        (By::Key(a), By::Key(b)) if a != b => return Err(undecided()),
        (By::Key(a), _) | (_, By::Key(a)) => a,
    };
    if !(matches!(left, Expr::Null) || is_text(&static_type(left))) {
        return Ok(());
    }
    let value = std::mem::replace(left, Expr::Null);
    *left = key_of(value, strength);
    let value = std::mem::replace(array, Expr::Null);
    *array = keys_of_array(value, strength)?;
    Ok(())
}

/// The nondeterministic collation the text `expr` groups under.
pub(crate) fn grouped_under(expr: &Expr, schema: &[SchemaField]) -> Option<Strength> {
    strength_of(expr, schema).filter(|s| !s.orders_only() && is_text(&static_type(expr)))
}

/// `expr` as what tells its groups apart (`DISTINCT ON`): its key, where it is
/// a text under a nondeterministic collation.
pub(crate) fn as_a_group(expr: Expr, schema: &[SchemaField]) -> Expr {
    match grouped_under(&expr, schema) {
        Some(strength) => key_of(expr, strength),
        None => expr,
    }
}

/// Groups by the keys of the computed `keys` that are text under a
/// nondeterministic collation: `GROUP BY name || 'x'` had 'bobx' and 'Bobx'
/// apart. An item that shows such a key shows the group's least value, as one
/// of a plain column does (`collation::group_by_keys`).
pub(crate) fn group_by_computed_keys(
    keys: &mut [super::aggregate::ComputedKey],
    items: &mut [super::aggregate::SelectItem],
    schema: &[SchemaField],
) {
    use super::aggregate::{AggCall, AggFunc, ArgExpression, SelectItem};
    if !may_compare(schema) {
        return;
    }
    for key in keys.iter_mut() {
        let Some(strength) = grouped_under(&key.expr, schema) else { continue };
        // (`Expr` has no equality; its Debug form is its structure.)
        let written = format!("{:?}", key.expr);
        for item in items.iter_mut() {
            let SelectItem::RowExpr { expr, db_type, label } = item else { continue };
            if format!("{expr:?}") != written {
                continue;
            }
            let field = SchemaField::new(label.clone(), db_type.clone(), db_type.get_size(), 0, u64::MAX, false);
            *item = SelectItem::Aggregate {
                func: AggFunc::Min,
                arg: Some(field),
                label: label.clone(),
                filter: None,
                arg_expr: Some(ArgExpression { expr: expr.clone(), schema: key.schema.clone() }),
                distinct: false,
                call: Some(Box::new(AggCall { collation: Some(strength), ..Default::default() })),
            };
        }
        key.item = None;
        let value = std::mem::replace(&mut key.expr, Expr::Null);
        key.expr = key_of(value, strength);
        key.wide = false;
    }
}

/// `SELECT 'a' COLLATE rdb_ci = 'A'`: a comparison of a select list under a
/// nondeterministic collation given there, as that of the two keys; a value
/// that is only shown is the value. `None` when there is none, and where the
/// collation stands in anything else, whose reader refuses it.
pub(crate) fn given_in_the_list(sql: &str) -> Option<String> {
    use crate::core::sql_scan::{contains_ignore_ascii_case, starts_with_keyword};
    if !contains_ignore_ascii_case(sql, b"collate") || !starts_with_keyword(sql.trim_start(), "SELECT") {
        return None;
    }
    let mut text = sql.to_string();
    let mut changed = false;
    // (Each one is written once and leaves no `COLLATE`.)
    while let Some(next) = one_given(&text) {
        text = next;
        changed = true;
    }
    changed.then_some(text)
}

/// Where a `COLLATE` of a nondeterministic collation stands before `to`, where
/// its name ends, and the collation.
pub(super) fn nondeterministic(sql: &str, to: usize) -> Option<(usize, usize, Strength)> {
    use crate::core::sql_scan::{is_identifier_byte, quoted_end, skip_comment, skip_quoted, starts_with_keyword};
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < to {
        if let Some(end) = skip_quoted(bytes, i).or_else(|| skip_comment(bytes, i)) {
            i = end.max(i + 1);
            continue;
        }
        let word = matches!(bytes[i], b'c' | b'C') && (i == 0 || !is_identifier_byte(bytes[i - 1]));
        if word && starts_with_keyword(&sql[i..], "COLLATE") {
            let rest = sql[i + "COLLATE".len()..].trim_start();
            let at = sql.len() - rest.len();
            let end = match bytes.get(at) {
                Some(b'"') => quoted_end(bytes, at, b'"'),
                _ => at + rest.bytes().take_while(|b| is_identifier_byte(*b)).count(),
            };
            match collation::resolve(&sql[at..end]) {
                Ok(strength @ (Strength::CaseInsensitive | Strength::CaseAccentInsensitive)) => return Some((i, end, strength)),
                _ => i = end.max(i + 1),
            }
            continue;
        }
        i += 1;
    }
    None
}

fn one_given(sql: &str) -> Option<String> {
    use crate::core::rql::join::find_keyword;
    use crate::core::sql_scan::{is_identifier_byte, operand_end, operand_start, starts_with_keyword};
    const OPERATORS: [&str; 7] = ["<>", "!=", "<=", ">=", "=", "<", ">"];
    let list_end = find_keyword(sql, "FROM", 0).unwrap_or(sql.len());
    let (at, name_end, strength) = nondeterministic(sql, list_end)?;
    let function = strength.function()?;
    let mut start = operand_start(sql, at)?;
    let value = sql[start..at].trim_end();
    let mut end = name_end;
    // In parentheses of its own, which are no call's.
    loop {
        let (before, after) = (sql[..start].trim_end(), sql[end..].trim_start());
        let own = before.ends_with('(') && after.starts_with(')') && !before[..before.len() - 1].bytes().last().is_some_and(is_identifier_byte);
        if !own {
            break;
        }
        (start, end) = (before.len() - 1, sql.len() - after.len() + 1);
    }
    // What ends an item, or a condition of one.
    let ends = |at: usize| {
        let rest = sql[at..].trim_start();
        rest.is_empty()
            || rest.starts_with([',', ')', ';'])
            || ["AND", "OR", "AS", "FROM", "THEN", "IS", "WHERE", "ORDER", "LIMIT"].iter().any(|w| starts_with_keyword(rest, w))
    };
    let (before, after) = (sql[..start].trim_end(), sql[end..].trim_start());
    let after_a_word = |word: &str| {
        let Some(at) = before.len().checked_sub(word.len()) else { return false };
        before.as_bytes()[at..].eq_ignore_ascii_case(word.as_bytes()) && (at == 0 || !is_identifier_byte(before.as_bytes()[at - 1]))
    };
    let begins = before.ends_with([',', '(']) || ["SELECT", "AND", "OR", "NOT", "WHEN", "THEN", "ELSE", "DISTINCT"].into_iter().any(after_a_word);
    if let Some(op) = OPERATORS.iter().find(|op| after.starts_with(**op)).filter(|_| begins) {
        let right = sql.len() - after.len() + op.len();
        let right_end = operand_end(sql, right).filter(|end| ends(*end))?;
        let other = sql[right..right_end].trim();
        return Some(format!("{}{function}({value}) {op} {function}({other}){}", &sql[..start], &sql[right_end..]));
    }
    if !ends(end) {
        return None;
    }
    if let Some(op) = OPERATORS.iter().find(|op| before.ends_with(**op)) {
        let left_end = before.len() - op.len();
        // (`->>` and `=>` end in one too.)
        if before[..left_end].ends_with(|c: char| "<>=!~@#&|?*/%^+-".contains(c)) {
            return None;
        }
        let left = operand_start(sql, left_end)?;
        let other = sql[left..left_end].trim_end();
        return Some(format!("{}{function}({other}) {op} {function}({value}){}", &sql[..left], &sql[end..]));
    }
    // A whole item, shown as it is where nothing sorts, groups or tells rows
    // apart by it.
    let bytes = sql.as_bytes();
    let (mut depth, mut i) = (0usize, 0usize);
    while i < start {
        if let Some(quoted) = crate::core::sql_scan::skip_quoted(bytes, i) {
            i = quoted.max(i + 1);
            continue;
        }
        match bytes[i] {
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
        i += 1;
    }
    let read_again =
        || ["DISTINCT", "ORDER", "GROUP", "UNION", "INTERSECT", "EXCEPT"].iter().any(|word| find_keyword(sql, word, 0).is_some());
    ((before.ends_with(',') || after_a_word("SELECT")) && depth == 0 && !read_again()).then(|| format!("{}{value}{}", &sql[..start], &sql[end..]))
}

/// What tells the `__rdb_ci_…` functions the collation.
fn tag_of(strength: Strength) -> Expr {
    let accents: &[u8] = if strength == Strength::CaseAccentInsensitive { b"accents" } else { b"" };
    Expr::Literal { bytes: accents.to_vec(), db_type: DbType::STRING }
}

/// The most values of a `GREATEST` or `LEAST` written out as a `CASE`: each
/// is compared with every other. More of them are a call.
const MOST_COMPARED: usize = 16;

/// `GREATEST(…)` or `LEAST(…)` under a nondeterministic collation: the first
/// value no other goes past, a NULL left out. `None` under any other
/// collation.
pub(crate) fn extreme(args: &[Expr], greatest: bool, schema: &[SchemaField]) -> Result<Option<Expr>, String> {
    if args.len() < 2 || !may_compare(schema) {
        return Ok(None);
    }
    let By::Key(strength) = of_all(args.iter(), schema)? else { return Ok(None) };
    let text = |e: &Expr| matches!(e, Expr::Null) || is_text(&static_type(e));
    if !args.iter().all(text) {
        return Ok(None);
    }
    if args.len() > MOST_COMPARED {
        let name = if greatest { "__RDB_CI_GREATEST" } else { "__RDB_CI_LEAST" };
        let Some(Ok(call)) = super::pg_functions::lookup(name, args.len() + 1) else {
            return Err("GREATEST or LEAST of so many values is not supported under a case-insensitive collation".to_string());
        };
        let mut values = args.to_vec();
        values.push(tag_of(strength));
        return Ok(Some(Expr::Call(TextFunc::Pg(call), values)));
    }
    let null = |e: &Expr, cmp: Cmp| {
        Cond::Cmp(Condition { left: Box::new(e.clone()), cmp, right: None, wide: Default::default() })
    };
    let keys: Vec<Expr> = args.iter().map(|a| key_of(a.clone(), strength)).collect();
    let mut whens = Vec::with_capacity(args.len());
    for (i, arg) in args.iter().enumerate() {
        let mut holds = vec![null(arg, Cmp::IsNotNull)];
        for (j, other) in args.iter().enumerate() {
            if i == j {
                continue;
            }
            holds.push(Cond::Or(vec![
                null(other, Cmp::IsNull),
                Cond::Cmp(Condition {
                    left: Box::new(keys[i].clone()),
                    cmp: if greatest { Cmp::Ge } else { Cmp::Le },
                    right: Some(Box::new(keys[j].clone())),
                    wide: Default::default(),
                }),
            ]));
        }
        whens.push((Cond::And(holds), arg.clone()));
    }
    Ok(Some(Expr::Case { whens, otherwise: None }))
}

/// A field that says the column `name` of a made-up schema (a join's row, an
/// aggregate's result) has the collation `strength`: the companion a stored
/// column has, never read.
pub(crate) fn mark(name: &str, strength: Strength) -> Option<SchemaField> {
    if strength.orders_only() {
        return None;
    }
    let name = collation::companion_name(name, strength)?;
    Some(SchemaField::new(name, DbType::STRING, DbType::STRING.get_size(), 0, u64::MAX, false))
}

/// The marks of a join's columns: for each `(name in the row, the column's
/// name, its relation's fields)`.
pub(crate) fn marks<'a>(columns: impl Iterator<Item = (&'a str, &'a str, &'a [SchemaField])>) -> Vec<SchemaField> {
    columns.filter_map(|(name, column, fields)| mark(name, collation::of(column, fields))).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::rql::expr::{parse, parse_cond};
    use crate::core::row::row::Row;

    fn schema() -> Vec<SchemaField> {
        ["name", "code", "__ci_name", "tag", "__cia_tag"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| SchemaField::new(name.into(), DbType::STRING, 16, 0, i as u64, false))
            .collect()
    }

    fn row(name: &str, code: &str, tag: &str) -> Row {
        let mut row = Row::default();
        for (i, value) in [(0, name), (1, code), (3, tag)] {
            let mut data = crate::memory_pool::MEMORY_POOL.acquire(value.len());
            data.into_slice_mut().copy_from_slice(value.as_bytes());
            let schema_id = crate::core::row::row::schema_id_of(i);
            row.columns.push(crate::core::row::row::Column { schema_id, data, column_type: DbType::STRING });
        }
        row
    }

    #[test]
    fn a_comparison_reads_the_columns_collation() {
        let s = schema();
        let r = row("Bob", "Bob", "Été");
        for (text, answer) in [
            ("name = 'bOB'", true),
            ("code = 'bOB'", false),
            ("name = code", true),
            ("name IN ('x', 'BOB')", true),
            ("name BETWEEN 'BOA' AND 'BOC'", true),
            ("name LIKE 'b%'", true),
            ("name <> 'BOB'", false),
            ("name IS DISTINCT FROM 'BOB'", false),
            ("upper(name) || '!' = 'bob!'", true),
            ("coalesce(name, 'x') = 'BOB'", true),
            ("tag = 'ete'", true),
            ("name = (CASE WHEN TRUE THEN 'bob' END)", false),
            ("(CASE WHEN TRUE THEN name END) = 'bob'", false),
            ("length(name) = 3", true),
        ] {
            let cond = parse_cond(text, &s).unwrap_or_else(|e| panic!("{text}: {e}"));
            assert_eq!(crate::core::rql::expr::eval_cond(&cond, &r, &s), Ok(answer), "{text}");
        }
        assert!(parse_cond("name = tag", &s).unwrap_err().contains("could not determine which collation"));
    }

    #[test]
    fn a_collation_given_in_a_select_list_compares_by_keys() {
        for (sql, written) in [
            ("SELECT 'a' COLLATE rdb_ci = 'A'", "SELECT __rdb_ci_key('a') = __rdb_ci_key('A')"),
            ("SELECT ('a' COLLATE \"rdb_ci\") <> 'A' AS x, 1", "SELECT __rdb_ci_key('a') <> __rdb_ci_key('A') AS x, 1"),
            ("SELECT x = y || 'q' COLLATE rdb_ci_ai FROM t", "SELECT __rdb_ci_ai_key(x) = __rdb_ci_ai_key(y || 'q') FROM t"),
            ("SELECT id, a COLLATE rdb_ci FROM t", "SELECT id, a FROM t"),
        ] {
            assert_eq!(given_in_the_list(sql).as_deref(), Some(written), "{sql}");
        }
        for sql in ["SELECT 'a' COLLATE \"C\" = 'A'", "SELECT id FROM t WHERE a COLLATE rdb_ci = 'A'", "SELECT upper('a' COLLATE rdb_ci) = 'a'", "SELECT strpos('ab', 'B' COLLATE rdb_ci)", "SELECT a COLLATE rdb_ci FROM t ORDER BY 1", "SELECT DISTINCT id, a COLLATE rdb_ci FROM t", "SELECT 'a' UNION SELECT 'A' COLLATE rdb_ci", "SELECT 'x COLLATE rdb_ci'"] {
            assert_eq!(given_in_the_list(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_text_is_found_in_another_by_it() {
        use crate::core::rql::expr::{Value, eval};
        let s = schema();
        let r = row("Bob bOb", "Bob", "Été e\u{301}te");
        let shown = |written: &str| {
            let e = parse(written, &s).unwrap_or_else(|e| panic!("{written}: {e}"));
            match eval(&e, &r, &s).unwrap_or_else(|e| panic!("{written}: {e}")) {
                Value::Null => "NULL".to_string(),
                Value::Data { bytes, db_type: DbType::STRING } => String::from_utf8(bytes).unwrap(),
                Value::Data { bytes, .. } => i32::from_le_bytes(bytes[..4].try_into().unwrap()).to_string(),
            }
        };
        for (written, answer) in [
            ("strpos(name, 'OB B')", "2"),
            ("strpos(name, 'zz')", "0"),
            ("strpos(code, 'BOB')", "0"),
            ("strpos(name, (CASE WHEN TRUE THEN 'BOB' END))", "0"),
            ("replace(name, 'BOB', 'q')", "q q"),
            ("replace(name, 'BOB', NULL)", "NULL"),
            ("split_part(name, 'OB', 2)", " b"),
            ("replace(tag, 'ete', 'x')", "x x"),
        ] {
            assert_eq!(shown(written), answer, "{written}");
        }
        for (written, of) in [("regexp_replace(name, 'BOB', 'q')", "regular expressions"), ("starts_with(name, 'bob')", "substring searches")] {
            let refused = parse(written, &s).unwrap_err();
            assert_eq!(refused, format!("nondeterministic collations are not supported for {of}"), "{written}");
        }
        // An `e` is not an `é`, however that is written.
        assert_eq!(collation::spelled("e\u{301} E", "e", Strength::CaseInsensitive), "e\u{301} e");
        assert_eq!(collation::spelled("x É", "e\u{301}", Strength::CaseInsensitive), "x e\u{301}");
    }

    #[test]
    fn nullif_and_greatest_compare_by_it() {
        use crate::core::rql::expr::{Value, eval};
        let s = schema();
        let r = row("Bob", "Bob", "x");
        let text = |t: &str| Value::Data { bytes: t.as_bytes().to_vec(), db_type: DbType::STRING };
        for (written, answer) in [
            ("NULLIF(name, 'BOB')", Value::Null),
            ("NULLIF(code, 'BOB')", text("Bob")),
            ("NULLIF(name, 'z')", text("Bob")),
            ("GREATEST(name, 'bob')", text("Bob")),
            ("GREATEST('bob', NULL, name)", text("bob")),
            ("LEAST(name, 'a')", text("a")),
        ] {
            let e = parse(written, &s).unwrap_or_else(|e| panic!("{written}: {e}"));
            assert_eq!(eval(&e, &r, &s), Ok(answer), "{written}");
        }
    }
}

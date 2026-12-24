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
fn undecided() -> String {
    "could not determine which collation to use for string comparison".to_string()
}

fn of_all<'e>(parts: impl Iterator<Item = &'e Expr>, schema: &[SchemaField]) -> Result<By, String> {
    let mut found = By::Either;
    for part in parts {
        match (by(part, schema)?, found) {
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
        // A key is compared as it is.
        Expr::Call(TextFunc::CiKey | TextFunc::CiAiKey | TextFunc::GuidKey, _) => Ok(By::Either),
        Expr::Call(_, args) if is_text(&static_type(expr)) => of_all(args.iter(), schema),
        _ => Ok(By::Either),
    }
}

/// The collation `expr` compares under, when it is a nondeterministic one.
pub(crate) fn strength_of(expr: &Expr, schema: &[SchemaField]) -> Option<Strength> {
    if !collation::any(schema) {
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
    if !collation::any(schema) {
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
    let Some(strength) = between(left, right, schema)? else { return Ok(false) };
    for side in [left, right] {
        let value = std::mem::replace(side, Expr::Null);
        *side = key_of(value, strength);
    }
    Ok(true)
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
    let searches = matches!(name, "REPLACE" | "STRPOS" | "SPLIT_PART" | "STRING_TO_ARRAY");
    let refused = match name {
        "STARTS_WITH" => "substring searches",
        "REGEXP_LIKE" | "REGEXP_REPLACE" | "REGEXP_COUNT" | "REGEXP_INSTR" | "REGEXP_MATCH" | "REGEXP_SUBSTR"
        | "REGEXP_SPLIT_TO_ARRAY" | "__RDB_REGEXP_REPLACE_FROM" | "__RDB_SUBSTRING_REGEX" => "regular expressions",
        _ => "",
    };
    if !(searches || !refused.is_empty())
        || args.len() < 2
        || !collation::any(schema)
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

/// Puts `left op ANY (array)` on keys, the array's elements too. An array
/// column has no collation, one made of texts has theirs.
pub(crate) fn on_keys_of_array(left: &mut Expr, array: &mut Expr, schema: &[SchemaField]) -> Result<(), String> {
    if !collation::any(schema) {
        return Ok(());
    }
    let elements = match &*array {
        Expr::Call(_, args) => of_all(args.iter(), schema)?,
        _ => By::Either,
    };
    let strength = match (by(left, schema)?, elements) {
        (By::Bytes, _) | (_, By::Bytes) | (By::Either, By::Either) => return Ok(()),
        (By::Key(a), By::Key(b)) if a != b => return Err(undecided()),
        (By::Key(a), _) | (_, By::Key(a)) => a,
    };
    if !(matches!(left, Expr::Null) || is_text(&static_type(left))) {
        return Ok(());
    }
    let Some(Ok(keys)) = super::pg_functions::lookup("__RDB_CI_KEYS", 2) else {
        return Err("ANY or ALL of an array under a case-insensitive collation is not supported yet".to_string());
    };
    let value = std::mem::replace(left, Expr::Null);
    *left = key_of(value, strength);
    let value = std::mem::replace(array, Expr::Null);
    *array = Expr::Call(TextFunc::Pg(keys), vec![value, tag_of(strength)]);
    Ok(())
}

/// The nondeterministic collation the text `expr` groups under.
pub(crate) fn grouped_under(expr: &Expr, schema: &[SchemaField]) -> Option<Strength> {
    strength_of(expr, schema).filter(|s| !s.orders_only() && is_text(&static_type(expr)))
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
    if !collation::any(schema) {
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
    if args.len() < 2 || !collation::any(schema) {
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

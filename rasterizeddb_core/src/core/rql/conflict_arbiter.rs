//! Which partial unique indexes an `ON CONFLICT (a) WHERE p` names: those
//! whose own predicate `p` implies, as PostgreSQL infers them.
//!
//! A clause without a predicate names no partial index, and one whose
//! predicate says something else does not either (42P10). Taken all the same,
//! the clause absorbed the clash of a row the index does not hold, or updated
//! the row of another index over the same columns.
//!
//! The proof is PostgreSQL's: `AND` and `OR` part by part, a comparison with
//! a constant by its operator, `IS NOT NULL` by any comparison of the same
//! value. What it cannot show is not implied.

use smallvec::SmallVec;

use super::expr::{Cmp, Cond, Condition, Expr, Value};
use super::unique_key::UniqueKey;
use crate::core::db_type::DbType;
use crate::core::row::schema::{SchemaField, TableSchema};

/// The most steps one proof takes: the parts of the one predicate are tried
/// against the parts of the other.
const MOST_STEPS: usize = 100_000;

/// Whether `named` are the columns of a key declared over `columns`. A key on
/// a collation's companion is a key on its column.
pub(crate) fn same_columns(columns: &[String], named: &[String]) -> bool {
    let plain = |c: &String| {
        let c = c.trim_matches('"');
        super::collation::companion_of(c).map_or(c, |(base, _)| base).to_ascii_lowercase()
    };
    let mut have: Vec<String> = columns.iter().map(plain).collect();
    let mut wanted: Vec<String> = named.iter().map(plain).collect();
    for list in [&mut have, &mut wanted] {
        list.sort();
        list.dedup();
    }
    have == wanted
}

/// Whether a key over every row of the table has exactly the columns `named`.
pub(crate) fn full_key(schema: &TableSchema, named: &[String]) -> bool {
    let single = |name: &str| same_columns(&[name.to_string()], named);
    schema.unique_keys.iter().any(|k| !k.is_deleted && k.is_whole() && same_columns(&k.columns, named))
        || schema.primary_key.as_deref().is_some_and(single)
        || schema.fields.iter().any(|f| f.is_unique && !f.is_deleted && single(&f.name))
}

/// Whether a key that an `ON CONFLICT` would ask is DEFERRABLE, which none
/// may be: the one over the columns `target`, or called `constraint`, or
/// with neither, any of the table.
pub(crate) fn is_deferrable(schema: &TableSchema, target: &[String], constraint: Option<&str>) -> bool {
    let asked = |k: &UniqueKey| match constraint {
        Some(name) => k.name.eq_ignore_ascii_case(name.trim_matches('"')),
        None => target.is_empty() || same_columns(&k.columns, target),
    };
    let deferrable = schema.unique_keys.iter().any(|k| !k.is_deleted && k.deferral.deferrable() && asked(k));
    // (Another key over the columns is asked in its place.)
    deferrable
        && (target.is_empty()
            || !schema.unique_keys.iter().any(|k| {
                !k.is_deleted && k.is_whole() && !k.deferral.deferrable() && same_columns(&k.columns, target)
            }))
}

/// The partial indexes over exactly the columns `named` that a clause with
/// the predicate `predicate` names.
pub(crate) fn partial_keys<'s>(
    schema: &'s TableSchema,
    named: &[String],
    predicate: Option<&str>,
) -> Result<Vec<&'s UniqueKey>, String> {
    let mut found = Vec::new();
    let Some(predicate) = predicate else { return Ok(found) };
    let mut said: Option<Result<Cond, String>> = None;
    for key in schema.unique_keys.iter().filter(|k| !k.is_deleted && k.exclusion.is_none() && same_columns(&k.columns, named)) {
        let Some(own) = key.predicate.as_deref() else { continue };
        if same_text(own, predicate) {
            found.push(key);
            continue;
        }
        // (One that no longer compiles holds no row: `partial_check`.)
        let Ok(own) = compiled(own, &schema.fields) else { continue };
        let said = said.get_or_insert_with(|| compiled(predicate, &schema.fields)).as_ref().map_err(String::clone)?;
        if implies(said, &own)? {
            found.push(key);
        }
    }
    Ok(found)
}

/// The same predicate, but for the parentheses around it.
fn same_text(a: &str, b: &str) -> bool {
    let (a, b) = (super::stored_calls::as_written(a), super::stored_calls::as_written(b));
    super::unique_key::strip_outer_parens(&a) == super::unique_key::strip_outer_parens(&b)
}

/// `text` read against the table's columns, as a partial index's is
/// (`unique_key::compile_predicate`), its error as a `WHERE`'s.
pub(crate) fn compiled(text: &str, fields: &SmallVec<[SchemaField; 20]>) -> Result<Cond, String> {
    let live: SmallVec<[SchemaField; 20]> = fields.iter().filter(|f| !f.is_deleted).cloned().collect();
    let lowered = crate::core::tokenizer::predicate_rewrite::rewrite_where(text, &live)?;
    super::expr::parse_cond(&lowered, &live)
}

/// Whether every row `a` is true of is one `b` is true of, as far as this can
/// show.
pub(crate) fn implies(a: &Cond, b: &Cond) -> Result<bool, String> {
    let mut steps = 0usize;
    follows(&settled(a, false)?, &settled(b, false)?, &mut steps)
}

/// `cond`, negated when `not`, with each `NOT` on a comparison itself: true
/// of the same rows, under SQL's three values too.
fn settled(cond: &Cond, not: bool) -> Result<Cond, String> {
    crate::core::stack_limit::check()?;
    let parts = |list: &[Cond]| list.iter().map(|c| settled(c, not)).collect::<Result<Vec<Cond>, String>>();
    Ok(match cond {
        Cond::Not(inner) => settled(inner, !not)?,
        Cond::And(list) if not => Cond::Or(parts(list)?),
        Cond::And(list) => Cond::And(parts(list)?),
        Cond::Or(list) if not => Cond::And(parts(list)?),
        Cond::Or(list) => Cond::Or(parts(list)?),
        Cond::Cmp(c) => {
            let mut c = c.clone();
            if not {
                c.cmp = negated(c.cmp);
            }
            // One spelling of a boolean's test: `NOT b`, `b = false`, `b <> 1`.
            if let Some(truth) = truth_tested(&c) {
                c.cmp = Cmp::Eq;
                c.right = Some(Box::new(Expr::Literal { bytes: vec![u8::from(truth)], db_type: DbType::BOOL }));
            }
            Cond::Cmp(c)
        }
    })
}

/// The value a boolean has where the test `c` of it holds; `None` for any
/// other comparison, and one that holds for a NULL.
fn truth_tested(c: &Condition) -> Option<bool> {
    if super::expr::static_type(&c.left) != DbType::BOOL {
        return None;
    }
    match (c.cmp, c.right.as_deref()) {
        (Cmp::IsTrue, _) => Some(true),
        (Cmp::IsFalse, _) => Some(false),
        // (A `WHERE` writes a truth value as 1 or 0.)
        (Cmp::Eq | Cmp::Ne, Some(Expr::Literal { bytes, db_type })) if !matches!(db_type, DbType::STRING | DbType::CHAR | DbType::BPCHAR(_)) => {
            Some(bytes.iter().any(|b| *b != 0) == (c.cmp == Cmp::Eq))
        }
        _ => None,
    }
}

fn negated(cmp: Cmp) -> Cmp {
    match cmp {
        Cmp::Eq => Cmp::Ne,
        Cmp::Ne => Cmp::Eq,
        Cmp::Lt => Cmp::Ge,
        Cmp::Ge => Cmp::Lt,
        Cmp::Gt => Cmp::Le,
        Cmp::Le => Cmp::Gt,
        Cmp::IsNull => Cmp::IsNotNull,
        Cmp::IsNotNull => Cmp::IsNull,
        Cmp::IsTrue => Cmp::IsNotTrue,
        Cmp::IsNotTrue => Cmp::IsTrue,
        Cmp::IsFalse => Cmp::IsNotFalse,
        Cmp::IsNotFalse => Cmp::IsFalse,
    }
}

fn follows(a: &Cond, b: &Cond, steps: &mut usize) -> Result<bool, String> {
    crate::core::stack_limit::check()?;
    *steps += 1;
    if *steps > MOST_STEPS {
        return Err("an ON CONFLICT predicate of so many parts is not supported".to_string());
    }
    let every = |list: &[Cond], steps: &mut usize| -> Result<bool, String> {
        for part in list {
            if !follows(a, part, steps)? {
                return Ok(false);
            }
        }
        Ok(true)
    };
    if let Cond::And(wanted) = b {
        return every(wanted, steps);
    }
    if let Cond::Or(either) = a {
        for part in either {
            if !follows(part, b, steps)? {
                return Ok(false);
            }
        }
        return Ok(!either.is_empty());
    }
    if let Cond::Or(wanted) = b {
        for part in wanted {
            if follows(a, part, steps)? {
                return Ok(true);
            }
        }
    }
    if let Cond::And(held) = a {
        for part in held {
            if follows(part, b, steps)? {
                return Ok(true);
            }
        }
        return Ok(false);
    }
    match (a, b) {
        (Cond::Cmp(a), Cond::Cmp(b)) => Ok(comparison_follows(a, b)),
        _ => Ok(false),
    }
}

/// How an expression reads, to tell two apart.
fn text_of(e: &Expr) -> String {
    format!("{e:?}")
}

/// A comparison with its constant on the right: the other side, the operator
/// and the constant.
fn with_constant(c: &Condition) -> Option<(&Expr, Cmp, Value)> {
    let right = c.right.as_deref()?;
    if let Some(value) = constant(right) {
        return Some((&*c.left, c.cmp, value));
    }
    let flipped = match c.cmp {
        Cmp::Lt => Cmp::Gt,
        Cmp::Le => Cmp::Ge,
        Cmp::Gt => Cmp::Lt,
        Cmp::Ge => Cmp::Le,
        Cmp::Eq | Cmp::Ne => c.cmp,
        _ => return None,
    };
    Some((right, flipped, constant(&c.left)?))
}

fn constant(e: &Expr) -> Option<Value> {
    match e {
        Expr::Literal { bytes, db_type } => Some(Value::Data { bytes: bytes.clone(), db_type: db_type.clone() }),
        _ => None,
    }
}

/// One of the comparisons that is unknown of a NULL.
fn is_strict(cmp: Cmp) -> bool {
    matches!(cmp, Cmp::Eq | Cmp::Ne | Cmp::Lt | Cmp::Le | Cmp::Gt | Cmp::Ge)
}

fn comparison_follows(a: &Condition, b: &Condition) -> bool {
    use std::cmp::Ordering::{Equal, Greater, Less};
    let right = |c: &Condition| c.right.as_deref().map(text_of);
    if a.cmp == b.cmp && text_of(&a.left) == text_of(&b.left) && right(a) == right(b) {
        return true;
    }
    if b.cmp == Cmp::IsNotNull {
        let of = text_of(&b.left);
        return is_strict(a.cmp) && matches!(*b.left, Expr::Column(_)) && (text_of(&a.left) == of || right(a) == Some(of));
    }
    let (Some((x, held, c)), Some((y, wanted, d))) = (with_constant(a), with_constant(b)) else { return false };
    let typed = c.db_type() == d.db_type();
    if !typed || text_of(x) != text_of(y) {
        return false;
    }
    let Some(order) = super::expr::compare_total(&c, &d) else { return false };
    match (held, wanted) {
        (Cmp::Eq, Cmp::Eq) => order == Equal,
        (Cmp::Eq, Cmp::Ne) => order != Equal,
        (Cmp::Eq | Cmp::Le, Cmp::Lt) => order == Less,
        (Cmp::Eq | Cmp::Lt | Cmp::Le, Cmp::Le) | (Cmp::Lt, Cmp::Lt | Cmp::Ne) => order != Greater,
        (Cmp::Eq | Cmp::Ge, Cmp::Gt) => order == Greater,
        (Cmp::Eq | Cmp::Gt | Cmp::Ge, Cmp::Ge) | (Cmp::Gt, Cmp::Gt | Cmp::Ne) => order != Less,
        (Cmp::Le, Cmp::Ne) => order == Less,
        (Cmp::Ge, Cmp::Ne) => order == Greater,
        (Cmp::Ne, Cmp::Ne) => order == Equal,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields() -> SmallVec<[SchemaField; 20]> {
        [("n", DbType::I32), ("s", DbType::STRING), ("gone", DbType::BOOL), ("d", DbType::DATETIME)]
            .into_iter()
            .enumerate()
            .map(|(i, (name, db_type))| {
                let size = db_type.get_size();
                SchemaField::new(name.into(), db_type, size, 0, i as u64, false)
            })
            .collect()
    }

    /// PostgreSQL 18's answers.
    #[test]
    fn a_predicate_implies_another() {
        let fields = fields();
        for (clause, index, answer) in [
            ("n > 10", "n > 10", true),
            ("n > 15", "n > 10", true),
            ("n = 20", "n > 10", true),
            ("n >= 11", "n > 10", true),
            ("n >= 10", "n > 10", false),
            ("n > 5", "n > 10", false),
            ("10 < n", "n > 10", true),
            ("n IN (11, 12)", "n > 10", true),
            ("n IN (1, 12)", "n > 10", false),
            ("n BETWEEN 11 AND 30", "n > 10", true),
            ("n > 10 AND gone", "n > 10", true),
            ("n > 10 OR gone", "n > 10", false),
            ("gone = false", "NOT gone", true),
            ("gone", "NOT gone", false),
            ("n > 5", "NOT gone", false),
            ("s = 'a'", "s IN ('a', 'b')", true),
            ("s IN ('b', 'a')", "s IN ('a', 'b')", true),
            ("s = 'c'", "s IN ('a', 'b')", false),
            ("s = 'activ'", "s = 'active'", false),
            ("s = 'a' AND n < 50", "n < 100 AND s = 'a'", true),
            ("n < 50", "n < 100 AND s = 'a'", false),
        ] {
            let (a, b) = (compiled(clause, &fields).unwrap(), compiled(index, &fields).unwrap());
            assert_eq!(implies(&a, &b), Ok(answer), "{clause} => {index}");
        }
    }

    #[test]
    fn a_proof_has_an_end() {
        let fields = fields();
        let mut deep = "n = 1".to_string();
        for i in 0..40 {
            deep = if i % 2 == 0 { format!("({deep}) AND (s = 'x{i}' OR s = 'y{i}')") } else { format!("({deep}) OR n = {i}") };
        }
        let a = compiled(&deep, &fields).unwrap();
        let b = compiled(&deep.replace("n = 1 ", "n = 2 "), &fields).unwrap();
        // Any answer, in a time one can wait for.
        let _ = implies(&a, &b);
    }
}

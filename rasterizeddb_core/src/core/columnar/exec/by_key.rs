//! A read of a column-only table by a whole key of it (`WHERE id = 5`): the
//! row groups that cannot hold the key are left out before the query is
//! planned, by the filters its writes check the key with
//! (`store::keys::may_hold`). What is left is read as ever.

use super::*;
use crate::core::rql::collation;

/// Leaves out of `meta` the groups that hold no row of the key `q` names.
pub(super) async fn narrow(q: &Query, meta: &mut TableMeta) {
    let table = meta.table.clone();
    if !table.schema.special.is_column_only() || !table.has_keys() || meta.groups.len() < 2 {
        return;
    }
    let Some((key, cells)) = named(q, meta, &table.schema) else { return };
    let groups: Vec<_> = meta.groups.iter().map(|g| g.meta.clone()).collect();
    // (An error is the query's to meet, where it reads the group.)
    if let Ok(may) = crate::core::columnar::store::keys::may_hold(&*table, &key, &cells, &groups).await {
        let mut may = may.into_iter();
        meta.groups.retain(|_| may.next().unwrap_or(true));
    }
}

/// The columns of a key of `schema` that `q`, a read of this one table,
/// holds to one constant each, and the constants as they are stored.
fn named<'s>(q: &Query, meta: &TableMeta, schema: &'s crate::core::row::schema::TableSchema) -> Option<(Vec<&'s SchemaField>, Vec<Vec<u8>>)> {
    let (name, _) = held_by_constants(q)?;
    if !name.eq_ignore_ascii_case(&meta.name) {
        return None;
    }
    let SetExpr::Select(s) = &q.body else { return None };
    let mut held = Vec::new();
    equal(s.selection.as_ref()?, &mut held);
    let folding = collation::any(&schema.fields);
    let cells = |columns: &[String]| -> Option<(Vec<&'s SchemaField>, Vec<Vec<u8>>)> {
        columns
            .iter()
            .map(|column| {
                let field = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(column))?;
                // (Under such a collation other bytes are equal too.)
                if folding && !collation::of(&field.name, &schema.fields).is_binary() {
                    return None;
                }
                // (By its exact name: `"Id"` and `id` are two columns.)
                let (_, value) = held.iter().find(|(name, _)| name.folded() == field.name)?;
                Some((field, stored(field, value)?))
            })
            .collect::<Option<Vec<_>>>()
            .map(|pairs| pairs.into_iter().unzip())
    };
    let own = schema.fields.iter().filter(|f| f.is_unique && !f.is_deleted).find_map(|f| cells(std::slice::from_ref(&f.name)));
    own.or_else(|| schema.unique_keys.iter().filter(|k| !k.is_deleted && k.predicate.is_none()).find_map(|k| cells(&k.columns)))
}

/// The columns that `e`, a condition, holds to a literal by `=`.
fn equal<'a>(e: &'a Expr, out: &mut Vec<(&'a Ident, Constant<'a>)>) {
    match e {
        Expr::Binary { op: BinOp::And, left, right } => {
            equal(left, out);
            equal(right, out);
        }
        Expr::Binary { op: BinOp::Eq, left, right } => {
            if let (Expr::Column { name, .. }, k) | (k, Expr::Column { name, .. }) = (&**left, &**right)
                && let Some(k) = constant(k)
            {
                out.push((name, k));
            }
        }
        _ => {}
    }
}

enum Constant<'a> {
    Whole(i128),
    Text(&'a str),
}

fn constant(e: &Expr) -> Option<Constant<'_>> {
    match e {
        Expr::Literal(Literal::Int(n)) => Some(Constant::Whole(*n)),
        Expr::Literal(Literal::Str(text)) => Some(Constant::Text(text)),
        Expr::Unary { op: UnOp::Neg, expr } => match constant(expr)? {
            Constant::Whole(n) => Some(Constant::Whole(-n)),
            Constant::Text(_) => None,
        },
        _ => None,
    }
}

/// `value` as `field` stores it; `None` for a type where that is not plain.
fn stored(field: &SchemaField, value: &Constant<'_>) -> Option<Vec<u8>> {
    match (value, &field.db_type) {
        (Constant::Whole(n), DbType::I16) => Some(i16::try_from(*n).ok()?.to_le_bytes().to_vec()),
        (Constant::Whole(n), DbType::I32) => Some(i32::try_from(*n).ok()?.to_le_bytes().to_vec()),
        (Constant::Whole(n), DbType::I64) => Some(i64::try_from(*n).ok()?.to_le_bytes().to_vec()),
        (Constant::Text(text), DbType::STRING) if !matches!(field.text_typmod(), Some(crate::core::rql::type_modifier::TextTypmod::Bpchar(_))) => {
            Some(text.as_bytes().to_vec())
        }
        (Constant::Text(text), DbType::UUID) => crate::core::value_codec::parse_uuid(text).map(|u| u.to_vec()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_whole_key_is_found_among_the_conditions() {
        let q = crate::core::columnar::sql::parse_query("SELECT * FROM t WHERE a = 5 AND b > 1 AND 'x' = c AND d = -7 AND e = f AND (g = 1 OR a = 2)").unwrap();
        let SetExpr::Select(s) = &q.body else { panic!() };
        let mut held = Vec::new();
        equal(s.selection.as_ref().unwrap(), &mut held);
        let said: Vec<String> = held
            .iter()
            .map(|(name, k)| match k {
                Constant::Whole(n) => format!("{}={n}", name.folded()),
                Constant::Text(t) => format!("{}='{t}'", name.folded()),
            })
            .collect();
        assert_eq!(said, ["a=5", "c='x'", "d=-7"]);
    }
}

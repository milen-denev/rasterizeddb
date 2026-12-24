//! A PL/pgSQL variable or a record's field that is an object identifier: a
//! `regclass` or a `regtype`, held as the name it is shown as, and an `oid`.
//!
//! Each is written into a statement as a constant of its type, which is the
//! oid where it is compared and the name where it is shown or joined to a
//! text (`rql::reg_casts` tells them apart). A name nothing has any more (its
//! table was dropped by the body) is a text.

use super::*;

const REGCLASS: u32 = 2205;
const REGTYPE: u32 = 2206;

/// The type a value described as `oid` is held as, for those kept here.
pub(super) fn type_of(oid: u32) -> Option<&'static str> {
    match oid {
        REGCLASS => Some("regclass"),
        REGTYPE => Some("regtype"),
        _ => None,
    }
}

fn is_number(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit())
}

/// Whether `name` is what a cast to `ty` finds without asking a table of the
/// catalogue.
fn is_found(database: &Database, ty: &str, name: &str) -> bool {
    use crate::core::rql::{own_temporaries, reg_casts};
    if is_number(name) {
        return true;
    }
    if ty == "regtype" {
        let element = name.strip_suffix("[]").unwrap_or(name);
        return crate::core::rql::catalog_model::type_oid_by_name(name) != 0
            || reg_casts::relation_name(element).is_some_and(|n| database.types.contains(&n) || database.domains.contains(&n));
    }
    reg_casts::relation_name(name).is_some_and(|n| {
        own_temporaries::holds(&n)
            || database.schema_view(&n).is_some()
            || database.is_partitioned(&n)
            || database.views.contains(&n)
            || n.starts_with("pg_")
    })
}

/// The constant a variable of type `ty` is written as; `None` for any other
/// type, and where it is written as a text.
pub(super) fn written(database: &Database, ty: &str, value: &Option<String>) -> Option<String> {
    let value = value.as_deref()?;
    match ty {
        "regclass" | "regtype" if is_found(database, ty, value) => Some(format!("'{}'::{ty}", value.replace('\'', "''"))),
        "oid" if is_number(value) => Some(value.to_string()),
        _ => None,
    }
}

/// Whether a value of `ty` is a text in a document and a row.
pub(super) fn is_shown_as_text(ty: &str) -> bool {
    matches!(ty, "regclass" | "regtype" | "oid")
}

/// `value`, of type `ty`, as the name it is shown as: the engine may give the
/// oid.
pub(super) fn named(database: &Database, ty: &str, value: Option<String>) -> Option<String> {
    use crate::core::rql::{catalog_model, reg_casts};
    let Some(oid) = value.as_deref().filter(|v| is_number(v)).and_then(|v| v.parse::<i64>().ok()) else { return value };
    match ty {
        "regclass" => {
            let mut found: Option<String> = None;
            database.each_schema(|name, _| {
                if found.is_none() && catalog_model::oid_of(name) == oid {
                    found = Some(reg_casts::regclass_text(name));
                }
            });
            Some(found.unwrap_or_else(|| catalog_model::regclass_name(oid)))
        }
        "regtype" => catalog_model::format_type(oid, None).or(value),
        _ => value,
    }
}

/// A row a query gave, its object identifiers by name.
pub(super) fn names_in(database: &Database, types: &[u32], mut row: Vec<Option<String>>) -> Vec<Option<String>> {
    for (value, oid) in row.iter_mut().zip(types) {
        if let Some(ty) = type_of(*oid) {
            *value = named(database, ty, value.take());
        }
    }
    row
}

/// `value`, of type `from`, for a variable of the type `ty`: the name, held
/// to be one, or the number. `None` where neither is an object identifier.
pub(super) async fn assigned(
    database: &Arc<Database>,
    state: &mut SessionState,
    ty: &str,
    from: &str,
    value: &str,
) -> io::Result<Option<Result<Option<String>, Failure>>> {
    let quoted = || format!("'{}'", value.replace('\'', "''"));
    let read = match ty {
        "regclass" | "regtype" => {
            if value != "-" && !is_found(database, ty, value) {
                format!("{}::{ty}", quoted())
            } else {
                return Ok(Some(Ok(named(database, ty, Some(value.to_string())))));
            }
        }
        "oid" | "bigint" | "int8" if !is_number(value) && matches!(from, "regclass" | "regtype") => format!("{}::{from}::oid", quoted()),
        "oid" if !is_number(value) => format!("CAST({} AS oid)", quoted()),
        _ => return Ok(None),
    };
    Ok(Some(Box::pin(value_of(database, state, &read)).await?))
}

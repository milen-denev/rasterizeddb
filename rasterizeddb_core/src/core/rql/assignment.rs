//! Whether an `INSERT … SELECT` assigns a column a type it does not take.
//!
//! PostgreSQL decides this from the types, before a row is read:
//! `INSERT INTO t (n) SELECT s FROM u`, `s` text and `n` integer, is 42804
//! ("column \"n\" is of type integer but expression is of type text") however
//! `s` reads. The rows were written as literals here, so the statement failed
//! only on the first text that was no number (22P02), and stored the rows
//! where each happened to be one or there was none.
//!
//! Only an item that is a column of a table is judged: its type is declared.
//! What an expression computes is not always the type PostgreSQL gives it,
//! and a statement that is right must not be refused for that.
//!
//! The MySQL and SQL Server front ends convert text and numbers into each
//! other on assignment, as those servers do, and are not asked.

use crate::core::database::Database;

tokio::task_local! {
    /// `true` around a session of a front end whose SQL converts on
    /// assignment.
    pub(crate) static IMPLICIT_ASSIGNMENT: bool;
}

/// The same, as a parameter of the session: a front-end node's sessions run
/// on the cluster, where no task-local of this node reaches.
pub(crate) const IMPLICIT_PARAMETER: &str = "rdb.implicit_assignment";

/// What a type is, for the casts PostgreSQL's `pg_cast` has between two of
/// them in an assignment.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Family {
    Text,
    Number,
    Boolean,
    /// Dates, times and intervals: assignable to one another often enough
    /// that only the value's own path decides.
    Moment,
    Uuid,
    Document,
    Bytes,
    Array,
}

fn family(oid: i64) -> Option<Family> {
    Some(match oid {
        25 | 1042 | 1043 => Family::Text,
        20 | 21 | 23 | 700 | 701 | 1700 => Family::Number,
        16 => Family::Boolean,
        1082 | 1083 | 1114 | 1184 | 1186 | 1266 => Family::Moment,
        2950 => Family::Uuid,
        114 | 3802 => Family::Document,
        17 => Family::Bytes,
        1000 | 1001 | 1005 | 1007 | 1009 | 1014 | 1015 | 1016 | 1021 | 1022 | 1115 | 1182 | 1185 | 1231 | 2951 => Family::Array,
        _ => return None,
    })
}

/// Whether a value of type `from` may be assigned to a column of type `to`;
/// `true` wherever this does not know both.
fn assignable(from: i64, to: i64) -> bool {
    match (family(from), family(to)) {
        (_, Some(Family::Text)) => true,
        (Some(from), Some(to)) => from == to,
        _ => true,
    }
}

/// PostgreSQL's 42804 for `stmt`, an `INSERT … SELECT` one of whose items is
/// a column of a type its target column does not take. `None` for every other
/// statement.
pub(crate) fn refusal(database: &Database, stmt: &str) -> Option<String> {
    let head = stmt.trim_start();
    if !crate::core::sql_scan::starts_with_keyword(head, "INSERT") || IMPLICIT_ASSIGNMENT.try_with(|on| *on).unwrap_or(false) {
        return None;
    }
    let without_returning = crate::core::rql::lexer_ir::returning_split(head).map_or(head, |(h, _)| h);
    let (prefix, source) = crate::core::rql::lexer_ir::insert_select_source(without_returning)?;
    let source = match crate::core::rql::join::find_phrase(source, &["ON", "CONFLICT"], 0) {
        Some(at) => &source[..at],
        None => source,
    };
    let items = crate::core::rql::catalog_model::column_origins(database, source)?;
    let targets = target_columns(database, prefix)?;
    items.iter().zip(&targets).find_map(|(item, (name, to))| {
        let from = item.as_ref()?.type_oid as i64;
        (!assignable(from, *to)).then(|| {
            let named = |oid| crate::core::rql::catalog_model::format_type(oid, None).unwrap_or_else(|| "unknown".into());
            format!("column \"{name}\" is of type {} but expression is of type {}", named(*to), named(from))
        })
    })
}

/// The columns an `INSERT` assigns, in order, each with its type's oid.
fn target_columns(database: &Database, prefix: &str) -> Option<Vec<(String, i64)>> {
    let rest = prefix.trim_start();
    let rest = rest.get("INSERT INTO".len()..)?.trim();
    let (table, list) = match rest.find('(') {
        Some(open) => {
            let close = crate::core::rql::expr::matching_paren(rest, open)?;
            (rest[..open].trim(), Some(&rest[open + 1..close]))
        }
        None => (rest, None),
    };
    // `t AS x`, `t OVERRIDING …`: the first word names the table.
    let table = table.split_whitespace().next()?.trim_matches('"');
    let columns = crate::core::rql::catalog_model::column_types(database, table)?;
    let Some(list) = list else { return Some(columns) };
    crate::core::rql::lexer_ct::split_definitions(list)
        .iter()
        .map(|name| {
            let name = name.trim();
            let exact = name.starts_with('"');
            let bare = name.trim_matches('"');
            columns
                .iter()
                .find(|(n, _)| if exact { n == bare } else { n.eq_ignore_ascii_case(bare) })
                .cloned()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_postgresql_assigns() {
        // Text goes into text alone; anything goes into text.
        for to in [23, 1700, 16, 1082, 1184, 2950, 3802, 17, 1007] {
            assert!(!assignable(25, to), "text into {to}");
            assert!(!assignable(1043, to), "varchar into {to}");
            assert!(assignable(to, 25), "{to} into text");
        }
        assert!(assignable(20, 23) && assignable(1700, 23) && assignable(701, 1700));
        assert!(!assignable(16, 23) && !assignable(23, 16) && !assignable(23, 1082) && !assignable(3802, 23));
        assert!(assignable(1082, 1184) && assignable(1184, 1082) && assignable(114, 3802));
        // A type not known here is not judged.
        assert!(assignable(25, 99_999) && assignable(99_999, 23));
    }
}

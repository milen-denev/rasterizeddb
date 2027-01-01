//! The features a hosted service switches per database
//! ([`policy_hooks::TenancyPolicy::may_use_feature`]) that a statement's words
//! do not tell: a column may be named `vector`, and `CREATE TABLE … AS` makes
//! a vector column without the word. They are asked for where the finished
//! definition is at hand.
//!
//! Only what a statement makes is asked about. Recovery, replication, a Raft
//! apply and background work make what was allowed once, and run in no
//! statement's scope ([`rights::in_a_statement`]); so do the partitions an
//! analytics table gets as its rows arrive ([`growing`]). A feature switched
//! off leaves what there is readable and writable. JavaScript is the
//! exception: its functions do not run either.

use super::db_type::DbType;
use super::policy_hooks::may_use_feature;
use super::rights;
use super::row::schema::SpecialTable;

pub const COLUMNAR: &str = "columnar";
pub const JAVASCRIPT: &str = "javascript";
pub const SEARCH: &str = "search";
pub const SEMANTIC_SEARCH: &str = "semantic_search";
pub const VECTOR: &str = "vector";

tokio::task_local! {
    /// Set while a table there is gets another part of itself.
    static GROWING: ();
}

/// Runs `fut`, which makes a part of a table that is there already.
pub fn growing<F: Future>(fut: F) -> impl Future<Output = F::Output> {
    GROWING.scope((), fut)
}

fn asks() -> bool {
    rights::in_a_statement() && GROWING.try_with(|_| ()).is_err()
}

/// What a column of this name and type is a use of. A semantic column's
/// vectors stand in a hidden column, and are no use of `vector`.
fn of_column(name: &str, db_type: &DbType) -> Option<&'static str> {
    use super::search::Kind;
    match super::search::companion_of(name) {
        Some((_, Kind::Terms { .. })) => Some(SEARCH),
        Some((_, Kind::Vector(_))) => Some(SEMANTIC_SEARCH),
        None => matches!(db_type, DbType::VECTOR | DbType::HALFVEC | DbType::SPARSEVEC).then_some(VECTOR),
    }
}

/// Whether the statement may make a table of these columns and this kind in
/// `database`.
pub fn may_make_table<'a>(
    database: &str,
    columns: impl Iterator<Item = (&'a str, &'a DbType)>,
    special: SpecialTable,
) -> Result<(), String> {
    if !asks() {
        return Ok(());
    }
    if special.is_columnar() {
        may_use_feature(database, COLUMNAR)?;
    }
    columns.filter_map(|(name, db_type)| of_column(name, db_type)).try_for_each(|feature| may_use_feature(database, feature))
}

/// Whether the statement may give a table of `database` this column.
pub fn may_make_column(database: &str, name: &str, db_type: &DbType) -> Result<(), String> {
    match of_column(name, db_type) {
        Some(feature) if asks() => may_use_feature(database, feature),
        _ => Ok(()),
    }
}

/// Whether the statement may make a table of `database` columnar.
pub fn may_become(database: &str, kind: SpecialTable) -> Result<(), String> {
    may_make_table(database, std::iter::empty(), kind)
}

/// Whether `database` may make or run a JavaScript function, as the routines'
/// refusals are given.
pub fn may_run_javascript(database: &str) -> Result<(), (&'static str, String)> {
    may_use_feature(database, JAVASCRIPT).map_err(|e| ("0A000", super::policy_hooks::refusal_parts(&e).1.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_column_is_told_by_its_type_and_not_its_name() {
        assert_eq!(of_column("vector", &DbType::STRING), None);
        assert_eq!(of_column("v", &DbType::HALFVEC), Some(VECTOR));
        let terms = crate::core::search::terms_name("title", false);
        assert_eq!(of_column(&terms, &DbType::STRING), Some(SEARCH));
        let vectors = crate::core::search::vector_name("body", crate::core::search::Embed::Later);
        assert_eq!(of_column(&vectors, &DbType::VECTOR), Some(SEMANTIC_SEARCH));
    }
}

//! Indexes accepted without being built: a partial index that is not unique
//! (`CREATE INDEX i ON t (c) WHERE …`) and an index over an expression
//! (`CREATE INDEX i ON t (name, substr(value, 1, 255))`). The engine keeps
//! its own access paths, so neither changes an answer; but they were
//! accepted and then forgotten, so the catalogue did not list them, a second
//! `CREATE INDEX` of the name succeeded, and every schema-diff tool
//! (Liquibase's indexExists, TypeORM, Keycloak's index checker) created them
//! again on each start, or failed to find one to drop.
//!
//! They are rows of [`DECL_TABLE`]: listed by `pg_class`, `pg_index` and
//! `pg_indexes`, their name taken (42P07), and dropped by `DROP INDEX`. A
//! declaration whose table is gone is not read.

use rclite::Arc;

use crate::core::database::Database;
use crate::core::mvcc::transaction::TxId;

pub const DECL_TABLE: &str = "__rdb_index_decl";

const DECL_TABLE_DDL: &str = "CREATE TABLE __rdb_index_decl (\
     name TEXT NOT NULL, \
     tbl TEXT NOT NULL, \
     items TEXT NOT NULL, \
     predicate TEXT)";

/// One declared index.
#[derive(Debug, Clone, PartialEq)]
pub struct Declared {
    /// Empty as parsed for an index written without one ([`default_name`]).
    pub name: String,
    pub table: String,
    /// The key list as written, without its parentheses.
    pub items: String,
    pub predicate: Option<String>,
    pub if_not_exists: bool,
}

/// A name as PostgreSQL folds it: quoted as written, bare lowercase.
fn folded(word: &str) -> String {
    let w = word.rsplit('.').next().unwrap_or(word).trim();
    match w.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
        Some(q) => q.replace("\"\"", "\""),
        None => w.to_ascii_lowercase(),
    }
}

/// `CREATE INDEX [CONCURRENTLY] [IF NOT EXISTS] name ON [ONLY] t [USING m]
/// (items) [WHERE predicate]` that the engine does not build: `None` for any
/// other statement (a plain-column index is built, `index::ddl`), and for a
/// unique one (a unique partial index is a constraint, `unique_key`).
pub fn parse_create(sql: &str) -> Option<Declared> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    if !crate::core::sql_scan::starts_with_keyword(text, "CREATE") {
        return None;
    }
    let words: Vec<&str> = text.split_whitespace().collect();
    let is = |i: usize, w: &str| words.get(i).is_some_and(|x| x.eq_ignore_ascii_case(w));
    if !(is(0, "CREATE") && is(1, "INDEX")) {
        return None;
    }
    let mut i = 2;
    if is(i, "CONCURRENTLY") {
        i += 1;
    }
    let mut if_not_exists = false;
    if is(i, "IF") && is(i + 1, "NOT") && is(i + 2, "EXISTS") {
        if_not_exists = true;
        i += 3;
    }
    // `CREATE INDEX ON t (…)`: PostgreSQL makes the name up, and so does
    // [`store`]. Not read, it was accepted and listed nowhere.
    let unnamed = is(i, "ON");
    let name = if unnamed { String::new() } else { folded(words.get(i)?) };
    if !unnamed && !is(i + 1, "ON") {
        return None;
    }
    let mut t = if unnamed { i + 1 } else { i + 2 };
    if is(t, "ONLY") {
        t += 1;
    }
    let table = folded(words.get(t)?.split('(').next()?);
    let open = text.find('(')?;
    let close = crate::core::sql_scan::matching_close(text, open)?;
    let items = text[open + 1..close].trim().to_string();
    let rest = text[close + 1..].trim();
    let predicate = match crate::core::rql::join::find_keyword(rest, "WHERE", 0) {
        Some(at) => Some(rest[at + 5..].trim().trim_start_matches('(').trim_end_matches(')').trim().to_string()),
        None => None,
    };
    let expression = items.contains('(');
    if predicate.is_none() && !expression {
        return None;
    }
    Some(Declared { name, table, items, predicate, if_not_exists })
}

/// `DROP INDEX [CONCURRENTLY] [IF EXISTS] name [, …] [CASCADE | RESTRICT]`:
/// the names, folded, and whether `IF EXISTS` was written.
pub fn parse_drop(sql: &str) -> Option<(Vec<String>, bool)> {
    let text = sql.trim().trim_end_matches(';').trim_end();
    if !crate::core::sql_scan::starts_with_keyword(text, "DROP") {
        return None;
    }
    let words: Vec<&str> = text.split_whitespace().collect();
    let is = |i: usize, w: &str| words.get(i).is_some_and(|x| x.eq_ignore_ascii_case(w));
    if !(is(0, "DROP") && is(1, "INDEX")) {
        return None;
    }
    let mut i = 2;
    if is(i, "CONCURRENTLY") {
        i += 1;
    }
    let mut if_exists = false;
    if is(i, "IF") && is(i + 1, "EXISTS") {
        if_exists = true;
        i += 2;
    }
    let names: Vec<String> = words[i..]
        .join(" ")
        .split(',')
        .map(|n| n.trim())
        .map(|n| n.trim_end_matches(" CASCADE").trim_end_matches(" RESTRICT").trim_end_matches(" cascade").trim_end_matches(" restrict"))
        .filter(|n| !n.is_empty())
        .map(folded)
        .collect();
    (!names.is_empty()).then_some((names, if_exists))
}

async fn run(database: &Arc<Database>, sql: &str, tx: Option<TxId>) -> Result<Vec<u8>, String> {
    use crate::core::rql::{executor, lexer_s1::recognize_query_purpose};
    let purpose = recognize_query_purpose(sql).ok_or_else(|| format!("could not parse: {sql}"))?;
    let response = match tx {
        Some(tx) => executor::execute_in_txn(purpose, database.clone(), tx).await,
        None => executor::execute_as(crate::core::mvcc::owner::OwnerKind::Auth, purpose, database.clone()).await,
    };
    if response.first() == Some(&3) {
        return Err(String::from_utf8_lossy(&response[1..]).to_string());
    }
    Ok(response)
}

/// The stored name of `name`'s table, case-insensitively when there is no
/// exact match.
fn stored_table(database: &Arc<Database>, name: &str) -> Option<String> {
    let names = database.table_names();
    names.iter().find(|t| *t == name).or_else(|| names.iter().find(|t| t.eq_ignore_ascii_case(name))).cloned()
}

/// The declarations `tx` sees, of tables that still exist.
pub async fn load(database: &Arc<Database>, tx: Option<TxId>) -> Vec<Declared> {
    try_load(database, tx).await.unwrap_or_default()
}

/// [`load`], saying when they could not be read.
pub(crate) async fn try_load(database: &Arc<Database>, tx: Option<TxId>) -> Result<Vec<Declared>, String> {
    if !database.has_table(DECL_TABLE) {
        return Ok(Vec::new());
    }
    let response = run(database, &format!("SELECT name, tbl, items, predicate FROM {DECL_TABLE}"), tx).await?;
    if response.first() != Some(&2) {
        return Ok(Vec::new());
    }
    let rows = crate::core::row::row::vec_into_rows(&response[1..]).map_err(|e| e.to_string())?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let text = |i: usize| {
                row.columns.get(i).and_then(|c| {
                    (c.column_type != crate::core::db_type::DbType::NULL).then(|| String::from_utf8_lossy(c.data.into_slice()).into_owned())
                })
            };
            let table = text(1)?;
            database.has_table(&table).then(|| Declared {
                name: text(0).unwrap_or_default(),
                table,
                // Kept to be shown again, so a call of a JavaScript function
                // is shown as the client wrote it.
                items: text(2).map(|t| super::stored_calls::as_written(&t).into_owned()).unwrap_or_default(),
                predicate: text(3).map(|t| super::stored_calls::as_written(&t).into_owned()),
                if_not_exists: false,
            })
        })
        .collect())
}

/// Whether an index of that name exists: a declared one, or one the
/// catalogue lists.
async fn name_taken(database: &Arc<Database>, name: &str, tx: Option<TxId>) -> bool {
    if load(database, tx).await.iter().any(|d| d.name == name) {
        return true;
    }
    match crate::core::rql::catalog_model::index_names(database, tx).await {
        Some(names) => names.iter().any(|n| n == name),
        None => false,
    }
}

/// The name PostgreSQL gives an index written without one: the table, each
/// key's column, function or `expr`, and `idx` (`ji_expr_idx`,
/// `t_lower_b_idx`), a second key of one name numbered (`t_expr_expr1_idx`).
fn default_name(table: &str, items: &str) -> String {
    let mut parts: Vec<String> = Vec::new();
    for item in crate::core::sql_scan::split_top_level(items, b',') {
        let item = item.trim();
        let word: String = match item.strip_prefix('"').and_then(|q| q.split_once('"')) {
            Some((quoted, _)) => quoted.to_string(),
            None => item.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect::<String>().to_lowercase(),
        };
        let word = if word.is_empty() || word == "cast" { "expr".to_string() } else { word };
        let mut unique = word.clone();
        let mut n = 0;
        while parts.contains(&unique) {
            n += 1;
            unique = format!("{word}{n}");
        }
        parts.push(unique);
    }
    crate::core::rql::unique_key::name_with_label(&format!("{table}_{}", parts.join("_")), "_idx")
}

/// Records `declared`. `Ok(false)` for `IF NOT EXISTS` over a name taken;
/// `Err((code, message))`: 42P01 for a table that is not there, 42P07 for a
/// name taken.
pub async fn store(database: &Arc<Database>, declared: &Declared, tx: Option<TxId>) -> Result<bool, (&'static str, String)> {
    use crate::auth::quote;
    let Some(table) = stored_table(database, &declared.table) else {
        return Err(("42P01", format!("relation \"{}\" does not exist", declared.table)));
    };
    let mut name = declared.name.clone();
    if name.is_empty() {
        // `…_idx1`, `…_idx2` past a name taken, as PostgreSQL counts.
        let base = default_name(&table, &declared.items);
        name = base.clone();
        let mut n = 0;
        while name_taken(database, &name, tx).await {
            n += 1;
            name = format!("{base}{n}");
        }
    } else if name_taken(database, &name, tx).await {
        if declared.if_not_exists {
            return Ok(false);
        }
        return Err(("42P07", format!("relation \"{name}\" already exists")));
    }
    let internal = |e: String| ("XX000", e);
    if !database.has_table(DECL_TABLE) {
        run(database, DECL_TABLE_DDL, None).await.map_err(internal)?;
    }
    let sql = format!(
        "INSERT INTO {DECL_TABLE} (name, tbl, items, predicate) VALUES ({}, {}, {}, {})",
        quote(&name),
        quote(&table),
        quote(&declared.items),
        declared.predicate.as_deref().map_or("NULL".to_string(), quote)
    );
    run(database, &sql, tx).await.map_err(internal)?;
    Ok(true)
}

/// The declared index `name` names: by its spelling, else by the one
/// declared name it matches in any case (a qualified `"public"."IDX_x"`
/// reaches the drop folded, as the engine's own index drop reads it).
pub fn resolve<'a>(declared: &'a [Declared], name: &str) -> Option<&'a Declared> {
    declared.iter().find(|d| d.name == name).or_else(|| {
        let mut matches = declared.iter().filter(|d| d.name.eq_ignore_ascii_case(name));
        let first = matches.next()?;
        matches.next().is_none().then_some(first)
    })
}

/// Drops the declared indexes among `names`; the names it did not hold.
pub async fn drop(database: &Arc<Database>, names: &[String], tx: Option<TxId>) -> Result<Vec<String>, String> {
    use crate::auth::quote;
    let declared = load(database, tx).await;
    let mut others = Vec::new();
    for name in names {
        match resolve(&declared, name) {
            Some(d) => {
                run(database, &format!("DELETE FROM {DECL_TABLE} WHERE name = {}", quote(&d.name)), tx).await?;
            }
            None => others.push(name.clone()),
        }
    }
    Ok(others)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An index written without a name is read, and named as PostgreSQL
    /// names it. Passed over, it was accepted and listed nowhere.
    #[test]
    fn an_index_without_a_name_is_read_and_named() {
        let d = parse_create("CREATE INDEX ON ji ((doc->>'n'))").unwrap();
        assert_eq!((d.name.as_str(), d.table.as_str(), d.items.as_str()), ("", "ji", "(doc->>'n')"));
        assert_eq!(default_name("ji", "(doc->>'n')"), "ji_expr_idx");
        assert_eq!(default_name("t", "lower(b), a, (a + 1), (b || 'x')"), "t_lower_a_expr_expr1_idx");
        assert_eq!(default_name("t", "\"Big\""), "t_Big_idx");
        assert_eq!(parse_create("CREATE INDEX ON ONLY t (a) WHERE b > 0").unwrap().table, "t");
        assert_eq!(parse_create("CREATE INDEX ON t (a, b)"), None);
    }

    #[test]
    fn what_is_declared_and_what_is_built() {
        let d = parse_create("CREATE INDEX \"IDX_job_t\" ON \"job\" (\"timeoutAt\") WHERE \"status\" = 'running'").unwrap();
        assert_eq!((d.name.as_str(), d.table.as_str(), d.items.as_str(), d.predicate.as_deref()), ("IDX_job_t", "job", "\"timeoutAt\"", Some("\"status\" = 'running'")));
        let e = parse_create("CREATE INDEX IF NOT EXISTS ed_ex_sub ON ed_ex (name, substr(value,1,255))").unwrap();
        assert!(e.if_not_exists && e.predicate.is_none() && e.items == "name, substr(value,1,255)");
        assert_eq!(parse_create("CREATE INDEX i ON t (a, b)"), None);
        assert_eq!(parse_create("CREATE UNIQUE INDEX i ON t (a) WHERE b"), None);
        assert_eq!(parse_drop("DROP INDEX IF EXISTS \"A\", b CASCADE"), Some((vec!["A".to_string(), "b".to_string()], true)));
    }
}

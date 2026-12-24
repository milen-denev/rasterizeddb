//! The DETAIL of a 23505, `Key (a)=(1) already exists.`, to a role that is no
//! superuser: PostgreSQL gives it where the role may read every column of the
//! key and no row security holds it to some of the table's rows, and leaves
//! it out elsewhere.
//!
//! The engine's message names the constraint and not its table. A name that
//! several tables have for a constraint is taken for all of them.

use super::*;
use crate::core::rql::{collation, expression_key, policies, privileges, unique_key, view_marks::Who};

/// Where the engine's words for a duplicate begin to say what repeats
/// (`Table::duplicate_key`): after the constraint's name.
const HOLDS: &str = "\": key (";

/// `message`, a duplicate's, without the values of its key, where the
/// session's role is not told them. `None` leaves it as it is.
pub(super) async fn shortened(database: &Arc<Database>, state: &SessionState, message: &str) -> Option<String> {
    if !policy_paths::held_role(state) {
        return None;
    }
    let said = message.find("violates unique constraint \"").filter(|at| message[*at..].contains(HOLDS))?;
    let name = quoted_constraint(&message[said..])?;
    if told(database, state, name).await {
        return None;
    }
    let end = said + message[said..].find(HOLDS)? + 1;
    Some(message[..end].to_string())
}

async fn told(database: &Arc<Database>, state: &SessionState, name: &str) -> bool {
    let mut keys = Vec::new();
    database.each_schema(|table, schema| {
        keys.extend(columns_of(schema, name).into_iter().map(|columns| (table.to_string(), columns)));
    });
    if keys.is_empty() {
        return false;
    }
    let tx = state.current_tx();
    let Ok(rows) = privileges::load_settled(database, tx).await else { return false };
    let role = &state.principal.name;
    for (table, columns) in &keys {
        // (The session's own temporary tables are its to read.)
        if state.temp_tables.iter().any(|t| t.real == *table) || privileges::allows(&rows, role, table, "SELECT") {
            continue;
        }
        let granted = privileges::granted_columns(&rows, role, table, "SELECT");
        // (An expression is no column a grant names.)
        if !columns.iter().all(|c| !expression_key::is_column(c) && granted.contains(c)) {
            return false;
        }
    }
    let who = Who { role: role.clone(), superuser: false };
    let tables = keys.into_iter().map(|(table, _)| table).collect();
    policies::held_among(database, &rows, tables, &[&who], tx).await.is_ok_and(|held| held.is_empty())
}

/// The columns of each key of `schema` an error calls `name`.
fn columns_of(schema: &crate::core::row::schema::TableSchema, name: &str) -> Vec<Vec<String>> {
    // The column a collation's key is of, as it is stored.
    let column = |c: &str| {
        let base = collation::companion_of(c).map_or(c, |(base, _)| base);
        let field = schema.fields.iter().find(|f| !f.is_deleted && f.name.eq_ignore_ascii_case(base));
        field.map_or_else(|| base.to_string(), |f| f.name.clone())
    };
    let primary = unique_key::primary_key_of(schema).filter(|k| k.name == name).map(|k| k.columns);
    let own = schema
        .fields
        .iter()
        .filter(|f| f.is_unique && !f.is_deleted && unique_key::implicit_key_name(&schema.name, &f.name) == name)
        .map(|f| vec![f.name.clone()]);
    let declared = schema.unique_keys.iter().filter(|k| !k.is_deleted && k.name == name).map(|k| k.columns.clone());
    primary
        .into_iter()
        .chain(own)
        .chain(declared)
        .map(|columns| columns.iter().map(|c| column(c)).collect())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::super::owner_tests::{ok, send, session};
    use super::*;

    /// PostgreSQL 18.7's answers.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_duplicates_key_is_told_to_who_may_read_it() {
        let db = crate::replication::test_support::in_memory_database().await;
        let mut s = session(&db);
        s.state.principal = Principal { name: "rasterized".to_string(), superuser: true, authenticated: false };
        for sql in [
            "CREATE ROLE tk_w",
            "CREATE ROLE tk_c",
            "CREATE TABLE tk (a INT PRIMARY KEY, b INT, o TEXT, f BOOL UNIQUE)",
            "INSERT INTO tk VALUES (1, 1, 'x', true)",
            "GRANT INSERT ON tk TO tk_w",
            "GRANT INSERT ON tk TO tk_c",
            "GRANT SELECT (b) ON tk TO tk_c",
        ] {
            ok(&db, &mut s, sql).await;
        }
        let superuser = s.state.principal.clone();
        let as_role = |name: &str| Principal { name: name.to_string(), superuser: false, authenticated: true };
        const TWICE: &str = "INSERT INTO tk VALUES (1, 5, 'z', NULL)";
        const DETAIL: &str = "Key (a)=(1) already exists.";
        // What is granted, to whom, and whether that role is told then.
        for (grant, role, told) in [
            ("", "tk_w", false),
            ("", "tk_c", false),
            ("GRANT SELECT (a) ON tk TO tk_c", "tk_c", true),
            ("GRANT SELECT ON tk TO tk_w", "tk_w", true),
            ("ALTER TABLE tk ENABLE ROW LEVEL SECURITY", "tk_w", false),
            ("CREATE POLICY tk_all ON tk USING (o = current_user) WITH CHECK (true)", "tk_w", false),
        ] {
            s.state.principal = superuser.clone();
            if !grant.is_empty() {
                ok(&db, &mut s, grant).await;
            }
            let all = send(&db, &mut s, TWICE).await.expect_err(TWICE);
            assert!(all.contains(DETAIL), "{grant}: {all}");
            s.state.principal = as_role(role);
            let said = send(&db, &mut s, TWICE).await.expect_err(TWICE);
            assert_eq!(said.contains(DETAIL), told, "{role} after {grant:?}: {said}");
            // (With row security and no policy yet the row itself is refused.)
            if !grant.starts_with("ALTER") {
                assert!(said.contains("duplicate key value violates unique constraint \"tk_pkey\"\0"), "{role}: {said}");
            }
        }
        // A boolean as PostgreSQL prints it.
        s.state.principal = superuser;
        let said = send(&db, &mut s, "INSERT INTO tk VALUES (2, 5, 'z', true)").await.expect_err("a second true");
        assert!(said.contains("Key (f)=(t) already exists."), "{said}");
    }
}
